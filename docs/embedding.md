# Embedding Trellis

How to run Trellis in-process inside a host app — a Rails or Phoenix
application that wants its `TRANSFORM` declarations to live
alongside its own migrations, rather than deploying Trellis as a separate
service. The design commitments behind this shape are recorded in
[ADR-0010](decisions/0010-embeddable-clients.md); this doc is the operator/
embedder-facing walkthrough of what they mean in practice.

## The recommended shape

A Trellis-embedding fleet typically runs two kinds of process against the
same database:

* **Web and migration processes** — define transforms, read `status()`, run
  migrations. These connect at `drain_threads: 0`: no staging worker, no
  drain workers. Cheap to run in every web dyno/pod without each one
  competing to drain the same work.
* **A dedicated worker process** (one is enough; a second stands by) — runs
  the live pipeline: capture install + ring maintenance (`staging: true`) and
  one or more drain workers (`drain_threads: N`) that actually apply staged
  changes into target tables. In Rails or Phoenix it is one more copy of the
  app, started as each client's README shows.

### Who runs what

Every process connects with the same two options, spelled the same way in
all three APIs: Rust's `TrellisOptions { staging, drain_threads, .. }`,
Elixir's `Trellis.connect(url: ..., staging: ..., drain_threads: ...)` and
Ruby's `Trellis.connect(url: ..., staging: ..., drain_threads: ...)`. Both
default to off (`false`, `0`), so a handle connected with the defaults runs
nothing in the background.

| Process | `staging` | `drain_threads` |
|---|---|---|
| Migration run (`rails db:migrate`, `mix ecto.migrate`, a release task) | `false` | `0` |
| Web process, console, background job | `false` | `0` |
| The dedicated Trellis worker (a second one stands by, see below) | `true` | `N` (at least 1) |
| Extra drain capacity, if the worker's threads can't keep up | `false` | `N` |

Four rules sit behind that table, and they hold for each instance separately:

* **At least one process sets `staging: true` for each instance; any number
  may.** The staging worker holds a lock for as long as it runs. A
  `staging: true` connect that cannot take the lock does not fail: it returns a
  working handle that stands by. Its calls and drain threads run normally, and
  it tries the lock every 5 seconds on a short-lived connection (so a standby
  holds no connection for it), taking over with a capture pass at once when the
  holder goes away ([rolling deploys](#rolling-deploys)).
* **At least one process runs drain threads for each instance.** Drain threads
  take their work from a queue in the database, so any number of processes can
  run them; the dedicated worker's own are usually enough.
* **`migrate` creates the schema before the first worker connects.** The
  staging worker reads Trellis's own tables as it starts, so a
  `staging: true` connect to a schema `migrate` hasn't created yet fails with
  a `not_found` error. A worker connected to a schema an older release
  migrated runs this release's migrations itself as it claims the instance
  ([rolling deploys](#rolling-deploys)).
* **Nothing errors when a rule is broken.** The transforms just never go
  `live` ([the silent-stall hazard](#the-silent-stall-hazard), and
  the health checks that catch it).

In a Phoenix app, each process's handle is `{Trellis, options}` in its
supervision tree, with the options read from `config/runtime.exs`, so a
node's role is its configuration: the worker node sets `staging` and
`drain_threads`, the web nodes leave the defaults. The supervisor connects
the handle as the application starts and shuts it down as it stops, and
the rest of the app calls it by name (`clients/elixir/README.md`). Ecto
doesn't start the application to migrate, so a migration run gets a handle
of its own from `Trellis.Migration`, always with the defaults (see
[Migrations and transactions](#migrations-and-transactions)).

In a Rails app, `Trellis::Railtie` connects each process's handle as the
app boots, from `config.trellis.connect`, so a process's role is its
configuration: the worker process sets `staging` and `drain_threads`, the
web processes leave the defaults. Rake tasks, `rails db:migrate` included,
get no boot handle, the way Ecto migrates without starting the app: a
migration gets a handle of its own from `Trellis::Migration`, always with
the defaults (see [Migrations and transactions](#migrations-and-transactions)
and `clients/ruby/README.md`).

**Several instances.** A handle belongs to one instance: a catalog schema in a
database ([instance identity](instance-identity.md)). A process that uses
two instances, in different databases or in two schemas of one, connects a
handle for each, and the table and rules above apply to each instance on its
own: the dedicated worker process sets `staging` and `drain_threads` on every
handle it holds, and a web process leaves them off on all of them. In Elixir
each handle is its own `{Trellis, name: ..., schema: ...}` child. Connect the
handles once, at boot, never per request. One `Trellis.Metrics.render_prometheus/0`
route covers all of them ([observability](observability.md#several-instances-in-one-process)).

### Rolling deploys

A new worker connects with `staging: true` while the old one still runs, with
no step for the operator: the new one stands by, and the old one releases the
lock when it shuts down. Takeover takes at most one 5-second poll after a clean
shutdown or a killed process, because the server frees the lock as soon as it
sees the connection close. A host or network that vanishes without closing its
connections holds the lock until the server's TCP keepalives notice, about 25
seconds, plus one poll. Capture itself never pauses: the triggers keep staging
changes in the application's own transactions, and only sealing, reclaim and
backfill dispatch wait for the new leader.

A leader that loses its own session (the database restarted, a backend was
terminated) retries the lock after about 0.5, 1 and 2 seconds, then falls back
to the 5-second poll. `has_live_staging_worker` is `true` only while a worker
of the owning release holds the lock, so a standby does not count; a rolling deploy shows `false`
only if the old worker goes before the new one's next poll.

A preforking server such as Puma, started with `TRELLIS_WORKER=1`, connects
once per forked worker, so every worker after the first is a standby. That is
harmless; each one polls every 5 seconds.

**Across a version boundary** the instance belongs to the release that last
claimed it, and two releases never run side by side
([upgrading](upgrading.md#upgrading)). Versions match exactly: any change of
release is a claim. The new release's `migrate` claims at once; without one,
its first background process claims by itself. A handle with no background
work never claims, so a canary web pod of the new release reads and reports
status but its state-changing calls refuse until its release owns the
instance. Once a claim lands, the old release's processes stand by, every
write of theirs refuses ([write fence](glossary.md#fences)), and the work they
held is freed for the new release's workers
([claims](staging-and-claiming/04-claiming-and-the-fold.md#three-ways-a-claim-comes-back)).
Nothing drains until the new release's first background process starts
([the quiet window](upgrading.md#the-quiet-window)). Where the deploy runs
`migrate` decides what an old container's restart does
([where `migrate` runs](upgrading.md#where-migrate-runs)), and
`claim_grace_period` ([configuration](#configuration-from-the-environment))
how long a rollback with no `migrate` waits. Below the
[catalog floor](upgrading.md#the-catalog-floor), a handle that only connects
stands by too.

### What a handle uses

A handle's connections, threads and memory depend on its options. Nothing is
shared between handles: a process holds the sum over the handles it opens,
and a fleet holds the sum over its processes (Puma workers, BEAM nodes), so
add them up against the server's `max_connections`.

**Connections.** A handle has two pools. The *call pool* serves its API calls
(`status`, `apply`, `define`, `migrate`, ...). The *background pool* serves its
background client: staging maintenance, the drain threads, `self_check`, and the
worker's upkeep, registration and gauge tasks. Calls never use the background
pool. Both close connections that sit idle for 60 seconds, and both reuse their
most recently used connection first, so a burst's extra connections close once
it is over. Both also replace a connection once it has been open for 30 minutes:
a session's temporary tables hold back its database's `datfrozenxid`, and no
`VACUUM` from another session can advance it.

| Holder | Count | Held |
|---|---|---|
| The call pool | up to `max_call_pool_size` (20) | opened as calls need them, closed after 60 s idle |
| The background pool, when `staging` or `drain_threads` starts a client | `2N + 6` with both, `2N + 5` with drain threads only, `2` with staging only (`N` = `drain_threads`) | opened as the workers need them, closed after 60 s idle |
| The staging worker's session (`staging: true`, while leading) | 1 | as long as it leads |
| The staging worker's [`row_txid` index](staging-and-claiming/02-the-staging-ring.md#the-objects) build | up to 1 | while it builds a slot that holds rows |
| The `LISTEN` connection (`drain_threads` at least 1) | 1, shared by the drain threads and `self_check` | as long as the client runs |
| The claim keep-alive (`drain_threads` at least 1) | up to 1, shared by the drain threads | while a claim outlives one heartbeat interval |
| A paged drain's session per drain thread | up to `drain_threads` | while it pages through a share larger than its batch |
| The attach session | 1 | during `connect` and `migrate` |

The background pool is sized by the handle's roles and has no option: each
drain thread holds at most two pooled connections at once (debug builds fail a
test that exceeds it), and the rest of the client adds a fixed few. A standby
holds no staging session; it opens a connection for a moment every 5 seconds to
try the lock.

A worker handle with `staging: true, drain_threads: 2` therefore holds a
background pool of up to 10, and two connections that stay open for as long as
it runs: the staging session and the `LISTEN`. When the work stops, the
background pool shrinks to the one or two connections the idle drain threads'
polls keep in use. On top of those come a heartbeat connection while a claim
runs long, a session for each paged drain, one for an index build, and a call
pool that empties when idle. Its worst case is 37 connections (20 + 10 + 1 + 1 +
1 + 1 + 2 + 1: call pool, background pool, session, index build, `LISTEN`,
keep-alive, two paged drains, attach); idle, it holds three or four.
A handle at the defaults uses at most `max_call_pool_size`, plus one while it
connects. A call pool of one connection still runs, but a few calls hold two or
three connections while they run and would wait on themselves until
`call_pool_wait_timeout`: keep it at 3 or more.

**Threads.** A drain thread is a task on the background client's runtime,
not an OS thread. The OS threads are each runtime's:

| Runtime | Threads |
|---|---|
| The one a `BlockingTrellis` or binding handle services its calls on | 1 driving it + `worker_threads` |
| The background client's, when `staging` or `drain_threads` starts one | 1 driving it + `worker_threads` |

Rust's async `Trellis::connect` builds no runtime for its calls: they run on
the caller's. `worker_threads` defaults to 2 in the bindings and to one per
core in Rust's `TrellisOptions`. It also bounds how many of the client's
staging and drain workers compute at once, however large `drain_threads` is,
and since their work is I/O a small count is enough. So a binding handle at
the defaults has 3 threads and a binding worker handle has 6, at any
`drain_threads`. Each runtime also has Tokio's blocking pool, which starts
threads on demand (DNS lookups while connecting, the client's shutdown) and
ends them after 10 idle seconds. The bindings add a few of their own: the
Elixir NIF starts one reply thread for the VM when it loads, and the Ruby
binding runs each `connect` on a thread of its own until it returns, and a
shutdown that was interrupted, or of a handle garbage-collected while
connected, on another.

**Memory.** Nothing caps a handle's memory in bytes. Its largest buffers
belong to the drain threads, and each is capped by a count of rows:

* a drain batch holds at most 100,000 folded changes, each with its row's old
  and new images as text; a larger share is paged through in batches of
  that size;
* a build chunk covers at most 10,000 source rows;
* a write to a target goes to the database in statements of at most 4,096
  rows and 4 MiB.

A worker handle's peak is therefore roughly `drain_threads` × 100,000 ×
twice the average captured row's size, and more when a batch holds rows with large
`jsonb` or `text` values. That is an estimate, not a bound. A handle at the
defaults buffers only what one of its calls reads.

### What the staging worker needs from the database

The staging worker captures each source table's changes with statement
triggers that write into Trellis's staging ring in the application's own
transaction ([stage 1](staging-and-claiming/01-capture-by-triggers.md)).
So:

* **No `wal_level = logical` and no `REPLICATION` role attribute.** Nothing
  reads the WAL.
* **Ownership of every source table**, or membership in the role that owns
  it. The worker installs the triggers with `ENABLE ALWAYS`, which only the
  owner may run.
* **One role runs the migrations and owns the ring and the capture
  functions.** The functions are `SECURITY DEFINER`, so application roles
  writing a source table need no privilege on Trellis's schema. A worker whose
  login role isn't the one that ran the migrations must be a member of it, and
  that role must keep the privileges the capture functions use, which it has
  as owner unless someone revokes them: `USAGE` on the schema, `INSERT` on the
  ring segments (`seg_0` to `seg_3`), `USAGE` and `UPDATE` on
  `staging_change_id_seq`, `USAGE` and `SELECT` on `ring_slot_mirror`, and
  `SELECT` on each captured table (the functions re-read it when another
  write to the table ran in the same statement). Revoking one is loud:
  writes to the captured table that need it fail, naming the capture
  function, a drain or build refused a read halts the definitions it reaches,
  and `self_check` reports it.
* **Tables Trellis can read.** Row-level security that applies to the Trellis
  role, a logical-replication subscription into a source, a source with
  neither a primary key nor a `KEY (…)` naming its key, and a partition or a
  table in an inheritance hierarchy: each
  is refused at define time, and pauses the transform if it comes about
  later. A partitioned table is a source when its partition key is in the
  group key, read through its root. The full list
  is [transforms — Supported sources and targets](transforms.md#supported-sources-and-targets).
  The same goes for each target table, which the workers write as their login
  role: a target belongs to the role that defined it, so run the workers as
  that role or a member of it, and don't force row-level security on it.
  Every Trellis connection runs with `row_security = off`, so whichever role
  a worker logs in as, a read or write the policies would filter fails rather
  than skipping rows.
* **Any default isolation level.** Trellis's connections default to
  `read committed`, whatever the server's, database's or role's
  `default_transaction_isolation`. Only the connections Trellis opens itself
  are set: your application's sessions keep their own level, and capture
  works at `read committed`, `repeatable read` and `serializable`.
* **Leave the capture triggers alone.** Each source table carries five
  triggers named after the instance schema (`trellis_capture_insert` and so on
  for the default). Don't disable, drop or recreate them, replace their
  functions, or swap the table out from under a definition. The worker's next
  reconcile pass pauses every definition that reads the table, with a
  `capture_failure` saying that changes made meanwhile may be missing, and
  waits for a `RESUME`, which rebuilds. It never repairs them on its own.
  The pause is a `capture_failure` of kind `disruption`
  (`CaptureFailureKind::Disruption`), which a script can select on: it never
  marks an operator's `PAUSE` or another failure. Plan a `RESUME` after
  anything that disrupts capture: a table swap (rename or `SET SCHEMA`), a
  bulk load with triggers disabled, a fixture load that runs
  `ENABLE TRIGGER ALL` (Rails' `disable_referential_integrity`,
  `pg_restore --disable-triggers`). A test suite does not script it: the
  Ruby and Elixir clients have a test helper that resumes exactly the
  `disruption` pauses after a fixture or bulk load and waits for exact
  targets (`Trellis::TestSupport.resume_capture_disruptions`,
  `Trellis.TestSupport.resume_capture_disruptions/2`; see the client READMEs).
  `Trellis::detect_capture_disruptions` runs the reconcile pass's check on
  the caller's connection, so a script that has just loaded data pauses the
  readers at once instead of a pass later (`trellis detect-disruptions`).
  A load that starts with a `TRUNCATE` disables the triggers before it
  ([runbooks](operations.md#runbooks)).
  `self_check` reports a broken capture as a `capture` divergence before it
  compares any rows
  ([known correctness gaps — Capture disrupted and restored between two passes](known-correctness-gaps.md#capture-disrupted-and-restored-between-two-passes)).
* **A long transaction can delay the triggers' install.** Installing or
  widening a table's triggers needs a brief table lock, which the worker
  retries every pass while a long transaction or an autovacuum holds the
  table. Nothing cancels the lock holder. Meanwhile the transform stays
  `waiting_to_backfill` (or `backfilling`, after an `ALTER TRANSFORM` that reads
  a new source column), and `status()` reports what it waits on
  (`capture_wait`), or `capture_failure` when the install fails for another
  reason, such as a source that lost the key it is read by. Every process's
  `status()` reports both, wherever the worker runs.

```rust
// A web process: define transforms, never drains anything.
let trellis = Trellis::connect(Config::resolve(None)?, TrellisOptions::default()).await?;
trellis.apply("TRANSFORM widget_totals FROM widgets SELECT price + tax AS total").await?;
```

Defining a transform is cheap wherever it runs. `apply` validates the
definition, creates the target table, records the transform as
`waiting_to_backfill`, and returns. The target name must be free: `apply`
refuses a transform whose target already exists as any table or view. It
doesn't read the source table's rows or install its capture triggers, so it
takes the same time against an empty table as against a billion-row one. The
dedicated worker does the rest in the background: it installs capture triggers
on the source, reads its existing rows, builds the target, catches it up with
whatever changed while it was building, and flips the transform to `live`
([data-flow — Capturing a table's existing rows](data-flow.md#capturing-a-tables-existing-rows)).
So a web process needs no ownership of the source tables; only the worker
does. It does need to create each target table in the target schema
([data-flow — What it asks of a deployment](data-flow.md#what-it-asks-of-a-deployment)).
The role that applies a transform owns the target table it creates, along
with the tables Trellis keeps beside it, and Trellis grants nothing on them.
The worker writes them, so it must log in as that role or as a member that
inherits it; a worker logging in as an unrelated role fails every write to the
target with a permission error.
Code that needs the target populated polls `status()` until the transform is
`live` ([Poll to `live`, don't wait](#poll-to-live-dont-wait)).

Dropping a transform (`PAUSE`, then `DROP`; `DROP` refuses one that isn't
paused) removes the definition and its target table with its data. The worker
uninstalls the source's capture triggers on its next reconcile pass once
nothing reads it. The worker doesn't need any transforms registered before it
starts; it picks up each one on the pass after `apply` registers it.

```rust
// The one dedicated worker process for this fleet.
let worker = Trellis::connect(
    Config::resolve(None)?,
    TrellisOptions { staging: true, drain_threads: 4, ..Default::default() },
)
.await?;
```

## The Rust API

The `trellis` library's public surface is its crate root. `Trellis` (async) and
`BlockingTrellis` (for threads without a Tokio runtime) are the front doors,
built from a `Config` and `TrellisOptions`; `Client` starts the in-process
workers directly. `migrate` (which opens its own connection from a `Config`),
`Metrics`, `statement_kind`, `target_select_sql` (a stored definition as the
`SELECT` of its whole target, which a test with Trellis off fills the target
with) and, behind the `otlp` feature, `otel` are the building blocks beneath
them, and `Error`, `ErrorCode` and the error and status
types the facade returns are exported alongside. The engine's modules are private. `.github/public-api.txt` lists
every public item.

Public enums and the status and report structs (`DefinitionStatus`,
`SelfCheckReport` and the like) are `#[non_exhaustive]`: match an enum with a
wildcard arm, and read a struct's fields rather than building or destructuring
it exhaustively. An error's contract is its `code()` (an `ErrorCode`), its
`error_id()` (an `ErrorId`, `T0042`, which the message starts with) and its
`Display` message, as for the bindings ([ADR-0010](decisions/0010-embeddable-clients.md),
decision 4). Match an error's variants if useful, but some variants carry
engine types that aren't public, so don't rely on their payloads. The options structs (`TrellisOptions`, `ClientOptions`) are
built with a struct literal and `..Default::default()`, so they are not.

Trellis does not hand out its connections. An embedder reads the target tables
and its own tables through its own connections, with the credentials it already
has, and schema-qualifies target names (`select ... from analytics.order_totals`)
or sets its own `search_path`.

## Supported PostgreSQL versions

PostgreSQL 15 to 18. The whole suite runs against each every night
([testing strategy](testing-strategy.md)); other versions are untested. Poolers
are covered in [recommendations](recommendations.md#connect-directly-or-through-a-session-mode-pooler).

## Configuration from the environment

`Config::resolve` (what the CLI calls) reads the connection from an explicit
connection string, then from the environment, with no config file.
`Config::from_dsn` takes the connection string and reads the other variables
below. `Config::with_schema`, which the Ruby and Elixir clients call with their
own options, reads no connection or schema variable. A value is read once, when the
`Config` is built, except `TRELLIS_ONE_TO_ONE_JOIN_FAN_OUT_WARNING`, which
every binding reads from the process environment on first use.

| Variable | Meaning | Default |
|---|---|---|
| `TRELLIS_DATABASE_URL` | The connection string, used as written. Read only when no connection string is passed explicitly. | unset: fall back to the `PG*` variables |
| `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD`, `PGDATABASE` | Assemble a connection string when neither an explicit one nor `TRELLIS_DATABASE_URL` is set. Values reach the connection exactly as given, whatever characters they hold. | `localhost`, `5432`, `postgres`, no password, and the user name as the database |
| `PGSSLMODE`, `PGSSLROOTCERT`, `PGSSLCERT`, `PGSSLKEY` | TLS options for the connection string assembled from the `PG*` variables only; a connection string given explicitly is used as written ([TLS to Postgres](#tls-to-postgres)). | unset |
| `TRELLIS_SCHEMA` | The schema holding the instance's catalog, ring and bookkeeping tables ([instance identity](instance-identity.md)). | `trellis` |
| `TRELLIS_TARGET_SCHEMA` | The schema transform target tables are created in. It is independent of `TRELLIS_SCHEMA`, so a target never collides with a catalog object. | `public` |
| `TRELLIS_ONE_TO_ONE_JOIN_FAN_OUT_WARNING` | Rows of one join key past which `status()` warns of a 1-1 `JOIN` fan-out ([status reference](status-reference.md#join)). | `250000` |

The call pool, the claim grace period and the ring's warning bound are not
configured by environment variable. They are handle options, next to `staging`
and `drain_threads`:

| Option | Meaning | Default |
|---|---|---|
| `max_call_pool_size` | The most physical connections the handle's call pool opens, at least 1. The background pool is sized by the handle's roles, not by this; the staging session, the `LISTEN`, the claim keep-alive and a paged drain's session are outside both pools ([what a handle uses](#what-a-handle-uses)). | `20` |
| `call_pool_wait_timeout` (`call_pool_wait_timeout_ms` in Ruby and Elixir) | How long a call waits for a free call-pool connection before failing with a connectivity error rather than waiting forever. A call's own 30-second deadline can cut the wait short. | 30 seconds |
| `claim_grace_period` (`claim_grace_period_ms` in Ruby and Elixir) | How long the owner version has to be silent before a standing-by process of another version claims the instance ([ADR-0023, rule 6](decisions/0023-version-handover.md)). Keep it longer than a deploy's gap between `migrate` and its first background process. | 10 minutes |
| `ring_warn_bytes` | The ring size past which this handle's `status()`, `ring_status()` and `self_check` reports warn ([status reference — `ring`](status-reference.md#ring)); `0` checks no size. Report-only. | 1 GiB |

In Rust they are `TrellisOptions::max_call_pool_size` and
`TrellisOptions::call_pool_wait_timeout`; Ruby's `Trellis.connect` and
`Trellis::Instance.connect` take `max_call_pool_size:` and
`call_pool_wait_timeout_ms:`, and Elixir's `Trellis.connect` takes
`:max_call_pool_size` and `:call_pool_wait_timeout_ms`. The grace period is
`TrellisOptions::claim_grace_period`, `claim_grace_period_ms:` and
`:claim_grace_period_ms`; `trellis run` takes `--claim-grace-period <seconds>`.
The ring's bound is `TrellisOptions::ring_warn_bytes`, and `trellis status`
and `trellis self-check` take `--ring-warn-bytes <bytes>`; Ruby's
`Trellis.connect` and Elixir's `Trellis.connect` take `ring_warn_bytes:` and
`:ring_warn_bytes`.

A schema name that is empty, holds a NUL byte or a `.`, or is over 63 bytes
is a configuration error at startup, not ignored; an instance schema's `.` is
[T0260](errors.md#t0260-dottedinstanceschema). An empty connection string,
passed or in `TRELLIS_DATABASE_URL`, fails at startup naming the variables it
looked for.

## TLS to Postgres

Every connection Trellis opens to Postgres (both pools, the `LISTEN`
connection, the staging worker's and the drain threads' own) uses TLS as
the connection string asks. The options go in the string you pass as
`--database-url` or `Config::from_dsn`, in either form: `key=value` pairs or
a `postgres://` URL with the options as query parameters (percent-encode
reserved characters in a path).

| Option | Meaning |
| --- | --- |
| `sslmode=disable` | Plaintext only. |
| `sslmode=prefer` (the default) | Use TLS if the server offers it, without checking its certificate; plaintext only when the server answers that it has no TLS. |
| `sslmode=require` | TLS or fail, without checking the server's certificate. With `sslrootcert`, it is `verify-ca`, as in libpq. |
| `sslmode=verify-ca` | TLS, and the server's certificate must chain to `sslrootcert`. The name is not checked. |
| `sslmode=verify-full` | `verify-ca`, and the certificate must name the host you connect to. |
| `sslrootcert=<file>` | PEM file of the CA certificate(s) to trust. Required for `verify-ca` and `verify-full`; turns `require` into `verify-ca`. |
| `sslcert=<file>`, `sslkey=<file>` | PEM client certificate and its unencrypted private key, for a server that authenticates by certificate. Given together. |

```text
postgres://app@db.example.com/app?sslmode=verify-full&sslrootcert=/etc/trellis/ca.pem
host=db.example.com dbname=app sslmode=verify-full sslrootcert=/etc/trellis/ca.pem sslcert=/etc/trellis/client.crt sslkey=/etc/trellis/client.key
```

The rules:

* **Trust comes from `sslrootcert` only.** Trellis does not read the
  operating system's certificate store or ship public roots, so a server with a
  publicly signed certificate still needs `sslrootcert` pointing at the CA's
  PEM file for `verify-ca` and `verify-full`. `require` reads it too and
  then checks the chain as `verify-ca` does; `prefer` never reads it.
* **`prefer` is the default, and it does not authenticate the server.** A
  connection string with no `sslmode` encrypts when it can and is open to
  anyone who can sit between you and Postgres. For a network you do not
  control, use `verify-full`. `prefer` falls back to plaintext only when the
  server answers the TLS request with "no"; a TLS handshake that fails is an
  error, where libpq would retry in plaintext.
* **`verify-full` checks the name in `host`.** A connection string that
  gives only `hostaddr` uses the address as that name, so the certificate
  must list the IP address.
* **A unix-socket host is never encrypted.** `require`, `verify-ca` and
  `verify-full` with a socket host are a configuration error; `disable` and
  `prefer` connect in plaintext over the socket.
* **`allow` and the other libpq `ssl*` options are not supported** (for
  example `sslpassword`, `sslcrl`, `sslnegotiation`) and are configuration
  errors, as is an encrypted private key.
* **`PGSSLMODE`, `PGSSLROOTCERT`, `PGSSLCERT` and `PGSSLKEY`** set the
  matching options when Trellis builds the connection string from the `PG*`
  environment variables (no `--database-url` and no `TRELLIS_DATABASE_URL`).
  They are checked like the same options in a connection string. A
  connection string given explicitly is used as written: these variables do
  not add to it.
* **Files are read when the connection machinery is built**: when a `Trellis`
  or `Client` handle builds its connection pools, and for each dedicated
  connection when it is opened. A rotated client certificate or CA file takes
  effect for a new handle (a restart, for the CLI); a rotated server
  certificate is accepted on the next connect.
* The Ruby and Elixir clients pass the string through, so the same options
  work there.

The `ssl` column of `pg_stat_ssl` shows, per backend, whether a connection is
encrypted: `select ssl, count(*) from pg_stat_ssl group by ssl`.

## Forking

Preforking servers (Puma, Unicorn, Passenger, Resque) fork after boot. The
engine is not safe to fork while it runs: `fork()` copies memory but only
the calling thread, so a lock one of the engine's threads held at that
instant (its enum type-name interner, its metrics registry, or one inside
`tracing`, `quanta` or Rust's stdio) is copied held, and nothing in the
child will ever release it. A child that then connects an engine of its own
can wait on that lock forever. The contract, as for most native libraries
with threads of their own (`librdkafka`, gRPC's core): **no engine may be
running in a process at the moment it forks** if the child is going to
connect. Shut every
handle down first (`Trellis::shutdown` joins every thread the engine
started) and connect in the child after the fork. A child that execs
straight away (`posix_spawn`, Ruby's `system`) is unaffected.

The crate doesn't try to make an engine safe to inherit mid-flight: it can't
reach the locks inside its dependencies. The host language's binding owns
the fork boundary instead. The Ruby binding enforces the contract: every
call on an inherited handle raises `Trellis::ForkedHandleError`, and so does
`Trellis.connect` (or `Trellis::Instance.connect`) in a child forked while its
parent had a handle running, rather than risk the hang. In a Rails app under a
preloading server, that means shutting the boot handles down in the parent and
connecting them again in each worker: Puma's
`before_fork { Trellis::Instance.shutdown_all }` and
`before_worker_boot { Trellis::Railtie.connect }` (`clients/ruby/README.md`
covers Unicorn, Passenger and Puma's `fork_worker`, which needs
`before_worker_fork`/`after_worker_fork` too). The BEAM never forks,
so the Elixir binding has nothing to enforce.

## The silent-stall hazard

This shape has one sharp edge: **if the dedicated worker process is never
deployed, or gets scaled to zero, nothing errors.** Every `apply()` call
still succeeds and every transform still gets registered. With no staging
worker, a new transform sits in `waiting_to_backfill` forever. With a staging
worker but no drain threads, it stops at `backfilling`. With drain threads but
no staging worker, a build already started still finishes, but nothing starts
a new one, so a new transform stays `waiting_to_backfill`. A `live` transform
stops being maintained. Either way the read
paths quietly return nothing or stale data, with no exception, timeout, or log
line pointing at the cause.

This is the most likely misconfiguration for an embedded deployment: a deploy
config typo, an autoscaler with a bad minimum, a worker dyno nobody remembered
to add.

### Detecting it: `has_live_drain_workers` and `has_live_staging_worker`

`Trellis`/`BlockingTrellis` expose two cheap, single-query health checks, one
per kind of worker:

```rust
if !trellis.has_live_drain_workers().await? || !trellis.has_live_staging_worker().await? {
    // Every transform in this fleet is at risk of stalling — page someone,
    // don't just log it.
}
```

Each answers "is there a live worker of this kind anywhere in this fleet right
now", not "is *this* connection running one", so call it from any connection,
including a web process at `drain_threads: 0`, which is where an uptime
monitor or load balancer polls. A drain worker counts as live until its
heartbeat is older than the reclaim TTL (30 seconds by default), so a crashed
one drops out within that window. Each connection's heartbeat comes from one
task of its own, not from its drain threads, so a connection whose drain
threads are all busy in a long drain or build chunk stays live. That task runs
only while at least one of those drain threads does, so a connection whose
drain threads have all exited drops out within the same window. The staging
worker counts as live while some connection holds the instance's
staging-worker lock, which Postgres frees the moment a crashed worker's
connection closes. Both count only processes of the release that owns the
instance: one of another release stands by, and drains or stages nothing
([rolling deploys](#rolling-deploys)). It also reads `false` for the tick or so the worker takes
to reconnect after a failed step, so page on it staying `false` across a few
checks, not on one reading.

**These are liveness checks, not backlog checks.** `true` means the worker is
alive; it says nothing about whether it is keeping up. Use
`Trellis::status`/`Trellis::watermark_token` + `await_converged` to reason
about an individual transform's own progress.

### Wiring it into a host health check

In Elixir the two checks are `Trellis.has_live_drain_workers/1` and
`Trellis.has_live_staging_worker/1`, each returning `{:ok, boolean}` (or the
boolean itself from the bang variant). In Ruby they are the predicates
`Trellis.has_live_drain_workers?` and `Trellis.has_live_staging_worker?`, on
the process's default instance (a `Trellis::Instance` has the same methods
for each further instance), raising a `Trellis::Error` if the database can't
answer.

**Phoenix**, wired as a `Plug` health-check endpoint polled by the
platform's liveness probe:

```elixir
defmodule MyAppWeb.HealthController do
  use MyAppWeb, :controller

  def workers(conn, _params) do
    # This instance's handle, the kind ADR-0010 decision 3 describes, owned
    # by `{Trellis, name: MyApp.Trellis, ...}` in the supervision tree. With
    # several instances, check the handle of each.
    trellis = MyApp.Trellis

    cond do
      not Trellis.has_live_drain_workers!(trellis) ->
        send_resp(conn, 503, "no live drain workers in this fleet")

      not Trellis.has_live_staging_worker!(trellis) ->
        send_resp(conn, 503, "no live staging worker in this fleet")

      true ->
        send_resp(conn, 200, "ok")
    end
  end
end
```

**Rails**, as a scheduled check (e.g. a recurring Sidekiq job or a
`rails-healthcheck`-style route) rather than on every request — this check
is a fleet-wide question, not something that needs to be re-answered on
every web request:

```ruby
class TrellisWorkerHealthCheck
  def self.perform
    # The process's default instance is the `Trellis` module's (ADR-0010 decision 3).
    unless Trellis.has_live_drain_workers?
      Rails.logger.error("no live Trellis drain workers — every transform is stalled")
      # ... page, raise, whatever this app's alerting expects ...
    end
    unless Trellis.has_live_staging_worker?
      Rails.logger.error("no live Trellis staging worker — no change is captured")
      # ... same ...
    end
  end
end
```

Poll on a timer (not once at boot, since a worker process can be scaled to
zero well after a healthy start), and treat `false` as "every transform in
this fleet may be silently stuck," not as a transient blip to retry past.

### Definitions that stopped

The worker checks say the fleet is running; they can't say a definition has
stopped while every other one keeps converging. Alert on the
[metrics](observability.md#alerting) first: `paused_definitions{cause}` tells
an operator's pause from a stop, and `held_keys`, `drain_failures` and
`capture_holdups` count what leaves the status word as it was. Without a
Prometheus, or to find which definition, poll these on the same timer, from
`definitions()` and `status(target)`; the
[status reference](status-reference.md) has each with its binding types and
an example:

* a halted definition, which reports `paused` like an operator pause:
  `DefinitionSummary::halt` on `definitions()`
  ([finding halted definitions](status-reference.md#capture_failure));
* a drain page that keeps failing, which leaves the status word as it was:
  [`drain_failure`](status-reference.md#drain_failure);
* a source index a `GROUP BY` or `JOIN` definition needs and lacks:
  [`source_index_gaps`](status-reference.md#source_index_gaps);
* a paused upstream column a `live` definition reads, which reports
  `catching_up`: [`paused_upstream_columns`](status-reference.md#paused_upstream_columns);
* the partitions a definition is being corrected for while it reads
  `backfilling`: [`correcting`](status-reference.md#correcting).

## Migrations and transactions

**Trellis never joins your migration's transaction.** `migrate`, `define` and
`apply` each run on the handle's own pooled connections, and each commits
before it returns. None of them takes a connection or a transaction from the
host, and neither binding's migration helper changes that: not Elixir's
`Trellis.Migration`, and not Ruby's `Trellis::Migration`. Rails and Ecto both
wrap each migration in a transaction by default, so a define made inside one
behaves in four ways you might not expect:

* **A rollback doesn't undo it.** If the migration fails after `define`
  returned, the host's changes roll back, but the definition and its target
  table stay. Running the migration again then fails on `define` with a
  `conflict` error, because the target table already exists. A define isn't
  idempotent, even for the identical statement, and no helper makes it so.
* **It can't see the migration's own uncommitted work.** A source table
  created earlier in the same transaction isn't visible to Trellis's
  connection, so `define` fails with `not_found`. A column added earlier
  isn't visible either, so a field that reads it fails with a `validation`
  error.
* **It can't go live until the migration commits.** Installing the source's
  capture triggers needs a brief table lock, which a migration that altered
  the table holds until it commits, and a build over another transform's
  target waits out every transaction that had written anything when it
  started ([a build's fence](observability.md#a-builds-fence-on-a-seam-fed-source)).
  So a migration that polls for `live` inside its own transaction can wait on
  itself until its deadline.
* **Some statements wait on the migration's locks, then fail.** A define
  doesn't lock the source table, so a migration that altered it doesn't
  block one. But a define whose target name matches a table the migration
  created and hasn't committed waits for the migration to end, and so does a
  `DROP TRANSFORM` of a target the migration has read or written. The
  migration is waiting for Trellis meanwhile, and Postgres sees an idle
  transaction and a waiting one, not a deadlock. What ends the wait is the
  `lock_timeout` every Trellis connection is capped at (30 seconds): the
  call fails with a lock timeout, a `timeout` error, and changes nothing.

So keep Trellis out of the host's transaction, in this order:

1. The host migrations that create or change source tables run and commit.
2. `migrate` creates or upgrades Trellis's own tables. It's idempotent, so
   running it on every deploy is fine. It claims the instance for the
   release that runs it. A worker of a new release runs it by itself as it
   claims, so a deploy only needs this step to create the schema, or to
   define in step 3 before the worker has claimed.
3. The transforms are defined, once each, outside any host transaction.
4. The dedicated worker starts or restarts. It doesn't need the definitions
   to exist first; it picks each one up on its next pass.

In a deploy that changes the Trellis release, step 2 claims the instance for
the new release, so step 3's defines go through beside the old release's live
processes ([rolling deploys](#rolling-deploys)). Without step 2, step 3
refuses with the `version_handover` code until the new release's worker has
claimed.

Step 3 can be a deploy step of its own, run after migrations, or a migration
of its own with the host's transaction turned off (`@disable_ddl_transaction
true` in Ecto, `disable_ddl_transaction!` in Rails), so it's recorded like
any other migration. Keep it to its Trellis statements where you can:
without the transaction, a step that fails partway leaves whatever ran
before the failure in place, on both sides. The simplest order is to create
or alter the source table in one step and define the transform in the next,
but a transform defined against a table created earlier in the same
non-transactional step is fine too: the hazard is a rollback, not the order.

A deploy step runs on every deploy, and a define isn't idempotent, so a
deploy step checks `status` first: it returns nothing for a target no
transform writes. A migration is different: the host's migration tooling
(Ecto's and Rails's `schema_migrations`) records which migrations have run,
so a migration that defines a transform runs once per database and needs no
such guard. Either way, `down` undoes the define with `PAUSE TRANSFORM` and
then `DROP TRANSFORM` (`DROP` refuses a transform that isn't paused, and takes
the target table and its data with it). Both are no-ops when repeated, so a
replayed or rolled-back migration is safe in both directions
([ADR-0014](decisions/0014-pause-and-drop-a-transform.md)).

In Elixir, `Trellis.Migration` makes those statements read like Ecto's own:

```elixir
defmodule MyApp.Repo.Migrations.DefineOrderTotals do
  use Ecto.Migration
  use Trellis.Migration

  # Required: the helpers raise before applying anything if the migration
  # has a transaction open.
  @disable_ddl_transaction true

  def up do
    define "TRANSFORM order_totals FROM orders SELECT price + tax AS total"
  end

  def down do
    apply "PAUSE TRANSFORM order_totals"
    apply "DROP TRANSFORM order_totals"
  end
end
```

`define` and `apply` are queued like `create table`, so they run in order
with the migration's own commands. A module that uses `Trellis.Migration`
has to define `up/0` and `down/0`: Ecto can't reverse a Trellis statement on
its own, so `change/0` is a compile error.

Ecto doesn't start the application to migrate, so each helper connects a
handle of its own from the repo's `:trellis` configuration
(`config :my_app, MyApp.Repo, trellis: [url: database_url]`), with the
defaults, and runs `migrate` on it first. That covers step 2 whenever a
migration defines something. The worker upgrades Trellis's tables on a deploy
that doesn't; to have them upgraded before the application starts (or by a
role the worker's isn't), run `migrate` in the release's migration task too:

```elixir
defmodule MyApp.Release do
  @app :my_app

  def migrate do
    Application.load(@app)

    # The defaults: nothing runs in the background.
    trellis = Trellis.connect!(url: System.fetch_env!("DATABASE_URL"))
    :ok = Trellis.migrate!(trellis)
    :ok = Trellis.shutdown!(trellis)

    for repo <- Application.fetch_env!(@app, :ecto_repos) do
      {:ok, _, _} = Ecto.Migrator.with_repo(repo, &Ecto.Migrator.run(&1, :up, all: true))
    end
  end
end
```

In Rails, as a migration of its own, after the one that creates `orders`.
`Trellis::Migration` makes the statements read like the migration's own:

```ruby
class DefineOrderTotals < ActiveRecord::Migration[8.1]
  include Trellis::Migration

  # Required: the helpers raise before applying anything if the migration
  # has a transaction open.
  disable_ddl_transaction!

  # Assumes an initializer connected this process's handle with the
  # defaults (staging: false, drain_threads: 0), and that `Trellis.migrate`
  # has run.
  def up
    define "TRANSFORM order_totals FROM orders SELECT price + tax AS total"
  end

  def down
    apply "PAUSE TRANSFORM order_totals"
    apply "DROP TRANSFORM order_totals"
  end
end
```

As in Ecto, a migration that includes `Trellis::Migration` has to define `up`
and `down`, since ActiveRecord can't reverse a Trellis statement on its own:
one that defines `change` raises before anything runs.

`rails db:migrate` has no handle of its own (rake tasks skip the boot
connect), so each helper connects one from `config.trellis.connect`, with
the defaults, and runs `migrate` on it first. That covers step 2 whenever a
migration defines something. To upgrade Trellis's tables on a deploy that
doesn't, run `bin/rails trellis:migrate` in the deploy step too.

A migration that has to tolerate a transform defined some other way (by
hand, or by a deploy step of your own) can guard its define. The guard is
optional, and nothing adds it for you. `status` returns nothing for a
target no transform writes:

```elixir
def up do
  if status("order_totals") == nil do
    define "TRANSFORM order_totals FROM orders SELECT price + tax AS total"
  end
end
```

```ruby
def up
  define "TRANSFORM order_totals FROM orders SELECT price + tax AS total" if status("order_totals").nil?
end
```

The guard checks the target's name, not its definition. A changed statement
for a target that already exists is an `ALTER TRANSFORM`
([Changing a definition](transforms.md#changing-a-definition)), in a
migration of its own, not a second define.

### Schema dumps

A definition is a row in Trellis's own tables, which a schema-only `pg_dump`
doesn't write, so an embedded application's schema dump (`structure.sql`)
carries its definitions another way
([ADR-0025](decisions/0025-schema-dumps-restore-definitions.md)). The dump
has the application's schema and the target tables, with their indexes and
grants, and an appendix with one row per definition in a restore queue: its
source, target and `JOIN` table, its text as written, its grammar version and
its floor. Trellis's own schema, the capture triggers on source tables and
the 1-1 targets' ledgers are not in it, so the same definitions give the same
file, and regenerating it changes only the lines of definitions that changed.

`migrate` on a database loaded from the file creates Trellis's tables and
restores each queued definition in order, each reader after its upstream,
then drops the queue. Each is defined into the target the dump created, at
the grammar version it was written under, and loads unbuilt; the worker
builds it from the source rows. A definition that was paused or quarantined
where the dump was taken loads unpaused: the pause is runtime state.

* The text has to resolve to the source, target and `JOIN` table the dump
  recorded. A different `target_schema` setting would resolve a bare name
  elsewhere, so `migrate` refuses with `can't restore transform <target> from
  the schema dump: …`, and so it does when the target can't be adopted (it
  has rows, or a column define wouldn't create; the message names it). Each definition
  is restored in its own transaction: the ones before a refusal stay
  restored, and the rest stay queued for the next `migrate`.
* A queued definition whose target already has a definition is not restored
  a second time. If the existing one is the one queued (the same source,
  `JOIN` table, text and grammar version), `migrate` deletes the queue row and
  leaves the existing definition as it is, so appending the appendix to a
  database that holds its definitions leaves them as they were and `migrate`
  drops the queue. If the existing one differs, `migrate` refuses with
  `can't restore transform <target> from the schema dump: this database
  already has a transform into <target>, …`, which shows both definitions.
  The row and the rows after it stay queued, and `migrate` refuses again until
  the row is deleted from the restore queue to keep the existing definition,
  or the existing transform is paused and dropped (`DROP TRANSFORM` drops its
  target too) and the queued text defined by hand, then the row deleted.
* A definition the loading release can't run is stored paused, unparsed,
  with the reason in its status: its floor is above the release, its grammar
  version is outside the release's window, the release refuses its text, or
  it reads from such a definition. A release that meets its floor rebuilds
  it on `RESUME`, except a 1-1 one: restored this way it has no ledger, so
  `RESUME` refuses it, and it is dropped and defined again.
* The restore runs inside `migrate`, as part of its claim
  ([Rolling deploys](#rolling-deploys)).
* A file in the format written before the restore queue, which carries the
  Trellis schema and its catalog rows, still loads as plain SQL; `migrate`
  after it finds no queue.
* A dump with data, or a physical backup, carries the Trellis schema and
  restores as the [preconditions](known-correctness-gaps.md#preconditions) describe.

The clients write and load the file themselves:

* **Rails**, with `config.active_record.schema_format = :sql`: `db:migrate`'s
  dump and `db:schema:dump` write it for `config.trellis.connect` and
  `config.trellis.instances`, and `db:schema:load`, `db:prepare` and
  `maintain_test_schema!` run `migrate` after loading it, in every
  environment. A `schema.rb` can't
  carry the definitions, so the hook refuses to dump one. See the
  [Ruby README](../clients/ruby/README.md#schema-dumps).
* **Ecto**: `mix trellis.dump` writes it, running `pg_dump` itself since `mix
  ecto.dump` can't take extra arguments, and `mix trellis.load` loads it and
  runs `migrate`. Alias them as `ecto.dump` and `ecto.load`. A plain `mix
  ecto.dump`, without the alias, writes a dump with the Trellis schema and no
  definitions, and gives no warning. See the
  [Elixir README](../clients/elixir/README.md#schema-dumps).
* **A load that doesn't go through a hook** (`psql -f structure.sql`) is
  followed by `migrate` (`bin/rails trellis:migrate`, `Trellis.migrate/1`,
  `Trellis::migrate`).
* **Your own dump**: call `schema_dump` (Rust `Trellis` and
  `BlockingTrellis`, Ruby `Trellis::Instance#schema_dump`, Elixir
  `Trellis.schema_dump/1`). Run `pg_dump --schema-only` with its
  `pg_dump_args`, which exclude the Trellis schema and the ledgers (and with
  the target schema among your `--schema` flags, if you pass any), pass the
  output through `filter_schema_dump`, which takes the capture triggers out,
  and append its `appendix`. `pg_dump` and `schema_dump` read separate
  snapshots, so a define or drop that commits between them leaves the
  file's tables and definitions disagreeing: read `schema_dump` before and
  after the `pg_dump` and redo the dump if the two reads differ, as the
  hooks do, or dump from a step no define runs alongside.
* A dump that includes `public` has `CREATE SCHEMA public` (`pg_dump` 17),
  which fails to load into a database that already has one. Load it into an
  empty database or change it to `CREATE SCHEMA IF NOT EXISTS public`, as the
  hooks do.

## Every call returns within 30 seconds

Every call on a `Trellis` or `BlockingTrellis` handle has a 30-second deadline,
counted from when the call is submitted. Time queued for the handle and time
waiting for a pooled connection count against it. A call that runs out of
time returns the `timeout` error (Rust's `TrellisError::CallTimeout`), the
same code as `await_converged` running out of time: it's expected and
retryable, not a bug. Look at what the call waits on, usually a lock a long
application transaction holds, and call again.

The deadline is enforced on the server, not just abandoned by the caller. A
connection a call checks out gets a `statement_timeout` of the time left, and
so does every transaction it opens, so Postgres stops a statement stuck on a
lock and rolls its transaction back. A timed-out call changes nothing it
hadn't already committed. `migrate` commits one migration at a time and
gives each the time left, so one that runs out leaves the earlier ones
applied. Postgres times each statement on its own, so a statement's limit is
the time left when its transaction began (or, outside a transaction, when its
connection was checked out): one that starts late in a call can run on the
server past the deadline by up to that much, though the call itself returns on
time. A caller that goes away (Ctrl-C, a killed
thread) leaves its call running until the deadline, where the server stops
it, and the reply is dropped.

Heavy work isn't done inside a call. `apply` registers a definition and
returns, and the build runs in the background, so a caller that needs the
result polls `status` ([below](#poll-to-live-dont-wait)). `self_check` is the
same: it starts a background job and returns, and the caller polls the job
([below](#self_check-is-a-background-job)).

An `await_converged` timeout longer than the deadline is cut to what is left
of it. To wait longer, call again: each call is one bounded wait.

A `BlockingTrellis` runs its calls in parallel, so a call stuck on a lock
doesn't hold up the calls made after it. A caller's own calls stay in order,
because it waits for each reply. Calls from different threads have no order.
The pool bounds how many run at once. The Elixir binding submits each call
from the calling process and waits for its reply there, so a supervised
handle's owner process doesn't queue anyone: a call stuck on a lock holds no
scheduler and delays no other process's `status`.

The Ruby binding waits for each reply on the calling thread with the GVL
released, so `Timeout.timeout`, `Thread#kill` and Ctrl-C return control at
once and leave no thread behind; the abandoned call ends at its deadline.
`shutdown` cancels the calls still in flight instead of waiting for them, so
a call stuck on a lock doesn't hold it up: they raise
`Trellis::ValidationError`, and what each started on the server ends at the
call's own deadline.

The Elixir binding's calls run on normal schedulers: the NIF submits the call
and returns a reference, the engine sends the result to the calling process,
and the process waits in a `receive`. A call stuck on the database holds no
scheduler, a process killed mid-call exits at once (its call ends at the
deadline and the reply is dropped), and `shutdown` cancels the calls in
flight the same way: they return `{:error, %Trellis.Error{code: :validation}}`.

## Poll to `live`, don't wait

`define` (and `apply` with a `TRANSFORM`) returns the target table once the
definition is registered, with that table created and empty, and its status
`waiting_to_backfill`. The build runs in the background on the dedicated
worker, and takes as long as the source's size calls for
([ADR-0008 decision 1](decisions/0008-public-api-design.md#1-synchronous-calls-at-the-ffi-boundary)).
Nothing waits for it for you: code that needs the target populated polls
`status` until it reads `live`.

`status` returns the transform's status word (Rust's `TransformStatus`,
Elixir atoms, Ruby symbols), or nothing if no transform writes that table:

| Status | What it means | What your poll does |
|---|---|---|
| `waiting_to_backfill` | Defined; the source's existing rows haven't been read yet. | Keep polling. |
| `backfilling` | The target is being built, or rebuilt after a repair. | Keep polling. |
| `catching_up` | Maintained, but reads an upstream transform that isn't `live`, or a paused column of one, so its target may be missing changes. Reported while that holds, never stored. | Keep polling. |
| `live` | The steady state. | Done. |
| `quarantined` | Too many source rows failed to apply, so the fuse froze it. | Stop and report it. |
| `paused` | Frozen by a `PAUSE TRANSFORM`, or by Trellis because it can't keep the target correct: capture broke, its build kept failing, or the drain hit a failure every key reproduces ([all the causes](operations.md#paused-definitions)). | Stop and report it. |

The [status reference](status-reference.md) defines each word and field.
Things a poll needs to handle:

* **`waiting_to_backfill` and `backfilling` have no deadline of their own.**
  A long-running transaction holding a table lock the capture install needs
  holds a transform in `waiting_to_backfill` until it ends (`capture_wait`
  names it), and, for a build over another transform's target, any
  transaction older than the build's fence holds it in `backfilling`
  (`build_wait`;
  [a build's fence](observability.md#a-builds-fence-on-a-seam-fed-source)),
  and Trellis reports little but the status meanwhile. Poll with a deadline
  of your own, from somewhere that can wait (a deploy check, a background job),
  not a web request.
* **A failing build doesn't fail the poll.** The error is on the status's
  `backfill_failure`; log it, it's usually the whole answer
  ([a build that keeps failing](observability.md#a-build-that-keeps-failing)).
  A row that fails is quarantined and the transform still goes `live`
  (`status` counts it in `held_keys`, `sample_quarantined` lists it, and
  `release_key` releases it once its cause is fixed); a build that keeps
  failing for a reason no row explains is paused.
* **A drain page that keeps failing doesn't change the status.** A failure
  charged to no key that pauses nothing, a refused read the catalog can't pin
  on a table say, leaves the transform `live` (or wherever it was) while its
  target stops short of the page. `drain_failure` names it until the page
  commits ([`drain_failure`](status-reference.md#drain_failure)).
* **A schema change pauses, it never fails your writes.** Renaming or dropping a
  source column pauses every transform that reads it, with the table and column
  on `capture_failure`; the others on the table keep running.
* **`quarantined` can come before `live`.** The fuse can trip during the
  build, so a transform can reach `quarantined` without ever reporting `live`.
  `quarantined` and `sample_quarantined` show which rows failed and why. A
  single calculated column can be quarantined while the transform stays `live`;
  `status` doesn't show that, `quarantined` does.
* **`RESUME TRANSFORM <target>` is the way out of `paused` and `quarantined`.**
  Fix the cause first. Resume reconciles the target with the current source
  rather than replaying what was skipped while frozen, so its cost scales with
  the data, and the transform goes back through `waiting_to_backfill`
  ([ADR-0014](decisions/0014-pause-and-drop-a-transform.md)).

```rust
use std::time::Duration;
use trellis::TransformStatus;

let deadline = tokio::time::Instant::now() + Duration::from_secs(600);
loop {
    let Some(status) = trellis.status("order_totals").await? else {
        panic!("no transform writes order_totals");
    };
    match status.status {
        TransformStatus::Live => break,
        TransformStatus::Quarantined | TransformStatus::Paused => {
            panic!("order_totals is {:?}: it won't go live until it's resumed", status.status);
        }
        _ => {}
    }
    if let Some(failure) = &status.backfill_failure {
        eprintln!("backfill of {} is failing: {}", failure.source_table, failure.last_error);
    }
    if tokio::time::Instant::now() > deadline {
        panic!("order_totals is still {:?}", status.status);
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
}
```

```elixir
defmodule MyApp.TrellisReady do
  require Logger

  def await_live(trellis, target, timeout_ms \\ 600_000) do
    poll_live(trellis, target, System.monotonic_time(:millisecond) + timeout_ms)
  end

  defp poll_live(trellis, target, deadline) do
    case Trellis.status!(trellis, target) do
      nil ->
        {:error, :not_defined}

      %Trellis.Status{status: :live} ->
        :ok

      %Trellis.Status{status: frozen} when frozen in [:quarantined, :paused] ->
        {:error, frozen}

      %Trellis.Status{status: status, backfill_failure: failure} ->
        if failure do
          Logger.warning("backfill of #{failure.source_table} failing: #{failure.last_error}")
        end

        if System.monotonic_time(:millisecond) > deadline do
          {:error, {:still, status}}
        else
          Process.sleep(1_000)
          poll_live(trellis, target, deadline)
        end
    end
  end
end
```

```ruby
def await_live(target, timeout: 600)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
  loop do
    status = Trellis.status(target) or raise "no transform writes #{target}"
    case status.status
    when :live then return
    when :quarantined, :paused
      raise "#{target} is #{status.status}: it won't go live until it's resumed"
    end
    if (failure = status.backfill_failure)
      Rails.logger.warn("backfill of #{failure.source_table} failing: #{failure.last_error}")
    end
    if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
      raise "#{target} is still #{status.status}"
    end
    sleep 1
  end
end
```

### Reading your own writes

`live` is where the read-your-writes contract starts. Once a transform
reports `live`, write to its source (`INSERT`, `UPDATE`, `DELETE`, `MERGE` or
`COPY FROM`), let the commit return, take a `watermark_token`, and pass it to
`await_converged`: when that returns, the target reflects the write. The same
pair, taken right after the poll above reads `live`, waits out the last of the
build's own changes.

DDL or a `TRUNCATE`, on a source or one of its partitions, isn't covered until
the next reconcile pass finds it, about 5 seconds later by default, and nor is
a write that follows it. From that pass on, poll for `live` again, then take a
token
([ADR-0002 — What `live` promises](decisions/0002-async-data-flow.md#what-live-promises)).

```rust
let token = trellis.watermark_token().await?;
trellis.await_converged(token, Duration::from_secs(30)).await?;
```

```elixir
token = Trellis.watermark_token!(trellis)
:ok = Trellis.await_converged!(trellis, token, 30_000)
```

```ruby
token = Trellis.watermark_token
Trellis.await_converged(token, timeout_ms: 30_000)
```

`await_converged` waits for captured changes only; it doesn't read status. A
transform that isn't `live` yet, `catching_up` included, can still be missing
rows after it returns, which is why the poll comes first. When the timeout
runs out first, it fails with a `timeout` error, not `internal`: the target is
behind, not broken, so retry or allow longer. The wait never lasts past the
call's [30-second deadline](#every-call-returns-within-30-seconds), whatever
timeout is passed; call again to wait longer. Across a release change, a
write waits out the [quiet window](upgrading.md#the-quiet-window) with no
status saying so.

A repair is visible to the poll too. `request_backfill` (and a capture
re-install) rebuilds each reader of the table in its own transaction: they
read `backfilling` when the call returns, and `live` again once the rebuild is
done. So polling for `live` after a repair, then taking a token, covers the
repair. A transform that reads one of those readers' targets reports
`catching_up` until its upstream is `live`, and follows the rebuild through
its upstream's writes to that target.

`self_check` follows the same rule: it compares only a `live` transform. For
any other its job ends with the outcome `not_live` (Rust's
`SelfCheckOutcome::NotLive(status)`, Elixir's and Ruby's `:not_live`) with
the status in the report's `status`, and compares and waits for nothing. Poll
for `live`, then check again. Like `not_caught_up`, the outcome is not a
verdict on correctness.

### `self_check` is a background job

Comparing a whole target with a recompute of it can take far longer than a
call may, so `self_check` doesn't do it. It registers a job and returns the job
at once, and a process that runs drain workers (`drain_threads > 0`, any
process of the fleet) walks the target a page of keys at a time, on a task of
its own so the drains the check waits on go on. The caller polls the job by its id
until it is finished, and reads the verdict from the report:

```rust
let job = trellis.self_check("order_totals", SelfCheckMode::Standard, Duration::from_secs(30)).await?;
let report = loop {
    let job = trellis.self_check_job(job.id).await?.expect("no one dropped the transform");
    match job.state {
        SelfCheckJobState::Done => break job.report.expect("a done job has its report"),
        SelfCheckJobState::Failed | SelfCheckJobState::Cancelled => {
            panic!("the check ended {:?}: {:?}", job.state, job.error);
        }
        // Queued: no drain worker has taken it. Running: `rows_compared` is its progress.
        _ => tokio::time::sleep(Duration::from_secs(1)).await,
    }
};
```

* **States.** `queued` (registered; with no drain worker anywhere in the fleet
  it stays so, as a define does), `running` (a worker holds it;
  `rows_compared` moves), then `done` (`report` is the verdict), `failed`
  (`error` says why: a page ran past its budget, or the database failed it) or
  `cancelled` (the worker running it shut down).
* **One job per target.** A second `self_check` of a target whose job is
  `queued` or `running` returns that job, whatever mode and timeout it passed,
  so a retry joins the check in progress. A finished job stays until the next
  `self_check` of its target replaces it; polling the replaced id, or the id of
  a job whose transform was dropped, returns nothing.
* **What the job holds.** Nothing between pages. A page only reads, its
  comparison one statement under one snapshot, bounded on the server like a
  call is, so a stuck page fails the job rather than sit on a connection, and
  a worker that stops mid-page (a shutdown, a crash) leaves a job another
  worker resumes or the poll shows cancelled. `timeout` bounds each convergence wait a page
  makes, not the job.
* **The report** covers the whole target: `rows_compared`, every divergence
  found (up to 1,000, after which `truncated` is set and the job stops), and,
  read when the job is polled, the keys the transform holds in quarantine and
  the drain failures open on the instance. A job that finds its transform no
  longer live, its target no longer caught up, or its capture broken partway
  ends there with what it had found, `truncated`.
* **A `GROUP BY` or `JOIN` target whose source lacks the index the walk
  pages by** (listed in `status()`'s `source_index_gaps`), unless it was
  defined `WITHOUT SOURCE INDEX`
  ([transforms](transforms.md#a-source-without-the-index-its-self_check-walk-pages-by)),
  and an unknown name, are refused by the call that would start the job.

In Ruby the job is a `Trellis::SelfCheckJob` (`finished?` says whether to stop
polling) and its report a `Trellis::SelfCheckReport`; in Elixir a
`Trellis.SelfCheckJob` and `Trellis.SelfCheckReport`, read with
`Trellis.self_check_job/2`.

## What a transform can do

A transform reads one source table (keyed by its primary key, or by the
columns a `KEY (…)` names) or another transform's target, is 1-1 or a
`GROUP BY` aggregate, and computes its fields from the source row and from
other fields; a `JOIN` transform aggregates the join of two tables, and a 1-1
`JOIN` writes one target row per row of its `FROM` table, joined to up to four
other tables (a star). What the grammar accepts, what `define` refuses, and
which column types play which role are in
[transforms](transforms.md), [expressions](expressions.md) and the
[type-support matrix](type-support.md).
Whatever the shape, what you can rely on is the status lifecycle and the `live`
plus `await_converged` contract above. `self_check` audits a target against a
recompute from its source, as a [background job](#self_check-is-a-background-job)
([known correctness gaps](known-correctness-gaps.md) lists what it doesn't
cover).
