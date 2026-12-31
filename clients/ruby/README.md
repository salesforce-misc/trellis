# Trellis for Ruby

Embedded Trellis for Ruby apps: a [Magnus](https://github.com/matsadler/magnus)
native extension over the `trellis` crate's `BlockingTrellis`, so a Rails app
can define and run streaming transforms without deploying a separate service.
The design is [ADR-0010](../../docs/decisions/0010-embeddable-clients.md).

The surface mirrors the Rust crate's `BlockingTrellis`, and the Elixir binding's (`clients/elixir`) wherever Ruby and Elixir
don't call for a difference. Every method is on `Trellis::Instance`, one
catalog schema's handle, and a process holds as many as it has schemas. The
`Trellis` module is the shortcut for the common case: it holds the process's
default instance and delegates every call to it.

## Installing

The gem is `trellis-pg` (the name `trellis` is taken on RubyGems), required
as `trellis/pg`. The module is still `Trellis`.

```ruby
# Gemfile
gem "trellis-pg", "~> 0.5.0"
```

`Bundler.require`, which a Rails app's `config/application.rb` runs,
requires it by itself. Anywhere else, `require "trellis/pg"`.

Platform gems carry a prebuilt extension for Ruby 3.3, 3.4 and 4.0 on:

| Platform | Gem platform |
|---|---|
| Linux, glibc 2.29 or later, x86_64 and arm64 | `x86_64-linux`, `aarch64-linux` |
| Linux, musl (Alpine), x86_64 and arm64 | `x86_64-linux-musl`, `aarch64-linux-musl` |
| macOS, Apple silicon and Intel | `arm64-darwin`, `x86_64-darwin` |

Anywhere else, RubyGems installs the source gem, which builds the extension
as it installs. That needs a Rust toolchain (releases are built with Rust
1.98), libclang (rb-sys generates its bindings with it: `libclang-dev` on
Debian and Ubuntu, `clang-devel` on Fedora) and network access, since Cargo
fetches the `trellis` crate from this repository at the released commit, and
its dependencies from crates.io. To build from source on a listed platform
too, on a glibc older than 2.29 say, ask for the source gem:
`gem install trellis-pg --platform ruby`, or
`gem "trellis-pg", force_ruby_platform: true` in a Gemfile.

Neither kind of gem includes the `trellis` crate's optional `otlp` feature
(OTLP trace export), so neither pulls in an OpenTelemetry or gRPC stack.
Nothing in the binding uses it.

## Usage

- `Trellis.connect(url:, ...)`, `Trellis.migrate`, `Trellis.config`,
  `Trellis.shutdown`, `Trellis.connected?`: the default instance's
  lifecycle. `Trellis::Instance.connect(url:, ...)` returns another
  instance, which has every call below as a method (see
  [Several instances](#several-instances)).
- `Trellis.apply(statement)`: any statement of Trellis's grammar
  (`TRANSFORM`, `PAUSE TRANSFORM`, `RESUME TRANSFORM`, `DROP TRANSFORM`,
  `ALTER TRANSFORM`), returning what
  it did as a `Trellis::Applied` whose `kind` names the outcome
  (`:transform_defined`, `:paused`, `:resumed`, ...).
  `Trellis.define(statement)` is an `apply` that refuses anything but a
  `TRANSFORM`, and returns its fully qualified target table.
- `Trellis.status(target_table)`, `Trellis.definitions`: the catalog reads.
  `status` returns a `Trellis::Status` (with nested `Trellis::DrainFailure`,
  `Trellis::SourceIndexGap`, `Trellis::ExtremeIndexGap`,
  `Trellis::CorrectingNode`, `Trellis::VersionHandover`,
  `Trellis::BelowCatalogFloor`, `Trellis::RefusedStep`, `Trellis::JoinStatus`
  and the like) whose fields are named and defined in the
  [status reference](../../docs/status-reference.md). Its `ring` is the staging
  ring (`Trellis::RingStatus`, with a `Trellis::RingWarning`), also on a
  `self_check` report; `Trellis.ring_status` reads the same without a
  definition ([status reference: `ring`](../../docs/status-reference.md#ring)).
  The ring's age is `oldest_undrained_age_ms` and its pending JOIN fan-out's
  is `oldest_fan_out_age_ms`, in whole milliseconds.
- `Trellis.quarantined`, `Trellis.quarantine_status(target)`,
  `Trellis.sample_quarantined(target, limit:, after:)`,
  `Trellis.poisoned_since(time)`: the quarantine reads. Resuming is a
  statement: `Trellis.apply("RESUME TRANSFORM order_totals.total")`.
  `Trellis.release_key(transform, source_table, key)` releases one key a
  transform holds, once its cause is fixed.
- `Trellis.request_backfill(source_table)`,
  `Trellis.detect_capture_disruptions` (pauses now the readers of every table
  whose Trellis capture was changed outside Trellis, and returns the tables),
  `Trellis.has_live_drain_workers?`, `Trellis.has_live_staging_worker?`,
  `Trellis.watermark_token`, `Trellis.await_converged(token, timeout_ms:)`.
- `Trellis.self_check(target_table, timeout_ms:, mode:)` and
  `Trellis.self_check_job(id)`: check a target against a fresh recompute from
  its source, as a background job. `self_check` starts it and returns a
  `Trellis::SelfCheckJob` (`id`, `target`, `mode`, `state`, `rows_compared`,
  `report`, `error`) at once; a drain worker runs it, and `self_check_job`
  reads it back by `id` until `state` is `:done` (`:queued` and `:running` are
  in progress; `:failed` and `:cancelled` carry an `error`; `finished?` says
  which), when `report` is a `Trellis::SelfCheckReport` (`outcome`,
  `divergences`, `rows_compared`, `truncated`, ...). A target whose job is
  still unfinished gets that job back; the next call replaces a finished one,
  and `self_check_job` returns `nil` for the replaced job or one whose
  transform was dropped. With no drain worker anywhere in the fleet a job
  stays `:queued`.
- `Trellis.rollback(to:)`, `Trellis.uninstall` and their `_plan` variants,
  which change nothing: leave this release (see
  [Rolling back and uninstalling](#rolling-back-and-uninstalling)).
- `Trellis::Metrics.render_prometheus`: the process-wide metrics registry as
  Prometheus text (the binding opens no port; `Trellis::Metrics::RackApp` is a
  mountable route and `Trellis::Metrics::Middleware` appends it to an
  exporter's; see [Metrics](#metrics)). It needs no handle.

```ruby
require "trellis/pg"

# A deploy's migration step: the defaults run nothing in the background.
Trellis.connect(url: "host=localhost dbname=app")
# TLS options go in the URL (docs/embedding.md, "TLS to Postgres"):
#   url: "postgres://db.example.com/app?sslmode=verify-full&sslrootcert=/etc/ssl/ca.pem"
Trellis.migrate
Trellis.shutdown

# The app, once migrated. The staging worker reads the catalog as it starts,
# so a `staging: true` handle can't connect before `migrate` has run.
Trellis.connect(url: "host=localhost dbname=app", staging: true, drain_threads: 2)
Trellis.define("TRANSFORM widget_prices FROM widgets SELECT price AS price")
# => "public.widget_prices"
Trellis.status("widget_prices")
# => #<data Trellis::Status status=:live, backfill_failure=nil, capture_wait=nil,
#    capture_failure=nil>, once backfilled

# A column that keeps failing is paused, not fatal: find it, see why, fix
# the data, resume it.
Trellis.quarantined
# => [#<data Trellis::QuarantineEntry target="widget_prices.price", state=:paused, ...>]
page = Trellis.sample_quarantined("widget_prices.price", limit: 50)
page.samples # => [#<data Trellis::PoisonSample src_table="public.widgets", key="7", ...>]
Trellis.apply("RESUME TRANSFORM widget_prices.price").columns
# => ["widget_prices.price"]
Trellis.shutdown
```

`connect`'s options, all explicit (nothing is read from the environment):

| Option | Default | |
|---|---|---|
| `url:` | required | a libpq connection string or URL |
| `schema:` | `"trellis"` | the schema Trellis keeps its own tables in; not `"public"`, not `target_schema:`, and not another instance's schema or target schema |
| `target_schema:` | `"public"` | where a bare target table name is created |
| `staging:` | `false` | run the staging worker (installs change capture, starts backfills) here |
| `drain_threads:` | `0` | threads applying staged changes to the targets |
| `worker_threads:` | `2` | the threads of each Rust runtime a handle owns (its calls', and its background client's), invisible to Ruby's own sizing |
| `max_call_pool_size:` | `20` | the most connections the handle's call pool opens; the background pool is sized by `staging:` and `drain_threads:` |
| `call_pool_wait_timeout_ms:` | `30_000` | how long a call waits for a free call-pool connection before a `ConnectivityError` |
| `claim_grace_period_ms:` | `600_000` | how long the owner version may be silent before a standing-by process of another version claims the instance ([sizing it](../../docs/embedding.md#configuration-from-the-environment)) |
| `ring_warn_bytes:` | `1_073_741_824` | the ring size past which `status` and `ring_status` warn; `0` checks no size; report-only ([status reference: `ring`](../../docs/status-reference.md#ring)) |

The defaults run nothing in the background. Some process in a fleet must set
`staging: true` and some process must run drain threads, or no definition ever
reaches `:live`. Any number of processes may set `staging: true`: one takes the
producer lock and leads, the rest stand by and take over when it goes away, so a
rolling deploy needs no operator step. Under a preforking Puma with
`TRELLIS_WORKER=1`, every Puma worker connects with `staging: true`, so all but
one stand by; that is harmless, and each polls the lock every 5 seconds (see
[Rolling deploys](../../docs/embedding.md#rolling-deploys)).

### Resources

At the defaults, a handle holds up to 20 Postgres connections (its call pool,
opened as calls need them and closed after 60 seconds idle) and 3 threads. A
worker handle (`staging: true, drain_threads: N`) also owns a background pool
of up to `2N + 6` connections (`2N + 5` without staging, `2` with staging
alone), closed after 60 seconds idle, and two connections that stay open: the
staging session and one `LISTEN` shared by its drain threads. It holds 6
threads: drain threads are tasks on its runtime, not OS threads. Its memory is
bounded by row counts, not bytes: about `N` × 100,000 changed rows' images at
its peak. `max_call_pool_size:` lowers the 20 (the background pool is sized by
the handle's roles, not by an option), and `worker_threads:` sets the threads.
Every handle (each `Trellis::Instance` too) costs this again. The full
accounting is in
[`docs/embedding.md`](../../docs/embedding.md#what-a-handle-uses).

### Metrics

The engine's metrics live in one registry per process, holding the series of
every handle in it; `Trellis::Metrics.render_prometheus` renders them in
Prometheus's text format. Every series carries a `trellis_instance` label
(`<database>/<catalog schema>`), so instances in one process stay apart, and
`trellis_instance_up` is 1 while an instance's handle runs and 0 after it
shuts down. The metrics themselves are listed in
[`docs/observability.md`](../../docs/observability.md).

The binding opens no port. `Trellis::Metrics::RackApp` is a Rack app that
serves the text from a route of its own, so a Rails app mounts it:

```ruby
# config/routes.rb
mount Trellis::Metrics::RackApp, at: "/metrics/trellis"
```

It answers `GET` and `HEAD` and needs no Rack gem; in a `config.ru` it is
`map("/metrics/trellis") { run Trellis::Metrics::RackApp }`. The mount is
unauthenticated, like any Prometheus target, and names the database, catalog
schema and transforms: keep it off a public port.

**Scrape the process that runs the worker.** The `ring_*` and
`staging_segments` gauges are set only in the process whose `staging: true`
handle leads (one per instance; the others stand by), and the latency
histograms and `changes_applied_total` only in processes with drain threads.
A web process with neither holds `trellis_instance_up` and none of these. The
gem can't yet serve a worker that runs no web server (`bin/rails runner`, a
script). Under a forking server each worker process has its own registry, so
Prometheus scrapes each. A process forked while its parent had a handle
running can't render the registry: it raises `Trellis::ForkedHandleError`
(see [Forking servers](#forking-servers)).

An app that already serves `/metrics` from `prometheus-client` or Yabeda (its
exporter is `prometheus-client`'s) adds the Trellis series to that route
rather than mounting a second one. `Trellis::Metrics::Middleware` wraps the
exporter and appends `render_prometheus` to its response:

```ruby
# config/application.rb: outside the exporter, so before it
config.middleware.insert_before Prometheus::Middleware::Exporter,
                                Trellis::Metrics::Middleware, path: "/metrics"
```

In a `config.ru` it is `use Trellis::Metrics::Middleware, path: "/metrics"`
above the exporter's `use`. For an exporter mounted as a route (Yabeda's
`mount Yabeda::Prometheus::Exporter, at: "/metrics"`), `config.middleware.use
Trellis::Metrics::Middleware, path: "/metrics"` does it, as the middleware
matches the request path before the router.

A `GET` or `HEAD` of `path` (default `/metrics`) answered 200 with an
uncompressed `text/plain` body gets the Trellis text after the exporter's,
with `Content-Length` corrected and `HEAD` bodiless. Everything else passes
through unchanged: other paths and statuses, bodies with a `Content-Encoding`
or `Transfer-Encoding` (put `Rack::Deflater` outside the middleware), an
empty registry, and a forked child that can't render it (the exporter's own
series are still served). It does not dedupe, and the text format allows each
metric name once, so don't name an app metric like one of the engine's
`trellis_` series.

`prometheus_exporter` serves no route in the app: its own server, usually a
separate process, answers the scrape and can't see the engine's registry.
Scrape the app through `Trellis::Metrics::RackApp` as a second target.

### Logs

The engine logs through `tracing` and installs no subscriber of its own, so
nothing reaches Ruby until the app sets a logger. A Ruby thread then drains
the engine's lines into it every 100 ms (`Trellis::LogBridge`); the engine
never calls into the VM:

```ruby
Trellis.logger = Logger.new($stderr) # before Trellis.connect, to catch connect's lines
Trellis.log_level = :info            # optional: default is the logger's level now
```

In a Rails app the Railtie does this with `Rails.logger`; see
[Logs in Rails](#logs-in-rails). Each line is one `Logger` call: the engine's
level as the severity, its Rust module as the progname,
and the event's text, ending in its fields. Every line names its instance as
`trellis_instance=<database>/<catalog schema>`, so instances in one process
stay apart. The lines the docs promise (a halt, a standby, a takeover's
migrations, an automatic rebuild) are among them
([observability](../../docs/observability.md#logs-and-traces)).

The engine drops events above the level before formatting them, so a later
`Logger#level=` can make the logger stricter but can't bring back a level the
bridge filtered: use `Trellis.log_level=`. A line can be dropped, and logging
never blocks or crashes the engine: the queue holds 10,000 lines, and when it
overflows the next drain logs one warning with the count. At exit the thread
stops after the instances shut down and logs what is left.

The thread doesn't survive `fork`. After the usual hooks (see
[Forking servers](#forking-servers)), it starts again, with an empty queue,
when a handle connects in the child.

### Several instances

A process can hold several Trellis instances, for different catalog schemas
in one database or for different databases. `Trellis::Instance.connect`
takes `Trellis.connect`'s options and returns an instance with the same
methods:

```ruby
reports = Trellis::Instance.connect(url: "host=localhost dbname=app", schema: "reports")
reports.migrate
reports.define("TRANSFORM monthly_totals FROM orders SELECT total AS total")
reports.status("monthly_totals").status # => :live, once it has backfilled
reports.shutdown                        # every other instance keeps running
```

Each instance has its own connections, threads and `worker_threads` cap;
nothing is shared between them. `Trellis.connect` opens the default
instance, `Trellis.default_instance` returns it, and a second
`Trellis.connect` raises while it is connected. `Trellis::Instance.connect`
has no such limit. `Trellis::Instance.connected` lists the instances the
process holds, and `Trellis::Instance.shutdown_all` shuts them all down, the
default one included.

### Conventions

- **One default instance, held by the `Trellis` module** (ADR-0010
  decision 3). `Trellis.connect` raises if it is already connected;
  `Trellis.shutdown` it first. An `at_exit` hook shuts down every instance
  the process holds if the app didn't.
- **Every call releases the GVL** while it waits on the database, so other
  threads (Puma's request threads, say) keep running, and `Thread#kill`,
  `Thread#raise`, `Timeout.timeout` and Ctrl-C interrupt a thread waiting in
  one. The thread waits for the reply itself, so an interrupt leaves no thread
  behind. It abandons the wait, not the work: a `define` that was interrupted
  may still register its transform (`Trellis.status` tells you whether it
  did). Every call ends within 30 seconds on its own, and
  the server stops what it started at that deadline, so an abandoned call
  holds a pooled connection for at most that long. A call that runs out of
  time raises `Trellis::TimeoutError`. A call stuck on a lock doesn't hold up the others:
  calls from different threads run in parallel, in no particular order.
  `shutdown` doesn't wait for a call stuck on a lock either: it cancels the
  calls in flight, and they raise `Trellis::ValidationError`.
- **A handle doesn't survive `fork`.** Connect after forking: Puma's
  `before_worker_boot` (`on_worker_boot` before Puma 7), Passenger's
  `starting_worker_process`. A forked child's
  calls on a handle it inherited raise `Trellis::ForkedHandleError` rather
  than hang. `Trellis.shutdown` in a child that hasn't connected does
  nothing. If the parent connects too (to migrate, say), shut it down before
  forking. A child forked while the parent's handle was running (connected,
  connecting on another thread, or not yet fully shut down) may have
  inherited a lock one of that handle's threads held, which nothing in the
  child can release, so its `connect` raises `Trellis::ForkedHandleError`
  too, rather than risk hanging on it. Forks whose children
  never connect, and `system`/`spawn`, are unaffected. [Forking
  servers](#forking-servers) has the hooks for Puma (with `preload_app!`
  and `fork_worker`), Unicorn and Passenger.

  ```ruby
  # config/puma.rb, in a Rails app (see "In a Rails app" below)
  before_fork { Trellis::Instance.shutdown_all }
  before_worker_boot { Trellis::Railtie.connect }
  ```
- **Errors** are raised as a subclass of `Trellis::Error` per error code
  (`ParseError`, `ValidationError`, `ConnectivityError`, `ConflictError`,
  `NotFoundError`, `InternalError`, `TimeoutError`, `VersionHandoverError`,
  `VersionFloorError`),
  each with `#code` (a
  symbol), `#error_id` (the engine's per-error code, `"T0042"`, which the
  message starts with; `nil` for an error the binding raises itself) and
  `#message`. A code newer than the binding arrives as
  `UnknownError`, naming the code in its message. `ForkedHandleError` is a
  `ValidationError`. Raising is Ruby's idiom, so where the Elixir binding
  has `{:ok, value}` / `{:error, error}` and bang variants, every Ruby
  method returns its value or raises.
- **Words are symbols** (statuses, quarantine states, cardinalities,
  `Applied` kinds, `self_check` modes, states and outcomes, divergence kinds and ring warning kinds), each from a
  closed set: none is ever made from a string the database returned.
- **Times are `Time`s** in UTC, at microsecond precision. They cross the
  extension as epoch microseconds.
- **A quarantine target is an address string**, `"transform"` or
  `"transform.column"`, exactly as `Trellis.quarantined` reports it.
- **Cursors and tokens are opaque strings**: `sample_quarantined`'s
  `next_cursor` and `watermark_token`'s token. Pass back what the previous call
  returned.
- **Durations are milliseconds**, as `timeout_ms:`, matching the Elixir
  binding.
- **Results are `Data` values** (`Trellis::DefinitionSummary`,
  `Trellis::QuarantineEntry`, ...), so they compare by value and
  pattern-match: `case Trellis.apply(stmt) in { kind: :resumed, columns: }`.

## In a Rails app

`require "trellis/pg"` after Rails (which `Bundler.require` in
`config/application.rb` does) loads `Trellis::Railtie`. Without Rails, the
gem loads no Rails code and requires no gem at all; `activerecord` and
`railties` are only ever the app's own dependencies.

Rails 8.0 and later are supported. Rails 7.2 is expected to work, but CI
doesn't run it and it carries no promise. `Trellis::Target` refuses the
include with a clear error on a Rails without the internals it guards (7.1).

### Configuration and boot

The Rails integration reads `Trellis.connect`'s options from one place,
`config.trellis.connect`. Trellis's definitions live in the database, so the
schema dump must be SQL; Rails's default `:ruby` makes `db:migrate` fail
([Schema dumps](#schema-dumps)):

```ruby
# config/application.rb (or config/environments/*.rb)
config.active_record.schema_format = :sql
config.trellis.connect = {
  # A direct or session-mode URL, not the app's pooled DATABASE_URL.
  url: ENV.fetch("TRELLIS_DATABASE_URL"),
  # The one dedicated worker process sets TRELLIS_WORKER=1.
  staging: ENV["TRELLIS_WORKER"] == "1",
  drain_threads: ENV["TRELLIS_WORKER"] == "1" ? 2 : 0
}
```

The dedicated worker is one extra process running your app with that variable,
for example this `Procfile` line:

```
worker: TRELLIS_WORKER=1 bin/rails runner 'sleep'
```

Connect directly or through a session-mode pooler, never a transaction-mode one ([recommendations](../../docs/recommendations.md#connect-directly-or-through-a-session-mode-pooler)).

With it set, the app's default instance connects as the app boots (an
`after_initialize` hook), and the `at_exit` hook shuts it down. Left `nil`,
the default, the Railtie connects no default instance.

An app with more instances names them in `config.trellis.instances`, each
with `Trellis::Instance.connect`'s options. They connect with the default
instance (which is optional when they are set), and
`Trellis::Railtie.named_instance(:reports)` returns one:

```ruby
config.trellis.instances = {
  reports: { url: ENV.fetch("REPORTS_DATABASE_URL"), schema: "reports" }
}
```

If any instance fails to connect, the ones that did are shut down again,
and `Trellis::Railtie.connect` raises while one of them is already
connected, as `Trellis.connect` does.
With neither set, the Railtie does nothing. Two exceptions:

- **An app booted by a rake task gets no boot handle.** `rails db:create`
  may run before the database exists, and `rails db:migrate` must not start
  a worker's background work, so the process stays disconnected, as Ecto
  migrates without starting the app. The migration helpers connect a handle
  of their own. A rake task of your own that calls Trellis calls
  `Trellis::Railtie.connect` first. It's the running task that counts:
  `rails test` boots the app outside any task and connects (once Trellis is
  on in the test environment: [Testing](#testing)), but tests run
  by a rake task (`bin/rails db:test:prepare test`, or plain `rake`) don't,
  so a test helper that needs the handles can call
  `Trellis::Railtie.connect if Trellis::Instance.connected.empty?`.
- **`config.trellis.connect_on_boot = false`** skips the boot connect, for a
  server that forks without a hook to shut the handle down first (a
  preloading Passenger, say). Connect in each child with
  `Trellis::Railtie.connect`.

`config.trellis.off_in` turns the boot connect off in the environments it
names (the `test` environment, by default): see [Testing](#testing).

### Logs in Rails

The Railtie sends the engine's log lines to `Rails.logger`, at its level, as
the app boots:

```ruby
config.trellis.log_level = :info   # :debug, :info, :warn or :error; default: Rails.logger's level
config.trellis.log_bridge = false  # forward nothing
```

A `Trellis.logger =` in a `config/initializers` file replaces it. In an
environment `config.trellis.off_in` names, nothing connects and the bridge
isn't started.

### Forking servers

A handle doesn't survive `fork`. A server that loads the app
before it forks has to shut the boot handle down in the parent and connect
one in each child. Puma preloads by default whenever it runs more than one
worker:

```ruby
# config/puma.rb
before_fork { Trellis::Instance.shutdown_all } # the parent's boot handles
before_worker_boot { Trellis::Railtie.connect } # on_worker_boot before Puma 7

# Only with fork_worker, where worker 0 forks the others (at boot, on a
# respawn and on a refork): shut its handle down around each fork. The
# master, already disconnected by before_fork, stays that way.
trellis_was_connected = false
before_worker_fork { trellis_was_connected = !Trellis::Instance.connected.empty?; Trellis::Instance.shutdown_all }
after_worker_fork { Trellis::Railtie.connect if trellis_was_connected }
```

(`before_refork`/`after_refork` aren't enough for `fork_worker`: worker 0
forks the first workers at boot, and respawns a dead one, without running
them.) Without `preload_app!`, each worker boots the app itself and the boot
connect is all it needs: leave these hooks out, since `Trellis` isn't loaded
yet when they run.

Unicorn's `before_fork` and `after_fork`, and Passenger's
`starting_worker_process` (with `connect_on_boot = false`), work the same
way. If the hooks are missing, the child's calls raise
`Trellis::ForkedHandleError` rather than hang. (Puma logs a hook's
exception as a warning and boots the worker anyway, so a failed connect
shows up as that warning and then as errors from the worker's calls.)

### Migrations

`Trellis::Migration` makes Trellis statements read like the migration's
own:

```ruby
class DefineOrderTotals < ActiveRecord::Migration[8.1]
  include Trellis::Migration

  # Required: the helpers raise before applying anything if the migration
  # has a transaction open.
  disable_ddl_transaction!

  def up
    define "TRANSFORM order_totals FROM orders SELECT price + tax AS total"
  end

  def down
    apply "PAUSE TRANSFORM order_totals"
    apply "DROP TRANSFORM order_totals"
  end
end
```

- `define`, `apply` and `status` are `Trellis.define`, `Trellis.apply` and
  `Trellis.status`, run as the migration reaches them, so a transform can
  read a table created earlier in the same migration.
- **No transaction.** Trellis never joins the migration's transaction: each
  call commits on Trellis's own connections. `define` and `apply` raise
  `ActiveRecord::MigrationError` before applying anything if the
  migration's connection has a transaction open, so a migration missing
  `disable_ddl_transaction!` rolls back with nothing applied on either
  side.
- **`up` and `down`, not `change`.** ActiveRecord can't reverse a Trellis
  statement: undoing a define is a `PAUSE TRANSFORM` and a `DROP
  TRANSFORM` of a target only the statement names. A migration that
  includes `Trellis::Migration` and defines a public `change` raises
  before anything runs.
- **Which handle.** The helpers run on the default instance. If the process
  is connected, they use its handle. Otherwise (`rails db:migrate` is never connected), each call
  connects one from `config.trellis.connect`, always with `staging: false`
  and `drain_threads: 0`, runs `Trellis.migrate`, makes its call and shuts
  the handle down.
- **Once per database.** A define isn't idempotent, and the helpers add no
  guard: `schema_migrations` already records which migrations have run.
  A migration that has to tolerate a transform defined some other way can
  guard its define itself, if you choose to:

  ```ruby
  def up
    define "TRANSFORM order_totals FROM orders SELECT price + tax AS total" if status("order_totals").nil?
  end
  ```

  The guard checks the target's name, not its definition. A changed
  statement for a target that exists is an `ALTER TRANSFORM`, in a
  migration of its own.
- **Schema dumps carry the definitions** (see "Schema dumps" below), when the
  app uses `structure.sql`.

`rails trellis:migrate` creates or upgrades Trellis's own tables the same
way, for a deploy step that runs no database task. The helpers run it whenever
a migration defines something.

#### Rake task hooks

The instance belongs to the version that last ran `migrate`
([Upgrading](../../docs/upgrading.md)), so the Rails tasks that move a
database between schema versions run Trellis's `migrate` after their own work,
whether or not a migration was pending: `db:migrate` (and `db:migrate:up`,
`:down`, `:redo`, `db:migrate:<name>`), `db:rollback[:<name>]`, `db:prepare`,
`db:schema:load[:<name>]`, `db:test:prepare` and `db:test:load_schema[:<name>]`.
A gem-only bump, with nothing pending, claims the instance too, and so does
`db:prepare`, which Kamal and the generated Dockerfile run at every boot.

- **Once per database per process,** for the `config.trellis.dump_database`
  of each environment the task touches (`db:prepare` in development also does
  the test database). A task on another database of a multi-database app does
  nothing.
- **After the task succeeds.** A failing task runs no hook, and a failing
  `migrate` fails the task.
- **In `off_in` environments too,** like the migration helpers.
- **Rake only.** `ActiveRecord::Tasks::DatabaseTasks.prepare_all` called from
  `rails runner`, or any code that skips Rake, runs no hook: call
  `Trellis::Railtie.migrate_all` there.
- **Off with** `config.trellis.task_hooks = false`. The schema load still
  restores a dump's definitions ("Schema dumps").

Whether `migrate` runs at every container boot or as one deploy job is your
choice ([where `migrate` runs](../../docs/upgrading.md#where-migrate-runs)).
No hook covers Capistrano's
`conditionally_migrate` on a gem-only bump (it skips `db:migrate`), `helm
rollback` (it runs no pre-upgrade job) or a programmatic caller. A worker's
own claim is the backstop there.

`Trellis::Railtie.with_handle { ... }` is what `trellis:migrate` and the
helpers use, for a script or rake task of your own that needs Trellis the
way a migration does. It yields the instance, and `with_handle(:reports)`
runs on an instance of `config.trellis.instances`, which is how a migration
reaches one (`Trellis::Railtie.with_handle(:reports) { |reports|
reports.define "TRANSFORM ..." }`). `trellis:migrate` migrates the default
instance and every instance of `config.trellis.instances`. Neither it nor
`trellis:migrate` needs ActiveRecord.
Outside Rails, `require "trellis/migration"` and `Trellis.connect` before
migrating.

`db:prepare` in development also migrates the test databases. A migration
of another environment's database, or of one where Trellis is off, never
uses a connected handle: the helpers and `with_handle` connect to that
environment's counterpart of the database the instance's `url` points at
(the `database.yml` config of the same name), or to the migrating database
when the `url` names none, with the instance's other options.

### Targets as models

Only Trellis writes a target. Declare a model over one with
`Trellis::Target`, and every ActiveRecord write to it raises
`Trellis::ReadOnlyTarget` (an `ActiveRecord::ReadOnlyRecord`) naming the
target:

```ruby
class EventCount < ApplicationRecord
  include Trellis::Target
  self.primary_key = [:account_id, :kind] # the GROUP BY key
  belongs_to :account
end

EventCount.find([42, "click"]).n
Account.find(42).event_counts.sum(:n) # with has_many :event_counts on Account
```

- **Key.** A `GROUP BY` target has no primary key, only a unique constraint
  on its group key: declare that as `primary_key`. A 1-1 target carries its
  source's primary key, which ActiveRecord finds itself. A group with no
  source rows has no row, so a missing row means zero.
- **What it refuses.** Record writes (`save`, `create!`, `update`,
  `update_columns`, `increment!`, `touch`, `delete`, `destroy`) and bulk
  writes (`insert_all`, `upsert_all`, `update_all`, `update_counters`,
  `delete_all`, `destroy_all` and their variants) on the class, any scope
  and any association. So is an association option that writes the target
  (`dependent:`, `counter_cache:`, `touch:`): leave those off, as Trellis
  keeps the target's rows in step with the source. Reads are untouched.
- **What it doesn't.** SQL sent through the connection (`execute`, fixture
  loads) and other database roles. That is the database's job:
  [grant application roles `SELECT` on targets](../../docs/recommendations.md#application-roles-read-targets-and-nothing-else).
- **In tests.** Where Trellis is off (the `test` environment by default:
  [Testing](#testing)) the model writes like any other, with no setup. A suite that
  runs Trellis writes a target in `Trellis::Target.allow_writes { ... }`.

### Upgrading the gem

[Upgrading](../../docs/upgrading.md) explains what a version change does to a
running instance and how to roll back. In a Rails app the migration tasks run
Trellis's `migrate` ("Rake task hooks"), so a deploy that runs `db:migrate`
or `db:prepare` upgrades the instance, with or without a Trellis migration.

### Rolling back and uninstalling

Both are destructive, run by the release being left with every Trellis
process stopped. Each prints what it drops and empties, then asks you to
type its name; with no terminal, `CONFIRM=yes` stands in for it.

- `bin/rails trellis:rollback [TO=0.3.1]` hands the database to an earlier
  release, below the catalog floor included. Then deploy that release and
  run its migrate; it rebuilds every target. Until then, a Rails task with
  the newer gem that runs the [hooks](#rake-task-hooks) (`db:prepare` at a
  container's boot, `db:migrate`, `db:rollback`) takes the database back. See
  [below the catalog floor](../../docs/upgrading.md#below-the-catalog-floor).
- `bin/rails trellis:uninstall` removes everything Trellis has in the
  database, targets included ([uninstalling](../../docs/operations.md#uninstalling)).

Each runs on the default instance and every one in `config.trellis.instances`.

## Testing

Trellis is off in the `test` environment by default. A transactional test
(Rails' default) never commits, so capture never sees its writes and a target
never changes, whether or not a worker runs. A target is an ordinary table a
test fills itself.

`config.trellis.off_in` (`%w[test]` unless you set it) names the environments
Trellis's runtime is off in. Only the runtime is off there:

- Nothing connects at boot, and `Trellis::Railtie.connect` warns and does
  nothing. `Trellis.enabled?` is false, for code that builds on Trellis (it
  is true without Rails). `Trellis.connect` itself is not gated.
- The schema load (`maintain_test_schema!`, `db:test:prepare`), the
  migration helpers and `trellis:migrate` run as they do where it's on, so
  the test database has every target and definition, and a new define
  reaches it the next time `rails test` reloads the schema. They connect to
  the database Rails is loading or migrating (the per-worker databases of
  `parallelize` included), and `trellis:migrate` to that environment's
  `config.trellis.dump_database`, with `config.trellis.connect`'s other
  options.
- With no worker, each definition stays `waiting_to_backfill` and sources
  get no capture triggers, so test writes capture nothing and targets stay
  empty until a test fills them.

Stub a target's rows by hand, as the transform would write them; a model
over the target ("Targets as models") writes here:

```ruby
EventCount.insert_all([{ kind: "click", n: 3 }])
```

For the real numbers, `refresh_trellis_target` fills a target from its
definition, on the test's connection and inside its transaction:

```ruby
require "trellis/test_support"

class EventCountTest < ActiveSupport::TestCase
  include Trellis::TestSupport

  test "counts clicks" do
    3.times { Event.create!(kind: "click") }
    refresh_trellis_target :event_counts # DELETE, then INSERT ... SELECT
    assert_equal 3, EventCount.find_by!(kind: "click").n
  end
end
```

It computes the target from its sources as they stand, as a fresh build
would, with the `SELECT` the engine renders from the recorded definition. It
doesn't exercise capture, the drain or any pause. A chained target refreshes
its upstream first. A source the definition names without a schema resolves
on the test's `search_path`. It
raises `Trellis::ValidationError` where Trellis is on, since the engine
maintains the target there (`trellis_on: true` writes anyway).

### Running Trellis in tests

Tests that need Trellis for real need it on in the test database. Set
`config.trellis.off_in = []` (or switch it per run:
`config.trellis.off_in = ENV["TRELLIS_TESTS"] ? [] : %w[test]`). Give the
test environment's `config.trellis.connect` the workers (`staging: true,
drain_threads: 1`), and take those tests out of the transaction:

```ruby
require "trellis/test_support"

class EventCountTest < ActiveSupport::TestCase
  include Trellis::TestSupport
  self.use_transactional_tests = false # capture reads committed rows only

  setup { resume_capture_disruptions } # the fixture load paused capture (below)
  teardown { Event.delete_all } # plain DELETEs; a table swap or disabled triggers pause capture

  test "counts clicks" do
    3.times { Event.create!(kind: "click") }
    Trellis.await_converged(Trellis.watermark_token, timeout_ms: 30_000)
    assert_equal 3, EventCount.find_by!(kind: "click").n
  end
end
```

A worker leaves capture triggers and built targets in the database it ran
on, so run these tests against a database of their own, or run `bin/rails
db:test:prepare` before the suite that has Trellis off.

With Trellis on in the test database, `parallelize(workers: n)` loads the
schema into one database per worker (`<name>_<i>` on Rails 8.1, `<name>-<i>`
on 8.0), so each worker's `config.trellis.connect` has to name its own, and
the handle does not survive the fork. Connect after the fork, not at boot
(`config.trellis.connect_on_boot = false`), and register the hook before
`require "rails/test_help"`, which is what runs the schema load:

```ruby
# test/test_helper.rb
require "active_support/testing/parallelization"

ActiveSupport::Testing::Parallelization.after_fork_hook do |worker|
  trellis = Rails.application.config.trellis
  uri = URI.parse(trellis.connect.fetch(:url))
  suffix = ActiveRecord.version >= Gem::Version.new("8.1") ? "_" : "-"
  uri.path = "#{uri.path}#{suffix}#{worker}"
  trellis.connect = trellis.connect.merge(url: uri.to_s)
end

require "rails/test_help"

class ActiveSupport::TestCase
  parallelize(workers: 2)
  # In a worker, after the schema load; in the one process of a run below
  # Rails' parallelization threshold, the first test. Declare it before any
  # setup that needs the handle (`resume_capture_disruptions`).
  setup { Trellis::Railtie.connect if Trellis::Instance.connected.empty? }
end
```

### Fixtures and bulk loads

With Trellis on in the test database, Rails fixtures load with
`disable_referential_integrity`, which disables every trigger on the loaded tables, Trellis's capture triggers included, and
ends with `ENABLE TRIGGER ALL`. The rows it wrote never reached a target, so
Trellis pauses every definition that reads the table (`status.capture_failure`
has `kind: :disruption`) instead of letting a test read silently wrong data,
and waits for a `RESUME`. `Trellis::TestSupport` does that `RESUME` for a
suite, then waits for the rebuilt targets to catch up:

```ruby
# test/test_helper.rb
require "trellis/test_support"

class ActiveSupport::TestCase
  include Trellis::TestSupport
  fixtures :all
  # Rails loads the fixtures in its own setup, before this block runs.
  setup { resume_capture_disruptions }
end
```

`Trellis::TestSupport.resume_capture_disruptions(instance = Trellis.default_instance, timeout_ms: 30_000)`
does the same without the mixin, after any bulk load (one that starts with a
`TRUNCATE` disables the triggers before it:
[runbooks](../../docs/operations.md#runbooks)). It first pauses the
readers of any disrupted table itself (`Trellis.detect_capture_disruptions`),
so it doesn't wait for the staging worker's next pass; resumes only the
definitions paused with `kind: :disruption`; waits until each is `:live` and
every write committed so far has reached its targets; and returns the targets
it resumed (`[]` when nothing was disrupted, which costs one catalog read per
captured table). A definition an operator paused, or one paused by a schema
change or another failure, stays paused. A `RESUME` the engine refuses (a
table that is gone, a table define would now refuse) leaves that definition
paused; the rest are still resumed, and the call then raises
`Trellis::TestSupport::ResumeRefused` with `refused`, a hash of target to
reason. The instance needs its staging worker and a drain worker (`staging:
true, drain_threads: 1`), because the resume rebuilds through them.

## Schema dumps

A Rails app that uses Trellis dumps its schema as `structure.sql`
(`config.active_record.schema_format = :sql`), and the dump carries Trellis's
definitions, the way it carries `schema_migrations`. `schema.rb` can't carry
them, so with `schema_format = :ruby` the dump (`db:migrate`'s and
`db:schema:dump`) raises `Trellis::ValidationError` and writes nothing.

```ruby
# config/application.rb
config.active_record.schema_format = :sql
config.trellis.connect = { url: ENV.fetch("TRELLIS_DATABASE_URL") }
```

Nothing else is set up. The file has the application's tables, the target
tables (with their indexes and grants), and one row per definition: its
source, target and `JOIN` table, its text as written, its grammar version
and its floor. Trellis's own schema, the capture triggers on source tables
and the 1-1 targets' ledgers are not in it, so regenerating the dump changes
it only where a definition changed. `db:schema:load`, `db:prepare`,
`db:setup` and the test database `maintain_test_schema!` loads then run
`migrate` for `config.trellis.connect` and each of `config.trellis.instances`,
which creates Trellis's tables and restores each definition into its dumped
target. Each is restored unbuilt, and the worker builds it from the source
rows; a test database has none, so that is immediate. A file loaded another
way (`psql -f structure.sql`) needs `bin/rails trellis:migrate` after it.
How the restore works, and what it refuses, is in
[`docs/embedding.md`](../../docs/embedding.md#schema-dumps).

- The hooks apply to one database config, `config.trellis.dump_database`
  (default `"primary"`): the one `config.trellis.connect` and
  `config.trellis.instances` point at. Other databases dump and load as Rails
  does it. The dump and the load raise `Trellis::ValidationError`, the dump
  writing nothing, when `config.trellis.connect` or an instance points at a
  different database than that config. They are compared by host, port and
  database name: the Rails config's as libpq resolves them (`PGHOST`,
  `PGPORT` and `PGDATABASE` included), Trellis's `url` from the url alone
  (port 5432, database the user's name). A config with no host uses libpq's
  local socket, which matches a local Trellis host (`localhost`,
  `127.0.0.1`, `::1` or a socket directory). Other host spellings are not
  equated, so `localhost` is not `127.0.0.1`.
- `db:prepare` in development also dumps and loads the test database, and
  `db:test:prepare` loads it. That dump is checked against development's
  config of the same name, which `config.trellis.connect` points at, and the
  load's restore connects to the test database: the configured options with
  the test config's database, and its host, port, user, password and other
  libpq keywords (`sslmode`, `sslrootcert`, ...) where it names a non-blank
  value (its `url` when it has one).
- A database of an environment named in `config.trellis.off_in` loads and
  dumps the same way, connecting to that database itself
  ([Testing](#testing)). `db:prepare` in development skips the dump of such
  a test database: the file is development's.
- The hook adds each instance's exclusions (its Trellis schema, its ledgers)
  to the flags Rails passes `pg_dump`, and its `target_schema` to the
  `--schema` flags when Rails passes any. `pg_dump` can't leave out one
  trigger, so the hook takes the capture triggers out of its output
  (`Trellis::Instance#filter_schema_dump`).
- `pg_dump` and `Trellis::Instance#schema_dump` read separate snapshots. The
  hook reads the definitions before and after the `pg_dump` and redoes the
  dump when they differ (three attempts, then `Trellis::ConflictError`), so a
  define or drop that races a dump can't leave tables and definitions
  disagreeing. A dump that fails once `pg_dump` has written `structure.sql`
  removes it, since what Rails wrote has no definitions and would load
  without a word; a file no `pg_dump` wrote to is left as it was.
- A definition that was paused or quarantined where the dump was taken loads
  unpaused: the pause is runtime state.
- A `structure.sql` written by an earlier release, which carries Trellis's
  schema and its definitions' catalog rows, still loads as it did.
- `pg_dump` 17 writes `CREATE SCHEMA public`, which a database made by
  `db:create` already has; the hook writes `CREATE SCHEMA IF NOT EXISTS
  public` instead.
- The dump connects through `Trellis::Railtie.with_handle`, so it migrates
  Trellis's tables first if the database lacks them, and starts no worker.
- It hooks `ActiveRecord::Tasks::DatabaseTasks.dump_schema` and
  `.load_schema`, and `PostgreSQLDatabaseTasks#structure_dump`, which Rails
  marks `:nodoc:` and offers no extension point for. A Rails upgrade that
  renames them fails the test suite's round trip (`test/schema_dump_test.rb`).

## Layout

- `lib/`: the `Trellis` module and `Trellis::Instance`, its error classes and its `Data` values,
  `Trellis::Metrics`, `Trellis::LogBridge`,
  the Rails integration (`trellis/railtie.rb`, `trellis/migration.rb`,
  `trellis/target.rb`),
  loaded only in an app that has Rails, and the test helpers
  (`trellis/test_support.rb`), loaded only when required.
- `ext/trellis_ruby/`: the extension crate, a member of the repository's
  Cargo workspace, and the `extconf.rb` that builds it with rb-sys.
  Plain-data conversion and error codes come from `clients/embed`
  (`trellis-embed`), shared with the Elixir binding.
- `trellis-pg.gemspec`: the source gem. The `Rakefile` derives the platform
  gems from it.

The crate's code sits behind its `ruby` feature: rb-sys needs a Ruby install
and libclang to build, and the Rust-only CI job and `verify` have neither, so
without the feature (`cargo build --workspace`) it compiles to an empty
library. The root manifest leaves it out of `default-members` too.

## Development

Ruby is pinned in `.tool-versions`. rb-sys generates its bindings with
libclang, so building needs it (`libclang-dev` on Debian/Ubuntu,
`clang-devel` on Fedora). From this directory:

```sh
cargo build -p testkit --bin trellis-testkit   # the suite's throwaway Postgres
bundle install
bundle exec rake test
```

`rake compile:dev` (which `rake test` runs first) builds the extension the
way installing the source gem does, through `ext/trellis_ruby/extconf.rb`,
but with Cargo's dev profile and into the workspace's `target/`, and copies
it to `lib/trellis/`. `rake compile` builds the release profile. The suite spawns
`trellis-testkit` (from `PATH`, else the workspace's debug build) for a
Postgres cluster that is torn down when the run exits. It needs the Postgres
server binaries on `PATH`, like the Rust tests.

The tests use Minitest: it ships with Ruby, and its plain `assert_*` style
reads like the Elixir binding's ExUnit suite, which this one mirrors.
`test/parity_test.rb` runs `clients/parity/cases.json`, the fixture the
Elixir suite runs too, so the two bindings can't drift apart unnoticed (see
`clients/parity/README.md`).

## Releasing

`trellis-pg` is released with the rest of Trellis, from one `v<version>` tag
([docs/releasing.md](../../docs/releasing.md)); `Trellis::VERSION`
(`lib/trellis/version.rb`) is the release's. `.github/workflows/release.yml`
builds the six platform gems and the source gem, installs and loads each one
(every Linux gem on each Ruby it supports), and attaches them to the tag's
GitHub release. They are then pushed to RubyGems by hand, byte for byte, with
`.github/scripts/publish-packages.sh`, platform gems first.

A platform gem builds in rb-sys's cross-compiling container for its
platform, through `rb-sys-dock`, and takes one build of the extension per
Ruby minor version. `.github/scripts/build-ruby-gem.sh <platform> <out-dir>`
does that, locally too (it needs Docker or Podman; see the script). Adding a
Ruby version means adding it to that script's `RUBY_VERSIONS`, the
workflow's check matrix, the table above and, for a new oldest version,
`required_ruby_version` in the gemspec.

The source gem's extension crate has to build outside this repository, so
`.github/scripts/ruby-prepare-source-gem.sh` rewrites its path dependencies
as git dependencies on the released commit and gives it a lockfile, before
`gem build`. A `gem build` of an unprepared checkout makes a gem that only
installs from inside the checkout.
