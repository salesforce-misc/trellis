# Stage 5 — Applying, and why a delta lands exactly once

← [Claiming and the fold](04-claiming-and-the-fold.md) · next → [Cleanup and reclaim](06-cleanup-and-reclaim.md)

**What this stage owns:** turning folded records into derived writes, and doing
it in a way that survives crashes, duplicate execution, concurrent workers, and
concurrent definition changes.

**The guarantee:** *a non-idempotent effect — an aggregate delta — is applied
exactly once. Never twice, never zero times.* It rests on one transaction and
one per-key record: a batch's writes commit with its drained mark, and a group
moves by exactly the changes its basis hasn't counted, in the same statement.

## The three phases

```mermaid
sequenceDiagram
    participant W as Worker
    participant DB as Postgres

    rect rgb(31,111,235,0.10)
    Note over W,DB: Phase 1 — claim (one statement, committed alone)
    W->>DB: claim a bucket share (1 statement), COMMIT
    end

    rect rgb(31,111,235,0.05)
    Note over W,DB: fold (a read txn; one page of at most drain_batch_cap records)
    W->>DB: fold the fenced window → one record per (table, key)
    end

    rect rgb(160,160,160,0.12)
    Note over W,DB: Phase 2 — plan (NO transaction, NO locks held)
    W->>DB: read the catalog, the poisoned keys and the paused columns
    W->>W: render each 1-1 definition's fields to SQL
    W->>DB: heartbeat the claim, per source table
    end

    rect rgb(46,160,67,0.12)
    Note over W,DB: Phase 3 — apply ∪ mark (ONE transaction)
    W->>DB: BEGIN
    W->>DB: 1. version fence (FOR SHARE on each computed source)
    W->>DB: 2. derived writes, gone-key deletes, truncate handling<br/>(1-1: sorted entry lock + I2 test, fields evaluated in the upsert)
    W->>DB: 3. aggregate groups (sorted group lock, basis test, partial increments)<br/>then JOIN targets (lock row, J, P/M cells, T groups)<br/>then 1-1 JOIN targets (lock row, J keys, ledger entries)
    W->>DB: 4. downstream staging — into the ACTIVE batch
    W->>DB: 5. last page: mark this claim's buckets drained<br/>earlier page: check the claim, advance the cursor
    W->>DB: 6. pg_notify (the instance's wake channel)
    W->>DB: COMMIT
    end
```

Phases 2 and 3 run once per **page**. A share that fits
`ClientOptions::drain_batch_cap` (100,000 folded records by default) is one page,
folded whole; a larger one is walked in pages of at most the cap, each its own
fold, compute and Phase 3 transaction (see
[04](04-claiming-and-the-fold.md#paging-a-share-larger-than-the-cap)). The claim
commits on its own before any fold, so a peer's claim never waits on this
worker's fold.

**Phase 2 holds no locks and no transaction**, and computes no values. It
reads what a page's plan needs (the definitions reading each source, the keys
poisoned for them, their paused columns, the source's key and columns) and
renders each 1-1 definition's fields to SQL. Postgres evaluates the fields in
Phase 3, in the upsert that writes the target rows
([ADR-0002](../decisions/0002-async-data-flow.md#the-1-1-ledger-one-target-owned-entry-per-member-row)),
so evaluation runs inside the transaction that holds the page's entry and
target-row locks. What bounds that is the page: at most `drain_batch_cap`
records, one upsert statement per few thousand rows of a target, every lock
statement under `lock_timeout`
([below](#no-lock-wait-holds-a-snapshot-open-adr-0002-i7)). How long a page
holds its locks is `trellis_page_transaction_seconds`
([observability](../observability.md)). Evaluating in Postgres costs the
transaction less than binding Rust's computed values did: in the
`one-to-one-apply` benchmark (a backlog of inserts) a 1-1 page's transaction
averaged 140–181 ms instead of 236–296 ms, at about 26 µs of Postgres CPU per
row instead of 33–36.
Phase 2's world can move under it, which the version fence and the immutable
batch exist to handle.

## The exactly-once argument

Three properties give it. The first two are structural; the third is the
group's basis, which every write to a group moves in the same statement.

### 1. The claimed batch is immutable

A worker folds a *sealed* batch. No concurrent change can land in it: a source
change arriving mid-compute appends to the **active** batch and is a different
batch. There is no "a row changed under me" case to reconcile.

This includes the worker's own downstream staging: Step 4 appends into the
**active** batch, never onto the one being drained. A design where a worker can
stage into its own claimed batch loses the property immediately.

### 2. Apply ∪ mark-drained are one transaction

The derived writes, the aggregate maintenance, the downstream appends, and the
batch's `draining → drained` mark all commit together. This is why the target
store and the staging store are the same Postgres database: without a shared
transaction there is no exactly-once for non-idempotent effects.

- A crash **before** the commit rolls back the delta *and* the mark. The claim
  expires, the batch returns to `sealed`, and it re-drains from the last
  committed page.
- A crash **after** commits both.

Under a bucket claim the unit is the claimed *bucket set*: its apply, the deletion
of its claim rows, and the OR of its bits into the batch's coverage mask are the
same commit. The batch becomes `drained` exactly when the mask fills.

The completion statement does two jobs at once:

```sql
-- (1) the claim check and the mask are one act
DELETE FROM seg_claims
 WHERE seg_seq = :s AND claimed_by = :me AND bucket = ANY(:page_buckets)
RETURNING bucket;
-- any page bucket MISSING means "my claim was lost mid-drain" → raise → the whole
-- Phase-3 transaction rolls back → the current claimant re-drains it exactly once

-- (2) OR my buckets in; complete iff that fills every bucket
UPDATE segments
   SET drained_mask = drained_mask | :mask,
       state = CASE WHEN (drained_mask | :mask) = ((1::int8 << bucket_count) - 1)
                    THEN 'drained' ELSE state END
 WHERE seg_seq = :s AND state = 'draining';
```

#### A page is its own transaction

A share larger than the cap drains in pages, and each page commits its own
apply. What makes that exactly-once is a durable per-bucket cursor,
`drain_cursor(seg_seq, bucket)`: the last page key a committed page covered. A
page that is not its buckets' last ends its Phase 3 transaction with a claim
check and a cursor advance instead of the completion statement:

```sql
-- (1) the claim check, and a heartbeat
UPDATE seg_claims SET claimed_at = now()
 WHERE seg_seq = :s AND claimed_by = :me RETURNING bucket;
-- must return EVERY bucket :me holds, or raise ClaimLost → the page rolls back

-- (2) the cursor moves in the same commit as the page's apply
INSERT INTO drain_cursor (seg_seq, bucket, after_route, after_src_table, after_key)
SELECT :s, b, :route, :src_table, :key FROM unnest(:page_buckets) AS b
ON CONFLICT (seg_seq, bucket) DO UPDATE SET ...;
```

- A committed cursor means "applied through here", exactly once. Only the last
  page runs the completion statement, so `drained_mask` gains a bucket's bit only
  when the whole share has applied.
- The update's row lock is what makes the reclaim sweep's `SKIP LOCKED` pass over
  an in-flight page. A reclaim that committed first deleted the row, so the update
  misses it; one still in flight holds the lock, so the update waits and then
  misses it. Either way a stale claimant's page never commits.
- The cursor lives in its own table, not on `seg_claims`: reclaim deletes the
  claim row, and a cursor that died with it would make the next claimant re-apply
  every committed page. A bucket with a cursor and no claim is free under the
  unchanged claim statement, and its next claimant resumes after the cursor.
- A key never splits inside a segment (pages are key ranges), so the fold's rules
  below hold per page unchanged.

### 3. A group moves by the changes its basis hasn't counted

A group-basis aggregate keeps no per-key record. Each group has a **basis**
(the snapshot of the last absolute write to it: a build's, a rebuild's or a
recompute's) and a **stamp**. A page takes the ring's rows for each key
unfolded, each with its old and new image, and for every change adds the
difference between the contribution of its new image and of its old one to
the group's partials. It adds a change only if its transaction is not visible
in the group's basis, so the write that took the basis (which read the source
in its own snapshot) and the page never both count it, and only above the
target's truncate floor. A page holds a group's lock from its lock statement
to its commit, so the basis it tests is one no other page is about to change.

So a group's partials are the contributions of the source rows its basis saw
plus the changes that came after, each counted once, whichever batch or page
it came from ([the group basis](group-basis.md#a-page)). A batch draining
after a newer one for the same key adds nothing twice.

## Absolute writes do not commute: the 1-1 ledger

Batches drain out of `seg_seq` order, and key-routing does not order a key's
writes *across* batches ([04](04-claiming-and-the-fold.md)). The argument above
covers that for deltas only. Every write path has to be checked against this
table:

| Write kind | Commutes? | Idempotent? | What makes an out-of-order drain safe |
|---|---|---|---|
| Aggregate group increments (`+new − old`, per change) | yes | **no** | exactly-once (the three properties above), and the group's basis test |
| Aggregate absolute writes (a build's or a recompute's `GROUP BY`) | **no** | yes | the group lock and the basis, below |
| 1-1 field writes and deletes, from an image or a Re-derive read | **no** | yes | the 1-1 ledger's entry lock and I2 test, below |
| Truncate | no | yes | the per-table drain barrier (R9), and floors raised only for the truncated table |

I2 is one test on a 1-1 ledger: an Apply changes its entry only if its
source transaction is not visible in the entry's `__basis`, its `lsn` is above
`__applied_lsn`, and its `lsn` is above the target's truncate floor. An
aggregate's group applies the same test against the group's basis.

A 1-1 write is an absolute value: "set this key's row to `f(row)`". Two such writes
for one key in two batches don't commute. If the batch computed from the older
source state reaches Phase 3 last, its value overwrites the newer one, and nothing
is left staged to correct it. That is the same **permanent staleness** the version
fence exists for, caused by ordinary data changes instead of a definition change.
It needs no crash or retry to happen. It only needs one
worker to stall between Phase 2 and Phase 3, e.g. over a large batch.

So a 1-1 target is on its ledger (`staging::one_to_one_ledger`),
whose entry for a key holds only the ordering state ([below](#the-ledger)); the
target row holds the values. A change is an **Apply** when it carries the
image of the commit it came from (its `lsn` and source `txid`), and a
**Re-derive** when it was staged as a `recompute` or folded with one. Every
record of a page that predates the target's Re-derive build
([the start](builds.md#the-start)) is a Re-derive too: such a page may hold a
change committed before the start whose later change drained before it,
unapplied, so its image is stale. An Apply is written from its
image; Phase 3 settles each 1-1 target's records in one pass:

1. **The entry lock (I5).** Insert an entry for every key with none, then
   lock every other entry `for update`, sorted by key. A new key's Apply is
   settled by its insert, since with no entry I2 is only the truncate floor;
   a Re-derive's entry is a placeholder until step 3. Every Phase 3 writer of
   the key's target row holds the entry, so every Phase 3 for a key runs one
   at a time. It can't be the target row's `FOR UPDATE`: a stale insert
   racing a delete has no row to lock. A key whose tombstone the GC collects
   between the two statements fails the page transiently and it is retried.
2. **The Re-derive read (I1).** The Re-derived keys' source rows, each a
   jsonb object of its columns' text as an image is, and
   `pg_current_snapshot()`, in one statement, after the lock. A key with no
   row is a delete. Inside the page that snapshot counts the page's own
   transaction as committed once a later one has, but the read saw only the
   page's writes before it. So unless the source is a target the page has
   already settled (a truncate's clear doesn't count), the snapshot lists the
   page's own transaction as in progress: the page's seam row for the key
   then applies, re-applying the same image at worst. A 1-1 `JOIN`'s `R` and
   `M` reads follow the same rule.
3. **The entries (I2).** A Re-derive sets the entry's `__basis` to the read's
   snapshot and leaves `__applied_lsn` alone. An Apply applies only
   if the I2 test above passes; it
   then sets `__applied_lsn`. Either raises `__applied_seg` and marks a
   tombstone when the key has no row after it. The statement returns the keys
   it changed. A placeholder step 1 inserted that neither step wrote (an
   Apply at or below the truncate floor)
   is deleted in the same transaction: it holds no ordering state, so
   I2 treats it as no entry, and the tombstone GC collects only tombstones.
4. **The target rows** of exactly those keys are upserted or deleted. The
   upsert evaluates the fields over each key's image or read row, cast back
   to the source columns' types and collations
   (`staging::one_to_one_render`). The row is a jsonb object of the source
   columns' `::text` renderings, read back under the same pinned output
   settings it was written with; a field reading another by alias reads its
   substituted expression, a number literal carries the type define inferred
   for it, and a paused field is left out. A value that fails a field (a data
   exception, SQLSTATE class 22) fails the page, which isolation bisects
   ([06](06-cleanup-and-reclaim.md#quarantine-when-a-change-deterministically-kills-its-worker)).

Why that converges: an Apply the test refuses is already reflected by a
Re-derive whose snapshot saw its commit, or older than the change last
applied, or from before a source truncate. A change a Re-derive's snapshot
did not see committed after the change last applied (one key's writes are
ordered by its row lock), so its `lsn` is above `__applied_lsn`, and its
transaction is not in `__basis`: when it drains it waits on the entry lock
and then applies. So the last Phase 3 for a key always leaves its final state.

Nothing has to be re-read for a hot key: an Apply is judged by its own
position, so a key whose source changes faster than a batch drains still
gets each batch's newest image.

### The ledger

ADR-0002 gives every 1-1 target a per-key ledger. Apply maintains it
(`staging::one_to_one_ledger`,
[above](#absolute-writes-do-not-commute-the-1-1-ledger)).

Every 1-1 target has one, `<target>__ledger` in the target's schema, created in the
registration transaction and dropped with the target (`defs::ledger`). It holds
one entry per member key (`__from_key`, in the ring's `key` encoding) with the
ordering state apply will judge a change against:

- `__applied_lsn` and `__applied_seg`: the `lsn` and ring segment of the last
  change applied to the entry. A Re-derive leaves `__applied_lsn` alone.
  `__applied_seg` is the tombstone GC watermark. A Re-derive's read is live,
  so it stamps one past the newest segment its snapshot sees (R5), not the
  page's own: a tombstone must outlast every change its `__basis` saw.
- `__basis`: the `pg_current_snapshot()` of the read that last wrote the entry,
  taken in the same statement as that read (I1). A change whose transaction is
  visible in it is already counted.
- `__tombstone`: whether the key's last applied change deleted it.

A 1-1 target's ledger holds only the key and the ordering state, because the
target row holds the values. It is keyed by `__from_key` and indexes its
tombstones by `__applied_seg` (the tombstone GC's index, below).

A 1-1 target's build, and a field build, lock and stamp entries as a page
does ([builds](builds.md)).

**A `WHERE`.** A row whose predicate is not `TRUE` is a row gone from the
source. A page decides an Apply image's membership before it locks the
entries, and a Re-derive's from the row it read under the lock: a change that
leaves a row failing deletes its target row and tombstones its entry, entry
or not. A build chunk reads, locks and writes member rows only, so the ledger
stays the size of the target. Every field is rendered
`CASE WHEN (<p>) IS TRUE THEN … END`, so none is evaluated on a failing row.
An image without a column the predicate reads fails the page, which holds its
key.

**Tombstone GC (I4).** Maintenance deletes each tombstone whose
`__applied_seg` is at or below the **contiguous drained prefix**, the highest
`seg_seq` at or below which every segment is drained, not the highest drained
segment (`staging::retire::collect_tombstones`): segments drain out of order,
and a fence is a snapshot, not a position. An earlier change to the same
key committed before the delete's trigger ran, so it is in the delete's batch
or an earlier one, and at or below the prefix it has been applied or refused.
A Re-derive, a page's or a build chunk's, stamps one past the newest segment
its snapshot sees, read in the snapshot's statement (R5), so a tombstone it
wrote outlives every change its `__basis` would refuse. A later
change to a collected key finds no entry and gets a fresh one, where I2
reduces to the truncate floor.

The GC collects a plain 1-1 ledger during its build: a build chunk, a field
build's chunk and a sweep lock their entries before they read, as a page's
Re-derive does. A tombstone collected before the lock gets a fresh
placeholder, and the read sees the delete; one collected between the
placeholder insert and the `for update` fails the lock transiently.

The GC skips a 1-1 `JOIN`'s hidden ledgers while its definition is under a
build: `backfilling`, or with a Re-derive build a pause or quarantine froze.
Its build chunk inserts the `R` entries of rows that have none from a read in
the same statement
([ADR-0021](../decisions/0021-one-to-one-join-transforms.md#a-build-fills-every-m-then-r-and-the-target)),
so a tombstone written after that read's snapshot must still be there at the
insert's uniqueness check. A GC batch checks the definition and holds its row
`for key share` until it commits, and a build's start takes that row
`for update`, so a batch either commits before the start or sees the build
and skips. Those tombstones wait for the build to finish, which bounds them by
the write rate times the build's length.

Only a tombstone carries `__applied_seg`. A write that leaves an entry
a tombstone raises it to `greatest(old, its segment)`; one that leaves the
entry live leaves it alone, so a revival keeps the old stamp, which can only
delay the GC. The ledger indexes its tombstones by it
(`(__applied_seg) where __tombstone`), so a GC batch seeks the collectable
ones under a pinned index-scan plan, however many tombstones wait
above the drained prefix, and an Apply or Re-derive that leaves an entry live
changes no indexed column and can be HOT. A live entry's stale
stamp never has to protect anything: a delete's Apply applies only a change
its entry's `basis` doesn't see, so every change the `basis` does see
completed before the delete and is in the delete's batch or an earlier one,
which the Apply's stamp covers, and a Re-derive that deletes the key stamps
its own read's (`defs::ledger::tombstone_seg_sql`).

### Aggregate groups: the group basis

A page moves each locked group by the sums of its changes' sides the group's
basis hasn't counted; an absolute write rewrites groups from the source:
[the group basis](group-basis.md).

**Truncate.** A source `TRUNCATE` empties a 1-1 target's ledger, or an
aggregate's hidden table, clears the target's rows, and raises the target's
truncate floor (`ledger_truncate_floor`) to the truncate's `lsn`. `TRUNCATE` takes
`ACCESS EXCLUSIVE`, so every earlier writer's trigger ran below that `lsn` and
every later writer's above it; a write later in the truncating transaction
itself is above it too, since the truncate's own ring row moves the WAL insert
position on. The floor is the second line of defence: the drain barrier
already orders the truncate's batch after every earlier batch of its table
and before every later one (`claimable_segments`; see
[truncate-propagation-spec.md](truncate-propagation-spec.md)), and the fold
voids its own batch's rows from before it. A batch of other tables may drain
on either side of it, so a truncate raises only its own table's floors: the
truncated ledger's, or the truncated side's hidden table's. Segments are
fenced in order (a seal completes an unfenced predecessor before it seals
past it), so no segment past a truncate's is claimable before its tables are
decided.

**Release.** Releasing a quarantined key
(`staging::release_key`) stages one `Recompute` of it and discards the parked
rows. A replayed row would carry the releaser's `row_txid`, not the source
transaction's. On an aggregate the release also recomputes every group the
key could owe ([the group basis](group-basis.md#absolute-writes)).

### `JOIN` targets

A `JOIN` target (`staging::join`, ADR-0019) applies after the page's
aggregate targets: it stages each change's cells before any lock, then takes
the pair's lock row, the join keys `J`, the partial cells `P` and `M` and the
visible groups `T`, each in one sorted statement, and moves each cell by the
changes its basis hasn't counted, as a group does. A 1-1 `JOIN` target
(`staging::join_one_to_one`, ADR-0021) applies last, over
[its hidden state](#a-1-1-joins-hidden-state); it rewrites the target row of
each changed `FROM` row, and of the other rows on a joined key the page
changed.
Both are built by their plan job's one absolute write
([builds](builds.md#an-aggregates-or-a-joins-build)).

### A 1-1 `JOIN`'s hidden state

A 1-1 `JOIN` ([transforms](../transforms.md#1-1-join),
[ADR-0021](../decisions/0021-one-to-one-join-transforms.md#each-table-keeps-a-trellis-owned-copy-ordered-by-adr-0002s-1-1-ledger))
never reads a source table while it writes: each page reads Trellis-owned
copies of its tables, kept in the catalog schema and named by the transform's
id. Besides the entries `R`, the per-position `M` and the lock table `J` the
ADR lays out, it keeps **pending fan-out markers** (`join1_fan_out`), one per
position and key whose change reaches more `a` rows than one chunk, until the
last chunk commits.

Every transaction that touches a target row first holds that row's `R`
entry, so the entry orders every pair of writers of the row whatever
positions they write. An `a` change locks `J` at every position for its old
and new keys; a change of the table at position `i` locks `J` at position `i`
only, then the `R` entries of every row on its keys there, in one statement
over every position the page touches, before it reads any `M`. A page takes
these locks over the union of its keys, in the
[lock order](#lock-ordering-because-parallel-workers-will-overlap). Why each
rule is needed at every position, and the model that checked them, is
ADR-0021's
[lock rules](../decisions/0021-one-to-one-join-transforms.md#no-writer-reads-another-tables-source-only-its-copy-under-j-and-the-rows-r-entry).

## The delta model

For a source key, maintaining a measure `f` over group `g` in one Phase-3
transaction, with the change's old image `o` and new image `n` from the ring
row:

| Op | Effect |
|---|---|
| INSERT | `g(n) += f(n)` |
| DELETE | `g(o) -= f(o)` |
| UPDATE, grain unchanged | `g += f(n) − f(o)` — one group, net delta |
| UPDATE, grain changed | **grain migration**: `g(o) -= f(o)` *and* `g(n) += f(n)` — two groups |

Each change carries both images, and a group's basis, not a per-key record,
decides whether the page adds it. A page never folds a key's rows into one:
the first old and last new image are wrong when a group's basis falls between
two of a key's changes, so each row is its own side.

Composite measures fold their hidden partials, never themselves: `avg` keeps
a running sum and count and writes the ratio when it writes the visible row.

**Not every measure is delta-able**; the gate is explicit: only exact,
invertible folds are maintained by increments. `count(*)`, `count(col)`, and
`sum`/`avg` over `smallint`, `integer`, `bigint` and `numeric` are in. A float
`sum`/`avg` would drift because IEEE-754 addition is non-associative (and
`Inf − Inf = NaN`). `min`/`max` are not invertible (removing the current
maximum tells you nothing about the next one), so a plain aggregate keeps
them by re-reading the source when a retraction reaches the stored extreme
([the group basis](group-basis.md#a-page)), and a `JOIN` refuses them.
Everything else is refused at define, named by its family
([transforms](../transforms.md#supported-sources-and-targets)).

**The north star for the exact types is byte-identical convergence to a
from-scratch `GROUP BY` oracle after every op and every drain interleaving** — far
stronger than "eventually approximately right", and what makes the path auditable.

## The version fence: the one failure idempotency cannot fix

Idempotent recompute self-heals almost everything. It does not heal **permanent
staleness**: a stale in-flight write landing *after* a definition change's
re-derivation completes, with nothing left staged to correct it.

The design:

- **The definition applied is always the current one.** A staged change is pure
  identity ("recompute me"); logic is looked up fresh at compute time. Version the
  *catalog*, not the pending changes.
- **Per-source-table versions.** One monotonic version per source table. A
  definition change is one transaction scoped to the edited table: bump its
  version, write the new definitions, stage its affected keys, commit, notify.
- **The fence:** Phase 3 asserts every table it *evaluated* is still at the version
  it loaded — `FOR SHARE` on that table's meta row, which serializes against the
  definition change's `FOR UPDATE`. Mismatch → roll back, reload, recompute. No
  worker can commit values computed under a superseded definition, and an edit to
  one table never fences batches working on other tables.
- **A table's meta row is kept for life.** Nothing deletes it, so a re-define
  continues its version, and a page that loaded the old version cannot pass the
  fence against the new definition.
- **Backstop:** the edit's re-derivation stages its rows at a higher position, so
  they land in a **later** batch than any in-flight drain's and cannot be swallowed
  by a batch already claimed.
- **Column pauses and releases are definition changes too.** A 1-1 plan leaves a
  paused column out of its writes, so a column pause, a column resume and a field
  build's capture release each bump the fence of the definition's source, as their
  transaction's first lock. In both directions a writer that planned under the old
  set either commits before the change does (the bump waits for it) or misses the
  fence and computes again. So a column a resume releases is never left as a stale
  page wrote it, and a column a pause holds out takes no write after `PAUSE`
  returns. A 1-1 build chunk plans its columns before its transaction, so it takes
  the fence `FOR SHARE` first thing in that transaction and plans again if it has
  moved.

The fence covers definition changes only. The same staleness caused by two
batches for one key draining out of order is closed separately, by the 1-1
ledger ([above](#absolute-writes-do-not-commute-the-1-1-ledger)).

**The fence runs first in Phase 3**, so a superseded batch rolls back before
touching a derived row. It takes its tables' fences in one statement in
table-name order, the order every transaction that bumps more than one (a
`JOIN` definition's define, drop, resume or freeze bumps both its tables')
bumps them in, also in one statement, so a page and a bump never each hold a
fence the other wants. The fence set must include
tables that are *evaluated* but absent from the one-to-one write plan — an
aggregate-only source, a `JOIN`'s joined table — or a grain change mid-batch
slips through.

## Lock ordering, because parallel workers will overlap

Two workers whose batches touch overlapping keys or groups will contend on the
same rows. That is fine; deadlocking on them is not. Every writer takes the
classes it needs in the order of this table, each class in one sorted
statement, its placeholder inserts in the same order
([ADR-0028 I5](../decisions/0028-locking-and-writing.md#i5-every-writer-takes-its-locks-in-one-order-each-class-in-one-sorted-statement)).
"Insert-then-lock" is an insert of the keys with no row, then a lock of the
rest (or an upsert that does both).

| Class | Mode | Sort key | Taken by |
|---|---|---|---|
| Handover lock (advisory) | shared | — | Every write transaction of a background process or a state-changing call, first (`fence`); and every handover pass; only a claim (an explicit `migrate`, or a background process's claim) takes it exclusive, holding nothing else |
| Version fence (`source_table_versions`) | `FOR SHARE`; bumped by an upsert | table name, byte order (`collate "C"`) | `FOR SHARE`: a page, a build chunk, a sweep batch, a fan-out chunk, first. Bumped: a define, an edit, a drop, a resume, a pause, a release, a restore |
| Column-pause lock (advisory) | shared or exclusive | — | A reader or writer of pause state (`locks::lock_column_pauses`) |
| Fuse gate (`transform_fuse_gate`) | upsert | id | An eviction |
| Definition rows (`transform_definitions`) | `FOR KEY SHARE`, `FOR SHARE`, `FOR NO KEY UPDATE` or `FOR UPDATE` | id | `KEY SHARE`: a fan-out chunk, a plan job before it enqueues chunks, a GC batch (`NOWAIT`). `SHARE`: a define, the definitions whose targets it reads, so a build's start or a pause waits for it. `NO KEY UPDATE`: an eviction, a release, a re-type. `UPDATE`: a pause (every row a transaction pauses, first), a resume, a drop, an edit, a build's or a rebuild's start, a chunk's failure, the capture pass's drift check (every reader of its table, first) |
| Build chunks (`backfill_chunks`) | `FOR KEY SHARE` or `FOR UPDATE` | id | `KEY SHARE`: a chunk's claim fence. `UPDATE`: a resume, a drop (its cascade), a chunk's failure; a claim and a reclaim `SKIP LOCKED`, which never wait |
| Truncate clears, 1-1 targets' then aggregate targets' | `TRUNCATE` of the ledger or hidden table (`ACCESS EXCLUSIVE`), the truncate floor upserted, the target's rows deleted | target | A page that carries a `TRUNCATE` |
| 1-1 targets, in target order: entries, then rows | entries insert-then-lock `FOR UPDATE`; rows `FOR UPDATE` | entry key; target key | A page; a build chunk and a sweep batch (entries, then one statement writes the rows) |
| Aggregate targets, in target order: hidden groups, then visible rows | insert-then-lock; upsert | group columns | A page, a build |
| `JOIN` targets, in target order: lock row, `J`, `P` and `M` cells, `T` | lock row `FOR SHARE`, `FOR UPDATE` with a `TRUNCATE`; `J` insert-then-lock `FOR UPDATE`; cells and `T` insert-then-lock | join columns; group columns | A page, a build |
| A page's definition rows, then its parked rows (`poison_held`) | definition rows as above; parked rows upserted | id; `(transform_id, src_table, key)` | A page: `KEY SHARE` for each definition it parks a quarantined key's change for and each 1-1 `JOIN` target that may hold a row, `UPDATE` for each 1-1 `JOIN` whose `b` it truncates, then its parks. A group-basis build's last transaction: its target's readers `UPDATE`, after its groups. Exception: a page takes its definition rows in one id order but one statement per run of ids that share a mode, since Postgres can't mix lock modes in one statement and taking them all `FOR UPDATE` would serialize pages |
| 1-1 `JOIN` targets, in target order: lock row, `J`, `R`, `M`, target rows | lock row as for `JOIN`; `J`, `R` and `M` insert-then-lock `FOR UPDATE`; fan-out markers and target rows `FOR UPDATE` | `J` `(position, key)`; `R` entry key; `M` `(position, id)`; markers and target rows none, since every writer of a marker holds its key's `J` row and every writer of a target row its `R` entry | A page (its markers after `M`), a build step, a fan-out chunk (one key's `J`, its marker, then `R`) |
| Segment pointer (`segment_pointer`) | `FOR UPDATE` | — | A seal and a rotation's flip, first; a restore's response, after every definition row. All take it before any `segments` or `ring_slots` row |
| Slot tables (`seg_0` to `seg_3`) | `ACCESS EXCLUSIVE` `NOWAIT`; `ROW EXCLUSIVE` | slot number | `ACCESS EXCLUSIVE`: a retire, which then takes its `ring_slots` row. `ROW EXCLUSIVE`: a restore's response, after the pointer and before any `segments` row, so a retire skips a slot the response holds, and the response waits only for a retire or a `row_txid` index build already holding one |
| Segment claims and rows (`seg_claims`, `segments`), then `drain_cursor` and `drain_holdups` | update or delete; `FOR NO KEY UPDATE`; upsert; `FOR UPDATE` | `seg_seq` | A page's completion; a drain holdup's record (claims `FOR KEY SHARE`, then its upsert); a restore's response (every row `FOR UPDATE`, one sorted statement, before it deletes them); a fence prune (likewise, the rows it deletes). Exception: the first two take one segment per statement, all of a segment's classes before the next segment's, in the ascending `seg_seq` order the drain claims segments in |
| Ring slot rows (`ring_slots`) | update | — | A rotation's flip, after the pointer; a retire, after its slot table; a restore's response, after every `segments` row. The flip and the response hold the pointer, so they never meet each other here |

The [1-1 ledger](#absolute-writes-do-not-commute-the-1-1-ledger), the
[group basis](group-basis.md#a-page) and
[a 1-1 `JOIN`'s hidden state](#a-1-1-joins-hidden-state) say why each class
stands where it does.

Every session Trellis opens sets `default_transaction_isolation` to
`read committed` (`pool::READ_COMMITTED`), whatever the server's, database's
or role's default, so a statement after a lock statement reads from a snapshot
taken after the lock, as I1 requires
([ADR-0028](../decisions/0028-locking-and-writing.md#i1-a-writer-reads-after-its-lock-under-read-committed)).
A transaction that needs one snapshot for several reads asks for its level
explicitly.

A consistent total lock order has no cycle, so overlapping workers serialize on a
shared hot group instead of deadlocking. That plus a bounded, idempotent retry on
residual serialization failures (`40001`/`40P01`) is the whole deadlock story.

### No lock wait holds a snapshot open (ADR-0002 I7)

A consistent order stops deadlocks; it doesn't bound a wait. A drain page
queued behind a lock holds its transaction, and with it its snapshot, its
transaction id and every lock it took before, for as long as the holder
does. Vacuum can't pass it, and, once it has written the ring, no slot
rotated since can be reclaimed. In a benchmark run a drain batch's ledger
insert waited 1 h 50 min behind chunk transactions.

**The rule.** Every lock wait in a Trellis transaction is bounded by
`lock_timeout`, and on `55P03` the transaction rolls back and the work is
retried with backoff from outside any transaction.

- **The bound is on the session.** Every connection Trellis opens, pooled or
  dedicated, caps its `lock_timeout` at `locks::LOCK_TIMEOUT` when it
  connects (a shorter setting it was given is kept). That bounds the explicit
  lock statements (the 1-1 ledger's entry locks above, `FOR SHARE` on the version fence,
  advisory stripe locks, DDL) and the implicit waits nobody writes down: an
  `INSERT ... ON CONFLICT` waiting on another transaction's uncommitted key
  (the wait above), an `UPDATE` of a row another transaction holds. A setting
  per transaction would cover only the transactions someone remembered.
- **The cap is 30 seconds.** The invariant is that the wait is bounded, not
  that it is short. An aggregate page stages its sides before it locks a
  group, so pages that touch the same groups queue on them only for the rest
  of a page's transaction: in
  `bench fold-in-ratio` at ratio 10 (40k groups, every page touching most of
  them) on disk, the longest page is 6.6 s, and no page waits out a 30 s or a
  10 s cap. The cap is the smallest of the two whose longest page stays under
  a third of it, so a slow checkpoint can't turn ordinary pages into retries.
  Going lower waits for the measurements of
  [#629](https://github.com/salesforce-misc/trellis/issues/629).
- **A drain keeps its claim across the retry.** A page whose transaction
  times out is classified transient; the drain backs off (50 ms, doubling to
  1 s) and retries the page, recomputing it, while the heartbeat keeps its
  claim fresh. A lock timeout doesn't count against the five attempts other
  transient failures get: the drain retries it for up to three timeouts, then
  surfaces it, and the worker releases the claim like any drain failure.
- **Everywhere else** the caller is already a retry loop: the claim, the
  sealer and the chunk paths fail the step and their loop tries again next
  tick. A catalog call from the application (alter, pause, drop, resume)
  returns the error.

### DDL on a user table never blocks a writer (ADR-0002 I6)

A DDL statement waiting for a lock on a user table sits in that table's lock
queue, and every later lock request that conflicts with it queues behind it.
For a lock that conflicts with `ROW EXCLUSIVE` (`CREATE TRIGGER`'s `SHARE ROW
EXCLUSIVE`) that is every application writer, for as long as whatever
the DDL waits on stays open. In a benchmark run a bare `CREATE TRIGGER` stalled
every writer for 25 s behind one open transaction; with a 50 ms
`lock_timeout` retried every 200 ms the worst writer wait was 52 ms.

**The rule.** Trellis's capture DDL on a source table (an install, a widen
and an uninstall; a narrow takes no table lock) runs in a retry loop
(`locks::DdlRetry`), each attempt its own transaction under
`locks::USER_TABLE_DDL_LOCK_TIMEOUT` (50 ms), one attempt per
`locks::USER_TABLE_DDL_RETRY_INTERVAL` (200 ms). The staging worker's
reconcile pass leaves a table whose lock stays held to the next pass
([01](01-capture-by-triggers.md#installing-widening-narrowing-and-uninstalling)).
The retire path's `TRUNCATE` is the older precedent: it takes its lock
`NOWAIT` and skips the slot until the next tick.

A `MIN`/`MAX` probe ([the group basis](group-basis.md#a-page)) takes the
source's `ACCESS SHARE` lock while its page holds its groups. That conflicts
with no row write; only an `ACCESS EXCLUSIVE` statement on the source (most
`ALTER TABLE` forms, `DROP`, `TRUNCATE`, `VACUUM FULL`) queues behind it, until
the probing page commits, and the application's statements queued behind that
one wait with it. Behind an application's `ACCESS EXCLUSIVE` lock the probe
times out, and the page rolls back with its group locks and is retried (I7).

An autovacuum holding the table blocks the DDL the same way. Postgres cancels
one only when a waiter runs its deadlock check, after `deadlock_timeout`,
which a 50 ms attempt never reaches, so an install on a table under a long
autovacuum waits the vacuum out.

## Downstream propagation, and why it terminates

Step 4 stages the keys whose derived values depend on what just changed: every
key a step above physically wrote in a target another definition reads. An
aggregate needs no old image for this: the change's own images name the groups
a key was in.
Two termination mechanisms:

- **Filtered staging.** Dependents are staged only for tables that actually have a
  derivation reading the changed table, so an acyclic dependency graph drains to
  empty. Cycles are rejected at definition time.
- **A schema-derived hop bound.** Each staged dependent carries a hop generation
  one past its deepest trigger (reset to 0 by any fresh source change — hence the
  `src_changed` OR rule in the fold). A wave climbing beyond the graph's
  cross-table depth plus slack cannot happen on the declared schema, so it raises a
  named error identifying the bound, the generation and the cycling tables.

An absolute round ceiling survives as defence-in-depth, catching runaways the hop
bound cannot (e.g. an unbounded stream of fresh source changes). It is not the contract, so its message stays hedged: exceeding it is *not* necessarily a cycle.

A target with an aggregate or `JOIN` reader stages exact images: the old
image is the writer's own read under its lock (a delete's from its
`RETURNING`), the new image a re-read by key. An upstream's own builds write
through the seam too, at a resume and in a rebuild in place alike. A 1-1
`RESUME` build stages, as every 1-1 writer does, the row its target held as
the prior image, so its readers follow it without a rebuild. A group-basis
`RESUME` build rebuilds its readers all the same: it starts from partials the
resume emptied while its target keeps the earlier rows, so the images it and
its pages stage meanwhile can carry prior values that match no row the
readers hold. A rebuild in place of a `live` definition rebuilds nothing,
because its hidden state matches its target. The readers' rebuild is started
once, in the transaction that completes the whole build: on a partitioned
source the remainder's, after the last leaf's, and for a `JOIN` the final `T`
step's. Further hops need nothing: a reader's visible rows always match its
own partials.

That transaction, readers rebuilt or not, also asks for a retry of every key
the target's direct readers hold, which the staging worker makes after it
commits, with the automatic retry's semantics: a key held for a failure the
upstream caused while it was rebuilt applies, and one whose failure persists
is held again on its first failure. A paused or quarantined reader keeps its
keys ([ADR-0003](../decisions/0003-quarantine-storage-and-api.md#retry-policy)).

## Suppressing no-op writes

A source may feed several named derived tables, and a change usually affects only
one of them. The write carries a value-diff guard:

```sql
INSERT INTO target (...) VALUES (...)
ON CONFLICT (pk) DO UPDATE SET ...
 WHERE (target.a, target.b) IS DISTINCT FROM (EXCLUDED.a, EXCLUDED.b)
```

so a target a change did not affect sees no tuple churn. It is the relief valve
for hot tables, and what makes per-source (not per-target) version fencing free: a
sibling target's idempotent recompute writes nothing.

The set of keys **physically written** is then the "this recompute changed
something" signal that filters downstream propagation. Deleted keys count as
changed.

## Failure classification

Treating every Phase-3 failure uniformly turns a transient blip into a quarantined
key, or a schema error into a silently parked one. The classification:

| Class | Examples | Treatment |
|---|---|---|
| **Transient** | serialization/deadlock (`40001`/`40P01`), lock-not-available, statement timeout, server resources exhausted (class `53`, such as disk full or too many connections, except `53200` out of memory, which one huge row can cause) or I/O error (`58030`), dropped connection, a session an operator's `idle_in_transaction_session_timeout` or `transaction_timeout` closed (`25P03`/`25P04`) | retry with backoff; **charge nothing to any key** — a transient failure is not attributable. A lock timeout retries for up to three `lock_timeout`s with the claim held rather than five attempts ([I7](#no-lock-wait-holds-a-snapshot-open-adr-0002-i7)) |
| **Version fence miss** | a definition changed mid-drain | reload the schema and retry; back off on *consecutive* misses only |
| **Halting schema diagnosis** | a source key the drain can't use (`NoPrimaryKey`, `UnsupportedPrimaryKeyType`); a tripped hop bound (`HopBoundExceeded`, a cross-table value cycle or a run-away wave); an aggregate the group basis can't apply (`GroupBasisUnsupported`); Postgres refusing the drain's role a read or write (`42501`: row-level security, which every Trellis session turns into an error with `row_security = off`, or a missing privilege) | **pause the closure it reaches, loudly**; never quarantine. Quarantining would blame one key for a failure every key reproduces, and turn a loud, actionable error into a key that blocks reads forever |
| **Claim lost** | a page's claim check or completion finds a held bucket's claim gone | surface; never isolate. The page rolled back, and whoever holds the buckets now resumes from the last committed cursor |
| **Everything else** | a genuinely poisonous change | isolate and charge — see [06](06-cleanup-and-reclaim.md) |

The halting class deserves emphasis: **failing that way pauses the definitions
the failure reaches, not the instance**. Every key reproduces it, so the
page can never drain as it stands; instead the drain pauses a closure and retries
the page without it:

- for a key error, every definition that reads the table (as its source or as
  a `JOIN`'s joined table);
- for a hop bound outside a cycle, the readers of the table the wave ran away
  through — not the definition that wrote it; inside a cycle, every member;
- for an aggregate the group basis can't apply, the definition that writes that
  target;
- for a refused read or write, found from the catalog as the drain's
  own role, since Postgres's message names no key and only a bare table: the
  readers of each table they read that the role can't (`SELECT`, or policies
  that apply to it), and the writer of each target it can't write. The
  page's retries, and the isolation probes they run, then skip every table no
  unfrozen definition reads, as for a table whose key can't be used;
- and, in every case, everything downstream of those, so no hop target goes
  quietly stale.

Each is left `paused` with a `capture_failures` row of `kind` `halt` naming the
table and the error, which `status` and `definitions()` surface. The page then
commits without the paused definitions' shares, its segments retire, and every
other definition keeps converging. Nothing is silently skipped: a paused
definition is visibly stale until `RESUME TRANSFORM` rebuilds it from its
sources. One halt is one episode — one error line, and one increment of the
halting-stop counter (count plus last reason), so "halted" and "slow" stay
distinguishable. Resuming while the cause persists halts it again as a new
episode, and a closure's members can be resumed in any order. A halt that pauses
nothing because a peer already paused the closure retries the page once. One
that still pauses nothing (a refused read or write the catalog can't pin on a
table, [observability — A halting failure](../observability.md#a-halting-failure))
surfaces the error and records the page as a drain holdup (ADR-0003's
retry policy), which `status` reports as `drain_failure` on the definitions
reading its tables, and the worker re-claims the page at the poll interval
under a collapsed warning.

## What this stage rests on

The numbered rules (I0 to I8, R1 to R9) are indexed, with their pins, in
[invariants and pins](08-invariants-and-pins.md). The properties specific to
this stage:

- **The claim is an optimization; the fence plus the atomic apply ∪ mark are the
  correctness mechanism.** A patch that makes correctness depend on claim
  exclusivity is wrong.
- **The claimed batch is immutable.** Every producer writes to the *active*
  batch, including a worker doing downstream propagation.
- **Apply and its claim ending are one commit**, per claimed bucket set and
  page: the cursor advance on an earlier page, the drained mark on the last.
  Splitting them reintroduces double-counting on the non-idempotent delta path.
- **A row's bucket is a total function of the row and its batch** — no row in
  two buckets, none in zero.
- **The fold's four rules are individually load-bearing.**
- **Recompute reads committed current state and is deterministic.** A written
  value is never *wrong* — it is a deterministic function of the state that was
  read — only possibly *superseded*, and a later batch guarantees the superseding
  recompute runs. Parallelism costs some redundant recomputes, never a wrong
  final value. "Later" means later to *commit*, not later in `seg_seq`: for an
  absolute write, I2 is what makes that true.
- **A non-commutative write commits only if its basis is still current** (I2),
  checked under a lock that serializes every Phase 3 for that key. A new write path must
  either commute (deltas), check its basis, or be serialized some other way
  (the truncate barrier, R9). A ledger entry or a group records its
  basis, and every change to it is checked against it, so a group's
  increments stay exactly-once. See the
  classification table under
  [the 1-1 ledger](#absolute-writes-do-not-commute-the-1-1-ledger).
- **No lock wait holds a snapshot open, and DDL on a user table never blocks
  a writer** (I7, I6): see the two sections on
  [lock waits](#no-lock-wait-holds-a-snapshot-open-adr-0002-i7) and
  [user-table DDL](#ddl-on-a-user-table-never-blocks-a-writer-adr-0002-i6).
