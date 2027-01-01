# Known correctness gaps

<!-- Each entry's <a id> is stable: the generative suite names it (generative/src/gaps.rs). Never rename one; a closed entry's anchor goes with it. -->

Trellis keeps each target equal to what its definition computes from its
sources. This page lists every known way a target can end up different from
that **while Trellis reports it healthy**: the definition reads `live` (or is
on its way there), no failure field is set, and `await_converged` returns. If
you find one that isn't here, this page has a bug.

Anything Trellis reports isn't a gap: a refusal at define, a pause with a
`capture_failure`, a held key, a drain holdup, a failing build. Those are
stops, and [operations](operations.md) says what to do about each one. The time
between DDL or a `TRUNCATE` and the next reconcile pass isn't a gap either:
[`live` doesn't cover it](decisions/0002-async-data-flow.md#what-live-promises).
A gap leaves this page when Trellis repairs it, or starts reporting it.

An aggregate keeps each group's partials (its row count and running sums) and
applies each captured change to them as a delta, and a `JOIN` does the same for
each table's partials.
A delta is computed from the change's own images, so a group that missed a
change stays wrong until it's rebuilt: `request_backfill` of the source, or
`PAUSE`/`RESUME`. A later write to the same rows doesn't repair it.

## Summary

Every gap below is silent. "Detected by" says whether `self_check` finds the
wrong rows. It compares every shape of target with a recompute of it in
Postgres, hidden tables included, detects and never repairs
([embedding — `self_check` is a background job](embedding.md#self_check-is-a-background-job),
[ADR-0013](decisions/0013-self-check-production-recompute-audit.md)); `trellis
self-check` runs it from the CLI.

| Gap | Detected by | Ends with |
|---|---|---|
| **Schema changes Trellis can't tell from routine work** | | |
| [A column's values rewritten in place by `ALTER COLUMN TYPE`](#a-columns-values-rewritten-in-place-by-alter-column-type) | `self_check` | [#1654](https://github.com/salesforce-misc/trellis/issues/1654) (study) |
| [An enum label renamed and added again](#an-enum-label-renamed-and-added-again) | `self_check` | documented |
| [A read column's name swapped with another's and back within one pass](#a-read-columns-name-swapped-with-anothers-and-back-within-one-pass) | `self_check` | documented |
| [A read column given a nondeterministic collation](#a-read-column-given-a-nondeterministic-collation) | `self_check` | [#1643](https://github.com/salesforce-misc/trellis/issues/1643) (research) |
| [A `REGEXP_COUNT` column given another collation](#a-regexp_count-column-given-another-collation) | `self_check` | [#1568](https://github.com/salesforce-misc/trellis/issues/1568) |
| **Writes past a unique key** | | |
| [A duplicate in `b` past a deferrable key under `session_replication_role = replica`](#a-duplicate-in-b-past-a-deferrable-key-under-session_replication_role--replica) | `self_check` | documented |
| **Writes capture never sees** | | |
| [Capture disrupted and restored between two passes](#capture-disrupted-and-restored-between-two-passes) | `self_check` | [#1654](https://github.com/salesforce-misc/trellis/issues/1654) (study), otherwise documented |
| [An unlogged source emptied by a crash or failover](#an-unlogged-source-emptied-by-a-crash-or-failover) | `self_check` | [#2569](https://github.com/salesforce-misc/trellis/issues/2569) |
| [A `MERGE` that moves a row to another partition](#a-merge-that-moves-a-row-to-another-partition) | `self_check` | a Postgres fix |
| [A `MERGE` that inserts a row, then updates others](#a-merge-that-inserts-a-row-then-updates-others) | `self_check` | a Postgres minor upgrade |
| [A partitioned source renamed or re-parented and back within one pass](#a-partitioned-source-renamed-or-re-parented-and-back-within-one-pass) | `self_check` | [#1652](https://github.com/salesforce-misc/trellis/issues/1652) |
| [A short-lived leaf beside a `DEFAULT` partition](#a-short-lived-leaf-beside-a-default-partition) | `self_check` | documented |
| [A leaf detached and attached again around a `pg_upgrade`](#a-leaf-detached-and-attached-again-around-a-pg_upgrade) | `self_check` | [#1652](https://github.com/salesforce-misc/trellis/issues/1652) |
| **Changes made outside Trellis to what it owns** | | |
| [Rows written into a target, a hidden table or Trellis's schema](#rows-written-into-a-target-a-hidden-table-or-trelliss-schema) | `self_check`, except a 1-1's ledger and Trellis's schema | documented |
| [Part of the database restored from another point in time](#part-of-the-database-restored-from-another-point-in-time) | `self_check` | documented |
| **Collations in aggregates** | | |
| [An aggregate's `REGEXP_COUNT` over a column with its own collation](#an-aggregates-regexp_count-over-a-column-with-its-own-collation) | `self_check` | [#2583](https://github.com/salesforce-misc/trellis/issues/2583) |
| **Transaction-id age** | | |
| [An old key deleted and re-created under `REPEATABLE READ`](#an-old-key-deleted-and-re-created-under-repeatable-read) | `self_check` | documented |
| **Connections through a pooler** | | |
| [A Trellis process behind a transaction-mode pooler](#a-trellis-process-behind-a-transaction-mode-pooler) | nothing | configuration |
| **Upgrades** | | |
| [An old release's build chunk after the claim](#an-old-releases-build-chunk-after-the-claim) | `self_check` | closed from 0.4.0 on |
| [A source key equal to the truncate marker across the 0.5.0 upgrade](#a-source-key-equal-to-the-truncate-marker-across-the-050-upgrade) | `self_check` | closed from 0.5.0 on |
| [A `char(n)` copy trimmed by 0.4.x, after the upgrade](#a-charn-copy-trimmed-by-04x-after-the-upgrade) | `self_check` | repaired by `request_backfill` |
| **Apply order** | | |
| [A chained aggregate recomputed before its upstream in the same page](#a-chained-aggregate-recomputed-before-its-upstream-in-the-same-page) | `self_check` | [#2544](https://github.com/salesforce-misc/trellis/issues/2544) |
| [A rebuild made while a `TRUNCATE` is still draining](#a-rebuild-made-while-a-truncate-is-still-draining) | `self_check` | [#2567](https://github.com/salesforce-misc/trellis/issues/2567) |

Some gaps need a change made, or made and undone, "within one pass" or
"between two passes". The staging worker runs a reconcile pass every 5 seconds
by default, and none while it's stopped, so a deploy or maintenance can make the
window much longer.

## Preconditions

The guarantee rests on these rules. Most entries below are a way one of them
gets broken without Trellis noticing; the rest are ways Trellis goes wrong
while every rule holds.

* **Only Trellis writes what it owns:** the target tables, the tables it
  keeps beside them, and its own schema (the catalog and the ring). Grant
  application roles `SELECT` on targets and nothing more
  ([recommendations](recommendations.md#application-roles-read-targets-and-nothing-else),
  [ADR-0027](decisions/0027-operating-principles.md), rule 5).
* **Leave the capture triggers and functions alone.** Trellis pauses the
  readers of a table whose capture was changed, but not when the change is
  undone before the next reconcile pass sees it
  ([embedding — What the staging worker needs from the database](embedding.md#what-the-staging-worker-needs-from-the-database)).
* **Restore or upgrade the database as a whole: a physical backup, PITR,
  `pg_upgrade` or a logical dump.** A physical backup and PITR need nothing.
  Let a reconcile pass run between a `pg_upgrade` and any DDL before or after
  it. A logical dump (`pg_dump`, `pg_restore`) pauses every definition until it
  is resumed ([operations](operations.md#runbooks)). Restoring part of the
  database breaks the guarantee.
* **Use logged tables as sources.** Postgres empties an unlogged table on a
  crash, a failover or a physical restore.
* **On a partitioned source, change a partition key with `UPDATE`** (or
  `DELETE` and `INSERT`), not `MERGE`
  ([below](#a-merge-that-moves-a-row-to-another-partition)); rename, move or
  re-parent the source only while its transforms are paused
  ([below](#a-partitioned-source-renamed-or-re-parented-and-back-within-one-pass));
  and let a reconcile pass run between creating or attaching a leaf beside a
  `DEFAULT` partition and removing it
  ([below](#a-short-lived-leaf-beside-a-default-partition)).
* **Run PostgreSQL 15.20, 16.16, 17.12, 18.7 or a later minor** if a `MERGE`
  inserts into and updates a partitioned source
  ([below](#a-merge-that-inserts-a-row-then-updates-others)).
* **Repair after DDL that rewrites a read column's values** in one of the
  shapes [listed below](#a-columns-values-rewritten-in-place-by-alter-column-type).
* **Let another column take a read column's name only while the
  transforms that read it are paused**
  ([below](#a-read-columns-name-swapped-with-anothers-and-back-within-one-pass)).
* **Change a read column to a nondeterministic collation only while the
  transforms that read it are paused**
  ([below](#a-read-column-given-a-nondeterministic-collation)).
* **Repair after a column `REGEXP_COUNT` reads gets another collation, or an
  upgrade changes its collation's letters**
  ([below](#a-regexp_count-column-given-another-collation)). Call it in a 1-1
  transform, not an aggregate, over a column whose collation isn't the
  database's default
  ([below](#an-aggregates-regexp_count-over-a-column-with-its-own-collation)).
* **Run every Trellis process as the one Trellis role**, which owns the
  sources ([recommendations](recommendations.md#one-trellis-role)). A worker
  role that doesn't own a partitioned source misses changes through a new
  partition while the source's readers report `live`.
* **Connect every Trellis process directly or through a session-mode
  pooler**
  ([below](#a-trellis-process-behind-a-transaction-mode-pooler)).
* **Don't write a 1-1 `JOIN`'s joined table (`b`, or the table at any
  position of a star) under `session_replication_role = replica`** when its
  key on its `ON` columns is a deferrable constraint
  ([below](#a-duplicate-in-b-past-a-deferrable-key-under-session_replication_role--replica)).

## Schema changes Trellis can't tell from routine work

The staging worker's reconcile pass compares each captured table's catalog
with what it recorded, and rebuilds or pauses the readers when a read column
changed ([capture drift — What rebuilds, what pauses, and what's
missed](staging-and-claiming/capture-drift.md#what-rebuilds-what-pauses-and-whats-missed)).
These changes look like routine maintenance to it.

<a id="alter-type-rewrite"></a>

### A column's values rewritten in place by `ALTER COLUMN TYPE`

**When:** an `ALTER COLUMN … TYPE … USING` changes the values of a column a
definition reads, in one of the shapes below. On PostgreSQL 15.20, 16.16,
17.12, 18.7 and later minors, only when no column after it is read: those
servers version attributes, so the rewrite also moves each later column's
catalog row, and a read one the window left otherwise alone shows the pass
the rewrite.

```sql
-- A metadata change to the same column between the same two passes, before
-- or after the rewrite:
ALTER TABLE orders ALTER COLUMN amount SET DEFAULT 0;
ALTER TABLE orders ALTER COLUMN amount TYPE integer USING amount * 10;

-- A widening that changes values, of a column no copy Trellis keeps
-- outgrows:
ALTER TABLE orders ALTER COLUMN price TYPE numeric(12,2) USING price * 10;
-- The same to an unconstrained numeric: a SUM or AVG over it keeps
-- running, as its partials count values at any scale.
ALTER TABLE orders ALTER COLUMN price TYPE numeric USING price * 10;
```

or a same-type `USING` rewrite of a column that has:

* a constant default it was added with, on a table no rewrite (`VACUUM
  FULL`, `CLUSTER`, a rewriting `ALTER`) has touched since;
* a compression method or a storage mode set (`SET COMPRESSION`, `SET
  STORAGE`), rewritten for the first time since;
* a non-default collation, rewritten without restating `COLLATE`.

A same-type `USING` rewrite of any column is also missed when no reconcile
pass runs between it and a `pg_upgrade` to PostgreSQL 17 or 18. The pass
compares the column's catalog row, and both versions changed its form.

A widening that outgrows a copy Trellis keeps (`integer` to `bigint` under
`amount AS amount` or `SUM(amount)`) pauses those readers instead, and their
`RESUME` rebuilds them.

**What goes wrong:** the statement rewrites the table without firing a
trigger, so every target reading the column keeps the old values. A 1-1
target's row is repaired by the next write that changes a column it reads in
its source row, unless the column is a key column: the row stays under its
old key, and that write adds one under the new key. An aggregate or `JOIN`
target stays wrong until it's rebuilt.

**Detected by:** `self_check`.

**Repair:** right after the `ALTER`, `request_backfill` the table.

**Ends with:** [#1654](https://github.com/salesforce-misc/trellis/issues/1654),
a false-positive study ([ADR-0027](decisions/0027-operating-principles.md),
rule 3) of signals that would catch these shapes. Event triggers would see
every rewrite but need superuser (rule 1), and logical decoding has the same
blind spot: `pgoutput` never sends a rewrite's rows.

<a id="enum-label-readded"></a>

### An enum label renamed and added again

**When:** a change is staged with an enum label, the label is renamed away
and a new value is added with the old label, and the capture pass can't
pause the readers for the rename before the change is applied, because:

* the renamed value was itself added since the pass before, so the pass has
  no record of its OID and takes it for a new value:

  ```sql
  ALTER TYPE tone ADD VALUE 'x';
  INSERT INTO orders (id, tone) VALUES (2, 'x');
  ALTER TYPE tone RENAME VALUE 'x' TO 'y';
  ALTER TYPE tone ADD VALUE 'x';  -- all before the next pass
  ```

* or the change's transaction was open across the rename and commits only
  after the readers' `RESUME`.

**What goes wrong:** Trellis keeps the staged value as its label text, and
the text now names the new value. An aggregate, a `JOIN`, and a 1-1 beside
either on the same table apply the new value instead of the renamed one, with
no error. Without the re-add, the label fails to cast and the key is held
([capture drift — An enum value relabelled](staging-and-claiming/capture-drift.md#an-enum-value-relabelled)).

**Detected by:** `self_check`.

**Repair:** `request_backfill` the table.

**Ends with:** documented.

<a id="column-name-swap"></a>

### A read column's name swapped with another's and back within one pass

**When:** a column a definition reads is renamed away, another column takes
its name, a write is made, and the names are put back before the next
reconcile pass:

```sql
ALTER TABLE orders RENAME COLUMN amount TO amount_old;
ALTER TABLE orders RENAME COLUMN discount TO amount;
UPDATE orders SET amount = 5 WHERE id = 1;  -- writes the column now named amount
ALTER TABLE orders RENAME COLUMN amount TO discount;
ALTER TABLE orders RENAME COLUMN amount_old TO amount;
```

The other column can also be one added under the read column's name and
dropped again, or a virtual generated column (PostgreSQL 18) renamed onto it
and back. A pass that runs while the other column has the name rebuilds the
readers, as for a column dropped and added again, or, for a virtual column,
pauses them
([capture drift — What rebuilds, what pauses, and what's
missed](staging-and-claiming/capture-drift.md#what-rebuilds-what-pauses-and-whats-missed)).

**What goes wrong:** the capture function finds the columns it images by
name, so while the other column has the name it images that column's values
as the read column's. A virtual column has no value in a transition table: an
insert or a delete fails, and an update stages the read column as `NULL`, or
stages nothing, so its new value is lost. After the names are put back the
read column has its old position, type and default, and only the `xmin` of
its catalog row has moved, as routine work such as `SET STATISTICS` moves it,
so the next pass acts on nothing. The readers stay `live` with the wrong
value. A 1-1 target's row, and a 1-1 `JOIN`'s, is repaired by the next write
that changes a column the definition reads in the row of the table that holds
the column; an aggregate or `JOIN` target stays wrong until it's rebuilt.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the table, or `PAUSE`/`RESUME` the transforms
that read it. To avoid it, let another column take a read column's name only
while the transforms that read the table are paused.

**Ends with:** documented.

<a id="nondeterministic-collation"></a>

### A read column given a nondeterministic collation

**When:** a column a definition reads, other than a key column, changes only
its collation, to a nondeterministic one, while the definition is live:

```sql
CREATE COLLATION ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false);
ALTER TABLE orders ALTER COLUMN status TYPE text COLLATE ci;
```

Define refuses a comparison or a text function over a column with a
nondeterministic collation, and a resume would too. A key column's collation
is checked on every reconcile pass, which pauses its readers. A read column's
type is unchanged, so the pass's retype check doesn't see the change, and the
readers stay `live`.

**What goes wrong:** under the new collation `status = 'open'` also holds for
`'OPEN'`, and not everything Trellis computes follows it:

* A one-table 1-1 target mixes the two. Rows computed after the change compare
  under the new collation, and earlier rows keep their old result. A `WHERE`
  gets membership wrong the same way.
* A 1-1 `JOIN` keeps comparing exactly, after a `request_backfill` too.
* An aggregate, with or without a `JOIN`, compares each captured change
  exactly. A rebuild compares under the new collation, so after a
  `request_backfill` a group can hold a value neither gives.

`STRPOS` splits the same way on PostgreSQL 18. Earlier versions refuse it under
a nondeterministic collation, and every version refuses `REGEXP_COUNT`. Where
it's refused, a one-table 1-1 transform has its changed keys held, which is
reported. An aggregate or 1-1 `JOIN` goes on computing from the exact text, and
its `self_check` fails.

**Detected by:** `self_check`.

**Repair:** change the column back to a deterministic collation, then
`request_backfill` the table. To keep the new collation, take the comparison
out of the definition: `ALTER TRANSFORM` a field of a one-table 1-1, or
`PAUSE`, `DROP TRANSFORM` and define again for a `WHERE`, an aggregate or a
`JOIN`. To avoid it, pause the transforms that read the column before changing
its collation.

**Ends with:** [#1643](https://github.com/salesforce-misc/trellis/issues/1643),
research on detecting a collation change the way a retype is detected.

<a id="regexp-count-recollated"></a>

### A `REGEXP_COUNT` column given another collation

**When:** a column a definition passes to `REGEXP_COUNT` changes to another
deterministic collation that puts some character in other classes
(`[[:alpha:]]`, `\w`):

```sql
-- é was a letter under the old collation, and isn't under "C":
ALTER TABLE reviews ALTER COLUMN body TYPE text COLLATE "C";
```

An upgrade of Postgres, ICU or the system's C library can have the same effect:
PostgreSQL 18's `pg_c_utf8` counts letters that 17's doesn't.

**What goes wrong:** rows computed before the change keep the old count. A 1-1
target's row is repaired by the next write that changes a column it reads. An
aggregate's groups stay wrong. A 1-1 `JOIN` counts over hidden tables that
keep the old collation, so rows written later are wrong too.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the table. A 1-1 `JOIN` needs `PAUSE` and
`RESUME` instead. An aggregate goes wrong again unless the new collation is the
database's default
([below](#an-aggregates-regexp_count-over-a-column-with-its-own-collation)).

**Ends with:** [#1568](https://github.com/salesforce-misc/trellis/issues/1568).

## Writes past a unique key

<a id="deferrable-key-replica-duplicate"></a>

### A duplicate in `b` past a deferrable key under `session_replication_role = replica`

**When:** a 1-1 `JOIN`'s joined table `b`, or the table joined at any position
of a star, has `ON` columns that rest on a `DEFERRABLE` unique constraint, and
a role allowed to set `session_replication_role` (a superuser, or a role
granted `SET` on it) inserts or updates a row of that table under `replica`,
putting a second row on one join key:

```sql
SET session_replication_role = replica;
INSERT INTO b (bid, k) VALUES (9, 10);  -- a second row on k = 10; it commits
```

Postgres checks a deferrable unique constraint with a constraint trigger, at
the end of the statement or, when the check is deferred, at commit. Under
`replica` that trigger doesn't fire, so the duplicate commits and the index
stays valid. A unique key that isn't deferrable rejects it as usual. The
capture triggers are `ENABLE ALWAYS`, so they fire and the write is captured.
The reconcile pass, which pauses the transform when a joined table's unique key
is gone, finds it in place and pauses nothing.

**What goes wrong:** each `a` row on that key at that position joins the
newest of the table's rows on it, where the join gives one row per pair. The
target stays keyed by `a`'s primary key and holds one of them.

**Detected by:** `self_check`, which reports a join key with more than one
live entry in that position's `M`.

**Repair:** remove the duplicate, then `PAUSE` and `RESUME` the transform.

**Ends with:** documented. Only a role that may set `session_replication_role`
can write it.

## Writes capture never sees

<a id="capture-disrupted-between-passes"></a>

### Capture disrupted and restored between two passes

The reconcile pass pauses the readers of a table whose capture triggers or
functions were changed outside Trellis, or that is gone from its name, as
soon as it sees it
([capture drift — Capture changed outside Trellis](staging-and-claiming/capture-drift.md#capture-changed-outside-trellis)).
A trigger disabled and enabled again by name is seen. These aren't:

**When:**

* the table is attached as a partition or inheritance child, or a child is
  created `INHERITS` it, and it's detached or the child dropped again before
  the next pass, with writes through the parent in between:

  ```sql
  BEGIN;
  ALTER TABLE orders_all ATTACH PARTITION orders FOR VALUES FROM (MINVALUE) TO (MAXVALUE);
  UPDATE orders_all SET status = 'archived' WHERE created_at < '2025-01-01';
  ALTER TABLE orders_all DETACH PARTITION orders;
  COMMIT;
  ```

* a capture function is replaced by hand and put back before the next pass;
* capture is disrupted and put back with no pass between that and a
  `pg_upgrade`: the first pass after an upgrade records the triggers it finds;
* a logical-replication subscription gains the table and loses it again
  before the next pass. The apply worker fires no statement trigger.

**What goes wrong:** the writes made in between never reach Trellis. A 1-1
target's row stays wrong until its source row is written again; an aggregate
or `JOIN` target stays wrong until it's rebuilt. A child's rows written
through an inheritance parent are staged as the parent's own, and nothing
removes them.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the table, or `PAUSE`/`RESUME` its readers.

**Ends with:** [#1654](https://github.com/salesforce-misc/trellis/issues/1654)
studies a signal for the attach and inherit shapes. The others are documented:
a replaced function's footprint also moves on routine `GRANT`s and owner
changes, and a `pg_upgrade` leaves nothing to compare.

<a id="unlogged-source-reset"></a>

### An unlogged source emptied by a crash or failover

**When:** a source table, or a leaf of a partitioned source, is `UNLOGGED`
(created so, or `SET UNLOGGED` after define), and Postgres empties it: crash
recovery, an immediate shutdown, a failover to a standby, a restore of a
physical backup or PITR, or a restore of a dump taken with
`--no-unlogged-table-data`.

**What goes wrong:** the reset fires no trigger, so targets keep every row
derived from the old contents, and changes captured before a crash still
apply over the empty table.

**Detected by:** `self_check`.

**Repair:** after any of those events, `request_backfill` each unlogged
source, or the partitioned source an unlogged leaf belongs to. Better, don't
use unlogged tables as sources: define accepts them.

**Ends with:** [#2569](https://github.com/salesforce-misc/trellis/issues/2569).

<a id="merge-moves-partition"></a>

### A `MERGE` that moves a row to another partition

**When:** a `MERGE` whose `UPDATE` action (`WHEN NOT MATCHED BY SOURCE …
UPDATE` included) changes a row's partition. A plain `UPDATE` that moves a
row is unaffected.

**What goes wrong:** a Postgres bug in the transition tables Trellis's
capture reads:

* **15.6+, 16.2+, 17 and 18:** the moved row's images never reach the
  `UPDATE` tables. With only an `UPDATE` action the change is lost. With an
  `INSERT` action but no `DELETE` action the row is counted in both its old
  and new place, and with a `DELETE` action but no `INSERT` action in
  neither. Only a `MERGE` with both is exact.
* **15.0–15.5 and 16.0–16.1:** an `INSERT` or `DELETE` action also puts the
  moved row's new or old image in its own table, so that image is applied
  twice.

**Detected by:** `self_check`.

**Repair:** `PAUSE`/`RESUME` the transforms that read the table, or
`request_backfill` it. To avoid it, change a partition key with `UPDATE`, or
with `DELETE` and `INSERT`.

**Ends with:** a Postgres fix; it's reported upstream.

<a id="merge-inserts-then-updates"></a>

### A `MERGE` that inserts a row, then updates others

**When:** on a PostgreSQL minor before 15.20, 16.16, 17.12 or 18.7, one `MERGE`
on a partitioned source inserts a row and then updates others, even if no row
changes partition. The query plan decides which comes first, so the same
statement can be right one time and wrong the next. A `MERGE` that names a
plain table, or the partition itself, is unaffected.

**What goes wrong:** a Postgres bug (CVE-2026-116312) in the transition tables
Trellis's capture reads: the inserted row stands in for the new image of a row
updated after it. Each such row's new values are lost, and the inserted row is
counted again.

**Detected by:** `self_check`.

**Repair:** upgrade the Postgres minor, then `request_backfill` the table, or
`PAUSE`/`RESUME` the transforms that read it.

**Ends with:** PostgreSQL 15.20, 16.16, 17.12 and 18.7.

<a id="source-rename-roundtrip"></a>

### A partitioned source renamed or re-parented and back within one pass

**When:** before the next reconcile pass, a partitioned source is renamed
away and back (`ALTER TABLE orders RENAME TO orders_old`, then back), moved
to another schema and back, or attached under another partitioned table and
detached again. A pass that sees the source renamed away, moved, or attached
elsewhere pauses its readers, as does a drain that purges its staged changes
while it is away.

**What goes wrong:** capture stages a write only while the source's name
resolves to the root of the tree being written, so every write made in
between is lost, including writes named on the source and its leaves.
Nothing in the catalog differs afterwards.

**Detected by:** `self_check`.

**Repair:** `PAUSE`/`RESUME` the transforms that read the table, or
`request_backfill` it. To avoid it, rename, move or re-parent the source only
while its transforms are paused.

**Ends with:** [#1652](https://github.com/salesforce-misc/trellis/issues/1652).

<a id="default-partition-short-leaf"></a>

### A short-lived leaf beside a `DEFAULT` partition

**When:** a leaf is created or attached beside a `DEFAULT` partition, written
through the parent, and dropped or detached before the next reconcile pass. A
leaf still there at a pass is recorded, and without a `DEFAULT` beside it each
pass's sweep finds the rows it leaves behind.

**What goes wrong:** the removed rows stay counted in their groups. The
`DEFAULT` takes every row its siblings don't, so no group routes to no
partition for the sweep to find.

**Detected by:** `self_check`.

**Repair:** `PAUSE`/`RESUME` the transforms that read the table, or
`request_backfill` it. To avoid it, delete a short-lived leaf's rows through
the parent before removing it, or keep it until a pass has run.

**Ends with:** documented; accepted in the design.

<a id="leaf-reattach-around-upgrade"></a>

### A leaf detached and attached again around a `pg_upgrade`

**When:** a leaf is detached, written while detached, and attached again under
the same parent and bound, with no reconcile pass completing a deep check
between that and a `pg_upgrade`. Outside an upgrade, the pass sees the leaf's
new `pg_inherits` row and corrects it.

**What goes wrong:** a detached leaf's capture stages nothing, and the
upgrade resets every `xmin`, so the pass records the leaf as unchanged. The
groups the missed writes touched stay as they were.

**Detected by:** `self_check`.

**Repair:** `PAUSE`/`RESUME` the transforms that read the table, or
`request_backfill` it. To avoid it, let a pass run after partition
maintenance before an upgrade, and after the upgrade before detaching or
attaching a partition.

**Ends with:** [#1652](https://github.com/salesforce-misc/trellis/issues/1652).

## Changes made outside Trellis to what it owns

<a id="owned-tables-written"></a>

### Rows written into a target, a hidden table or Trellis's schema

**When:** anything but Trellis writes to what it owns:

* `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` or a data load into a target, or
  into a table Trellis keeps beside one: a 1-1 target's `<target>__ledger`,
  an aggregate's `agg_<id>`, a `JOIN`'s `join_<id>_*` tables, or a 1-1
  `JOIN`'s `join1_<id>_*` tables (`R`, every position's `M`, `J`);
* a target dropped and created again by hand with the same columns;
* a trigger or rule on a target (one define created or one it adopted) or on
  one of those tables that changes or drops the rows Trellis writes (a
  `BEFORE` trigger returning another row or `NULL`, or a rule Postgres runs in
  their place), or the table set `UNLOGGED`, which a crash or failover
  empties;
* a target's column re-typed by hand with a modifier that rounds
  (`numeric(10,0)`, `timestamp(0)`), which rounds every later write too;
* another Trellis instance that adopted the target while it was empty
  ([transforms](transforms.md#a-target-whose-name-is-taken)): both write it,
  and either one's `DROP TRANSFORM` drops it;
* DML, DDL or a data load into Trellis's own schema, such as another
  database's catalog rows.

Some hand changes are loud instead: a target dropped, one of its columns
dropped, renamed or re-typed to a type that can't hold the source's values, or
its key constraint dropped fails the next drain or pauses the definition, and
a resume refuses while the target is missing.

**What goes wrong:** Trellis assumes it's the only writer and believes what it
finds. An edited target row stays wrong until its key is recomputed for
another reason, and a truncated target stays empty. Trellis's catalog and
ring are its record of what every target has applied, so it acts on whatever
a change to them says.

**Detected by:** `self_check` reports a target's wrong rows, and a hidden
table's. It doesn't compare a 1-1 target's `__ledger` or Trellis's schema.

**Repair:** first drop a trigger or rule added by hand, or `SET LOGGED`.

* **A column re-typed by hand:** `PAUSE`/`RESUME`, which gives it its type
  back. `request_backfill` rounds again.
* **Two instances on one target:** `PAUSE` and `DROP TRANSFORM` in both, then
  define it again in one.
* **A 1-1 target:** `PAUSE`/`RESUME`, or `request_backfill` of its source,
  repairs rows edited, deleted, added or re-keyed by hand and a truncate: a
  rebuild deletes the target rows no source row backs. A target dropped by
  hand: `DROP TRANSFORM` and define it again.
* **An aggregate target:** `request_backfill` of its source rewrites every
  group of the target and `agg_<id>`, and `PAUSE`/`RESUME` drops and
  recreates `agg_<id>` and rewrites every group, removing a row no source row
  backs.
* **A `JOIN` or 1-1 `JOIN` target:** `PAUSE`/`RESUME` repairs the target's
  rows and every `join_<id>_*` or `join1_<id>_*` table: the resume recreates
  the hidden tables, rebuilds them from every table the definition reads and
  keeps the target, removing a row no source row backs. So does `PAUSE`,
  `DROP TRANSFORM` and define it again. `request_backfill` of any of its
  sources repairs target rows edited by hand, but not a hand edit of a hidden
  table.
* **Trellis's schema:** restore the whole database from a backup taken
  before the change, or `PAUSE`, `DROP TRANSFORM` and define every transform
  again. A target the changed catalog has no definition for is a plain table
  to Trellis: drop it by hand before defining it again.

**Ends with:** documented; it's a rule
([transforms — Target tables are Trellis-owned](transforms.md#target-tables-are-trellis-owned)).

<a id="partial-restore"></a>

### Part of the database restored from another point in time

**When:** a restore rewinds part of what Trellis keeps in step, without the
rest:

* a data-only reload into Trellis's schema;
* the targets alone, their tables recreated or only their data reloaded.

These aren't silent: a `pg_restore` that recreates Trellis's schema pauses every
transform, one that recreates the sources alone pauses their readers, and
`RESUME` repairs both. A data-only reload of a source goes through its capture
triggers.

**What goes wrong:** the catalog, the ring and the targets disagree about
what has been applied. A reload of Trellis's schema loses the changes the ring
held.

**Detected by:** `self_check`, on the targets.

**Repair:** for the targets alone, `PAUSE` and `RESUME` each transform.
Otherwise restore the whole database from one backup, or `PAUSE`, `DROP
TRANSFORM` and define each affected transform again.

**Ends with:** documented.

## Collations in aggregates

<a id="regexp-count-aggregate-collation"></a>

### An aggregate's `REGEXP_COUNT` over a column with its own collation

**When:** an aggregate, with or without a `JOIN`, calls `REGEXP_COUNT` on a
column whose collation isn't the database's default, and the two put some
character in different classes: `SUM(REGEXP_COUNT(body, '[[:alpha:]]'))` over
a `body text COLLATE "C"`, in a database whose default is `C.UTF-8`.

**What goes wrong:** a build counts under the column's collation, and each
captured change under the database's default. A group goes wrong at the first
change to a row that holds such a character.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the table. It lasts until the next such change,
so count in a 1-1 transform, which is right, and aggregate its target.

**Ends with:** [#2583](https://github.com/salesforce-misc/trellis/issues/2583).

## Transaction-id age

<a id="repeatable-read-old-key"></a>

### An old key deleted and re-created under `REPEATABLE READ`

**When:** a source row was written between `2^31` and `2^32` transaction ids
ago (modulo `2^32`). Another session deletes or re-keys it after a
`REPEATABLE READ` or `SERIALIZABLE` transaction took its snapshot. That
transaction then writes the key again and, in a statement with another write
to the same table in it (such as a trigger), either:

* removes the transaction's own version again: deletes or re-keys it, with a
  condition the old row doesn't meet (one that reaches the old row fails
  with a serialization error); or
* writes a version whose `xmin` is past the id `age` counts from, with the
  old row's raw `xmin` between the two. That takes a subtransaction (a
  savepoint or an `EXCEPTION` block), or a call of `age` before the
  transaction's first write.

**What goes wrong:** capture re-reads the live row and keeps the version
nearest the transaction whose `age(xmin)` is not positive, taking it to be
the transaction's own. A frozen row keeps its raw `xmin`, so the deleted
row's `age` has wrapped negative, and that row is still visible in the
snapshot. In the first shape the transaction has no version of its own; in
the second the old row is nearer. The write is imaged with the deleted row's
values.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the table.

**Ends with:** documented. Telling a frozen `xmin` from the transaction's
own needs the frozen bit, which only superuser functions expose.

## Connections through a pooler

<a id="transaction-pooler"></a>

### A Trellis process behind a transaction-mode pooler

**When:** the worker, `migrate` or a calls-only handle connects through a
transaction-mode pooler (such as Supabase port 6543 or Neon's `-pooler`
host). Session-mode and direct connections are fine
([recommendations](recommendations.md#connect-directly-or-through-a-session-mode-pooler)).

**What goes wrong:** the worker's leadership lock is a session lock, so it
can't tell two workers apart when their calls share a pooled backend. Both
stand by, and targets go stale while `status` says `live`. `migrate`'s locks
strand on a pooled backend and break direct processes too.

**Detected by:** nothing.

**Repair:** point Trellis at a direct or session-mode address, stop every
Trellis process, and restart them. Resume anything that paused.

**Ends with:** configuration. Detection is research,
[#2123](https://github.com/salesforce-misc/trellis/issues/2123).

## Upgrades

<a id="pre-claim-build-chunk"></a>

### An old release's build chunk after the claim

**When:** upgrading from a release before 0.4.0, while a build is in
progress ([from a release before 0.4.0](upgrading.md#from-a-release-before-040)).

**What goes wrong:** an old drain thread whose drain made no progress just as
the takeover stops waiting runs one build chunk (a re-derive or a 1-1 `JOIN`
fan-out) after the claim, with the old code against the migrated catalog.
Build chunks commit without a claim check. Into 0.4.0 the chunk writes what
0.4.0 would: its migrations don't change chunk bookkeeping, target layout or
how existing keys are encoded. An old release configured with a heartbeat
interval over 15 seconds can also commit drain pages after the claim: the
takeover counts a claim as live for 20 seconds after its last refresh.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the definition's source.

**Ends with:** closed for every upgrade from 0.4.0 or later: the owner fence
makes a trailing write commit before the claim or roll back.

<a id="truncate-marker-key-across-upgrade"></a>

### A source key equal to the truncate marker across the 0.5.0 upgrade

**When:** a source row's key text equals the ring key of Trellis's truncate
marker, the byte `U+001F` followed by `trellis-truncate-sentinel` (or a
composite key whose first column is empty and whose rest spells
`trellis-truncate-sentinel`). The instance moves between 0.5.0 and an
earlier release while a batch holding that row drains in pages.

**What goes wrong:** 0.5.0 pages that row by its key's route; earlier
releases page it first, with the truncates. The release that takes over
reads the other's page cursor wrong. Upgrading, it applies the row's change
a second time: an aggregate counts it twice, and a 1-1 target ignores the
repeat. Rolling back, it skips the change in every target.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the table.

**Ends with:** closed for every move between 0.5.0 and later releases.

<a id="trimmed-char-copy-across-upgrade"></a>

### A `char(n)` copy trimmed by 0.4.x, after the upgrade

**When:** upgrading from 0.4.x or earlier, with a 1-1 or 1-1 `JOIN`
definition that copies a `char(n)` column
([from a release before 0.5.0](upgrading.md#from-a-release-before-050)).

**What goes wrong:** those releases re-read a key with `::text`, which drops
a `char(n)`'s trailing blanks, and wrote the trimmed text into the target
(and a 1-1 `JOIN`'s `R` and `M` tables). The value is equal under `char(n)`
comparison; a client reading text sees `c3` for `c3      `. The release that
fixes the re-read does not touch rows already written: a key's next change
repairs it, so a key whose source row has not changed since stays trimmed.

**Detected by:** `self_check`.

**Repair:** `request_backfill` the definition's source.

**Ends with:** repaired by that backfill; no new damage from 0.5.0 on.

## Apply order

<a id="chained-aggregate-recomputed-before-upstream"></a>

### A chained aggregate recomputed before its upstream in the same page

**When:** an aggregate reads another definition's target, one drain page
writes both, the page applies the aggregate first, and that page recomputes
one of the aggregate's groups instead of applying a delta (for example, the
group's current `MIN` or `MAX` row goes away). A page applies 1-1 targets,
then aggregates, then `JOIN` targets, by target name within each kind, so an
aggregate over a `JOIN` target always applies first, and an aggregate over
another aggregate does when its name sorts first.

**What goes wrong:** the recompute reads the upstream group without the
page's change to it, but records a basis that counts the page's own
transaction. The page's change for that group is then refused as already
counted. The group stays wrong until its next recompute.

**Detected by:** `self_check`.

**Repair:** `PAUSE TRANSFORM` then `RESUME TRANSFORM` the aggregate.

**Ends with:** [#2544](https://github.com/salesforce-misc/trellis/issues/2544).

<a id="rebuild-over-undrained-truncate"></a>

### A rebuild made while a `TRUNCATE` is still draining

**When:** a table is truncated and, before the truncate has drained, a reader
of the table is rebuilt or corrected by:

* an `ALTER TABLE` whose readers Trellis
  [rebuilds by itself](operations.md#rewrites-that-rebuild-by-themselves);
* partition maintenance after a `TRUNCATE` of the root: `ATTACH PARTITION` of
  a filled table, `TRUNCATE` of a partition loaded since, or, where the root
  has a `DEFAULT` partition, `DETACH PARTITION` or `DROP` of one;
* `request_backfill`;
* a `RESUME` or a new definition, where the table's capture triggers are
  already in place, a newly attached partition's aside. A build that has to
  install or widen them waits for the truncate, so a bulk load that ends with
  `ENABLE TRIGGER ALL` is safe. One that puts the triggers back by name with
  `ENABLE ALWAYS TRIGGER` isn't.

The rebuild must also have read something the ring doesn't carry: values a
rewrite changed, rows capture never staged, or a partition's rows gone. An
idle worker drains a truncate within seconds; a backlog keeps the window
open. A 1-1 `JOIN` isn't affected by a truncate of a joined table.

**What goes wrong:** the truncate clears the rebuilt target. The captured
changes that follow it are applied again and the rest is lost: rows or groups
go missing (the target can end up empty), a removed partition's groups come
back, or an aggregate goes back to the values from before a rewrite.

**Detected by:** `self_check`.

**Repair:** [wait until the truncate has drained](operations.md#runbooks),
then `request_backfill` the table.

**Ends with:** [#2567](https://github.com/salesforce-misc/trellis/issues/2567).

## Repairing a gap

Each entry names its repair.
[Operations — Repair tools](operations.md#repair-tools) says what each tool
fixes, what it costs and its `trellis` command:

* **`request_backfill(source_table)`** (`trellis backfill <table>`) re-reads
  one source table for every definition that reads it, without pausing them.
  It's the cheapest repair when you know which table missed changes.
* **`PAUSE TRANSFORM` then `RESUME TRANSFORM`** rebuilds one definition from
  its sources.
* **`PAUSE`, `DROP TRANSFORM` and define again** builds the target from empty.
  It's the repair when a rebuild keeps something wrong.

If the table was truncated,
[wait until the truncate has drained](operations.md#runbooks) before any of
them: it can clear a repair made ahead of it
([above](#a-rebuild-made-while-a-truncate-is-still-draining)).

## Not gaps

* **Everything Trellis refuses at define, or pauses on when it appears
  later:** a source with neither a primary key nor a `KEY (…)` backed by a
  unique index, row-level security on a role
  Trellis runs as (a policy that allows every row included),
  a logical-replication subscription into a source, a source
  in a hierarchy
  ([transforms — Supported sources and targets](transforms.md#supported-sources-and-targets)),
  and a column renamed, dropped or retyped, a primary key redefined, or
  capture changed outside Trellis
  ([capture drift — What rebuilds, what pauses, and what's missed](staging-and-claiming/capture-drift.md#what-rebuilds-what-pauses-and-whats-missed)).
* **Stops that need you** (a pause, a quarantine, held keys, a drain holdup,
  a failing build): Trellis reports them, and the target stops short instead
  of going wrong ([operations](operations.md)).
* **DML under `session_replication_role = replica`.** The capture triggers
  are `ENABLE ALWAYS`, so they fire. Postgres's deferred unique checks don't
  fire under it, which lets a duplicate into a 1-1 `JOIN`'s joined table, at
  any position
  ([above](#a-duplicate-in-b-past-a-deferrable-key-under-session_replication_role--replica)).
* **Session settings** (`DateStyle`, `TimeZone`, `extra_float_digits`, …).
  Trellis pins them on its connections and in its capture functions
  ([type support — Text rendering](type-support.md#text-rendering)).
* **A `default_transaction_isolation` of `repeatable read` or
  `serializable`.** Trellis's connections use `read committed` whatever the
  setting, and capture works at every level, except for an old key
  ([above](#an-old-key-deleted-and-re-created-under-repeatable-read)).
* **A whole-database physical backup and restore, PITR or `pg_upgrade`.**
  Sources and Trellis's state stay in step, except an unlogged source's data
  after a physical restore or PITR
  ([above](#an-unlogged-source-emptied-by-a-crash-or-failover)), DDL with no
  reconcile pass between it and a `pg_upgrade` ([above](#preconditions)), and a
  `REGEXP_COUNT` whose letters the new version changes
  ([above](#a-regexp_count-column-given-another-collation)).
* **A whole-database logical dump and restore.** The ordering state in the
  dump belongs to the original cluster's WAL and transaction counter, so the
  capture pass pauses every definition, discards the changes staged before it
  and waits for a `RESUME` of each, which resets that state and rebuilds the
  target from the restored source. Nothing is skipped, and nothing applied
  before the pass stays: a drain worker that starts after the restore waits
  for the pass, and the rebuild overwrites what one already running applied
  ([operations](operations.md#runbooks)).
