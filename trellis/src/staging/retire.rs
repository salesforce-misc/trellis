//! Retirement: freeing a `drained` segment's ring slot for reuse (stage 06's
//! cleanup half; quarantine is stage 06's other half):
//! docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch.
//!
//! **The guarantee: no cleanup step can retire un-applied work.** Every
//! removal is gated on a proof that nobody can still need it — the four
//! conditions in [`RETIRE_CANDIDATES_SQL`] below.
//!
//! [`retire_drained_segments`] is the retirement pass, run by
//! [`crate::client`]'s maintenance loop and as `seal_if_active_nonempty`'s
//! one `RingFull` retry
//! (docs/staging-and-claiming/06-cleanup-and-reclaim.md#who-runs-the-sweeps).
//!
//! [`collect_tombstones`] is the ledgers' half of the same cleanup:
//! a tombstone is only needed while an older change to its key can
//! still arrive, and the drained prefix says when none can. It collects the
//! group basis's zero groups by the same prefix, and a `JOIN`'s zero `T`
//! groups, which have no basis, whatever the prefix
//! ([`collect_zero_groups`], ADR-0002 R4).

use tokio_postgres::Client;
use tokio_postgres::types::Type;

use super::append::ring_table_name;
use super::error::StagingError;
use crate::defs::join_one_to_one::HiddenTable;
use crate::pool::quote_ident;

/// The four eligibility conditions, as one query, ordered oldest-`seg_seq`
/// first: skipping *s* and retiring *s+1* is safe (it leaves *s* for the next
/// pass), and oldest-first makes that the exception.
///
/// 1. `seal_step2 is not null` — the successor has sealed, closing this
///    batch's own fence boundary.
/// 2. `pg_snapshot_xmin(pg_current_snapshot()) > seal_step2` — every
///    transaction that could still be writing into this batch's slot has
///    finished. `seal_step2` is a plain `xid8` (the successor's flip
///    transaction), not a snapshot, compared directly against the current
///    snapshot's `xmin` ([`super::seal`]'s `xid8`/`pg_snapshot` family).
/// 3. The successor (`seg_seq + 1`) is also `drained` — written as *no
///    successor row with a state other than `drained`*, so an **absent**
///    successor (already retired) qualifies too.
/// 4. No live row with `seg_seq` less than the successor's is anything but
///    `drained` — a lagging batch anywhere behind the boundary makes every
///    candidate ineligible, not just its own slot.
pub(super) const RETIRE_CANDIDATES_SQL: &str = "\
    select seg_seq, ring_slot from segments s \
    where s.state = 'drained' \
      and s.seal_step2 is not null \
      and pg_snapshot_xmin(pg_current_snapshot()) > s.seal_step2 \
      and not exists ( \
          select 1 from segments successor \
          where successor.seg_seq = s.seg_seq + 1 and successor.state <> 'drained' \
      ) \
      and not exists ( \
          select 1 from segments older \
          where older.seg_seq < s.seg_seq + 1 and older.state <> 'drained' \
      ) \
    order by s.seg_seq asc";

/// Retires every eligible `drained` segment: locks its ring slot, deletes
/// the registry row, then truncates the slot — in that exact order, each in
/// its own transaction so one candidate's outcome (retired, skipped, or
/// raced) never blocks another's.
///
/// Returns the `seg_seq`s actually retired this pass. A candidate that a
/// concurrent reclaimer already removed, or a seal already re-seeded under a
/// new `seg_seq`, is silently skipped: the delete decides (`retire_one`).
pub async fn retire_drained_segments(client: &mut Client) -> Result<Vec<i64>, StagingError> {
    count_late_rows(client).await?;
    let candidates: Vec<(i64, i16)> = client
        .query_typed(RETIRE_CANDIDATES_SQL, &[])
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();

    let mut retired = Vec::with_capacity(candidates.len());
    for (seg_seq, ring_slot) in candidates {
        if retire_one(client, seg_seq, ring_slot).await? {
            retired.push(seg_seq);
        }
    }
    Ok(retired)
}

/// A drained segment whose `late_rows` isn't counted yet, though its count
/// can no longer change: every transaction in its fence has finished
/// (`xmin` of the current snapshot is at or above the fence's `xmax`), so no
/// writer can still land a row in its slot. Only a count a reader needs is
/// made, as it reads the slot whole: one whose fence had a transaction in
/// flight (with none, the slot holds no late row) and whose successor hasn't
/// drained (once it has, it applied the late rows). A segment left uncounted
/// keeps `late_rows` NULL.
const LATE_ROWS_CANDIDATES_SQL: &str = "\
    select seg_seq, ring_slot from segments s \
    where s.state = 'drained' and s.late_rows is null \
      and s.fence_snapshot is not null \
      and pg_snapshot_xmin(pg_current_snapshot()) >= pg_snapshot_xmax(s.fence_snapshot) \
      and exists (select 1 from pg_snapshot_xip(s.fence_snapshot)) \
      and exists (select 1 from segments n \
                  where n.seg_seq = s.seg_seq + 1 and n.state <> 'drained') \
    order by s.seg_seq asc";

/// Counts the rows of each drained segment's slot that its fence doesn't
/// show (`segments.late_rows`): the late writers' rows, which its
/// successor's window takes. `self_check` reads a drained slot only while
/// the count is more than 0 (or not yet counted) and the successor hasn't
/// drained. The count is final once [`LATE_ROWS_CANDIDATES_SQL`] holds, so
/// it is made once.
async fn count_late_rows(client: &mut Client) -> Result<(), StagingError> {
    let candidates: Vec<(i64, i16)> = client
        .query_typed(LATE_ROWS_CANDIDATES_SQL, &[])
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    for (seg_seq, ring_slot) in candidates {
        let table = ring_table_name(ring_slot)?;
        crate::fence::execute(
            client,
            &format!(
                "update segments s set late_rows = ( \
                     select count(*) from {table} r \
                     where not pg_visible_in_snapshot(r.row_txid, s.fence_snapshot)) \
                 where s.seg_seq = $1 and s.ring_slot = $2 \
                   and s.state = 'drained' and s.late_rows is null"
            ),
            &[&seg_seq, &ring_slot],
        )
        .await?;
    }
    Ok(())
}

/// One candidate's retire attempt: lock the slot, delete the registry row,
/// truncate (docs/staging-and-claiming/06-cleanup-and-reclaim.md#retiring-a-batch).
///
/// **`NOWAIT`.** A held lock (an in-flight claim reader, or another
/// reclaimer) means skip and retry next tick — a blocking retirement pass
/// would turn a slow drain into a stalled fleet. Lock contention is the one
/// expected failure, told from a genuine error (which propagates) by
/// SQLSTATE `lock_not_available`.
///
/// **`DELETE` before `TRUNCATE`.** The registry delete *is* the reclaim
/// claim, keyed on `(seg_seq, ring_slot, state = 'drained')`. `seg_seq` is
/// monotonic and never reused, so if another reclaimer already removed the
/// row, or a seal re-seeded this slot under a *new* `seg_seq`, the delete
/// matches zero rows and this rolls back **without truncating** — truncating
/// first could destroy a slot a seal had already re-seeded.
///
/// Returns whether this call actually retired the segment.
async fn retire_one(
    client: &mut Client,
    seg_seq: i64,
    ring_slot: i16,
) -> Result<bool, StagingError> {
    let table = ring_table_name(ring_slot)?;
    let txn = crate::fence::begin(client).await?;

    if let Err(err) = txn
        .batch_execute(&format!(
            "lock table {table} in access exclusive mode nowait"
        ))
        .await
    {
        if is_lock_not_available(&err) {
            return Ok(false);
        }
        return Err(err.into());
    }

    let deleted = txn
        .execute(
            "delete from segments where seg_seq = $1 and ring_slot = $2 and state = 'drained'",
            &[&seg_seq, &ring_slot],
        )
        .await?;
    if deleted == 0 {
        // Retired or re-seeded since the candidate scan. Dropping `txn`
        // rolls back — no truncate.
        return Ok(false);
    }

    txn.batch_execute(&format!("truncate {table}")).await?;
    txn.commit().await?;
    Ok(true)
}

/// The highest `seg_seq` at or below which every segment is drained (the
/// *contiguous drained prefix*), and the highest drained `seg_seq`. Segments
/// drain out of order, so the two differ while an older one lags. A retired
/// segment was drained, so the prefix is the segment below the oldest live
/// one that isn't, or the newest segment when none lags (in practice the
/// active one always does).
const DRAINED_PREFIX_SQL: &str = "\
    select coalesce(min(seg_seq) filter (where state <> 'drained') - 1, max(seg_seq)), \
           max(seg_seq) filter (where state = 'drained') \
    from segments";

/// Every ledger table there is, schema-qualified and quoted, with its
/// definition's id and whether a build of the definition stops its GC
/// ([`NOT_BUILDING_SQL`]): a plain 1-1 target's `<target>__ledger` (no), and
/// a 1-1 `JOIN`'s hidden ledgers `R` and each position's `M` (yes;
/// [`crate::defs::join_one_to_one::HiddenTable::every_ledger`], in the catalog schema, as
/// [`hidden_tables_sql`] finds the other hidden tables). A 1-1 target's
/// and a hidden ledger carry the same ordering-state columns, so
/// [`collect_tombstones`] collects them alike.
fn ledger_tables_sql() -> String {
    let names = HiddenTable::every_ledger()
        .iter()
        .map(|table| table.name_sql("d.id"))
        .collect::<Vec<_>>()
        .join(", ");
    format!(
        "\
    select format('%I.%I', n.nspname, c.relname), d.id, false \
    from transform_definitions d \
    join pg_catalog.pg_namespace n on n.nspname = split_part(d.target_table, '.', 1) \
    join pg_catalog.pg_class c on c.relnamespace = n.oid \
     and c.relname = split_part(d.target_table, '.', 2) || $1 \
    union all \
    select format('%I.%I', n.nspname, c.relname), d.id, true \
    from transform_definitions d \
    join pg_catalog.pg_class c on c.relname in ( \
         {names}) \
     and c.relnamespace = (select relnamespace from pg_catalog.pg_class \
                           where oid = 'transform_definitions'::regclass) \
    join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
    order by 1"
    )
}

/// The most tombstones one GC transaction deletes.
const TOMBSTONE_BATCH: i64 = 5_000;

/// The most GC transactions one pass runs per ledger, so a backlog is worked
/// off over several passes rather than holding one up. While a pass may have
/// left one ([`may_leave_backlog`]), the maintenance loop runs the next pass
/// on its next tick, not a housekeeping interval later.
const TOMBSTONE_BATCHES_PER_PASS: usize = 4;

/// Whether a [`collect_tombstones`] pass that collected `collected`
/// tombstones may have stopped at a ledger's per-pass cap with more left.
/// Below the cap, every ledger it reached ran dry (or was skipped on a lock,
/// a build or a missing index, which waiting out does not change). At or
/// above it, one may not have, so the caller runs another pass soon: with
/// the cap at 20,000 a ledger and passes 5 s apart, collection would top out
/// at 4,000 tombstones a second per ledger, under a delete-heavy write rate.
pub(crate) fn may_leave_backlog(collected: u64) -> bool {
    collected >= TOMBSTONE_BATCH as u64 * TOMBSTONE_BATCHES_PER_PASS as u64
}

/// Deletes the tombstones no change can still need: in every
/// ledger, each `__tombstone` entry whose `__applied_seg` is at or below the
/// contiguous drained prefix `P` ([`DRAINED_PREFIX_SQL`]), and then the
/// group-basis aggregates' zero groups and the `JOIN`s' zero `P` and `M`
/// cells through `P`, and the `JOIN`s' zero `T` groups
/// ([`collect_zero_groups`]).
/// Returns how many of both went.
///
/// **Why it's sound.** A tombstone exists so that an older change to its key,
/// arriving after the delete, is skipped (ADR-0002 I2 and I4); once one is
/// collected, such a change would apply to a fresh entry and bring the row
/// back. None can arrive. Capture is by trigger, so a same-key predecessor
/// of the delete committed before the delete's trigger ran: every snapshot
/// that sees the delete sees it too. A batch is the rows its fence sees and
/// its predecessor's fence doesn't (`seal::fenced_window`), so the
/// predecessor is in the delete's batch or an earlier one, and `applied_seg`
/// is at least the delete's batch (a page writes the highest `seg_seq` it
/// drains, never lowering it). Only a write that leaves an entry a tombstone
/// stamps it, which is enough whatever the entry carried while it was live
/// (`defs::ledger::tombstone_seg_sql`). At or below `P` every batch is drained: the
/// predecessor has already been applied, or skipped. The highest drained
/// segment is not enough, since an older one may still lag (the
/// `early_tombstone_gc` plant).
///
/// A tombstone written by a Re-derive has a `basis` that the collection
/// forgets, so its `applied_seg` must outlast every change the basis saw,
/// not only the batches its writer drained. A Re-derive's read is live: a
/// page draining an old batch can see a later batch's delete. Once that
/// delete is refused (the basis saw it), nothing else would put the
/// tombstone back, and an older change still pending in a batch between
/// the two would apply to a fresh entry and bring the key back. So
/// every Re-derive stamps at least the newest segment its read's snapshot
/// sees, and every change the snapshot saw is in that segment or an earlier
/// one. A page's Re-derive reads that segment with its rows
/// (`super::one_to_one_ledger::read_rows`), a build chunk in its one
/// statement, and the direct Re-derives stamp the latest segment there is.
///
/// **Against a build.** A 1-1 `JOIN`'s hidden ledgers are skipped while
/// their definition is under a build ([`NOT_BUILDING_SQL`]): its build
/// chunk's insert of `R` entries needs the tombstones written since its
/// read's snapshot. A plain 1-1 target's ledger is collected during its
/// build: its chunks lock their entries before they read, as a page's
/// Re-derive does (see "Against a page").
///
/// **Against a page.** Each batch is a short transaction of its own. It
/// takes the ledger's `ROW EXCLUSIVE` lock `NOWAIT`, so a build or drop of
/// the ledger (or of its definition) makes this pass skip it rather than
/// wait. It skips the entries a page has locked, so it never waits on one,
/// and each delete re-checks its predicate on the row it locks: an entry a
/// page has just revived is no longer a tombstone. A delete that lands
/// between a page's placeholder insert and its lock fails the page's entry
/// lock with a transient error, and the page retries
/// (`one_to_one_ledger::lock_entries`).
pub async fn collect_tombstones(client: &mut Client) -> Result<u64, StagingError> {
    let row = client.query_typed_one(DRAINED_PREFIX_SQL, &[]).await?;
    let prefix: Option<i64> = row.get(0);
    #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_variables))]
    let highest_drained: Option<i64> = row.get(1);
    let Some(through) = prefix else {
        return Ok(0);
    };
    // Planted bug: collect through the highest drained segment, not
    // the contiguous drained prefix. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let through = match highest_drained {
        Some(highest)
            if crate::plant::fires(crate::plant::Plant::EarlyTombstoneGc, highest > through) =>
        {
            highest
        }
        _ => through,
    };

    let ledgers: Vec<(String, i64, bool)> = client
        .query_typed(
            &ledger_tables_sql(),
            &[(&crate::defs::ledger::LEDGER_SUFFIX, Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    let mut collected = 0;
    for (ledger, definition_id, build_stops_gc) in &ledgers {
        let sql = collect_statement(ledger);
        for _ in 0..TOMBSTONE_BATCHES_PER_PASS {
            let txn = crate::fence::begin(client).await?;
            if let Err(err) = txn
                .batch_execute(&format!(
                    "lock table {ledger} in row exclusive mode nowait; {GC_PLAN_SETTINGS}"
                ))
                .await
            {
                if is_lock_not_available(&err) || is_undefined_table(&err) {
                    break;
                }
                return Err(err.into());
            }
            if *build_stops_gc {
                match txn.query_opt(NOT_BUILDING_SQL, &[definition_id]).await {
                    Ok(Some(_)) => {}
                    Ok(None) => break,
                    Err(err) if is_lock_not_available(&err) => break,
                    Err(err) => return Err(err.into()),
                }
            }
            let indexed: bool = txn
                .query_one(
                    TOMBSTONE_INDEX_SQL,
                    &[&ledger.as_str(), &TOMBSTONE_INDEX_PREDICATE],
                )
                .await?
                .get(0);
            if !indexed {
                break;
            }
            let deleted = txn.execute(&sql, &[&through, &TOMBSTONE_BATCH]).await?;
            txn.commit().await?;
            collected += deleted;
            if deleted < TOMBSTONE_BATCH as u64 {
                break;
            }
        }
    }
    collected += collect_zero_groups(client, through).await?;
    Ok(collected)
}

/// Every table holding zero groups: each group-basis aggregate's hidden
/// table (`super::group_basis::hidden_table_name`) and each `JOIN`'s `P`,
/// `M` and `T` (`crate::defs::join::HiddenTable`), schema-qualified and
/// quoted, with the quoted key columns of its zero-group index, or `NULL`
/// while it has none valid, whether it has a basis column (`T` has
/// none), whether it has its extremes' basis (`__xbasis`: an aggregate
/// with `MIN`/`MAX`), its definition's id, and whether it is a plain
/// aggregate's. A `JOIN`'s `J` rows are never collected (ADR-0019).
fn hidden_tables_sql() -> String {
    use crate::defs::join::HiddenTable;
    format!(
        "select format('%I.%I', n.nspname, c.relname), \
                (select string_agg(format('%I', a.attname), ', ' order by k.ord) \
                 from pg_catalog.pg_index i \
                 cross join unnest(i.indkey::int2[]) with ordinality as k(attnum, ord) \
                 join pg_catalog.pg_attribute a \
                   on a.attrelid = i.indrelid and a.attnum = k.attnum \
                 where i.indrelid = c.oid and i.indisvalid and i.indpred is not null), \
                exists (select 1 from pg_catalog.pg_attribute a \
                        where a.attrelid = c.oid and a.attname = '__basis' \
                          and not a.attisdropped), \
                exists (select 1 from pg_catalog.pg_attribute a \
                        where a.attrelid = c.oid and a.attname = '__xbasis' \
                          and not a.attisdropped), \
                d.id, c.relname = {agg} \
         from transform_definitions d \
         join pg_catalog.pg_class c on c.relname in ({agg}, {p}, {m}, {t}) \
          and c.relnamespace = (select relnamespace from pg_catalog.pg_class \
                                where oid = 'transform_definitions'::regclass) \
         join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
         order by d.id, c.relname",
        agg = super::group_basis::hidden_table_name_sql("d.id"),
        p = HiddenTable::FromPartials.name_sql("d.id"),
        m = HiddenTable::JoinedPartials.name_sql("d.id"),
        t = HiddenTable::TargetPartials.name_sql("d.id"),
    )
}

/// Deletes the zero groups of every group-basis aggregate, and the zero
/// cells and groups of every `JOIN`'s `P`, `M` and `T`
/// ([`hidden_tables_sql`]), that no change can still need (ADR-0002 R4):
/// each hidden row whose partials are all zero (`__zero`) and that has no
/// basis, or whose stamp is at or below the contiguous drained prefix
/// `through`. `T` has no basis, so each of its zero groups goes. Returns how
/// many went. Why that is sound:
/// docs/staging-and-claiming/group-basis.md#zero-groups-r4-rx7.
///
/// Batched as [`collect_tombstones`]' ledgers are: each batch is a short
/// transaction that takes the hidden table's `ROW EXCLUSIVE` lock `NOWAIT`
/// (a drop of the definition makes it skip the table), claims its rows
/// `for update skip locked` in key order, so it never waits on a page or a
/// recompute, and runs under [`GC_PLAN_SETTINGS`], so it walks the partial
/// `where __zero` index and its cost is the zero groups it walks.
///
/// **Against a build.** A plain aggregate under a fresh build or a resume is
/// skipped ([`FRESH_BUILD_PENDING_SQL`]), as a ledger under a build is: the
/// build inserts each group that has no hidden row from its own snapshot
/// (`super::group_basis::rebuild`), which is right only if no row a page
/// applied to is removed between that snapshot and the build's commit.
/// Everything else is collected under a build. A rebuild in place, a
/// recompute and a page lock their groups before their snapshot (R1), so
/// one that loses a group to the GC inserts it afresh and writes its own
/// basis. A `JOIN` build holds its keyed cells by `J` alone, so the GC may
/// delete one under its write, which then inserts the cell afresh with its
/// basis (`super::group_basis`'s `join_build_sql`).
async fn collect_zero_groups(client: &mut Client, through: i64) -> Result<u64, StagingError> {
    let tables: Vec<ZeroGroupTable> = client
        .query(&hidden_tables_sql(), &[])
        .await?
        .into_iter()
        .map(|row| ZeroGroupTable {
            hidden: row.get(0),
            group_cols: row.get(1),
            basis: row.get(2),
            xbasis: row.get(3),
            definition_id: row.get(4),
            aggregate: row.get(5),
        })
        .collect();
    let mut collected = 0;
    for table in &tables {
        let ZeroGroupTable {
            hidden,
            group_cols,
            basis,
            xbasis,
            ..
        } = table;
        let Some(group_cols) = group_cols else {
            continue;
        };
        let sql = super::group_basis::collect_zero_groups_sql(hidden, group_cols, *basis, *xbasis);
        for _ in 0..TOMBSTONE_BATCHES_PER_PASS {
            let txn = crate::fence::begin(client).await?;
            if let Err(err) = txn
                .batch_execute(&format!(
                    "lock table {hidden} in row exclusive mode nowait; {GC_PLAN_SETTINGS}"
                ))
                .await
            {
                if is_lock_not_available(&err) || is_undefined_table(&err) {
                    break;
                }
                return Err(err.into());
            }
            if table.aggregate {
                match txn
                    .execute(DEFINITION_KEY_SHARE_SQL, &[&table.definition_id])
                    .await
                {
                    Ok(_) => {}
                    Err(err) if is_lock_not_available(&err) => break,
                    Err(err) => return Err(err.into()),
                }
                let building: bool = txn
                    .query_one(
                        FRESH_BUILD_PENDING_SQL,
                        &[&table.definition_id, &crate::defs::chunk_queue::KIND_PLAN],
                    )
                    .await?
                    .get(0);
                // Planted bug: collect under a fresh build. See `crate::plant`.
                #[cfg(any(test, feature = "test-util"))]
                let building =
                    building && !crate::plant::fires(crate::plant::Plant::GbGcIgnoresBuild, true);
                if building {
                    break;
                }
            }
            // Planted bug: collect every zero group, whatever its
            // basis and stamp. See `crate::plant`.
            #[cfg(any(test, feature = "test-util"))]
            if *basis && crate::plant::visit(crate::plant::Plant::GbEarlyZeroGc) {
                let row = txn
                    .query_one(
                        &planted_collect_every_zero_group_sql(hidden, group_cols),
                        &[&TOMBSTONE_BATCH, &through],
                    )
                    .await?;
                let (deleted, early): (i64, i64) = (row.get(0), row.get(1));
                crate::plant::fires(crate::plant::Plant::GbEarlyZeroGc, early > 0);
                txn.commit().await?;
                collected += deleted as u64;
                if deleted < TOMBSTONE_BATCH {
                    break;
                }
                continue;
            }
            let deleted = if *basis {
                txn.execute(&sql, &[&TOMBSTONE_BATCH, &through]).await?
            } else {
                txn.execute(&sql, &[&TOMBSTONE_BATCH]).await?
            };
            txn.commit().await?;
            collected += deleted;
            if deleted < TOMBSTONE_BATCH as u64 {
                break;
            }
        }
    }
    Ok(collected)
}

/// A table [`collect_zero_groups`] reads, a row of [`hidden_tables_sql`].
struct ZeroGroupTable {
    hidden: String,
    group_cols: Option<String>,
    basis: bool,
    xbasis: bool,
    definition_id: i64,
    aggregate: bool,
}

/// Planted bug `gb_early_zero_gc` (`crate::plant`): one zero-group GC
/// batch on `hidden` that deletes up to `$1` zero groups whatever their basis
/// and stamp, returning how many it deleted and how many of those the real
/// rule keeps (a basis whose stamp is missing or above `$2`).
#[cfg(any(test, feature = "test-util"))]
fn planted_collect_every_zero_group_sql(hidden: &str, group_cols: &str) -> String {
    format!(
        "with d as ( \
             delete from {hidden} where ctid = any(array( \
                 select ctid from {hidden} where __zero \
                 order by {group_cols} limit $1 for update skip locked)) \
             returning __basis is not null and coalesce(__stamp > $2, true) as early \
         ) \
         select count(*), count(*) filter (where early) from d"
    )
}

/// The plan of one zero-group GC batch's statement on the hidden table
/// `hidden` (schema-qualified and quoted) through `through`, as `explain`'s
/// text, under the settings a batch runs it with. For tests of the plan's
/// shape. It deletes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_collect_zero_groups(
    client: &mut Client,
    hidden: &str,
    through: i64,
) -> Result<String, StagingError> {
    let tables = client.query(&hidden_tables_sql(), &[]).await?;
    let row = tables.iter().find(|row| row.get::<_, String>(0) == hidden);
    let group_cols: String = row
        .and_then(|row| row.get::<_, Option<String>>(1))
        .unwrap_or_default();
    let basis = row.is_none_or(|row| row.get::<_, bool>(2));
    let xbasis = row.is_some_and(|row| row.get::<_, bool>(3));
    let sql = format!(
        "explain {}",
        super::group_basis::collect_zero_groups_sql(hidden, &group_cols, basis, xbasis)
    );
    let txn = crate::fence::begin(client).await?;
    txn.batch_execute(GC_PLAN_SETTINGS).await?;
    let rows = if basis {
        txn.query(&sql, &[&TOMBSTONE_BATCH, &through]).await?
    } else {
        txn.query(&sql, &[&TOMBSTONE_BATCH]).await?
    };
    txn.rollback().await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

/// Locks definition `$1`'s row `for key share`, without waiting, and
/// returns it unless the definition is under a build: `backfilling`, or
/// with a Re-derive build a pause or a quarantine froze (`build` set). A
/// GC batch collects nothing from a ledger this returns no row for,
/// and holds the lock until it commits.
///
/// **Why.** A 1-1 `JOIN`'s build chunk inserts the `R` entries of rows that
/// have none from a read in the same statement
/// (`super::join_one_to_one::build`'s `insert_from_read`), whose snapshot
/// is taken before the insert's uniqueness check. That is right only if no
/// Apply has written the key since the snapshot. A tombstone a page wrote
/// since then, and collected before the check, would let the insert write
/// a deleted row live, and nothing would retract it.
///
/// A plain 1-1 target's ledger is never checked here: its build chunk, its
/// field build's chunk and its sweep lock their entries before they read
/// (`super::one_to_one_ledger::lock_entries`, then one statement that takes
/// the snapshot), as a page's Re-derive does beside the GC. A tombstone
/// collected before the lock gets a fresh placeholder and the snapshot sees
/// the delete; one collected between the placeholder insert and the
/// `for update` fails the lock with a transient
/// `ApplyError::LedgerEntryCollected`.
///
/// **Why the lock makes the skip enough.** A build starts by taking the
/// definition's row `for update` (`super::build`'s `start`), which waits
/// for a batch holding this lock, and a chunk's snapshot comes after the
/// start commits. So a batch that collects either committed before the
/// start, and every tombstone it collected predates every chunk's
/// snapshot, or ran its check after the start committed, and skipped. A
/// build is over only once its last chunk has committed: `try_complete`
/// needs every chunk done, and a resume waits on every chunk a worker
/// still holds (`super::quarantine::resume_transform`).
///
/// A build's start doesn't wait long: one batch is a few milliseconds. The
/// tombstones of deletes applied during a build wait for its end, which
/// bounds them by the write rate times the build's length. `nowait`, so a
/// batch skips a definition another transaction holds `for update` rather
/// than queue on it.
const NOT_BUILDING_SQL: &str = "\
    select 1 from transform_definitions \
    where id = $1 and status <> 'backfilling' and build is null \
    for key share nowait";

/// Locks definition `$1`'s row `for key share`, without waiting: a plain
/// aggregate's zero-group GC batch ([`collect_zero_groups`]) holds it until
/// it commits, then reads [`FRESH_BUILD_PENDING_SQL`].
const DEFINITION_KEY_SHARE_SQL: &str = "\
    select 1 from transform_definitions where id = $1 for key share nowait";

/// [`NOT_BUILDING_SQL`] for a plain aggregate's zero groups
/// ([`collect_zero_groups`]): whether definition `$1`'s plan job (`$2`,
/// `chunk_queue::KIND_PLAN`) is pending, which is a fresh build or a
/// resume. A rebuild in place runs as a sweep job alone
/// (`super::build::start_rebuilds`).
///
/// **Why the lock makes the skip enough.** A build's start inserts the plan
/// job in the transaction that takes the definition's row `for update`
/// (`super::build`'s `start`), and the job marks itself done in the
/// transaction of its write. This runs after [`DEFINITION_KEY_SHARE_SQL`],
/// in a snapshot of its own, so a batch either holds the lock before the
/// start takes it, and commits before the write's first snapshot, or sees
/// the start's job and skips until the write's commit. One statement that
/// locked and checked would read the job in the snapshot it took before
/// the lock: a start committing between the two leaves the row's own
/// columns to recheck, not the job.
const FRESH_BUILD_PENDING_SQL: &str = "\
    select exists (select 1 from backfill_chunks \
                   where definition_id = $1 and kind = $2 and not done)";

/// The plan settings a GC batch's statement runs under: no
/// sequential scan and no bitmap scan, so the batch walks the ledger's
/// partial `where __tombstone` index and stops at its `limit`. Its cost is
/// then the tombstones it walks, not the ledger's size.
///
/// Left to itself, the planner seq-scans the ledger whenever it expects many
/// tombstones at or below the prefix: a scan that stops at the batch's
/// `limit` looks cheap. A ledger a build has just filled has no column
/// statistics until `analyze` reaches it, and the planner's defaults then
/// put a sixth of the ledger there (a half for `__tombstone`, a third for
/// `__applied_seg <= $1`). An `analyze` right after a burst of deletes
/// misleads it the same way. That scan reads the whole ledger to find the
/// few tombstones there are: measured at 100M entries (28.6 GB), a 33 s
/// transaction holding `xmin` back for every table, against 65 ms at most
/// under these settings. A bitmap scan would build the bitmap of every
/// collectable tombstone before the `limit` applies.
///
/// The index scan keeps the per-row re-check: the inner select locks its
/// rows, so the planner keeps the index's predicate as a filter for
/// read committed's re-check of a row updated under it.
///
/// The planner can only keep to that plan while the index exists, so a
/// batch first checks it does ([`TOMBSTONE_INDEX_SQL`]). The settings are
/// `set local`, and only that check and the statement run in the batch's
/// transaction, which commits right after the statement, or rolls back
/// when the lock, the check or the statement stops it. Nothing else plans
/// under them.
const GC_PLAN_SETTINGS: &str = "set local enable_seqscan = off; set local enable_bitmapscan = off";

/// Whether the ledger `$1` has its partial tombstone index (the one whose
/// predicate is `$2`, [`TOMBSTONE_INDEX_PREDICATE`]), valid. An aggregate
/// build drops a ledger's indexes for its load and builds them again in a
/// later transaction (`defs::backfill`'s `load_emptied_ledger`). Between
/// the two, the batch's only plan would be a sequential scan of the
/// just-loaded ledger, so it skips the ledger instead. The batch holds the
/// ledger's `ROW EXCLUSIVE` lock when it asks, which conflicts with both
/// `drop index` and `create index`, so the answer holds until it commits.
const TOMBSTONE_INDEX_SQL: &str = "\
    select exists ( \
        select 1 from pg_catalog.pg_index \
        where indrelid = $1::text::regclass and indisvalid \
          and pg_catalog.pg_get_expr(indpred, indrelid) = $2)";

/// The predicate of a ledger's tombstone index, as `pg_get_expr` prints it
/// (`defs::ledger`'s DDL for both kinds of ledger).
const TOMBSTONE_INDEX_PREDICATE: &str = crate::defs::ledger::TOMBSTONE_COLUMN;

/// One GC batch's statement on `ledger`: deletes up to `$2` tombstones
/// whose `applied_seg` is at or below `$1`. Run under [`GC_PLAN_SETTINGS`].
fn collect_statement(ledger: &str) -> String {
    let tombstone = quote_ident(crate::defs::ledger::TOMBSTONE_COLUMN);
    let seg = quote_ident(crate::defs::ledger::APPLIED_SEG_COLUMN);
    format!(
        "delete from {ledger} where ctid = any(array( \
             select ctid from {ledger} where {tombstone} and {seg} <= $1 \
             limit $2 for update skip locked))"
    )
}

/// The plan of one GC batch's statement on `ledger` (schema-qualified and
/// quoted) through `through`, as `explain`'s text, under the settings a
/// batch runs it with. For tests of the plan's shape. It deletes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_collect(
    client: &mut Client,
    ledger: &str,
    through: i64,
) -> Result<String, StagingError> {
    let txn = crate::fence::begin(client).await?;
    txn.batch_execute(GC_PLAN_SETTINGS).await?;
    let rows = txn
        .query(
            &format!("explain {}", collect_statement(ledger)),
            &[&through, &TOMBSTONE_BATCH],
        )
        .await?;
    txn.rollback().await?;
    Ok(rows
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

fn is_undefined_table(err: &tokio_postgres::Error) -> bool {
    err.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE)
}

fn is_lock_not_available(err: &tokio_postgres::Error) -> bool {
    matches!(
        err.code(),
        Some(code) if *code == tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE
    )
}

#[cfg(test)]
mod ledger_tables_tests {
    use super::ledger_tables_sql;

    /// The 1-1 `JOIN` arm names its hidden ledgers, `R` and the `M` of
    /// every position up to the cap, by `HiddenTable::name_sql`, which
    /// renders them as the catalog creates them.
    #[test]
    fn ledger_tables_sql_names_the_hidden_ledgers() {
        assert!(
            ledger_tables_sql().contains(
                "c.relname in ( ('join1_' || d.id || '_r'), ('join1_' || d.id || '_m'), \
             ('join1_' || d.id || '_m2'), ('join1_' || d.id || '_m3'), \
             ('join1_' || d.id || '_m4')) \
             and c.relnamespace"
            ),
            "{}",
            ledger_tables_sql()
        );
    }
}
