//! 1-1 targets on the ledger (ADR-0002 invariants I1,
//! I2 and I5).
//!
//! A 1-1 target's ledger (`<target>__ledger`, [`crate::defs::ledger`]) holds
//! one entry per source key with only the ordering state; the target row
//! holds the values
//! (`docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md#the-ledger`).
//! A page settles each 1-1 target's records in four steps
//! (`super::apply::apply_page`, step 3):
//!
//! 1. **Lock** ([`lock_entries`], I5): an entry for every key with no
//!    entry, then every other entry `for update`, sorted by key. A new key's
//!    Apply is settled by its insert, since with no entry I2 is only the
//!    truncate floor; a Re-derive's is a placeholder. A key whose tombstone
//!    the GC collects between the two fails the page transiently.
//! 2. **Re-derive read** ([`read_rows`], I1): the Re-derived keys' source
//!    rows, `pg_current_snapshot()` and the stamp (one past the newest
//!    segment, R5) in one statement, after the lock.
//! 3. **The entries** ([`update_entries`], I2): a Re-derive sets `basis` to
//!    the read's snapshot; an Apply sets `applied_lsn` if I2 holds. Only a
//!    tombstone has its `applied_seg` raised, so an Apply to a live entry can
//!    be HOT ([`schema::tombstone_seg_sql`]). Returns the keys it changed.
//!    A placeholder step 1 inserted that nothing wrote is deleted
//!    ([`drop_placeholders`]): the tombstone GC collects only tombstones.
//! 4. The target rows of exactly those keys are upserted or deleted
//!    (`super::apply::apply_target`), the upsert evaluating the fields over
//!    each key's image or read row (`super::one_to_one_render`).
//!
//! The entry lock is what makes I2's check and the write one step: every
//! writer of a key's target row holds its entry. The Re-derive build's 1-1
//! chunks (`super::build::one_to_one`) write target rows outside a page and
//! lock the entries of the keys they write the same way. A whole build's
//! chunk stamps them as a Re-derive does; a field build's chunk (`ALTER
//! TRANSFORM`, a column resume) rewrites some columns only and leaves them
//! as they are.

use std::collections::{HashMap, HashSet};

use tokio_postgres::Transaction;
use tokio_postgres::types::PgLsn;

use crate::defs::ddl::{self, PrimaryKeyColumn};
use crate::defs::ledger as schema;
use crate::pool::quote_ident;

use super::apply::ApplyError;

/// A 1-1 target's ledger, quoted for SQL text, from the target's qualified
/// identity.
pub(crate) fn ledger_ident(target: &str) -> String {
    ddl::qualified_target_table_ident(&schema::ledger_table_name(target))
}

/// One ordering ledger the functions below work on: the 1-1 target's
/// `<target>__ledger`, or a hidden ledger (a 1-1 `JOIN`'s `R` or `M`,
/// [`crate::defs::join_one_to_one::HiddenTable::ledgers`]). The ledger's ident, its
/// `ledger_truncate_floor` key, its pause label and its definition's build
/// lookup are separate fields, since a hidden ledger shares none of them
/// with its definition's target.
#[derive(Debug, Clone)]
pub(crate) struct LedgerRef {
    /// The ledger table, quoted and qualified, for SQL text.
    pub ident: String,
    /// The `ledger_truncate_floor.target_table` key of the ledger's floor: a
    /// target's qualified identity, or a hidden ledger's quoted ident, as a
    /// `JOIN`'s `P` and `M` floors are keyed.
    pub floor_key: String,
    /// What names the ledger in a pause point and in
    /// [`ApplyError::LedgerEntryCollected`].
    pub label: String,
    /// The definition's target (qualified): the key of its
    /// `transform_definitions` row, which holds the build the build-start
    /// rule reads ([`super::ledger::page_may_predate_build`]).
    pub owner_target: String,
    /// Whether this is a hidden ledger (a 1-1 `JOIN`'s `R` or `M`), which the
    /// `join1_*` plants reach.
    #[cfg_attr(not(any(test, feature = "test-util")), allow(dead_code))]
    pub hidden: bool,
}

impl LedgerRef {
    /// The ledger of the 1-1 target `target` (qualified identity).
    pub(crate) fn of_target(target: &str) -> Self {
        LedgerRef {
            ident: ledger_ident(target),
            floor_key: target.to_string(),
            label: target.to_string(),
            owner_target: target.to_string(),
            hidden: false,
        }
    }

    /// The hidden ledger `table` of definition `id` in `catalog_schema`,
    /// whose target is `owner_target`. A 1-1 `JOIN`'s page and build
    /// (`super::join_one_to_one`) work on its ledgers through it.
    pub(crate) fn hidden(
        catalog_schema: &str,
        id: i64,
        table: crate::defs::join_one_to_one::HiddenTable,
        owner_target: &str,
    ) -> Self {
        let ident = table.qualified(catalog_schema, id);
        LedgerRef {
            floor_key: ident.clone(),
            label: format!("{catalog_schema}.{}", table.name(id)),
            ident,
            owner_target: owner_target.to_string(),
            hidden: true,
        }
    }
}

/// More entries for [`lock_entries`]'s lock statement: `keys`, a query of
/// the entry keys to lock, with its parameters from `$2`. A query of keys
/// rather than a predicate over the locked rows: an `or` beside the
/// statement's own keys would scan the whole ledger.
pub(crate) struct AlsoLock<'a> {
    pub keys: String,
    pub params: Vec<&'a (dyn tokio_postgres::types::ToSql + Sync)>,
}

/// The keys [`lock_entries`] inserted an entry for.
#[derive(Debug, Default)]
pub(crate) struct Inserted {
    /// Every key that had no entry. Its entry is this transaction's own
    /// row, so it is locked already.
    pub keys: HashSet<String>,
    /// The Apply keys among them whose change the insert recorded, as
    /// [`update_entries`] would have: with no entry, I2 holds unless the
    /// change is at or below the truncate floor.
    pub applied: HashSet<String>,
}

/// Locks the entries of `changes`' keys on `ledger`, sorted; see
/// the module doc. A key with no entry gets one: an Apply's records its
/// change (`seg_seq` and the tombstone as [`update_entries`] sets them), and
/// a Re-derive's, or that of an Apply below the truncate floor, is a
/// placeholder, and a Re-derive's `present` is ignored. That spares a new
/// key's entry a second version and a lock. Only the keys that had an entry
/// are then locked `for update`. `predicate` is as for [`update_entries`].
/// `skip_lock` is the `chunk_without_entry_lock` plant's (a build chunk's
/// only): the existing entries are read without the lock.
///
/// `also` adds more entries to the same sorted lock statement: those its
/// query lists (a 1-1 `JOIN` page's fan-out rows, the R-entry rule,
/// `super::join_one_to_one`), which `skip_lock` doesn't leave out.
pub(crate) async fn lock_entries(
    txn: &Transaction<'_>,
    ledger: &LedgerRef,
    changes: &[EntryChange<'_>],
    seg_seq: i64,
    predicate: bool,
    skip_lock: bool,
    also: Option<&AlsoLock<'_>>,
) -> Result<Inserted, ApplyError> {
    let ledger_sql = &ledger.ident;
    let q = |c: &str| quote_ident(c);
    let (key_col, applied, seg, tombstone) = (
        q(schema::KEY_COLUMN),
        q(schema::APPLIED_LSN_COLUMN),
        q(schema::APPLIED_SEG_COLUMN),
        q(schema::TOMBSTONE_COLUMN),
    );
    let keys: Vec<&str> = changes.iter().map(|c| c.key).collect();
    let lsns: Vec<Option<String>> = changes
        .iter()
        .map(|c| c.apply.map(|(lsn, _)| lsn.to_string()))
        .collect();
    let present: Vec<bool> = changes.iter().map(|c| c.present).collect();
    let above_floor = if predicate {
        "not exists (select 1 from fl where v.__lsn <= fl.floor)"
    } else {
        "true"
    };
    // Planted bug: a hidden ledger's page inserts no placeholders, and the
    // entry-count check below is skipped for it, so the page locks the
    // entries there are and takes no lock for a key with none. (With the
    // check, the page would retry forever instead of losing its change.)
    // See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let no_placeholders =
        crate::plant::fires(crate::plant::Plant::Join1NoPlaceholder, ledger.hidden);
    #[cfg(not(any(test, feature = "test-util")))]
    let no_placeholders = false;
    let rows = if no_placeholders || keys.is_empty() {
        Vec::new()
    } else {
        txn.query(
            &format!(
                "with v as ( \
                     select u.__k, u.__lsn::pg_lsn as __lsn, u.__present \
                     from unnest($1::text[], $2::text[], $3::bool[]) as u(__k, __lsn, __present) \
                 ), \
                 fl as (select floor from ledger_truncate_floor where target_table = $4) \
                 insert into {ledger_sql} ({key_col}, {applied}, {seg}, {tombstone}) \
                 select v.__k, case when o.ok then v.__lsn end, \
                        {stamp}, o.ok and not v.__present \
                 from v cross join lateral \
                      (select v.__lsn is not null and {above_floor}) as o(ok) \
                 order by v.__k collate \"C\" \
                 on conflict do nothing \
                 returning {key_col}, {applied} is not null",
                stamp = schema::tombstone_seg_sql(None, "o.ok and not v.__present", "$5::bigint"),
            ),
            &[&keys, &lsns, &present, &ledger.floor_key, &seg_seq],
        )
        .await?
    };
    let mut inserted = Inserted::default();
    for row in rows {
        let key: String = row.get(0);
        if row.get::<_, bool>(1) {
            inserted.applied.insert(key.clone());
        }
        inserted.keys.insert(key);
    }
    // Test-only pause point. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterPlaceholders,
        &ledger.label,
    )
    .await?;
    let existing: Vec<&str> = keys
        .iter()
        .copied()
        .filter(|k| !inserted.keys.contains(*k))
        .collect();
    let existing: Vec<&str> = if skip_lock { Vec::new() } else { existing };
    if let Some(also) = also {
        let sql = format!(
            "select l.{key_col} = any($1::text[]) from {ledger_sql} l \
             where l.{key_col} in (select unnest($1::text[]) union all {}) \
             order by l.{key_col} for update of l",
            also.keys
        );
        let mut params: Vec<&(dyn tokio_postgres::types::ToSql + Sync)> = vec![&existing];
        params.extend(also.params.iter().copied());
        let locked = super::ledger::query_by_entry_key(txn, &sql, &params)
            .await?
            .iter()
            .filter(|row| row.get::<_, bool>(0))
            .count();
        if locked < existing.len() && !no_placeholders {
            return Err(ApplyError::LedgerEntryCollected {
                target: ledger.label.clone(),
            });
        }
    } else if !existing.is_empty() {
        let locked = super::ledger::query_by_entry_key(
            txn,
            &super::ledger::lock_statement(ledger_sql),
            &[&existing],
        )
        .await?
        .len();
        if locked < existing.len() && !no_placeholders {
            return Err(ApplyError::LedgerEntryCollected {
                target: ledger.label.clone(),
            });
        }
    }
    // Test-only pause point. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterEntryLock,
        &ledger.label,
    )
    .await?;
    Ok(inserted)
}

/// What [`read_rows`] read: the rows, by key text, the snapshot, and the
/// stamp: one past the newest segment the snapshot sees.
pub(crate) struct ReadRows {
    pub rows: HashMap<String, String>,
    pub snapshot: String,
    pub seg: i64,
}

/// The Re-derive read: the current source rows of `keys` (each a jsonb
/// object of its `columns` as text, the shape of an Apply's image, keyed by
/// the row's key text), `pg_current_snapshot()` and the stamp
/// ([`super::seal::STAMP_SQL`]), in one statement. A key with no row is
/// absent from the map. `keys` must not be empty.
///
/// **The page's own transaction.** Inside the page, once a later
/// transaction has committed, `pg_current_snapshot()` leaves the page's own
/// xid out of `xip`, so it counts as seen. The read saw only the page's
/// writes made before it, so unless `own_writes_read` (`source_table` is a
/// target whose settle step already ran in the page) the snapshot
/// lists the page's xid as in progress ([`SNAPSHOT_WITHOUT_OWN_XACT_SQL`]):
/// the page's own seam row for the key, from a later write to the source,
/// must apply. When the read did see it, the seam row re-applies the same
/// image at worst.
///
/// **The stamp.** The read is live, so its snapshot sees changes
/// in batches newer than the page's own, and the entries it writes must be
/// stamped with a segment at least as new as every batch holding a change
/// the snapshot saw. Otherwise the tombstone GC
/// (`super::retire::collect_tombstones`) can collect a Re-derive's tombstone
/// while such a batch is still pending: the key's later delete was refused
/// (the snapshot saw it), and the pending batch's older change then applies
/// to a fresh entry and brings the key back. Every change the snapshot sees
/// is in the segment after the newest it sees or an earlier one, as for a
/// build chunk's stamp (`super::build::one_to_one`).
pub(crate) async fn read_rows(
    txn: &Transaction<'_>,
    // Only the pause point below reads it.
    #[cfg_attr(not(any(test, feature = "test-util")), allow(unused_variables))] target: &str,
    source_table: &str,
    pk: &[PrimaryKeyColumn],
    columns: &[String],
    keys: &[&str],
    own_writes_read: bool,
) -> Result<ReadRows, ApplyError> {
    let query = super::apply::live_rows_query(source_table, pk, columns, keys)?;
    let sql = format!(
        "select null::text, {stamp}::text, {snapshot} \
         union all select m.k, m.doc::text, null from ({docs}) m",
        stamp = super::seal::STAMP_SQL,
        snapshot = if own_writes_read {
            "pg_catalog.pg_current_snapshot()::text"
        } else {
            SNAPSHOT_WITHOUT_OWN_XACT_SQL
        },
        docs = query.docs
    );
    let mut rows: HashMap<String, String> = HashMap::new();
    let mut snapshot = String::new();
    let mut seg = 0;
    for row in super::ledger::query_by_entry_key(txn, &sql, &query.params()).await? {
        match row.get::<_, Option<String>>(0) {
            None => {
                seg = row
                    .get::<_, Option<String>>(1)
                    .and_then(|s| s.parse().ok())
                    .unwrap_or(0);
                snapshot = row.get(2);
            }
            Some(key) => {
                rows.insert(key, row.get(1));
            }
        }
    }
    // Test-only pause point, directly after the one
    // read-and-snapshot statement. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        txn,
        super::interleave::PausePoint::AfterRederiveRead,
        target,
    )
    .await?;
    Ok(ReadRows {
        rows,
        snapshot,
        seg,
    })
}

/// `pg_current_snapshot()` as text, with the current transaction's xid, if
/// it has one and the snapshot sees it, added to `xip` (and `xmin` lowered
/// to it if need be): the snapshot as a concurrent reader would take it.
/// `pg_snapshot`'s text form requires `xip` sorted, `xmin <= xip < xmax`.
const SNAPSHOT_WITHOUT_OWN_XACT_SQL: &str = "(select case \
       when x is null or not pg_catalog.pg_visible_in_snapshot(x, s) then s::text \
       else least(pg_catalog.pg_snapshot_xmin(s), x)::text || ':' \
         || pg_catalog.pg_snapshot_xmax(s)::text || ':' \
         || (select pg_catalog.string_agg(v::text, ',' order by v) \
             from (select pg_catalog.pg_snapshot_xip(s) as v union select x) u) end \
     from (select pg_catalog.pg_current_snapshot() as s, \
                  pg_catalog.pg_current_xact_id_if_assigned() as x) c)";

/// One locked key's change to its entry: a Re-derive (`apply` `None`) or an
/// Apply of the change at `(lsn, txid)`. `present` says whether the key has
/// a row after it.
#[derive(Debug)]
pub(crate) struct EntryChange<'a> {
    pub key: &'a str,
    pub apply: Option<(PgLsn, &'a str)>,
    pub present: bool,
}

/// Updates the locked entries of `changes` on `ledger`, an Apply only if
/// I2 holds for it (`super::ledger::apply_predicate`): its transaction is
/// not visible in `basis`, its `lsn` is above `applied_lsn` and above the
/// truncate floor. A refused Apply was already reflected by a Re-derive whose
/// snapshot saw it, or overtaken by a later change. Either kind of change
/// makes a tombstone when the key has no row. `snapshot` is the Re-derive
/// read's, and `seg_seq` the page's latest segment, which a tombstone's
/// `applied_seg` is raised to (or to the read's segment when that is newer,
/// see [`read_rows`]). Returns the keys it changed. `predicate` false is the
/// `stale_one_to_one_write` plant's: every Apply changes its entry.
pub(crate) async fn update_entries(
    txn: &Transaction<'_>,
    ledger: &LedgerRef,
    changes: &[EntryChange<'_>],
    snapshot: Option<&str>,
    seg_seq: i64,
    predicate: bool,
) -> Result<HashSet<String>, ApplyError> {
    if changes.is_empty() {
        return Ok(HashSet::new());
    }
    let keys: Vec<&str> = changes.iter().map(|c| c.key).collect();
    let rederive: Vec<bool> = changes.iter().map(|c| c.apply.is_none()).collect();
    let lsns: Vec<Option<String>> = changes
        .iter()
        .map(|c| c.apply.map(|(lsn, _)| lsn.to_string()))
        .collect();
    let txids: Vec<Option<&str>> = changes.iter().map(|c| c.apply.map(|(_, t)| t)).collect();
    let present: Vec<bool> = changes.iter().map(|c| c.present).collect();
    let rows = super::ledger::query_by_entry_key(
        txn,
        &update_statement(ledger, predicate),
        &[
            &keys,
            &rederive,
            &lsns,
            &txids,
            &present,
            &ledger.floor_key,
            &snapshot,
            &seg_seq,
        ],
    )
    .await?;
    Ok(rows.into_iter().map(|row| row.get(0)).collect())
}

/// [`update_entries`]' statement on `ledger`. Binds `$1` the keys,
/// `$2` the Re-derive flags, `$3` the `lsn`s and `$4` the `row_txid`s (null
/// for a Re-derive), `$5` whether each key has a row after its change, `$6`
/// the ledger's floor key, `$7` the Re-derive read's snapshot and `$8` the page's
/// latest segment. Returns the keys it changed. It reads the ledger only
/// through `$1`'s keys, and runs under
/// `super::ledger::ENTRY_PLAN_SETTINGS`.
fn update_statement(ledger: &LedgerRef, predicate: bool) -> String {
    let q = |c: &str| quote_ident(c);
    let (key, basis, applied, seg, tombstone) = (
        q(schema::KEY_COLUMN),
        q(schema::BASIS_COLUMN),
        q(schema::APPLIED_LSN_COLUMN),
        q(schema::APPLIED_SEG_COLUMN),
        q(schema::TOMBSTONE_COLUMN),
    );
    let predicate = if !predicate {
        "true".to_string()
    } else {
        // Planted bugs: only one of I2's two checks. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        let (no_visibility, no_position) = (
            crate::plant::fires(crate::plant::Plant::Join1LsnOnly, ledger.hidden),
            crate::plant::fires(crate::plant::Plant::Join1VisOnly, ledger.hidden)
                || crate::plant::fires(crate::plant::Plant::I2NoLsn, !ledger.hidden),
        );
        #[cfg(not(any(test, feature = "test-util")))]
        let (no_visibility, no_position) = (false, false);
        if no_visibility || no_position {
            super::ledger::apply_predicate_without(no_visibility, no_position)
        } else {
            super::ledger::apply_predicate()
        }
    };
    format!(
        "with v as ( \
             select u.__k, u.__rederive, u.__lsn::pg_lsn as __lsn, \
                    u.__txid::xid8 as __txid, u.__present \
             from unnest($1::text[], $2::bool[], $3::text[], $4::text[], $5::bool[]) \
                  as u(__k, __rederive, __lsn, __txid, __present) \
         ), \
         fl as (select floor from ledger_truncate_floor where target_table = $6) \
         update {ledger} l set \
             {basis} = case when v.__rederive then $7::text::pg_snapshot else l.{basis} end, \
             {applied} = case when v.__rederive then l.{applied} else v.__lsn end, \
             {seg} = {stamp}, \
             {tombstone} = not v.__present \
         from v \
         where l.{key} = any($1::text[]) and l.{key} = v.__k \
           and (v.__rederive or ({predicate})) \
         returning l.{key}",
        ledger = ledger.ident,
        stamp =
            schema::tombstone_seg_sql(Some(&format!("l.{seg}")), "not v.__present", "$8::bigint"),
    )
}

/// Deletes the placeholders among `keys` on `ledger`: the entries
/// [`lock_entries`] inserted that nothing then wrote. `keys` are the
/// keys whose entry this transaction inserted and neither its insert nor
/// [`update_entries`] changed: an Apply at or below the truncate floor, and
/// a Re-derive the page skipped (re-staged, or a direct writer's row that
/// failed to apply). Such an entry has no `applied_lsn`, no `basis` and
/// no tombstone, so the tombstone GC would never collect it, and I2 treats
/// it as it treats no entry at all, so deleting it changes no later
/// change's outcome. The statement re-checks that state, so it can't delete
/// an entry something wrote. It reads the ledger by key, so it runs under
/// `super::ledger::ENTRY_PLAN_SETTINGS` like the page's other entry
/// statements: left to the planner, a never-analyzed ledger's delete
/// of a few thousand keys is a sequential scan.
pub(crate) async fn drop_placeholders(
    txn: &Transaction<'_>,
    ledger: &LedgerRef,
    keys: &[&str],
) -> Result<(), ApplyError> {
    if keys.is_empty() {
        return Ok(());
    }
    super::ledger::query_by_entry_key(txn, &drop_statement(ledger), &[&keys]).await?;
    Ok(())
}

/// [`drop_placeholders`]' statement on `ledger`. Binds `$1` the
/// keys (`text[]`).
fn drop_statement(ledger: &LedgerRef) -> String {
    let q = |c: &str| quote_ident(c);
    format!(
        "delete from {ledger} where {key} = any($1::text[]) \
           and {applied} is null and {basis} is null and not {tombstone}",
        ledger = ledger.ident,
        key = q(schema::KEY_COLUMN),
        applied = q(schema::APPLIED_LSN_COLUMN),
        basis = q(schema::BASIS_COLUMN),
        tombstone = q(schema::TOMBSTONE_COLUMN),
    )
}

/// The plans of a page's statements that read the 1-1 target `target`'s
/// ledger by entry key, as `explain`'s text, each labelled, under the
/// settings a page runs them with: the entry lock
/// (`super::ledger::lock_statement`), [`update_entries`]' statement and
/// [`drop_placeholders`]' delete, for a page of Applies to `keys`, which
/// already have entries. `target` is the target's qualified identity. For
/// tests of the plans' shape. It locks and writes nothing.
#[cfg(any(test, feature = "internals"))]
pub async fn explain_page(
    pool: &crate::pool::Pool,
    target: &str,
    keys: &[&str],
) -> Result<Vec<(&'static str, String)>, ApplyError> {
    let n = keys.len();
    let ledger = LedgerRef::of_target(target);
    let rederive = vec![false; n];
    let lsns: Vec<Option<String>> = vec![Some("0/10".to_string()); n];
    let txids: Vec<Option<&str>> = vec![Some("100"); n];
    let present = vec![true; n];
    let snapshot: Option<String> = None;
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    let explain = |rows: Vec<tokio_postgres::Row>| {
        rows.iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let lock = explain(
        super::ledger::query_by_entry_key(
            &txn,
            &format!("explain {}", super::ledger::lock_statement(&ledger.ident)),
            &[&keys],
        )
        .await?,
    );
    let update = explain(
        super::ledger::query_by_entry_key(
            &txn,
            &format!("explain {}", update_statement(&ledger, true)),
            &[
                &keys,
                &rederive,
                &lsns,
                &txids,
                &present,
                &ledger.floor_key,
                &snapshot,
                &1_i64,
            ],
        )
        .await?,
    );
    let drop = explain(
        super::ledger::query_by_entry_key(
            &txn,
            &format!("explain {}", drop_statement(&ledger)),
            &[&keys],
        )
        .await?,
    );
    txn.rollback().await?;
    Ok(vec![
        ("entry lock", lock),
        ("entry update", update),
        ("placeholder drop", drop),
    ])
}

/// One batch of a rebuild sweep's walk of the ledger `ledger` (quoted and
/// qualified): up to `scan` entries after `after` in key order, and the live
/// ones among them the build hasn't re-derived, whose `basis` is null
/// (written by an Apply alone) or a snapshot whose `xmax` is not past
/// `bound`: the build's start, or for a 1-1 `JOIN`'s `R` an id past its `M`
/// pass (`super::build::join_one_to_one`). A key quarantined for the
/// definition (its `poison` rows of `source_table` for `target`) is left as
/// it. Returns how many it read, the last key it read, and the stale keys,
/// sorted. A plain 1-1 target's sweep (`super::build::one_to_one::sweep_batch`)
/// and a 1-1 `JOIN`'s stale pass over `R` (`super::build::join_one_to_one`)
/// walk their ledgers through it.
pub(crate) async fn stale_entries(
    txn: &Transaction<'_>,
    ledger: &str,
    bound: &str,
    after: Option<&str>,
    scan: i64,
    source_table: &str,
    target: &str,
) -> Result<(i64, Option<String>, Vec<String>), ApplyError> {
    let started = crate::clock::now();
    let row = txn
        .query_one(
            &stale_entries_statement(ledger, after.is_some()),
            &[&bound, &scan, &after, &source_table, &target],
        )
        .await?;
    crate::metrics::record_build_statement(
        crate::metrics::BuildStatement::ChunkKeys,
        crate::clock::elapsed(started),
    );
    Ok((row.get(0), row.get(1), row.get(2)))
}

/// [`stale_entries`]' statement on `ledger`, from the start or (`after`)
/// after the key `$3`. Binds `$1` the bound, `$2` the batch size, `$3`
/// the key it walks on from (`text`, null from the start), `$4` the source
/// table and `$5` the target.
pub(crate) fn stale_entries_statement(ledger: &str, after: bool) -> String {
    let key = quote_ident(schema::KEY_COLUMN);
    let tombstone = quote_ident(schema::TOMBSTONE_COLUMN);
    let basis = quote_ident(schema::BASIS_COLUMN);
    let after = if after {
        format!("where {key} > $3")
    } else {
        "where $3::text is null".to_string()
    };
    format!(
        "with w as ( \
             select {key} as k, not {tombstone} \
                    and ({basis} is null \
                         or pg_catalog.pg_snapshot_xmax({basis}) <= $1::text::xid8) \
                    as stale \
             from {ledger} {after} order by {key} limit $2 \
         ) \
         select (select count(*) from w), \
                (select k from w order by k desc limit 1), \
                array(select k from w where stale \
                        and not exists (select 1 from poison p \
                                        join transform_definitions d \
                                          on d.id = p.transform_id \
                                        where p.src_table = $4 and p.key = w.k \
                                          and d.target_table = $5) \
                      order by k)"
    )
}

/// Empties `ledger` for a source `TRUNCATE` and raises its
/// truncate floor to `lsn`, the truncate's ring `lsn`. The caller
/// clears the target rows. `lsn` is required: a truncate that raised no
/// floor would let a change from before it apply over it.
pub(crate) async fn truncate(
    txn: &Transaction<'_>,
    ledger: &LedgerRef,
    lsn: PgLsn,
) -> Result<(), ApplyError> {
    txn.batch_execute(&format!("truncate {}", ledger.ident))
        .await?;
    raise_floor(txn, ledger, lsn).await
}

/// Raises `ledger`'s truncate floor to `lsn`, if it is below it.
pub(crate) async fn raise_floor(
    txn: &Transaction<'_>,
    ledger: &LedgerRef,
    lsn: PgLsn,
) -> Result<(), ApplyError> {
    super::ledger::raise_truncate_floor(txn, &ledger.floor_key, lsn).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::defs::join_one_to_one::HiddenTable;

    async fn connect(dsn: &str) -> tokio_postgres::Client {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
    }

    /// Opens a transaction on `client` and assigns it an xid.
    async fn begin_with_xid(client: &tokio_postgres::Client) -> String {
        client.batch_execute("begin").await.expect("begin");
        client
            .query_one("select pg_current_xact_id()::text", &[])
            .await
            .expect("xid")
            .get(0)
    }

    async fn raw_snapshot(client: &tokio_postgres::Client) -> String {
        client
            .query_one("select pg_current_snapshot()::text", &[])
            .await
            .expect("raw snapshot")
            .get(0)
    }

    /// The snapshot [`SNAPSHOT_WITHOUT_OWN_XACT_SQL`] takes on `client`, and
    /// whether it sees each of `xids`.
    async fn snapshot_and_visibility(
        client: &tokio_postgres::Client,
        xids: &[&str],
    ) -> (String, Vec<bool>) {
        let snapshot: String = client
            .query_one(&format!("select {SNAPSHOT_WITHOUT_OWN_XACT_SQL}"), &[])
            .await
            .expect("snapshot")
            .get(0);
        let visible: Option<Vec<bool>> = client
            .query_one(
                "select array_agg(pg_visible_in_snapshot(x::xid8, $1::text::pg_snapshot) \
                 order by o) from unnest($2::text[]) with ordinality u (x, o)",
                &[&snapshot, &xids],
            )
            .await
            .expect("visibility")
            .get(0);
        (snapshot, visible.unwrap_or_default())
    }

    async fn commit(client: &tokio_postgres::Client) {
        client.batch_execute("commit").await.expect("commit");
    }

    fn next(xid: &str) -> u64 {
        xid.parse::<u64>().expect("an xid") + 1
    }

    /// Postgres leaves the current xid out of `pg_current_snapshot()`, so it
    /// counts as seen once a later xid committed. The rewrite lists it as in
    /// progress, sorted among the other running xids, lowering `xmin` when
    /// the current xid is below it. A snapshot that doesn't see it, or a
    /// transaction with no xid, keeps Postgres's snapshot.
    #[tokio::test]
    async fn the_snapshot_without_its_own_transaction_lists_it_as_in_progress() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let [before, own, after, later] = [
            connect(db.dsn()).await,
            connect(db.dsn()).await,
            connect(db.dsn()).await,
            connect(db.dsn()).await,
        ];

        // No xid yet.
        own.batch_execute("begin").await.expect("begin");
        let raw = raw_snapshot(&own).await;
        assert_eq!(snapshot_and_visibility(&own, &[]).await.0, raw);
        commit(&own).await;

        // Running xids below and above the own one, and a later commit.
        let b = begin_with_xid(&before).await;
        let o = begin_with_xid(&own).await;
        let a = begin_with_xid(&after).await;
        let l = begin_with_xid(&later).await;
        commit(&later).await;
        let (snapshot, visible) = snapshot_and_visibility(&own, &[&b, &o, &a, &l]).await;
        assert_eq!(snapshot, format!("{b}:{}:{b},{o},{a}", next(&l)));
        assert_eq!(visible, [false, false, false, true]);
        for c in [&own, &before, &after] {
            commit(c).await;
        }

        // Nothing else running: Postgres's `xmin` is above the own xid.
        let o = begin_with_xid(&own).await;
        let l = begin_with_xid(&later).await;
        commit(&later).await;
        let (snapshot, visible) = snapshot_and_visibility(&own, &[&o, &l]).await;
        assert_eq!(snapshot, format!("{o}:{}:{o}", next(&l)));
        assert_eq!(visible, [false, true]);
        commit(&own).await;

        // Nothing later committed: the snapshot doesn't see the own xid.
        let o = begin_with_xid(&own).await;
        let raw = raw_snapshot(&own).await;
        let (snapshot, visible) = snapshot_and_visibility(&own, &[&o]).await;
        assert_eq!((snapshot, visible), (raw, vec![false]));
        commit(&own).await;
    }

    /// A target's ledger keys everything by the target; a hidden ledger keys
    /// its floor by its own quoted ident and keeps the definition's target
    /// for the build lookup.
    #[test]
    fn a_ledger_ref_separates_ident_floor_label_and_owner() {
        let target = LedgerRef::of_target("public.t");
        assert_eq!(target.ident, ledger_ident("public.t"));
        assert_eq!(
            (&target.floor_key, &target.label, &target.owner_target),
            (
                &"public.t".to_string(),
                &"public.t".to_string(),
                &"public.t".to_string()
            )
        );

        let r = LedgerRef::hidden("trellis", 7, HiddenTable::FromEntries, "public.joined");
        assert_eq!(r.ident, "\"trellis\".\"join1_7_r\"");
        assert_eq!(r.floor_key, r.ident);
        assert_eq!(r.label, "trellis.join1_7_r");
        assert_eq!(r.owner_target, "public.joined");
    }
}
