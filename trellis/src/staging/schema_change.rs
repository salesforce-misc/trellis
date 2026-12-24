//! The drain's side of a schema change, and the capture pass's schema checks.
//!
//! # The marker barrier
//!
//! A capture function that finds a column it images renamed or dropped
//! appends a `schema_changed` marker and images the rows over the columns
//! that are left (docs/staging-and-claiming/capture-drift.md#a-renamed-or-dropped-column).
//! No definition reading a missing column may apply those rows.
//!
//! [`pause_readers`] runs right after a drain's claim commits, before it
//! folds anything. For every claimed segment whose seal found a marker
//! (`segments.has_schema_change`), it reads the markers from the segment's
//! whole fenced window, not only the worker's buckets, and pauses every
//! definition that reads a missing column (`capture::columns::readers_of`).
//! That commits before the drain's compute reads which definitions apply
//! (`catalog::dependents_of`, applying statuses only), so no page of these
//! segments, on this worker or a peer, applies a later row to a paused
//! definition. The ledger path is planned from the same definition list.
//!
//! A marker and the partial images after it come from the same trigger call,
//! in the same transaction and ring slot, so every segment holding such a
//! row holds its marker too. Pausing is idempotent, so peers and retries
//! repeat it harmlessly.
//!
//! The same marker records a capture re-read Postgres refused (`42501`;
//! `capture::sql`, "A refused re-read"), which staged nothing for its
//! statement. For those, [`pause_readers`] halts every reader of the table
//! and everything downstream (`staging::halt`), before the column pauses.
//!
//! # The capture pass
//!
//! The staging worker's reconcile pass pauses for what no write marks,
//! before it regenerates anything: [`pause_readers_of_missing`],
//! [`pause_readers_of_uncapturable`] (a virtual generated column: its image
//! fails an insert or a delete, and reads as `NULL` in an update),
//! [`pause_joins_without_unique_key`], [`pause_readers_of_unbacked_key`],
//! [`pause_readers_of_missing_probe_index`], [`pause_readers_of_retyped`]
//! and [`pause_readers_of_relabelled`].

use std::collections::{BTreeMap, BTreeSet, HashMap};

use tokio_postgres::types::{ToSql, Type};

use tokio_postgres::Client;

use super::apply::ApplyError;
use super::drift_memo::{self, Fingerprints};
use super::pause_message::PauseReason;
use crate::capture::CaptureError;
use crate::capture::columns::{CaptureCatalog, load_catalog_for, read_columns, readers_of};
use crate::capture::install::{Installed, installed};
use crate::defs::catalog::CatalogError;
use crate::defs::join::Position;
use crate::defs::model::StoredStatus;
use crate::defs::{copies, key_types};
use crate::pool::Pool;

/// What one table's markers in a drain's segments say is missing, or what
/// the capture pass found changed.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct Missing {
    columns: BTreeSet<String>,
    key_missing: bool,
    /// The installed capture's key and the table's primary key now, when the
    /// key was redefined with its old columns still there. Only the
    /// capture pass sees this: the functions keep imaging the old key
    /// columns, so no write marks it.
    key_changed: Option<(Vec<String>, Vec<String>)>,
}

impl Missing {
    /// Whether every definition on the table must pause.
    fn whole_table(&self) -> bool {
        self.key_missing || self.key_changed.is_some()
    }
}

/// Pauses every definition a `schema_changed` marker in `seg_seqs` names a
/// missing column of (see the module doc). A no-op, costing one indexed
/// read, when no segment's seal found a marker.
pub(crate) async fn pause_readers(pool: &Pool, seg_seqs: &[i64]) -> Result<(), ApplyError> {
    let mut client = pool.get().await?;
    let marked: Vec<i64> = client
        .query(
            "select seg_seq from segments \
             where seg_seq = any($1) and has_schema_change order by seg_seq",
            &[&seg_seqs],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    if marked.is_empty() {
        return Ok(());
    }

    let mut by_table: BTreeMap<String, Missing> = BTreeMap::new();
    // The refusals a refused re-read's marker records, by table.
    let mut refused: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    for seg_seq in marked {
        // Read-only, so unfenced: a transaction only so that a pinned plan
        // (`seal::with_window_plan`) ends with it.
        let txn = crate::fence::build_pooled(&mut client)
            .read_only(true)
            .start()
            .await?;
        let window = super::seal::fenced_window(&*txn, seg_seq, "src_table, op, new_image").await?;
        let sql = format!(
            "select w.src_table, \
                    coalesce(array_agg(distinct m.c) filter (where m.c is not null), '{{}}'), \
                    coalesce(bool_or((w.new_image ->> 'key_missing')::boolean), false), \
                    coalesce(array_agg(distinct 'role ' || (w.new_image ->> 'role') || ': ' \
                        || (w.new_image ->> 'refused')) \
                        filter (where w.new_image ? 'refused'), '{{}}') \
             from ({}) w \
             left join lateral jsonb_array_elements_text(w.new_image -> 'missing') as m(c) \
               on true \
             where w.op = '{op}' \
             group by w.src_table",
            window.sql,
            op = crate::capture::sql::SCHEMA_CHANGED_OP,
        );
        let param_refs: Vec<&(dyn ToSql + Sync)> = window
            .params
            .iter()
            .map(|p| p as &(dyn ToSql + Sync))
            .collect();
        let rows = super::seal::with_window_plan(&*txn, &window, async || {
            Ok(txn.query(&sql, &param_refs).await?)
        })
        .await?;
        txn.commit().await?;
        for row in rows {
            let table: String = row.get(0);
            let columns: Vec<String> = row.get(1);
            let key_missing: bool = row.get(2);
            let refusals: Vec<String> = row.get(3);
            if !refusals.is_empty() {
                refused.entry(table.clone()).or_default().extend(refusals);
            }
            if columns.is_empty() && !key_missing {
                continue;
            }
            let missing = by_table.entry(table).or_default();
            missing.columns.extend(columns);
            missing.key_missing |= key_missing;
        }
    }

    // A refused re-read staged nothing for its statement, so its readers
    // halt first, whatever else the markers say.
    for target in super::halt::halt_refused_captures(pool, &refused).await? {
        crate::instance_log::warn!(target = %target, "definition halted: a capture re-read was refused");
    }
    let catalog = load_catalog_for(&**client, pool.floors()).await?;
    pause_marked_readers(&mut client, &catalog, &by_table).await?;
    Ok(())
}

/// [`pause_readers`]'s pauses: every reader of each table in `by_table` of
/// a column it names missing, in one transaction
/// ([`crate::defs::lifecycle::pause_many`]).
async fn pause_marked_readers(
    client: &mut Client,
    catalog: &CaptureCatalog,
    by_table: &BTreeMap<String, Missing>,
) -> Result<(), CatalogError> {
    let mut pauses: Vec<(i64, PauseReason)> = Vec::new();
    for (table, missing) in by_table {
        let readers = readers_of(catalog, table, &missing.columns, missing.whole_table());
        if readers.is_empty() {
            crate::instance_log::info!(
                table = %table,
                columns = ?missing.columns,
                "a captured column was renamed or dropped, but no definition reads it"
            );
            continue;
        }
        pauses.extend(missing_pauses(catalog, table, missing, &readers));
    }
    if pauses.is_empty() {
        return Ok(());
    }
    // One transaction over every table, so its rows are locked in id order
    // across them, not table by table.
    let txn = crate::fence::begin(client).await?;
    log_paused(crate::defs::lifecycle::pause_many(&txn, pauses).await?);
    txn.commit().await?;
    Ok(())
}

/// The drain's side of a redefined primary key: before a page applies
/// anything, compares the key each of `tables`' installed capture records
/// with the table's primary key now. On a mismatch it runs the
/// capture pass's pause for that table ([`pause_readers_of_missing`]), so the
/// page's compute, which reads only applying definitions, applies none of
/// the rows the old functions staged keyed by the old key, and nothing is
/// charged to quarantine for them.
///
/// The installed functions keep imaging the old key until the pass
/// regenerates them, so no write marks the change, and the page would read
/// those rows by the new key: an arity change fails the page, and a
/// same-arity change (`(id)` to `(g)`) reads the wrong rows. The pass pauses
/// the readers too, but only every `reconcile_interval`.
///
/// One catalog read per page: a table with no installed capture (another
/// definition's target, fed by the seam) or no primary key now is skipped.
/// A key column renamed or dropped is the marker's
/// ([`pause_readers`]), and [`pause_readers_of_missing`] names it as such.
pub(crate) async fn pause_readers_of_redefined_keys(
    pool: &Pool,
    tables: &BTreeSet<&str>,
) -> Result<(), ApplyError> {
    if tables.is_empty() {
        return Ok(());
    }
    let schema = pool.schema();
    let mut names: Vec<&str> = Vec::with_capacity(tables.len());
    let mut functions: Vec<String> = Vec::with_capacity(tables.len());
    let mut regclasses: Vec<String> = Vec::with_capacity(tables.len());
    for &table in tables {
        // A synthetic `src_table` (a deferred reverse's) isn't a table name.
        let Ok(function) =
            crate::capture::sql::function_name(table, crate::capture::sql::CaptureEvent::Insert)
        else {
            continue;
        };
        names.push(table);
        functions.push(function);
        regclasses.push(crate::defs::ddl::regclass_arg(table));
    }
    let mut client = pool.get().await?;
    let changed: Vec<String> = client
        .query_typed(
            "select e.t \
             from unnest($2::text[], $3::text[], $4::text[]) as e(t, f, r) \
             join pg_catalog.pg_proc p \
               on p.proname = e.f and p.pronargs = 0 \
              and p.pronamespace = ( \
                  select oid from pg_catalog.pg_namespace where nspname = $1) \
             join pg_catalog.pg_description d \
               on d.objoid = p.oid \
              and d.classoid = 'pg_catalog.pg_proc'::pg_catalog.regclass \
              and d.objsubid = 0 \
              and d.description like '{\"trellis_capture\":1,%' \
             cross join lateral ( \
                 select array( \
                     select a.attname::text \
                     from pg_catalog.pg_index i \
                     cross join unnest(i.indkey) with ordinality as k(n, o) \
                     join pg_catalog.pg_attribute a \
                       on a.attrelid = i.indrelid and a.attnum = k.n \
                     where i.indrelid = pg_catalog.to_regclass(e.r) and i.indisprimary \
                       and k.o <= i.indnkeyatts \
                     order by k.o) as live) l \
             where pg_catalog.cardinality(l.live) > 0 \
               and coalesce((d.description::jsonb ->> 'declared')::boolean, false) is false \
               and l.live is distinct from array( \
                   select pg_catalog.jsonb_array_elements_text( \
                       d.description::jsonb -> 'key'))",
            &[
                (&schema, Type::TEXT),
                (&names, Type::TEXT_ARRAY),
                (&functions, Type::TEXT_ARRAY),
                (&regclasses, Type::TEXT_ARRAY),
            ],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    if changed.is_empty() {
        return Ok(());
    }
    let catalog = load_catalog_for(&**client, pool.floors()).await?;
    for table in changed {
        match pause_readers_of_missing(&mut client, schema, &catalog, &table).await {
            Ok(_) => {}
            Err(CaptureError::Db(err)) => return Err(err.into()),
            Err(CaptureError::Catalog(err)) => return Err(err.into()),
            Err(err) => {
                // The pass reports what it can't read, and pauses then.
                crate::instance_log::warn!(table = %table, error = %err, "could not check a redefined primary key before a drain page; the capture pass will");
            }
        }
    }
    Ok(())
}

/// The pause of each of `readers` of `table` for `missing`, with why
/// ([`crate::defs::lifecycle::pause`]): a reason the
/// capture pass checks again while the definition stays paused.
fn missing_pauses(
    catalog: &CaptureCatalog,
    table: &str,
    missing: &Missing,
    readers: &[i64],
) -> Vec<(i64, PauseReason)> {
    let mut pauses = Vec::with_capacity(readers.len());
    for &id in readers {
        let reason = match &missing.key_changed {
            Some((old, new)) => PauseReason::KeyChanged {
                table: table.to_string(),
                old: old.clone(),
                new: new.clone(),
            },
            None => {
                // The columns this definition reads, or every missing one
                // when it pauses only because the key went.
                let mut columns: Vec<String> = missing
                    .columns
                    .iter()
                    .filter(|c| {
                        readers_of(catalog, table, &BTreeSet::from([(*c).clone()]), false)
                            .contains(&id)
                    })
                    .cloned()
                    .collect();
                if columns.is_empty() {
                    columns = missing.columns.iter().cloned().collect();
                }
                PauseReason::MissingColumns {
                    table: table.to_string(),
                    columns,
                }
            }
        };
        pauses.push((id, reason));
    }
    pauses
}

/// Logs each pause [`crate::defs::lifecycle::pause_many`] says moved its
/// definition to `paused`.
fn log_paused(paused: Vec<(i64, PauseReason)>) {
    for (id, reason) in paused {
        crate::instance_log::warn!(transform_id = id, table = %reason.table(), "definition paused: {reason}");
    }
}

/// A detector's pauses of `table`'s definitions, each for its reason, in one
/// transaction that locks their rows in id order
/// ([`crate::defs::lifecycle::pause_many`]). Returns `true`, the detector's
/// answer once it pauses any: the caller leaves the table for the next pass.
async fn pause_all(
    client: &mut Client,
    pauses: impl IntoIterator<Item = (i64, PauseReason)>,
) -> Result<bool, CaptureError> {
    let txn = crate::fence::begin(client).await?;
    log_paused(crate::defs::lifecycle::pause_many(&txn, pauses).await?);
    txn.commit().await?;
    Ok(true)
}

/// The capture pass's side of a schema change: pauses, before
/// [`crate::capture::columns::capture_spec`] regenerates `table`'s
/// functions, every definition that isn't paused yet and reads a column
/// `table` no longer has. Returns whether it paused any, in which case the
/// caller leaves the table for the next pass, whose catalog no longer counts
/// them.
///
/// "Missing" is what the installed functions image and the table lacks,
/// which is what their next write's marker would name, plus what an active
/// definition reads and the table lacks. Without this, two orderings go
/// wrong:
///
/// - **The pass runs between a rename and the table's next write.** A
///   renamed key column is not missing to `capture_spec`, which reads the
///   current primary key, so it would regenerate the functions keyed by the
///   new name. Every later write then images cleanly, no marker is ever
///   written, and the drain applies rows keyed by a column the definitions
///   don't know, failing every drain.
/// - **A definition resumes, or registers, while a column it reads is
///   missing.** The installed functions don't image the column, so no write
///   marks it; `capture_spec` fails on it every pass, so the table's capture
///   can't change for anyone, and the definition waits for its backfill with
///   nothing on its status.
///
/// It also pauses every definition on the table when its primary key was
/// redefined while the old key columns stayed: the installed
/// functions still image them, so no write marks the change, and
/// `capture_spec` would widen capture to the new key. The drain would then
/// apply rows keyed by columns the definitions' targets aren't keyed by.
///
/// Pausing before a marker does is sound: a pause only ever drops the
/// definition's share, and its resume is the rebuild either way.
pub(crate) async fn pause_readers_of_missing(
    client: &mut Client,
    schema: &str,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    let (attnums, key) = crate::capture::columns::live_columns(&*client, table).await?;
    // No such table: the gone-table check pauses its readers. A table left
    // with no columns at all misses every column its readers read.
    if attnums.is_empty()
        && client
            .query_typed_one(
                "select pg_catalog.to_regclass($1) is null",
                &[(&crate::defs::ddl::regclass_arg(table), Type::TEXT)],
            )
            .await?
            .get::<_, bool>(0)
    {
        return Ok(false);
    }
    let present = |c: &String| attnums.contains_key(c);
    let mut missing = Missing::default();
    if let Installed::Complete { spec, .. } = installed(&*client, schema, table).await? {
        missing.key_missing = !spec.key().iter().all(present);
        // A table with no primary key now fails `capture_spec`, and the
        // pass reports that; the installed functions keep imaging it.
        // A key a resume has re-recorded for the table is every reader's
        // key now (`defs::recorded_keys::decide`): the functions are
        // regenerated over it below, before the resumed reader's rebuild.
        // A table its readers key by a declared `KEY (...)` (ADR-0026) is
        // keyed by it whatever its primary key is: a primary key that
        // changes, or differs from the key, changes nothing for them. Only
        // the index backing the `KEY` matters, which
        // [`pause_readers_of_unbacked_key`] checks.
        let declared = crate::capture::columns::declared_key(catalog, table).is_some();
        if !missing.key_missing
            && !declared
            && !key.is_empty()
            && spec.key() != key.as_slice()
            && crate::defs::recorded_keys::recorded_for(&*client, table)
                .await?
                .as_deref()
                != Some(key.as_slice())
        {
            missing.key_changed = Some((spec.key().to_vec(), key));
        }
        missing
            .columns
            .extend(spec.columns().iter().filter(|c| !present(c)).cloned());
    }
    missing.columns.extend(
        read_columns(catalog, table)
            .columns
            .into_iter()
            .filter(|c| !present(c)),
    );
    if missing.columns.is_empty() && !missing.whole_table() {
        return Ok(false);
    }
    let readers: Vec<i64> = readers_of(catalog, table, &missing.columns, missing.whole_table())
        .into_iter()
        .filter(|id| {
            catalog
                .definitions
                .iter()
                .any(|r| r.id == *id && !r.capture_failed)
        })
        .collect();
    if readers.is_empty() {
        return Ok(false);
    }
    pause_all(client, missing_pauses(catalog, table, &missing, &readers)).await
}

/// The capture pass's check for a column a definition reads that capture
/// can't image: pauses, before [`crate::capture::columns::capture_spec`]
/// regenerates `table`'s functions, every definition that isn't paused for
/// a capture failure yet and reads a column of `table` that is now a
/// virtual generated column (PostgreSQL 18). Returns whether it paused any,
/// as [`pause_readers_of_missing`] does.
///
/// Define refuses such a column (`defs::catalog::reject_virtual_generated_reads`,
/// over the same columns), and no `ALTER` turns a column virtual, but a read
/// column can be dropped and added again as one, or another column renamed
/// onto its name. The functions installed before that image the column from
/// the statement's transition table, which has no value for it, so every
/// insert and delete that reaches the image fails until this pause. An
/// update reads the column as `NULL` on both sides: it stages it so when
/// another imaged column changed, and stages nothing when none did. Either
/// way only the readers of the column miss its value, and this pause stops
/// them, so their resume's rebuild repairs it. A definition that doesn't
/// read the column is left alone.
///
/// A definition only frozen keeps its status but gets the record, as for a
/// missing column; a resume re-validates it as define would, so it is
/// refused while the column is still virtual.
pub(crate) async fn pause_readers_of_uncapturable(
    client: &mut Client,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    let read = read_columns(catalog, table).columns;
    if read.is_empty() {
        return Ok(false);
    }
    let read: Vec<&str> = read.iter().map(String::as_str).collect();
    let virtual_columns: crate::defs::catalog::VirtualColumns = client
        .query_typed(
            &format!(
                "select a.attname::text, {} \
                 from pg_catalog.pg_attribute a \
                 where a.attrelid = pg_catalog.to_regclass($1) \
                   and a.attnum > 0 and not a.attisdropped \
                   and a.attgenerated = 'v' and a.attname::text = any($2)",
                crate::defs::catalog::VIRTUAL_EXPRESSION_SQL
            ),
            &[
                (&crate::defs::ddl::regclass_arg(table), Type::TEXT),
                (&read, Type::TEXT_ARRAY),
            ],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    let pauses = uncapturable_pauses(catalog, table, &virtual_columns);
    if pauses.is_empty() {
        return Ok(false);
    }
    let pauses = pauses.into_iter().map(|pause| {
        (
            pause.id,
            PauseReason::capture_of(table, pause.columns, pause.error),
        )
    });
    pause_all(client, pauses).await
}

/// One definition [`pause_readers_of_uncapturable`] pauses: the columns of
/// the table it reads that capture can't image, and its `capture_failure`.
#[derive(Debug, Clone, PartialEq, Eq)]
struct UncapturablePause {
    id: i64,
    columns: Vec<String>,
    error: String,
}

/// Every definition reading `table` that isn't paused for a capture failure
/// yet and reads one of `virtual_columns` (column to expression), in id
/// order, with what [`pause_readers_of_uncapturable`] records for it.
fn uncapturable_pauses(
    catalog: &CaptureCatalog,
    table: &str,
    virtual_columns: &crate::defs::catalog::VirtualColumns,
) -> Vec<UncapturablePause> {
    if virtual_columns.is_empty() {
        return Vec::new();
    }
    let mut pauses = Vec::new();
    for id in unpaused_readers(catalog, table) {
        let Some(reads) = catalog
            .definitions
            .iter()
            .find(|r| r.id == id)
            .and_then(|r| r.reads(table))
        else {
            continue;
        };
        let columns: Vec<String> = virtual_columns
            .keys()
            .filter(|c| reads.contains(*c))
            .cloned()
            .collect();
        let Some(first) = columns.first() else {
            continue;
        };
        let error = virtual_column_error(table, first, &virtual_columns[first]);
        pauses.push(UncapturablePause { id, columns, error });
    }
    pauses
}

/// The `capture_failure` sentence for a definition paused because `column`
/// of `table`, which it reads, is now a virtual generated column computed
/// by `expression`.
fn virtual_column_error(table: &str, column: &str, expression: &str) -> String {
    format!(
        "{}; this definition reads it, so its capture now leaves it out. Make the column \
         STORED and resume the definition to rebuild it, or drop the definition and define it \
         again with the expression in place of the column",
        crate::defs::catalog::virtual_column_text(table, column, expression)
    )
}

/// The capture pass's re-check of the key every 1-1 `JOIN` rests on: pauses
/// every 1-1 `JOIN` that joins `table` at some position, that isn't paused
/// for a capture failure yet, and whose `ON` columns of `table` at that
/// position no longer contain a unique key of `table` by define's rule
/// ([`crate::defs::join_one_to_one::joined_key_is_unique_at`]). The whole
/// transform pauses, whichever position lost its key. Returns whether it
/// paused any, in which case the caller leaves the table for the next pass.
///
/// Define and `RESUME` refuse such a definition, but dropping an index fires
/// no trigger and changes no column the other checks compare. While the key
/// is gone `table` can take two rows on one join key, where the target holds
/// one row of the pair and the join gives both. The pause comes whether or
/// not a duplicate arrived: the pass reads only the catalog. A swap that
/// drops the old index before the new one exists pauses when a pass lands
/// between the two; one that creates the new index first never does. A
/// resume re-validates the definition as define would, so it is refused
/// until the key is back, and then rebuilds the target, `R` and `M`, staging
/// the rows it rewrites for the target's readers.
///
/// One catalog query per such definition, skipped while `table`'s
/// fingerprint (`drift`, read before any check) and the position's `ON`
/// columns are the ones its last check found the key at
/// ([`drift_memo::key_skippable`]). Runs on the captured tables only: a
/// joined table that is another definition's target is keyed by the key
/// Trellis created it with, which no supported operation drops. `instance`
/// is the capture pass's key for its database and schema.
pub(crate) async fn pause_joins_without_unique_key(
    client: &mut Client,
    instance: &str,
    catalog: &CaptureCatalog,
    drift: &Fingerprints,
    table: &str,
) -> Result<bool, CaptureError> {
    let fingerprint = drift.of(&crate::defs::ddl::regclass_arg(table));
    // Each 1-1 JOIN with `table` at some position, and that position. Define
    // refuses a table joined twice, so a definition has `table` at one
    // position at most.
    let joins: Vec<_> = catalog
        .definitions
        .iter()
        .filter(|r| !r.capture_failed && crate::defs::join::is_one_to_one(&r.def))
        .filter_map(|r| {
            let index = r.joined.iter().position(|joined| joined == table)?;
            Some((r, Position::of_index(index)))
        })
        .collect();
    let ids: Vec<i64> = joins.iter().map(|(r, _)| r.id).collect();
    drift_memo::retain_key_readers(instance, table, &ids);
    let mut gone: Vec<(i64, Vec<String>)> = Vec::new();
    for (reader, position) in joins {
        let on = crate::defs::join_one_to_one::joined_on_columns_at(&reader.def, position);
        let stamp = fingerprint.map(|f| format!("{f}|{}|{on:?}", position.number()));
        if stamp
            .as_deref()
            .is_some_and(|stamp| drift_memo::key_skippable(instance, table, reader.id, stamp))
        {
            continue;
        }
        let unique = crate::defs::join_one_to_one::joined_key_is_unique_at(
            &*client,
            &reader.def,
            position,
            table,
        )
        .await?;
        // The stamp was read before the check, so a change that committed
        // since it was read is checked again next pass.
        drift_memo::record_key(instance, table, reader.id, stamp.filter(|_| unique));
        if !unique {
            gone.push((reader.id, on));
        }
    }
    if gone.is_empty() {
        return Ok(false);
    }
    let pauses = gone.into_iter().map(|(id, on)| {
        let text = unique_key_gone_error(table, &on);
        (id, PauseReason::capture_of(table, on, text))
    });
    pause_all(client, pauses).await
}

/// The `capture_failure` sentence for a 1-1 `JOIN` paused because `table`,
/// its joined table, no longer has a unique key within its `ON` columns
/// `on`.
fn unique_key_gone_error(table: &str, on: &[String]) -> String {
    format!(
        "the unique key on the ON columns of {table} ({}) is gone: no primary key, unique \
         constraint or valid non-partial unique index without expressions on {table} lies \
         within them any more, so a row of the FROM table can match more than one row of it. \
         Create the unique index again (remove any duplicates first), then resume the \
         definition to rebuild it",
        on.join(", ")
    )
}

/// The capture pass's check of the unique index backing a table's declared
/// `KEY (...)` (ADR-0026): pauses every definition that reads `table` and
/// isn't paused for a capture failure yet when no index backs the key the
/// table's transforms declare for it, with a reason the pass checks again
/// while they stay paused ([`PauseReason::UnbackedKey`]). Returns whether it
/// paused any, in which case the caller leaves the table for the next pass.
///
/// While no unique index backs the key, `table` can take two rows with one
/// key, and every write keyed by it is unsafe, so the pause comes on the
/// first check that finds none, with no grace, whether or not a write
/// arrived: the check reads only the catalog. The match is by shape, never by
/// an index's name or oid (`defs::source_key::backing`, one statement and so
/// one snapshot): an equivalent index built before the old one is dropped,
/// `REINDEX CONCURRENTLY`, a rename, pg_repack and `ADD PRIMARY KEY USING
/// INDEX` keep a backing index at every committed instant and pause nothing.
/// A swap that drops the old index first pauses when a pass lands in the
/// gap. A partitioned table's root index stays invalid after a leaf's index
/// is repaired until `ALTER INDEX ... ATTACH PARTITION` runs again, and the
/// message says so.
///
/// Only a declared `KEY`: a table keyed by its primary key is
/// [`pause_readers_of_missing`]'s, and another transform's target, keyed by
/// the key Trellis gave it, has no detector (no supported operation drops it,
/// and its hand edits aren't guarded). A resume re-validates the definition
/// as define would, so it is refused until an index backs the key again.
///
/// One catalog query per table, skipped while `table`'s fingerprint (`drift`,
/// read before any check) is the one its last check found the key backed at
/// ([`drift_memo::backing_skippable`]). `instance` is the capture pass's key
/// for its database and schema.
pub(crate) async fn pause_readers_of_unbacked_key(
    client: &mut Client,
    instance: &str,
    catalog: &CaptureCatalog,
    drift: &Fingerprints,
    table: &str,
) -> Result<bool, CaptureError> {
    let Some(key) = crate::capture::columns::declared_key(catalog, table) else {
        return Ok(false);
    };
    let readers = unpaused_readers(catalog, table);
    if readers.is_empty() {
        drift_memo::forget_backing(instance, table);
        return Ok(false);
    }
    let stamp = drift
        .of(&crate::defs::ddl::regclass_arg(table))
        .map(|f| format!("{f}|{key:?}"));
    if stamp
        .as_deref()
        .is_some_and(|stamp| drift_memo::backing_skippable(instance, table, stamp))
    {
        return Ok(false);
    }
    let backed = crate::defs::source_key::backing(&*client, table, &key)
        .await?
        .is_some();
    // The stamp was read before the check, so a change that committed
    // since it was read is checked again next pass.
    drift_memo::record_backing(instance, table, stamp.filter(|_| backed));
    if backed {
        return Ok(false);
    }
    let UnbackedShape {
        partitioned,
        nullable,
    } = unbacked_shape(&*client, table, &key).await?;
    let reason = PauseReason::UnbackedKey {
        table: table.to_string(),
        key,
        partitioned,
        nullable,
    };
    pause_all(client, readers.into_iter().map(|id| (id, reason.clone()))).await
}

/// What the message of an unbacked `KEY` needs to know of `table`: whether
/// it is partitioned, and whether one of the key's columns is nullable.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
struct UnbackedShape {
    partitioned: bool,
    nullable: bool,
}

async fn unbacked_shape(
    client: &impl tokio_postgres::GenericClient,
    table: &str,
    key: &[String],
) -> Result<UnbackedShape, tokio_postgres::Error> {
    let row = client
        .query_typed_one(
            concat!(
                "select coalesce((select c.relkind = 'p' from pg_catalog.pg_class c \
                              where c.oid = pg_catalog.to_regclass($1)), false), \
                    exists (select 1 from pg_catalog.pg_attribute a \
                            where a.attrelid = pg_catalog.to_regclass($1) \
                              and a.attname::text = any($2) and a.attnum > 0 \
                              and not a.attisdropped and not ",
                crate::defs::ddl::not_null_sql!("a"),
                ")"
            ),
            &[
                (&crate::defs::ddl::regclass_arg(table), Type::TEXT),
                (&key, Type::TEXT_ARRAY),
            ],
        )
        .await?;
    Ok(UnbackedShape {
        partitioned: row.get(0),
        nullable: row.get(1),
    })
}

/// The capture pass's check of a `MIN`/`MAX` definition's probe indexes on
/// `table`, its source: per argument, an index leading with the `GROUP BY`
/// columns then the argument (`defs::source_index::extreme_indexes`), by
/// define's rule (`defs::source_index::has_index`, matched by shape in one
/// statement). Pauses a definition that isn't paused for a capture failure
/// yet once one of its probe indexes has read missing or invalid on every
/// check for [`drift_memo::EXTREME_INDEX_GRACE`] of wall-clock time, with a
/// reason the pass checks again while it stays paused
/// ([`PauseReason::MissingProbeIndex`]). Returns whether it paused any, in
/// which case the caller leaves the table for the next pass.
///
/// Without the index, every re-read of a group's extreme scans the group:
/// the target stays exact, but a page can outrun `statement_timeout` on a
/// large group. A rebuild that drops the old index before it builds the new
/// one leaves no index for the build's length, so the grace lets one finish:
/// any check that reads the index met resets the clock
/// ([`drift_memo::grace`]). A resume re-validates the definition as define
/// would, so it is refused until the index is back.
///
/// Skipped, for a definition, while `table`'s fingerprint (`drift`, read
/// before any check) is the one its last check found every probe index met
/// at; it runs after an index change on the table, and on every pass while a
/// clock runs. `instance` is the capture pass's key for its database and
/// schema.
pub(crate) async fn pause_readers_of_missing_probe_index(
    client: &mut Client,
    instance: &str,
    catalog: &CaptureCatalog,
    drift: &Fingerprints,
    table: &str,
) -> Result<bool, CaptureError> {
    use crate::defs::ast::KeySpace;
    let aggregates: Vec<_> = catalog
        .definitions
        .iter()
        .filter(|r| {
            !r.capture_failed
                && r.source == table
                && r.joined.is_empty()
                && matches!(r.def.key_space, KeySpace::Aggregate { .. })
        })
        .collect();
    let ids: Vec<i64> = aggregates.iter().map(|r| r.id).collect();
    drift_memo::retain_probe_readers(instance, table, &ids);
    if aggregates.is_empty() {
        return Ok(false);
    }
    let fingerprint = drift.of(&crate::defs::ddl::regclass_arg(table));
    let grace = drift_memo::extreme_index_grace(instance);
    let mut passed: Vec<(i64, crate::defs::source_index::SourceIndex)> = Vec::new();
    for reader in aggregates {
        let stamp = fingerprint.map(|f| format!("{f}|{:?}", reader.def));
        let memo = drift_memo::probe_memo(instance, table, reader.id);
        if memo.missing_since.is_empty() && stamp.is_some() && memo.met_at == stamp {
            continue;
        }
        let source_columns = crate::defs::catalog::source_columns_in(&*client, reader.id).await?;
        let now = crate::clock::now();
        let mut next = drift_memo::ProbeMemo::default();
        for index in crate::defs::source_index::extreme_indexes(&reader.def, &source_columns, table)
        {
            let met = crate::defs::source_index::has_index(&*client, table, &index.columns).await?;
            let since = memo.missing_since.get(&index.columns).copied();
            match drift_memo::grace(since, now, met, grace) {
                drift_memo::Grace::Met => {}
                drift_memo::Grace::Running { since } => {
                    next.missing_since.insert(index.columns.clone(), since);
                }
                drift_memo::Grace::Passed { since } => {
                    next.missing_since.insert(index.columns.clone(), since);
                    passed.push((reader.id, index));
                }
            }
        }
        // The stamp was read before the check, so a change that committed
        // since it was read is checked again next pass.
        if next.missing_since.is_empty() {
            next.met_at = stamp;
        }
        drift_memo::record_probe(instance, table, reader.id, next);
    }
    if passed.is_empty() {
        return Ok(false);
    }
    let partitioned: bool = client
        .query_typed_one(
            "select coalesce((select c.relkind = 'p' from pg_catalog.pg_class c \
                              where c.oid = pg_catalog.to_regclass($1)), false)",
            &[(&crate::defs::ddl::regclass_arg(table), Type::TEXT)],
        )
        .await?
        .get(0);
    let pauses = passed
        .into_iter()
        .map(|(id, index)| (id, PauseReason::MissingProbeIndex { index, partitioned }));
    pause_all(client, pauses).await
}

/// The capture pass's check for a table Trellis can't read or write
/// correctly. It pauses every definition that reads `table` and isn't paused
/// for a capture failure yet when
///
/// - the table's row-level security policies now apply to the ring's owner
///   or to this worker's own role, which read it
///   ([`crate::defs::row_security`]); only to this worker's own role for a
///   table another definition targets, which no capture function reads
///   ([`crate::defs::row_security::Readers::Session`]). RLS can be enabled
///   or forced, or the table handed to another owner, after the definitions
///   were accepted; or
/// - a logical-replication subscription now replicates into it, whose
///   changes capture never sees ([`crate::defs::subscription`]).
///   A subscription can be created, or refreshed to include the table,
///   after define.
///
/// And it pauses the definition whose target `table` is, when
/// its policies now apply to this worker's own role, which writes it
/// ([`crate::defs::row_security::Readers::Target`]): its applies' updates
/// and deletes would skip the rows they hide, and its inserts would fail.
/// The ring's owner isn't checked for that: it writes no target. One query
/// answers for the target's writer and its readers, which are the same
/// role.
///
/// Returns whether it paused any, in which case the caller leaves the table
/// for the next pass, whose catalog no longer counts them.
///
/// A definition only frozen (paused or quarantined) keeps its status but
/// gets the record, as for a schema change: its resume is the rebuild either
/// way, and the next pass pauses it again while the table is still
/// unsupported.
pub(crate) async fn pause_readers_of_unsupported(
    client: &mut Client,
    schema: &str,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    use crate::defs::row_security::{Readers, RowSecurity, applying};
    let writers = unpaused_writers(catalog, table);
    let readers = unpaused_readers(catalog, table);
    if writers.is_empty() && readers.is_empty() {
        return Ok(false);
    }
    // A table another definition targets is fed by the seam, with no
    // capture function to read it as the ring's owner: only the workers
    // read and write it, as their own role, so one check of this worker's
    // role answers for its writer and its readers alike.
    let seam_fed = catalog.definitions.iter().any(|d| d.target == table);
    let roles = if seam_fed {
        Readers::Session
    } else {
        Readers::RingAndSession
    };
    let rls = applying(&*client, schema, table, roles).await?;
    let mut pauses: Vec<(i64, String)> = Vec::new();
    if let Some(rls) = &rls {
        let error = row_security_error(&RowSecurity {
            target: true,
            ..rls.clone()
        });
        pauses.extend(writers.into_iter().map(|id| (id, error.clone())));
    }
    if !readers.is_empty() {
        let error = match &rls {
            Some(rls) => Some(row_security_error(rls)),
            None => crate::defs::subscription::subscribed(&*client, table)
                .await?
                .map(|sub| subscribed_error(&sub)),
        };
        if let Some(error) = error {
            pauses.extend(readers.into_iter().map(|id| (id, error.clone())));
        }
    }
    if pauses.is_empty() {
        return Ok(false);
    }
    let pauses = pauses
        .into_iter()
        .map(|(id, error)| (id, PauseReason::capture(table, error)));
    pause_all(client, pauses).await
}

/// The capture pass's check for a captured table in a partition or
/// inheritance hierarchy ([`crate::defs::hierarchy`]): a partitioned table, a
/// partition, or an
/// inheritance parent or child, whose writes its statement triggers can't
/// all see. Define refuses such a table, by the same check, but the table
/// can join a hierarchy later (`ATTACH PARTITION`, `INHERIT`), or be dropped
/// and recreated under the same name as one.
///
/// Returns whether `table` is in one, in which case the caller installs or
/// changes no capture on it. Before it returns `true`, it pauses every
/// definition that reads `table` and isn't paused for a capture failure
/// yet, as [`pause_readers_of_unsupported`] does. A resume re-validates the
/// definition as define would, so it is refused until the table is plain
/// again.
///
/// Only for a table the pass captures: a table another definition targets
/// is fed by the target-mutation seam, and define exempts it the same way.
pub(crate) async fn pause_readers_in_hierarchy(
    client: &mut Client,
    catalog: &CaptureCatalog,
    table: &str,
) -> Result<bool, CaptureError> {
    let found = crate::defs::hierarchy::hierarchy(&*client, table).await?;
    if found.is_empty() {
        return Ok(false);
    }
    let readers = unpaused_readers(catalog, table);
    if readers.is_empty() {
        return Ok(true);
    }
    let reason = PauseReason::capture(table, hierarchy_error(&found));
    pause_all(client, readers.into_iter().map(|id| (id, reason.clone()))).await
}

/// The capture pass's check of the types and collations of `table`'s columns
/// that a definition keys by, or that a column it created takes its type
/// from ([`crate::defs::key_types`], [`crate::defs::copies`];
/// docs/staging-and-claiming/capture-drift.md#a-re-typed-key-column-or-an-outgrown-copy).
/// It pauses every definition that reads `table` and isn't paused for a
/// capture failure yet when, on `table`,
///
/// 1. one of its key columns has a type or collation define would refuse
///    for that use now ([`key_types::refusal`]): an `ALTER COLUMN ... TYPE
///    character(n)` on a join column, a nondeterministic `COLLATE` on a
///    `GROUP BY` column;
/// 2. a `JOIN`'s `ON` pair no longer has one type: one join column
///    re-typed and the other not (yet), which the re-validation below finds;
/// 3. one of its key columns changed type, since the definition was
///    accepted or last resumed, in a way that renders the values Trellis
///    already stored differently ([`key_types::renders_differently`]):
///    `timestamp` to `timestamptz`, `text` to `uuid`, a narrower
///    `varchar(n)`; or
/// 4. a column Trellis created for it, typed from columns of `table`, can't
///    hold every value of the type define would give it now
///    ([`crate::defs::copies::CopyState::outgrown`]): `integer` to `bigint`
///    under a 1-1 target's key, a `SUM`, a `MIN` or a calculated field,
///    `real` to `double precision` under a passthrough. A change of a
///    modifier (`numeric(10,2)` to `numeric(12,2)`, a wider temporal
///    precision) is no widening: a copy has none (ADR-0020), so it holds
///    every value and pauses nothing.
///
/// The types the third check compares against are those recorded in
/// `definition_key_types`; a key column with none recorded (one that joined
/// the table's row-identity key after define) gets the live one
/// recorded here instead.
///
/// The pause's `capture_failure` names every reason and what to do. When
/// `table` is another definition's target and every reason is about a
/// column that definition's resume re-typed (`retype_causes`), it
/// names that resume instead, and records the upstream definition as the
/// pause's cause (`capture_failures.caused_by`), unless the definition was
/// already frozen for another reason or a resume would refuse it
/// ([`Pause::cause`]). The pass resumes it once that definition is live
/// (`staging::quarantine::resume_caused_definitions`), or an operator's
/// resume clears it first. A resume re-validates the
/// definition as define would, and refuses while the first two hold;
/// otherwise it re-records the key types, brings every column it created to
/// the type define would give it now, and rebuilds
/// (`staging::quarantine::resume_transform`). A key column whose type
/// changed without a pause (a widening, a wider `numeric` scale) is
/// re-recorded here, as a resume would.
///
/// A key column whose type moved from the recorded one, or a column the
/// fourth check finds outgrown, re-validates the definition over the live
/// types as define would ([`crate::defs::floor::on_live_retype`],
/// ADR-0024). A refusal pauses it naming the refusal and the remedies
/// ([`RETYPE_REMEDY`]), so the pause never promises a rebuild a resume would
/// refuse. A definition left unpaused has its floor stamped again over the
/// new types, in the transaction that re-records its key types.
///
/// The fourth check's comparison of a definition's columns with the live
/// schema is skipped while every relation it reads is as it was when the last
/// comparison found every column current (`drift`, [`drift_memo`]). The
/// other checks read the key columns' types and run every pass.
///
/// A key column the table no longer has is
/// [`pause_readers_of_missing`]'s, which the pass runs first. Returns whether
/// it paused any. `instance` is the capture pass's key for its database and
/// schema.
pub(crate) async fn pause_readers_of_retyped(
    client: &mut Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    instance: &str,
    catalog: &CaptureCatalog,
    drift: &Fingerprints,
    table: &str,
) -> Result<bool, CaptureError> {
    let readers = unpaused_readers(catalog, table);
    drift_memo::retain_readers(instance, table, &readers);
    if readers.is_empty() {
        return Ok(false);
    }
    let (live, key) = key_types::live_columns(&*client, table).await?;
    if live.is_empty() {
        // No such table: `capture_spec` reports it.
        return Ok(false);
    }
    // Each recorded type, with its `format_type` rendering for the reason.
    let mut recorded: BTreeMap<(i64, String), (key_types::ColumnType, String)> = BTreeMap::new();
    for row in client
        .query_typed(
            "select transform_id, column_name, type_name, typmod, \
                    coalesce((select pg_catalog.format_type(t.oid, typmod) \
                              from pg_catalog.pg_type t where t.oid = type_oid), type_name), \
                    type_oid \
             from definition_key_types \
             where transform_id = any($1) and table_name = $2",
            &[(&readers, Type::INT8_ARRAY), (&table, Type::TEXT)],
        )
        .await?
    {
        recorded.insert(
            (row.get(0), row.get(1)),
            (
                key_types::ColumnType {
                    type_oid: row.get(5),
                    type_name: row.get(2),
                    typmod: row.get(3),
                },
                row.get(4),
            ),
        );
    }

    let mut checked: Vec<Checked> = Vec::new();
    let mut unrecorded: Vec<(i64, String)> = Vec::new();
    // Key columns whose live type differs from the recorded one without
    // re-rendering the keys stored: re-recorded below for each definition
    // this pass doesn't pause.
    let mut widened_keys: Vec<(i64, String)> = Vec::new();
    for reader in catalog
        .definitions
        .iter()
        .filter(|r| readers.contains(&r.id))
    {
        let mut columns: Vec<String> = Vec::new();
        let mut reasons: Vec<String> = Vec::new();
        // Whether a resume would refuse: define refuses what it found.
        let mut refused = false;
        // Its key columns whose type moved from the recorded one, with the
        // recorded and live renderings: what makes it re-validated below.
        let mut moved: Vec<(String, String, String)> = Vec::new();
        let mut flag = |column: &str, reason: String, columns: &mut Vec<String>| {
            if !columns.iter().any(|c| c == column) {
                columns.push(column.to_string());
            }
            reasons.push(reason);
        };

        let mut seen: Vec<String> = Vec::new();
        for (column, key_use) in key_types::key_uses(&reader.def, &reader.source, table, &key) {
            if seen.contains(&column) {
                continue;
            }
            seen.push(column.clone());
            let Some(now) = live.get(&column) else {
                continue;
            };
            if let Some(reason) = key_types::refusal(table, &column, &key_use, now) {
                refused = true;
                flag(&column, reason, &mut columns);
                continue;
            }
            if let Some((old, was)) = recorded.get(&(reader.id, column.clone()))
                && old != &now.ty()
            {
                moved.push((column.clone(), was.clone(), now.display().to_string()));
            }
            match recorded.get(&(reader.id, column.clone())) {
                Some((old, was)) if key_types::renders_differently(old, &now.ty()) => {
                    flag(
                        &column,
                        key_types::retyped_error(table, &column, &key_use, was, now),
                        &mut columns,
                    );
                }
                Some((old, _)) if old != &now.ty() => {
                    widened_keys.push((reader.id, column.clone()))
                }
                Some(_) => {}
                None => {
                    if !unrecorded.contains(&(reader.id, column.clone())) {
                        unrecorded.push((reader.id, column.clone()));
                    }
                }
            }
        }

        // The columns Trellis created for it typed from columns of this
        // table, each with the type define would give it now. Skipped on an
        // unchanged stamp ([`drift_memo`]).
        let stamp = drift.stamp(schema, reader);
        if stamp
            .as_deref()
            .is_some_and(|stamp| drift_memo::skippable(instance, table, reader.id, stamp))
        {
            checked.push(Checked {
                id: reader.id,
                columns,
                reasons,
                refused,
                moved,
                states: Vec::new(),
            });
            continue;
        }
        let copies: Vec<copies::TypedCopy> = copies::typed_copies(
            &*client,
            schema,
            &reader.def,
            &reader.source,
            &reader.target,
        )
        .await?
        .into_iter()
        .filter(|c| c.columns_of(table).next().is_some())
        .collect();
        let mut states = copies::inspect(&*client, copies).await?;
        // The stamp was read before the comparison, so a change that
        // committed since it was read is checked again next pass.
        drift_memo::record(
            instance,
            table,
            reader.id,
            stamp.filter(|_| states.iter().all(|s| !s.drifted())),
        );
        // A column typed from both tables of a `JOIN` is the pass's of the
        // table whose input changed type.
        if states.iter().any(|s| s.outgrown() && reads_both(&s.copy)) {
            let changed = changed_inputs(&*client, reader, &states).await?;
            states.retain(|s| !(s.outgrown() && left_to_another_table(table, &s.copy, &changed)));
        }
        checked.push(Checked {
            id: reader.id,
            columns,
            reasons,
            refused,
            moved,
            states,
        });
    }

    let mut pauses: Vec<Pause> = Vec::new();
    // The floors of the definitions re-validated below over the new types,
    // stored for each one left unpaused (ADR-0024).
    let mut restamps: Vec<(i64, crate::defs::floor::Release)> = Vec::new();
    for Checked {
        id,
        mut columns,
        mut reasons,
        mut refused,
        moved,
        states,
    } in checked
    {
        // Re-validate over the live types, as define would (see the doc
        // comment): a refusal pauses naming the refusal.
        if !refused
            && (!moved.is_empty() || states.iter().any(copies::CopyState::outgrown))
            && let Some(reader) = catalog.definitions.iter().find(|r| r.id == id)
        {
            match crate::defs::floor::on_live_retype(
                &*client,
                floors,
                &reader.def,
                &reader.source,
                &reader.joined.iter().map(String::as_str).collect::<Vec<_>>(),
            )
            .await?
            {
                crate::defs::floor::OnRetype::Restamp(floor) => restamps.push((id, floor)),
                crate::defs::floor::OnRetype::Pause(refusal) => {
                    refused = true;
                    let changed: Vec<String> = moved
                        .iter()
                        .map(|(column, was, now)| {
                            format!("column {column:?} of {table} changed type from {was} to {now}")
                        })
                        .collect();
                    let changed = if changed.is_empty() {
                        format!("columns of {table} changed type")
                    } else {
                        changed.join(", ")
                    };
                    reasons.push(format!(
                        "{changed}, and define would now refuse the definition: {refusal}. {}",
                        RETYPE_REMEDY
                    ));
                    for (column, _, _) in &moved {
                        if !columns.contains(column) {
                            columns.push(column.clone());
                        }
                    }
                }
            }
        }
        // Without a refusal, every key column flagged above is one whose
        // change re-renders the keys stored.
        let rerendered: Vec<String> = if refused { Vec::new() } else { columns.clone() };
        // A column that outgrew the type define would give it now, by the
        // columns of this table each is typed from.
        let mut outgrown: BTreeMap<Vec<String>, Vec<copies::CopyState>> = BTreeMap::new();
        for state in states {
            if !state.outgrown() {
                continue;
            }
            let from: Vec<String> = state.copy.columns_of(table).map(str::to_string).collect();
            // A copy of a key column flagged above is reported once, there.
            if state.copy.inferred.is_none() && columns.contains(&from[0]) {
                continue;
            }
            outgrown.entry(from).or_default().push(state);
        }
        for (from, states) in &outgrown {
            let source = catalog
                .definitions
                .iter()
                .find(|r| r.id == id)
                .map(|r| r.source.as_str());
            if source == Some(table)
                && copies_retyped_by_hand(&*client, id, table, &live, from, states).await?
            {
                reasons.push(retyped_by_hand_reason(table, from, states));
            } else {
                let inputs = input_types(&*client, table, &live, states).await?;
                reasons.push(outgrown_reason(table, from, &inputs, states));
            }
            for column in from {
                if !columns.contains(column) {
                    columns.push(column.clone());
                }
            }
        }

        if !reasons.is_empty() {
            let remedy = if refused {
                "A resume re-validates the definition as define would, and refuses until that \
                 is fixed. Fix it, then resume the definition to rebuild it, or drop the \
                 definition and define it again"
            } else {
                "Resume the definition: the resume brings Trellis's copies to the new types and \
                 rebuilds it. Or drop the definition and define it again"
            };
            let error = format!("{}. {remedy}", reasons.join("; "));
            pauses.push(Pause {
                id,
                columns,
                error,
                refused,
                rerendered,
                outgrown: outgrown.into_iter().collect(),
            });
        }
    }

    // Recorded on its own: the next pass compares against it whether or not
    // this one pauses anything. A key column whose change this pass accepted
    // without a pause is recorded at its new type for each definition left
    // unpaused, as a resume records it: the definition stores keys of that
    // type from now on, so a later change is measured from it. Measured from
    // the type define saw instead, `numeric(10,2)` widened to `(10,3)` and
    // narrowed back would round the keys stored in between unseen.
    let mut by_reader: BTreeMap<i64, Vec<(String, String)>> = BTreeMap::new();
    for (id, column) in unrecorded {
        by_reader
            .entry(id)
            .or_default()
            .push((table.to_string(), column));
    }
    if !by_reader.is_empty() {
        // A definition dropped since this pass read the catalog is skipped:
        // a row for it would fail the foreign key and lose the pass.
        let txn = crate::fence::begin(client).await?;
        let ids: Vec<i64> = by_reader.keys().copied().collect();
        let present = key_types::lock_present(&txn, &ids).await?;
        for (id, columns) in by_reader.iter().filter(|(id, _)| present.contains(id)) {
            key_types::record(&*txn, *id, columns).await?;
        }
        txn.commit().await?;
    }
    let mut widened: BTreeMap<i64, Vec<(String, String)>> = BTreeMap::new();
    for (id, column) in widened_keys {
        if !pauses.iter().any(|p| p.id == id) {
            widened
                .entry(id)
                .or_default()
                .push((table.to_string(), column));
        }
    }
    // Each key column re-recorded at its new type with the floor of its
    // definition over the new types, in one transaction.
    restamps.retain(|(id, _)| !pauses.iter().any(|p| p.id == *id));
    if !widened.is_empty() || !restamps.is_empty() {
        let txn = crate::fence::begin(client).await?;
        let ids: Vec<i64> = widened
            .keys()
            .copied()
            .chain(restamps.iter().map(|(id, _)| *id))
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let present = key_types::lock_present(&txn, &ids).await?;
        for (id, columns) in widened.iter().filter(|(id, _)| present.contains(id)) {
            key_types::rerecord(&*txn, *id, columns).await?;
        }
        for &(id, floor) in restamps.iter().filter(|(id, _)| present.contains(id)) {
            crate::defs::floor::store(&*txn, id, floor).await?;
        }
        txn.commit().await?;
    }
    if pauses.is_empty() {
        return Ok(false);
    }
    // A pause the re-type of an upstream definition's target caused, in a
    // resume of that definition.
    let causes = if pauses.iter().any(|p| !p.refused) {
        retype_causes(&*client, table, &live).await?
    } else {
        HashMap::new()
    };
    let txn = crate::fence::begin(client).await?;
    // Every row this transaction pauses, locked first in one sorted
    // statement (ADR-0028 I5): `pauses` is in id order.
    let ids: Vec<i64> = pauses.iter().map(|p| p.id).collect();
    crate::defs::lifecycle::lock_for_pause(&txn, &ids).await?;
    for pause in pauses {
        let mut error = pause.error.clone();
        let mut caused_by = None;
        if let Some(cause) = pause.cause(&causes) {
            // A definition already frozen (paused by the operator,
            // quarantined) was paused for another reason first: it gets
            // the record, but not the cause. Read under the lock
            // above, so the status can't change before the pause's update.
            let frozen = txn
                .query_opt(
                    "select status from transform_definitions where id = $1",
                    &[&pause.id],
                )
                .await?
                .and_then(|row| StoredStatus::from_persisted(row.get(0)))
                .is_some_and(StoredStatus::is_frozen);
            if !frozen {
                error = caused_error(table, &cause, &pause);
                caused_by = Some(cause.upstream);
            }
        }
        let reason = PauseReason::Capture {
            table: table.to_string(),
            columns: pause.columns.clone(),
            text: error,
            caused_by,
        };
        if crate::defs::lifecycle::pause(&txn, pause.id, &reason).await? {
            crate::instance_log::warn!(transform_id = pause.id, table = %table, "definition paused: {reason}");
        }
    }
    txn.commit().await?;
    Ok(true)
}

/// The capture pass's check of the enum value identity each definition
/// reads under (ADR-0020 "Stored value text is trusted only
/// under the type's current value identity"). Trellis keeps an enum value as
/// its label text: in ring images, held and parked keys, a 1-1 ledger's
/// `__from_key`, and in the columns it creates of the type. Two changes fire
/// no trigger and leave that text naming no value of the column's type:
///
/// - **A relabel.** `ALTER TYPE ... RENAME VALUE` changes the label, keeping
///   the value's `pg_enum` OID. Each definition records the OID and label of
///   every value of every enum type it reads (`definition_enum_values`,
///   [`key_types::record_enum_values`]). For the types each reads now
///   ([`key_types::READ_ENUM_TYPES`]), a recorded OID whose label changed is
///   a relabel. Its recorded labels then take the new ones, so a later
///   relabel is found again.
/// - **A re-type to another enum.** `ALTER COLUMN ... TYPE other_enum USING
///   ...` gives the column values of a type that shares none with the old
///   one. A column it reads whose recorded type (its enum token in
///   `source_columns` or `join_columns`, or its `definition_key_types`
///   type) is one enum and whose live type is another is one
///   ([`RETYPED_ENUM_COLUMNS`]). Its recorded type then takes the live one
///   ([`rerecord_retyped_enums`]), so the next pass doesn't find it again.
///
/// Every definition that reads such a value, however it reads it, pauses
/// ([`crate::defs::lifecycle::pause`], [`PauseReason::Relabel`]) with the reason
/// and the WAL insert position read after the change committed, which every
/// change staged with the old text is below. Its resume waits for those changes to
/// drain and rebuilds from the source without casting any stored label
/// (`staging::quarantine`); a copy re-typed to the other enum is re-typed
/// without a cast ([`copies::CopyState::discards_values`]).
///
/// Then, for the values: **a new OID** (`ADD VALUE`, or a type the
/// definition reads since a re-type of its column) is recorded, and pauses
/// nothing; **a type the definition no longer reads** has its rows deleted:
/// a relabel of it pauses nothing.
///
/// A definition paused by a logical restore is left out: its OIDs are the
/// original database's, and its resume records them afresh. No other
/// operation changes `pg_enum.enumlabel`, and `pg_upgrade` keeps both OIDs
/// and labels. So is each of `excluded`, whose tables the role can't look
/// up (`staging::halt::Unusable`). Returns whether it paused any definition.
pub(crate) async fn pause_readers_of_relabelled(
    client: &mut Client,
    excluded: &[i64],
) -> Result<bool, CaptureError> {
    let not_restored = "not exists (select 1 from capture_failures f \
                        where f.transform_id = v.transform_id and f.restored)";
    // Every recorded value of a type its definition reads now whose label
    // is not the recorded one, read again below under the definitions'
    // locks.
    let relabelled = |ids: &str| {
        format!(
            "select v.transform_id, d.source_table, \
                    n.nspname::text || '.' || t.typname::text, v.label, e.enumlabel::text \
             from definition_enum_values v \
             join ({read}) r on r.transform_id = v.transform_id and r.type_oid = v.type_oid \
             join pg_catalog.pg_enum e on e.oid = v.value_oid \
             join pg_catalog.pg_type t on t.oid = v.type_oid \
             join pg_catalog.pg_namespace n on n.oid = t.typnamespace \
             join transform_definitions d on d.id = v.transform_id \
             where e.enumlabel::text <> v.label and {not_restored} \
               and r.transform_id <> all($1) {ids} \
             order by v.transform_id, e.enumsortorder",
            read = key_types::READ_ENUM_TYPES,
        )
    };
    // Every column a definition reads whose type moved from one enum to
    // another, likewise.
    let retyped = |ids: &str| {
        format!(
            "select v.transform_id, d.source_table, v.tbl, v.col, v.kind, v.was, v.now \
             from ({RETYPED_ENUM_COLUMNS}) v \
             join transform_definitions d on d.id = v.transform_id \
             where {not_restored} and v.transform_id <> all($1) {ids} \
             order by v.transform_id, v.tbl, v.col, v.kind"
        )
    };
    let mut candidates: BTreeSet<i64> = BTreeSet::new();
    for sql in [relabelled(""), retyped("")] {
        candidates.extend(
            client
                .query(&sql, &[&excluded])
                .await?
                .into_iter()
                .map(|row| row.get::<_, i64>(0)),
        );
    }
    let mut paused = false;
    if !candidates.is_empty() {
        let candidates: Vec<i64> = candidates.into_iter().collect();
        let txn = crate::fence::begin(client).await?;
        // Every candidate locked at once, in id order, before any is
        // written; one dropped meanwhile is left out. Under the locks, a
        // resume that re-recorded the labels has committed or waits.
        txn.execute(
            "select 1 from transform_definitions where id = any($1) order by id for update",
            &[&candidates],
        )
        .await?;
        let found = txn
            .query(
                &relabelled("and v.transform_id = any($2)"),
                &[&excluded, &candidates],
            )
            .await?;
        let found_retyped = txn
            .query(
                &retyped("and v.transform_id = any($2)"),
                &[&excluded, &candidates],
            )
            .await?;
        let lsn: crate::PgLsn = txn
            .query_one("select pg_catalog.pg_current_wal_insert_lsn()", &[])
            .await?
            .get(0);
        let mut by_definition: BTreeMap<i64, (String, Vec<String>)> = BTreeMap::new();
        for row in &found {
            let (id, source, type_name, was, now): (i64, String, String, String, String) =
                (row.get(0), row.get(1), row.get(2), row.get(3), row.get(4));
            by_definition
                .entry(id)
                .or_insert_with(|| (source, Vec::new()))
                .1
                .push(format!(
                    "enum value '{was}' of type {type_name} was renamed to '{now}'"
                ));
        }
        let mut retyped_columns: Vec<RetypedEnum> = Vec::new();
        for row in &found_retyped {
            let column = RetypedEnum {
                id: row.get(0),
                table: row.get(2),
                column: row.get(3),
                kind: row.get(4),
                was: row.get(5),
                now: row.get(6),
            };
            let reasons = &mut by_definition
                .entry(column.id)
                .or_insert_with(|| (row.get(1), Vec::new()))
                .1;
            let reason = column.reason();
            if !reasons.contains(&reason) {
                reasons.push(reason);
            }
            retyped_columns.push(column);
        }
        let ids: Vec<i64> = by_definition.keys().copied().collect();
        for (id, (table, changes)) in by_definition {
            let reason = PauseReason::Relabel {
                table,
                changes,
                lsn,
            };
            if crate::defs::lifecycle::pause(&txn, id, &reason).await? {
                crate::instance_log::warn!(transform_id = id, table = %reason.table(), "definition paused: {reason}");
            }
            paused = true;
        }
        txn.execute(
            "update definition_enum_values v set label = e.enumlabel::text \
             from pg_catalog.pg_enum e \
             where e.oid = v.value_oid and v.transform_id = any($1) \
               and v.label <> e.enumlabel::text",
            &[&ids],
        )
        .await?;
        rerecord_retyped_enums(&txn, &retyped_columns).await?;
        txn.commit().await?;
    }
    // The types a definition no longer reads, and the values it reads that
    // it hasn't recorded.
    crate::fence::in_transaction(client, async |txn| {
        txn.execute(
            &format!(
                "delete from definition_enum_values v \
                 where {not_restored} and v.transform_id <> all($1) and not exists ( \
                     select 1 from ({read}) r where r.transform_id <> all($1) \
                     and r.transform_id = v.transform_id and r.type_oid = v.type_oid)",
                read = key_types::READ_ENUM_TYPES,
            ),
            &[&excluded],
        )
        .await?;
        txn.execute(
            &format!(
                "insert into definition_enum_values (transform_id, type_oid, value_oid, label) \
                 select r.transform_id, e.enumtypid, e.oid, e.enumlabel::text \
                 from ({read}) r \
                 join pg_catalog.pg_enum e on e.enumtypid = r.type_oid \
                 where not exists (select 1 from capture_failures f \
                                   where f.transform_id = r.transform_id and f.restored) \
                   and r.transform_id <> all($1) \
                 on conflict (transform_id, value_oid) do nothing",
                read = key_types::READ_ENUM_TYPES,
            ),
            &[&excluded],
        )
        .await
    })
    .await?;
    Ok(paused)
}

/// `(transform_id, tbl, col, kind, was, now)`, one row for each column a
/// definition reads whose recorded type is one enum and whose live type is
/// another: `kind` `source`, `join` (position 1) or `joined` (a later position) for a column of its
/// `source_columns` or `join_columns` whose token (`enum:schema.typname`)
/// names another type than the column's, `key` for a key column whose
/// `definition_key_types` OID is an enum's and isn't the column's. `was`
/// and `now` are the types' qualified names. A SQL subquery.
///
/// A token names its type, which the rename follower keeps current
/// (`capture::baseline::follow_renamed_types`, which the pass runs first),
/// so a renamed type is no re-type.
const RETYPED_ENUM_COLUMNS: &str = "\
    select d.id as transform_id, c.tbl, c.col, c.kind, \
           pg_catalog.substr(c.was, 6) as was, \
           n.nspname::text || '.' || t.typname::text as now \
    from transform_definitions d \
    cross join lateral ( \
        select d.source_table as tbl, e.key as col, 'source' as kind, e.value as was \
        from pg_catalog.jsonb_each_text(d.source_columns) e \
        union all \
        select d.join_table, e.key, 'join', e.value \
        from pg_catalog.jsonb_each_text(coalesce(d.join_columns, '{}'::jsonb)) e \
        union all \
        select j.table_name, e.key, 'joined', e.value from definition_join_tables j \
        cross join lateral pg_catalog.jsonb_each_text(j.columns) e \
        where j.transform_id = d.id) c \
    join pg_catalog.pg_attribute a \
      on a.attrelid = pg_catalog.to_regclass( \
             pg_catalog.quote_ident(pg_catalog.split_part(c.tbl, '.', 1)) || '.' || \
             pg_catalog.quote_ident(pg_catalog.split_part(c.tbl, '.', 2))) \
     and a.attname = c.col and a.attnum > 0 and not a.attisdropped \
    join pg_catalog.pg_type t on t.oid = a.atttypid and t.typtype = 'e' \
    join pg_catalog.pg_namespace n on n.oid = t.typnamespace \
    where c.was like 'enum:%' and c.was <> 'enum:' || n.nspname::text || '.' || t.typname::text \
    union all \
    select k.transform_id, k.table_name, k.column_name, 'key', \
           ont.nspname::text || '.' || ot.typname::text, \
           n.nspname::text || '.' || t.typname::text \
    from definition_key_types k \
    join pg_catalog.pg_type ot on ot.oid = k.type_oid and ot.typtype = 'e' \
    join pg_catalog.pg_namespace ont on ont.oid = ot.typnamespace \
    join pg_catalog.pg_attribute a \
      on a.attrelid = pg_catalog.to_regclass( \
             pg_catalog.quote_ident(pg_catalog.split_part(k.table_name, '.', 1)) || '.' || \
             pg_catalog.quote_ident(pg_catalog.split_part(k.table_name, '.', 2))) \
     and a.attname = k.column_name and a.attnum > 0 and not a.attisdropped \
    join pg_catalog.pg_type t on t.oid = a.atttypid and t.typtype = 'e' \
    join pg_catalog.pg_namespace n on n.oid = t.typnamespace \
    where t.oid <> k.type_oid";

/// One row of [`RETYPED_ENUM_COLUMNS`].
struct RetypedEnum {
    id: i64,
    table: String,
    column: String,
    kind: String,
    was: String,
    now: String,
}

impl RetypedEnum {
    /// The pause's reason for it.
    fn reason(&self) -> String {
        format!(
            "column {:?} of {}, which this definition reads, changed type from enum {} to enum {}",
            self.column, self.table, self.was, self.now
        )
    }
}

/// Records each of `columns` at its live type, for its definition: a
/// `source` or `join` column's token in `source_columns` or `join_columns`
/// takes the live type's, and its OID is recorded beside it
/// ([`key_types::record_types`]), and a `key` column is re-recorded
/// ([`key_types::rerecord`]). The definition is paused, so it evaluates
/// nothing under them before its resume, which records every type afresh.
async fn rerecord_retyped_enums(
    txn: &tokio_postgres::Transaction<'_>,
    columns: &[RetypedEnum],
) -> Result<(), tokio_postgres::Error> {
    let mut ids: BTreeSet<i64> = BTreeSet::new();
    for c in columns {
        let token = format!("enum:{}", c.now);
        match c.kind.as_str() {
            "source" => {
                txn.execute(
                    "update transform_definitions \
                     set source_columns = pg_catalog.jsonb_set(source_columns, array[$2], \
                                                               pg_catalog.to_jsonb($3::text)) \
                     where id = $1",
                    &[&c.id, &c.column, &token],
                )
                .await?;
            }
            "join" => {
                txn.execute(
                    "update transform_definitions \
                     set join_columns = pg_catalog.jsonb_set(join_columns, array[$2], \
                                                             pg_catalog.to_jsonb($3::text)) \
                     where id = $1",
                    &[&c.id, &c.column, &token],
                )
                .await?;
            }
            "joined" => {
                txn.execute(
                    "update definition_join_tables \
                     set columns = pg_catalog.jsonb_set(columns, array[$2], \
                                                        pg_catalog.to_jsonb($3::text)) \
                     where transform_id = $1 and table_name = $4",
                    &[&c.id, &c.column, &token, &c.table],
                )
                .await?;
            }
            _ => {
                key_types::rerecord(txn, c.id, &[(c.table.clone(), c.column.clone())]).await?;
            }
        }
        ids.insert(c.id);
    }
    for id in ids {
        key_types::record_types(txn, id, false).await?;
    }
    Ok(())
}

/// One definition [`pause_readers_of_retyped`] pauses, and why.
struct Pause {
    id: i64,
    /// The columns of the checked table its reasons are about.
    columns: Vec<String>,
    /// Its `capture_failure` when no upstream resume caused it.
    error: String,
    /// Whether a resume would refuse it: define refuses what was found.
    refused: bool,
    /// Its key columns whose change re-renders the keys it stored (none
    /// when `refused`).
    rerendered: Vec<String>,
    /// The columns Trellis created for it that outgrew their types, by the
    /// columns of the checked table each is typed from.
    outgrown: Vec<(Vec<String>, Vec<copies::CopyState>)>,
}

impl Pause {
    /// The upstream resume that caused this pause: every reason it
    /// pauses for is about a column of the checked table one definition's
    /// resume re-typed (`causes`, by column, from [`retype_causes`]). A
    /// refused definition fails its own re-validation, so its own error
    /// stands, with no cause.
    fn cause(&self, causes: &HashMap<String, RetypeCause>) -> Option<RetypeCause> {
        if self.refused {
            return None;
        }
        let mut found: Vec<&RetypeCause> = Vec::new();
        for column in &self.rerendered {
            found.push(causes.get(column)?);
        }
        // A column typed from several columns of the table outgrew it
        // because one of them changed: the cause, when one was re-typed.
        for (from, _) in &self.outgrown {
            found.push(from.iter().find_map(|c| causes.get(c))?);
        }
        let first = *found.first()?;
        if found.iter().any(|c| c.upstream != first.upstream) || first.upstream == self.id {
            return None;
        }
        // Every column of the table the upstream resume re-typed that this
        // pause is about, for the message.
        Some(RetypeCause {
            upstream: first.upstream,
            name: first.name.clone(),
            columns: self
                .columns
                .iter()
                .filter_map(|c| causes.get(c).filter(|k| k.upstream == first.upstream))
                .flat_map(|k| k.columns.clone())
                .collect(),
        })
    }
}

/// A definition whose resume re-typed columns of its target, as
/// [`retype_causes`] reads it for one column, or [`Pause::cause`] gathers it
/// for a pause.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RetypeCause {
    upstream: i64,
    /// The upstream definition's bare target: its name in `RESUME
    /// TRANSFORM`.
    name: String,
    /// Each column re-typed, with its old and new type (`format_type`).
    columns: Vec<(String, String, String)>,
}

/// The columns of `table` a resume of the definition that writes it
/// re-typed (`retype_causes`, recorded by
/// `staging::quarantine::finish_requested_resumes`), by column. A record
/// counts only while its definition still writes `table` and the column
/// still has the type (OID) it re-typed it to (`live`): a later change to the
/// column is another cause.
async fn retype_causes(
    client: &impl tokio_postgres::GenericClient,
    table: &str,
    live: &HashMap<String, key_types::LiveColumn>,
) -> Result<HashMap<String, RetypeCause>, tokio_postgres::Error> {
    let mut causes = HashMap::new();
    for row in client
        .query(
            "select r.column_name, r.transform_id, split_part(d.target_table, '.', 2), \
                    r.old_type, r.new_type, r.new_type_oid \
             from retype_causes r \
             join transform_definitions d \
               on d.id = r.transform_id and d.target_table = r.table_name \
             where r.table_name = $1",
            &[&table],
        )
        .await?
    {
        let column: String = row.get(0);
        let new_type: String = row.get(4);
        let new_type_oid = row.get::<_, i64>(5) as u32;
        if live
            .get(&column)
            .is_none_or(|now| now.info.type_oid != new_type_oid)
        {
            continue;
        }
        causes.insert(
            column.clone(),
            RetypeCause {
                upstream: row.get(1),
                name: row.get(2),
                columns: vec![(column, row.get(3), new_type)],
            },
        );
    }
    Ok(causes)
}

/// The sentence of [`caused_error`] that says the definition resumes on its
/// own, up to the upstream's name: an operator's `PAUSE` cuts the text there
/// (`defs::lifecycle::pause_transform`).
pub(crate) const CAUSED_RESUMES_ON_ITS_OWN: &str = " This definition resumes on its own once ";

/// The `capture_failure` of a definition `pause` that `cause`'s resume
/// paused, by re-typing columns of its target `table` the
/// definition reads. It names that resume, not the columns as if the
/// operator had altered them, and says the definition resumes on its own once
/// the upstream is live again (`staging::quarantine::resume_caused_definitions`):
/// its rebuild reads the upstream's target.
fn caused_error(table: &str, cause: &RetypeCause, pause: &Pause) -> String {
    let retyped: Vec<String> = cause
        .columns
        .iter()
        .map(|(column, old, new)| format!("{table}.{column} from {old} to {new}"))
        .collect();
    let mut effects: Vec<String> = Vec::new();
    let outgrown: Vec<copies::CopyState> = pause
        .outgrown
        .iter()
        .flat_map(|(_, states)| states.iter().cloned())
        .collect();
    if !outgrown.is_empty() {
        effects.push(format!(
            "the columns Trellis created for this definition from {} can't hold every value \
             of the types define would give them now: {}",
            if retyped.len() == 1 { "it" } else { "them" },
            outgrown_columns(&outgrown)
        ));
    }
    if !pause.rerendered.is_empty() {
        effects.push(
            "the keys Trellis stored for this definition no longer match the new type's \
             rendering"
                .to_string(),
        );
    }
    format!(
        "the resume of transform {name} re-typed {retyped}, which this definition reads, so \
         {effects}.{CAUSED_RESUMES_ON_ITS_OWN}{name} is live again, \
         bringing its columns to the new types and rebuilding it. Or drop the definition and \
         define it again",
        name = cause.name,
        retyped = retyped.join(", "),
        effects = effects.join(", and "),
    )
}

/// What [`pause_readers_of_retyped`] found for one definition before it
/// decides what to pause: the key columns it flagged and why, and every
/// column Trellis created for it typed from the table being checked.
struct Checked {
    id: i64,
    columns: Vec<String>,
    reasons: Vec<String>,
    refused: bool,
    /// Its key columns whose type moved: the column, recorded and live.
    moved: Vec<(String, String, String)>,
    /// Empty when the comparison of its copies was skipped.
    states: Vec<copies::CopyState>,
}

/// Whether `copy`'s type comes from columns of more than one table: a
/// column typed by an expression over both tables of a `JOIN`.
fn reads_both(copy: &copies::TypedCopy) -> bool {
    copy.reads.iter().any(|(t, _)| *t != copy.reads[0].0)
}

/// The source columns, as `(qualified table, column)`, that `states`' copies
/// read and whose value type is no longer the one `reader`'s definition
/// recorded for them (`transform_definitions.source_columns`, and each
/// joined table's columns, as define or the last resume recorded): a column
/// that widened, as opposed to one whose modifier alone changed, which is no
/// change of value type. A column with no recorded type, or none live, is not
/// counted.
async fn changed_inputs(
    client: &impl tokio_postgres::GenericClient,
    reader: &crate::capture::columns::CaptureReader,
    states: &[copies::CopyState],
) -> Result<Vec<(String, String)>, CaptureError> {
    let mut recorded: HashMap<String, HashMap<String, crate::defs::ValueType>> = HashMap::new();
    recorded.insert(
        reader.source.clone(),
        crate::defs::catalog::source_columns_in(client, reader.id).await?,
    );
    for (joined, columns) in crate::defs::catalog::join_sides_of(client, reader.id).await? {
        recorded.insert(joined, columns);
    }
    let mut live: HashMap<String, HashMap<String, crate::defs::ValueType>> = HashMap::new();
    let mut changed: Vec<(String, String)> = Vec::new();
    for read @ (table, column) in states.iter().flat_map(|s| &s.copy.reads) {
        if changed.contains(read) {
            continue;
        }
        if !live.contains_key(table) {
            let columns = crate::defs::live_table::LiveTable::read(client, table).await?;
            live.insert(table.clone(), columns.value_types());
        }
        if let (Some(was), Some(now)) = (
            recorded.get(table).and_then(|c| c.get(column)),
            live[table].get(column),
        ) && was != now
        {
            changed.push(read.clone());
        }
    }
    Ok(changed)
}

/// Whether the pass of `table` leaves `copy`, a column typed from both tables
/// of a `JOIN`, to the pass of the other table: none of its inputs from
/// `table` changed value type (`changed`, [`changed_inputs`]) and one from the
/// other did. That pass reports the table and column that moved, and, when the
/// column is an upstream target's, finds the upstream's resume that re-typed
/// it. Where no input changed value type (a modifier-only change) or
/// `table`'s did, the pass of `table` reports it.
fn left_to_another_table(
    table: &str,
    copy: &copies::TypedCopy,
    changed: &[(String, String)],
) -> bool {
    let of_copy = |(t, c): &&(String, String)| copy.reads.contains(&(t.clone(), c.clone()));
    let here = changed.iter().filter(of_copy).any(|(t, _)| t == table);
    let elsewhere = changed.iter().filter(of_copy).any(|(t, _)| t != table);
    !here && elsewhere
}

/// Every source column `states` are typed from, once each, as
/// `schema.table.column` with its live type (`format_type`). `live` is
/// `table`'s columns; the others are read from the catalog. Queries only
/// when some state reads another table.
async fn input_types(
    client: &impl tokio_postgres::GenericClient,
    table: &str,
    live: &std::collections::HashMap<String, key_types::LiveColumn>,
    states: &[copies::CopyState],
) -> Result<Vec<(String, String)>, tokio_postgres::Error> {
    let mut reads: Vec<&(String, String)> = Vec::new();
    for read in states.iter().flat_map(|s| &s.copy.reads) {
        if !reads.contains(&read) {
            reads.push(read);
        }
    }
    let elsewhere: Vec<&&(String, String)> = reads.iter().filter(|(t, _)| t != table).collect();
    let mut other: std::collections::HashMap<usize, String> = std::collections::HashMap::new();
    if !elsewhere.is_empty() {
        let tables: Vec<String> = elsewhere
            .iter()
            .map(|(t, _)| crate::defs::ddl::regclass_arg(t))
            .collect();
        let names: Vec<&str> = elsewhere.iter().map(|(_, c)| c.as_str()).collect();
        for row in client
            .query(
                "select k.i, pg_catalog.format_type(a.atttypid, a.atttypmod) \
                 from unnest($1::text[], $2::text[]) with ordinality as k(t, c, i) \
                 join pg_catalog.pg_attribute a \
                   on a.attrelid = pg_catalog.to_regclass(k.t) and a.attname = k.c \
                  and a.attnum > 0 and not a.attisdropped",
                &[&tables, &names],
            )
            .await?
        {
            other.insert(row.get::<_, i64>(0) as usize - 1, row.get(1));
        }
    }
    let mut next = 0;
    Ok(reads
        .into_iter()
        .map(|(t, c)| {
            let display = if t == table {
                live.get(c).map(|now| now.display().to_string())
            } else {
                next += 1;
                other.get(&(next - 1)).cloned()
            };
            (
                format!("{t}.{c}"),
                display.unwrap_or_else(|| "no longer there".to_string()),
            )
        })
        .collect())
}

/// The reason a definition is paused for `states`, the columns it created
/// typed from `columns` of `table` whose types define would now give a
/// wider type ([`copies::CopyState::outgrown`]). `inputs` are every source
/// column `states` are typed from, with its live type ([`input_types`]).
///
/// It names a column as the one that widened only when it is the only
/// column they're typed from. Otherwise it names each one with its type,
/// the other table's too: a column typed from both tables of a `JOIN` is
/// reported by the pass of the table whose input changed value type
/// ([`left_to_another_table`]), but names every input, since a modifier-only
/// change names none as the one that changed.
fn outgrown_reason(
    table: &str,
    columns: &[String],
    inputs: &[(String, String)],
    states: &[copies::CopyState],
) -> String {
    let only_input = match (columns, inputs) {
        ([column], [(_, now)]) => Some((column, now)),
        _ => None,
    };
    if let Some((column, now)) = only_input {
        if states.iter().all(|s| s.copy.inferred.is_none()) {
            let held: Vec<String> = states
                .iter()
                .map(|s| format!("{} ({})", s.copy.label(), s.copy_type.display))
                .collect();
            return format!(
                "column {column:?} of {table} widened to {}, and Trellis keeps a copy of it \
                 that can't hold every value of that type: {}",
                states[0].live_type.display,
                held.join(", ")
            );
        }
        return format!(
            "column {column:?} of {table} widened to {now}, and Trellis keeps columns typed \
             from it that can't hold every value of the types define would give them now: {}",
            outgrown_columns(states)
        );
    }
    let named: Vec<String> = inputs
        .iter()
        .map(|(label, now)| format!("{label} ({now})"))
        .collect();
    format!(
        "Trellis keeps columns typed from {} that can't hold every value of the types define \
         would give them now: {}",
        named.join(", "),
        outgrown_columns(states)
    )
}

/// Whether the source columns `from` of `table`, definition `id`'s source
/// (the caller checks: its record is of that table alone), are as it
/// recorded them, so that `states`, the columns Trellis created typed from
/// them, were re-typed outside Trellis rather than outgrown by a
/// source column that widened. Only a column whose type carries no modifier
/// (an integer, a float, a `boolean`, a `uuid`) records its type exactly: a
/// `varchar(50)` that became `text` records as `text` both times. So for any
/// other column, or a copy typed from another table, the answer is `false`
/// and the source is the one named.
async fn copies_retyped_by_hand(
    client: &impl tokio_postgres::GenericClient,
    id: i64,
    table: &str,
    live: &std::collections::HashMap<String, key_types::LiveColumn>,
    from: &[String],
    states: &[copies::CopyState],
) -> Result<bool, CaptureError> {
    use crate::defs::ValueType;
    if states
        .iter()
        .any(|s| s.copy.reads.iter().any(|(t, _)| t != table))
    {
        return Ok(false);
    }
    let recorded = crate::defs::catalog::source_columns_in(client, id).await?;
    for column in from {
        let (Some(was), Some(now)) = (recorded.get(column), live.get(column)) else {
            return Ok(false);
        };
        let exact = matches!(
            was,
            ValueType::Integer(_) | ValueType::Float(_) | ValueType::Boolean | ValueType::Uuid
        );
        if !exact || now.info.value_type != *was {
            return Ok(false);
        }
    }
    Ok(true)
}

/// The reason for `states`, columns Trellis created from `columns` of
/// `table` that someone re-typed to a type too narrow for the one define
/// gives them from the source columns, which are as they were recorded.
fn retyped_by_hand_reason(table: &str, columns: &[String], states: &[copies::CopyState]) -> String {
    format!(
        "Trellis keeps columns typed from {} of {table} that were re-typed outside Trellis \
         and can't hold every value of the types define gives them from that column, which \
         hasn't changed: {}",
        columns.join(", "),
        outgrown_columns(states)
    )
}

/// `states` as a reason lists them: each column, its type, and the type
/// define would give it now.
fn outgrown_columns(states: &[copies::CopyState]) -> String {
    states
        .iter()
        .map(|s| {
            format!(
                "{} ({}, now {})",
                s.copy.label(),
                s.copy_type.display,
                s.live_type.display
            )
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// The `capture_failure` sentence for a definition paused because `sub`
/// replicates into a table it reads.
fn subscribed_error(sub: &crate::defs::subscription::Subscribed) -> String {
    format!("{sub}; then resume the definition to rebuild it, or drop the definition")
}

/// The `capture_failure` sentence for a definition paused because `rls`
/// applies to a table it reads.
fn row_security_error(rls: &crate::defs::row_security::RowSecurity) -> String {
    format!("{rls}; then resume the definition to rebuild it, or drop the definition")
}

/// The `capture_failure` sentence for a definition paused because a table it
/// reads is in a hierarchy, every way it is in one.
fn hierarchy_error(found: &[crate::defs::hierarchy::Hierarchy]) -> String {
    let causes: Vec<String> = found.iter().map(ToString::to_string).collect();
    format!(
        "{}; then resume the definition to rebuild it, or drop the definition",
        causes.join("; ")
    )
}

/// Every definition whose target is `table` (at most one) and that isn't
/// paused for a capture failure yet.
fn unpaused_writers(catalog: &CaptureCatalog, table: &str) -> Vec<i64> {
    catalog
        .definitions
        .iter()
        .filter(|r| r.target == table && !r.capture_failed)
        .map(|r| r.id)
        .collect()
}

/// Every definition that reads `table` at all, as its source or its `JOIN`
/// table, and isn't paused for a capture failure yet.
pub(crate) fn unpaused_readers(catalog: &CaptureCatalog, table: &str) -> Vec<i64> {
    readers_of(catalog, table, &BTreeSet::new(), true)
        .into_iter()
        .filter(|id| {
            catalog
                .definitions
                .iter()
                .any(|r| r.id == *id && !r.capture_failed)
        })
        .collect()
}

/// The remedy a retype pause names. `ALTER TRANSFORM` is not among them: it
/// refuses a paused definition (T0154), and `RESUME` refuses while define
/// would, so editing first is never possible in any key space.
pub(crate) const RETYPE_REMEDY: &str =
    "Change the column back, then RESUME it, or DROP TRANSFORM it and define it again";

#[cfg(test)]
mod tests {
    use super::*;
    use crate::defs::copies::{CopyKind, CopyState, CopyType, TypedCopy};
    use crate::defs::key_types::ColumnType;

    fn ty(display: &str) -> CopyType {
        let oid = match display {
            "integer" => 23,
            "bigint" => 20,
            _ => 0,
        };
        CopyType {
            oid,
            typmod: -1,
            ty: ColumnType {
                type_oid: oid,
                type_name: format!("pg_catalog.{display}"),
                typmod: -1,
            },
            display: display.to_string(),
            sql: display.to_string(),
            collatable: false,
            is_enum: false,
        }
    }

    fn state(column: &str, reads: &[(&str, &str)], inferred: bool) -> CopyState {
        CopyState {
            copy: TypedCopy {
                kind: if inferred {
                    CopyKind::Field
                } else {
                    CopyKind::Passthrough
                },
                table: "\"public\".\"mix\"".to_string(),
                table_name: "public.mix".to_string(),
                column: column.to_string(),
                reads: reads
                    .iter()
                    .map(|(t, c)| (t.to_string(), c.to_string()))
                    .collect(),
                inferred: inferred.then(|| "bigint".to_string()),
            },
            copy_type: ty("integer"),
            live_type: ty("bigint"),
            source_typmod: -1,
            collation: None,
        }
    }

    fn input(label: &str, now: &str) -> (String, String) {
        (label.to_string(), now.to_string())
    }

    /// The resume of definition `upstream` (`up`) re-typed `column` of the
    /// checked table from `integer` to `bigint`.
    fn cause(upstream: i64, column: &str) -> (String, RetypeCause) {
        (
            column.to_string(),
            RetypeCause {
                upstream,
                name: "up".to_string(),
                columns: vec![(
                    column.to_string(),
                    "integer".to_string(),
                    "bigint".to_string(),
                )],
            },
        )
    }

    /// Definition 7, paused for `outgrown` columns typed from columns of
    /// `public.up` and for `rerendered` key columns.
    fn pause(refused: bool, rerendered: &[&str], outgrown: &[&[&str]]) -> Pause {
        let mut columns: Vec<String> = rerendered.iter().map(|c| c.to_string()).collect();
        for from in outgrown {
            for c in from.iter() {
                if !columns.iter().any(|seen| seen == c) {
                    columns.push(c.to_string());
                }
            }
        }
        Pause {
            id: 7,
            columns,
            error: "its own reason".to_string(),
            refused,
            rerendered: rerendered.iter().map(|c| c.to_string()).collect(),
            outgrown: outgrown
                .iter()
                .map(|from| {
                    let reads: Vec<(&str, &str)> = from.iter().map(|c| ("public.up", *c)).collect();
                    (
                        from.iter().map(|c| c.to_string()).collect(),
                        vec![state(from[0], &reads, from.len() > 1)],
                    )
                })
                .collect(),
        }
    }

    /// #828: a pause is the upstream resume's only when every reason it
    /// pauses for is about a column that resume re-typed, and the definition
    /// doesn't fail its own re-validation.
    #[test]
    fn a_pause_is_caused_by_an_upstream_resume_only_when_every_reason_is_its() {
        let causes: HashMap<String, RetypeCause> = [cause(3, "id"), cause(3, "n")].into();
        let caused = pause(false, &[], &[&["id"]])
            .cause(&causes)
            .expect("caused");
        assert_eq!(caused.upstream, 3);
        assert_eq!(
            caused.columns,
            vec![(
                "id".to_string(),
                "integer".to_string(),
                "bigint".to_string()
            )]
        );
        // A column typed from several columns of the table, one re-typed.
        assert!(
            pause(false, &[], &[&["id", "qty"]])
                .cause(&causes)
                .is_some()
        );
        // A key column whose keys render differently, re-typed upstream.
        assert!(pause(false, &["n"], &[]).cause(&causes).is_some());

        // Refused: its own re-validation fails, so its own error stands.
        assert_eq!(pause(true, &[], &[&["id"]]).cause(&causes), None);
        // A reason no resume caused.
        assert_eq!(pause(false, &[], &[&["id"], &["qty"]]).cause(&causes), None);
        assert_eq!(pause(false, &["qty"], &[&["id"]]).cause(&causes), None);
        // Two upstream resumes: nothing records which to wait for.
        let mixed: HashMap<String, RetypeCause> = [cause(3, "id"), cause(4, "n")].into();
        assert_eq!(pause(false, &[], &[&["id"], &["n"]]).cause(&mixed), None);
        // Nothing re-typed at all.
        assert_eq!(pause(false, &[], &[&["id"]]).cause(&HashMap::new()), None);
        // A definition's own resume isn't its upstream.
        let own: HashMap<String, RetypeCause> = [cause(7, "id")].into();
        assert_eq!(pause(false, &[], &[&["id"]]).cause(&own), None);
    }

    /// #828: the message of a pause an upstream resume caused names that
    /// resume, and says the definition resumes on its own once the upstream is
    /// live.
    #[test]
    fn a_caused_pause_names_the_upstream_resume() {
        let causes: HashMap<String, RetypeCause> = [cause(3, "id")].into();
        let paused = pause(false, &[], &[&["id"]]);
        let caused = paused.cause(&causes).expect("caused");
        assert_eq!(
            caused_error("public.up", &caused, &paused),
            "the resume of transform up re-typed public.up.id from integer to bigint, which \
             this definition reads, so the columns Trellis created for this definition from it \
             can't hold every value of the types define would give them now: public.mix.id \
             (integer, now bigint). This definition resumes on its own once up is live again, \
             bringing its columns to the new types and rebuilding it. Or drop the definition \
             and define it again"
        );
    }

    /// A column is named as the one that widened only when it is the only
    /// input. `qty + author.score`, after `score` widens, is checked on the
    /// source table too, where `qty` is its only column and hasn't changed.
    #[test]
    fn an_outgrown_reason_names_a_widened_column_only_when_it_is_the_only_input() {
        let qty = ["qty".to_string()];
        let only = [state("next", &[("public.posts", "qty")], true)];
        assert_eq!(
            outgrown_reason(
                "public.posts",
                &qty,
                &[input("public.posts.qty", "bigint")],
                &only
            ),
            "column \"qty\" of public.posts widened to bigint, and Trellis keeps columns typed \
             from it that can't hold every value of the types define would give them now: \
             public.mix.next (integer, now bigint)"
        );
        let copy = [state("qty", &[("public.posts", "qty")], false)];
        assert_eq!(
            outgrown_reason(
                "public.posts",
                &qty,
                &[input("public.posts.qty", "bigint")],
                &copy
            ),
            "column \"qty\" of public.posts widened to bigint, and Trellis keeps a copy of it \
             that can't hold every value of that type: public.mix.qty (integer)"
        );
        let mixed = [state(
            "z",
            &[("public.posts", "qty"), ("public.authors", "score")],
            true,
        )];
        let reason = outgrown_reason(
            "public.posts",
            &qty,
            &[
                input("public.posts.qty", "integer"),
                input("public.authors.score", "bigint"),
            ],
            &mixed,
        );
        assert_eq!(
            reason,
            "Trellis keeps columns typed from public.posts.qty (integer), \
             public.authors.score (bigint) that can't hold every value of the types define \
             would give them now: public.mix.z (integer, now bigint)"
        );
        assert!(!reason.contains("widened"), "{reason}");
    }

    /// #1539: a column typed from both tables of a `JOIN` is the pass of the
    /// table whose input changed value type, and the pass of the other table
    /// leaves it to that one. Where no input changed value type (a
    /// modifier-only change) or the table's own did, the table's pass
    /// reports it.
    #[test]
    fn a_field_over_both_tables_is_left_to_the_pass_of_the_table_that_changed() {
        let field = state("total", &[("public.a", "r"), ("public.b", "img")], true).copy;
        let a = ("public.a".to_string(), "r".to_string());
        let b = ("public.b".to_string(), "img".to_string());
        let other = ("public.b".to_string(), "unrelated".to_string());
        // `b.img` changed: `a`'s pass leaves it, `b`'s reports it.
        assert!(left_to_another_table(
            "public.a",
            &field,
            std::slice::from_ref(&b)
        ));
        assert!(!left_to_another_table(
            "public.b",
            &field,
            std::slice::from_ref(&b)
        ));
        // `a.r` changed: the other way round.
        assert!(!left_to_another_table(
            "public.a",
            &field,
            std::slice::from_ref(&a)
        ));
        assert!(left_to_another_table(
            "public.b",
            &field,
            std::slice::from_ref(&a)
        ));
        // Both changed: each pass reports its own.
        assert!(!left_to_another_table("public.a", &field, &[a, b]));
        // None changed (a modifier-only change): whichever pass runs reports it.
        assert!(!left_to_another_table("public.a", &field, &[]));
        assert!(!left_to_another_table("public.b", &field, &[]));
        // A changed column the field doesn't read says nothing about it.
        assert!(!left_to_another_table("public.a", &field, &[other]));
    }

    /// A catalog of `(source, join, text, capture_failed)` definitions,
    /// numbered from 1.
    fn catalog(definitions: &[(&str, Option<&str>, &str, bool)]) -> CaptureCatalog {
        CaptureCatalog {
            definitions: definitions
                .iter()
                .enumerate()
                .map(|(i, (source, join, text, capture_failed))| {
                    crate::capture::columns::CaptureReader {
                        id: i as i64 + 1,
                        source: source.to_string(),
                        def: crate::defs::parse(text).unwrap_or_else(|e| panic!("{text}: {e:?}")),
                        capture_failed: *capture_failed,
                        refresh_stamp: None,
                        frozen: false,
                        target: format!("public.t{}", i + 1),
                        joined: join.map(str::to_string).into_iter().collect(),
                    }
                })
                .collect(),
        }
    }

    /// The capture pass pauses exactly the unpaused readers of the virtual
    /// column, from either table of a `JOIN`, naming the column, its
    /// expression and the remedy; a definition on the same table that
    /// doesn't read it, or one already paused, is left alone.
    #[test]
    fn only_the_unpaused_readers_of_a_virtual_column_pause() {
        let catalog = catalog(&[
            (
                "public.bv",
                None,
                "TRANSFORM p FROM bv SELECT g AS g",
                false,
            ),
            (
                "public.bv",
                None,
                "TRANSFORM q FROM bv SELECT img AS img",
                false,
            ),
            (
                "public.bv",
                None,
                "TRANSFORM s FROM bv GROUP BY grp SELECT grp AS grp, SUM(g) AS total",
                false,
            ),
            ("public.bv", None, "TRANSFORM r FROM bv SELECT g AS g", true),
            (
                "public.a",
                Some("public.bv"),
                "TRANSFORM j FROM a JOIN bv ON a.k = bv.g GROUP BY a.grp \
                 SELECT a.grp AS grp, COUNT(*) AS c",
                false,
            ),
            (
                "public.a",
                Some("public.bv"),
                "TRANSFORM k FROM a JOIN bv ON a.k = bv.k GROUP BY a.grp \
                 SELECT a.grp AS grp, SUM(bv.img) AS total",
                false,
            ),
        ]);
        let virtual_g =
            crate::defs::catalog::VirtualColumns::from([("g".to_string(), "img * 2".to_string())]);
        let pauses = super::uncapturable_pauses(&catalog, "public.bv", &virtual_g);
        let error = "column \"g\" of public.bv is a virtual generated column (GENERATED ALWAYS \
                     AS (img * 2) VIRTUAL), which Trellis can't capture: a capture trigger can't \
                     read a value PostgreSQL computes only when a query reads the row; this \
                     definition reads it, so its capture now leaves it out. Make the column \
                     STORED and resume the definition to rebuild it, or drop the definition and \
                     define it again with the expression in place of the column";
        assert_eq!(
            pauses,
            [1, 3, 5]
                .into_iter()
                .map(|id| super::UncapturablePause {
                    id,
                    columns: vec!["g".to_string()],
                    error: error.to_string(),
                })
                .collect::<Vec<_>>()
        );
        // `a` has no virtual column, and no table has before PostgreSQL 18.
        assert!(super::uncapturable_pauses(&catalog, "public.a", &virtual_g).is_empty());
        assert!(
            super::uncapturable_pauses(
                &catalog,
                "public.bv",
                &crate::defs::catalog::VirtualColumns::new()
            )
            .is_empty()
        );
    }

    /// The drain's pauses for a page's `schema_changed` markers take every
    /// reader's row in one sorted statement, first (ADR-0028 I5, #2026), not
    /// table by table: a page whose markers name two tables, the first by
    /// name read by the higher id, would otherwise lock that id and then wait
    /// on the lower one. Frozen with the lower id's row held by another
    /// transaction, which then takes the higher id's, as a sorted taker of
    /// both would: had the pauses gone table by table, the two would
    /// deadlock.
    #[tokio::test]
    async fn a_pages_marker_pauses_lock_their_readers_in_id_order_across_tables() {
        use std::collections::HashMap;

        use crate::defs::ast::ValueType;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = crate::pool::Pool::new(&config).expect("pool");
        let connect = || async {
            let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                .await
                .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
                .batch_execute(&format!(
                    "set search_path to {}, public",
                    crate::config::DEFAULT_SCHEMA
                ))
                .await
                .expect("search path");
            client
        };
        let mut pauser = connect().await;
        pauser
            .batch_execute(
                "create table public.z (id bigint primary key, x numeric); \
                 create table public.a (id bigint primary key, x numeric)",
            )
            .await
            .expect("sources");
        let columns: HashMap<String, ValueType> = ["id", "x"]
            .iter()
            .map(|name| (name.to_string(), ValueType::Numeric))
            .collect();
        let mut ids = Vec::new();
        for text in [
            "TRANSFORM low FROM public.z SELECT x AS v",
            "TRANSFORM high FROM public.a SELECT x AS v",
        ] {
            let def = crate::defs::catalog::create_definition(&pool, text, &columns)
                .await
                .expect(text);
            ids.push(def.id);
        }
        let (low, high) = (ids[0], ids[1]);
        assert!(low < high);
        pauser
            .execute(
                "update transform_definitions set status = 'live' where id = any($1)",
                &[&ids],
            )
            .await
            .expect("live");
        let catalog = crate::capture::columns::load_catalog(&pauser)
            .await
            .expect("catalog");
        let missing = || Missing {
            columns: BTreeSet::from(["x".to_string()]),
            ..Missing::default()
        };
        let by_table: BTreeMap<String, Missing> = [
            ("public.a".to_string(), missing()),
            ("public.z".to_string(), missing()),
        ]
        .into_iter()
        .collect();

        let mut taker = connect().await;
        let other = crate::fence::begin(&mut taker).await.expect("txn");
        other
            .execute(
                "select 1 from transform_definitions where id = $1 for update",
                &[&low],
            )
            .await
            .expect("lock low");
        let other_pid: i32 = other
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let pauser_pid: i32 = pauser
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let pausing = tokio::spawn(async move {
            let paused = pause_marked_readers(&mut pauser, &catalog, &by_table).await;
            (pauser, paused)
        });
        // Wait for the pauses to queue behind `low`'s row: a lock state,
        // which they reach once, not a convergence.
        let watcher = connect().await;
        loop {
            let blocked: bool = watcher
                .query_one(
                    "select $2 = any(pg_blocking_pids($1))",
                    &[&pauser_pid, &other_pid],
                )
                .await
                .expect("blocking pids")
                .get(0);
            if blocked {
                break;
            }
            assert!(
                !pausing.is_finished(),
                "the pauses finished without queuing behind the low reader's row"
            );
            tokio::task::yield_now().await;
        }
        other
            .execute(
                "select 1 from transform_definitions where id = $1 for update",
                &[&high],
            )
            .await
            .expect("the pauses hold no row past the one they wait on");
        other.commit().await.expect("commit");
        let (pauser, paused) = pausing.await.expect("pause task");
        paused.expect("pauses");
        let statuses: Vec<String> = pauser
            .query(
                "select status from transform_definitions where id = any($1) order by id",
                &[&ids],
            )
            .await
            .expect("statuses")
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(statuses, ["paused", "paused"], "both paused");
    }

    /// A pass whose catalog still holds a definition a `DROP TRANSFORM` is
    /// deleting records an unrecorded key column for the others, and nothing
    /// and no error for the dropped one: its record waits on the drop's row
    /// lock and, once the drop commits, skips it, where an insert would fail
    /// `definition_key_types`' foreign key and lose the pass.
    #[tokio::test]
    async fn a_pass_racing_a_drop_skips_the_dropped_definition() {
        use std::collections::HashMap;

        use crate::defs::ast::ValueType;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("config");
        let pool = crate::pool::Pool::new(&config).expect("pool");
        let connect = || async {
            let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                .await
                .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
                .batch_execute(&format!(
                    "set search_path to {}, public",
                    crate::config::DEFAULT_SCHEMA
                ))
                .await
                .expect("search path");
            client
        };
        let mut pass = connect().await;
        pass.batch_execute("create table public.s (id bigint primary key, x numeric)")
            .await
            .expect("source");
        let columns: HashMap<String, ValueType> = ["id", "x"]
            .iter()
            .map(|name| (name.to_string(), ValueType::Numeric))
            .collect();
        let mut ids = Vec::new();
        for text in [
            "TRANSFORM kept FROM public.s SELECT x AS v",
            "TRANSFORM dropped FROM public.s SELECT x AS v",
        ] {
            let def = crate::defs::catalog::create_definition(&pool, text, &columns)
                .await
                .expect(text);
            ids.push(def.id);
        }
        let (kept, dropped) = (ids[0], ids[1]);
        // Both live with their key column unrecorded: the pass records it.
        pass.batch_execute(
            "update transform_definitions set status = 'live'; \
             delete from definition_key_types",
        )
        .await
        .expect("live, unrecorded");
        let catalog = crate::capture::columns::load_catalog(&pass)
            .await
            .expect("catalog");
        let drift = Fingerprints::read(&pass, crate::config::DEFAULT_SCHEMA, &catalog)
            .await
            .expect("fingerprints");

        let mut dropper = connect().await;
        let drop = crate::fence::begin(&mut dropper).await.expect("txn");
        drop.execute(
            "delete from transform_definitions where id = $1",
            &[&dropped],
        )
        .await
        .expect("drop");
        let drop_pid: i32 = drop
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let pass_pid: i32 = pass
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("pid")
            .get(0);
        let checking = tokio::spawn(async move {
            let paused = pause_readers_of_retyped(
                &mut pass,
                crate::config::DEFAULT_SCHEMA,
                &crate::defs::floor::Floors::of_this_binary(),
                "race-drop",
                &catalog,
                &drift,
                "public.s",
            )
            .await;
            (pass, paused)
        });
        // Wait for the pass to queue behind the drop's row: a lock state,
        // which it reaches once, not a convergence.
        let watcher = connect().await;
        loop {
            let blocked: bool = watcher
                .query_one(
                    "select $2 = any(pg_blocking_pids($1))",
                    &[&pass_pid, &drop_pid],
                )
                .await
                .expect("blocking pids")
                .get(0);
            if blocked {
                break;
            }
            assert!(
                !checking.is_finished(),
                "the pass finished without queuing behind the drop"
            );
            tokio::task::yield_now().await;
        }
        drop.commit().await.expect("commit the drop");
        let (pass, paused) = checking.await.expect("pass task");
        assert!(!paused.expect("the pass survives the drop"));
        let recorded: Vec<i64> = pass
            .query(
                "select transform_id from definition_key_types where column_name = 'id'",
                &[],
            )
            .await
            .expect("recorded")
            .into_iter()
            .map(|row| row.get(0))
            .collect();
        assert_eq!(recorded, [kept]);
    }
}
