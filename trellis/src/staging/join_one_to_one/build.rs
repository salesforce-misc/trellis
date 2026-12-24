//! A 1-1 `JOIN`'s build (ADR-0021), one transaction's work at a time:
//! the `M` pass, a chunk of `a`'s primary key, and a Re-derive page of the
//! rebuild sweep. The jobs that run them (claims, fences, the transactions)
//! are `crate::staging::build`'s (`staging/build/join_one_to_one.rs`).
//!
//! Every step takes a page's locks in a page's order (the parent module), so
//! a build step and a drain page on one row queue on a `J` row or an entry,
//! and the one that comes second reads what the first committed. The steps
//! and their order are
//! docs/decisions/0021-one-to-one-join-transforms.md#a-build-fills-every-m-then-r-and-the-target.
//!
//! - **`M`**: every key of `b` ∪ `M` in batches, each a page of `b`
//!   Re-derives without the fan-out: `b`'s rows in primary-key order
//!   ([`m_batch`]), those with a `NULL` key part ([`m_null_batch`]), then
//!   `M`'s live entries whose `b` row is gone ([`m_gone_batch`]). It is the
//!   plan job's first step, before it enqueues a chunk, so every chunk reads
//!   the `M` the build made.
//! - **A chunk** ([`run_chunk`]): `(lo, hi]` of `a`'s primary key. Three
//!   checks roll it back with [`ApplyError::JoinKeyMoved`], a transient
//!   failure its retry gets past with the late key in K: the insert's keys
//!   ([`insert_from_read`]), the locked entries' held keys and the Re-derive
//!   read's keys must each be in K.
//! - **A sweep page** ([`rederive`]): a page of `a` Re-derives.

use std::collections::{BTreeMap, HashSet};

use tokio_postgres::Transaction;
use tokio_postgres::types::ToSql;

use crate::defs::ddl::{self, PrimaryKeyColumn};
use crate::defs::join::{Position, Side};
use crate::defs::ledger as schema;
use crate::metrics::{self, BuildStatement};
use crate::pool::quote_ident;

use super::super::apply::ApplyError;
use super::super::target_mutations::TargetMutations;
use super::{
    Entries, JoinOneToOnePlan, JoinShape, PageKeys, Record, WriteOrigin, apply_page, fold, held,
    key_parts, key_set, lock_keys, lock_side, moved_key, rederive_read, update_side, write_target,
};

/// What one build chunk did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct ChunkOutcome {
    /// The `a` keys it re-derived.
    pub keys: usize,
    /// The target rows it inserted or changed.
    pub written: usize,
    /// The target rows it deleted.
    pub deleted: usize,
}

/// A page of Re-derives of `keys` (encoded primary keys of `side`'s table),
/// in `txn`, the parent module's page with every record a Re-derive.
/// `fan_out` false leaves out the fan-out of the `M` entries it changes (the
/// `M` pass). The rows it writes are staged for the target's readers in
/// `txn`, after its last target write, so the caller takes no target row lock
/// after it. Returns the target rows it wrote and deleted.
pub(crate) async fn rederive(
    txn: &Transaction<'_>,
    shape: &std::sync::Arc<JoinShape>,
    side: Side,
    keys: &[String],
    fan_out: bool,
) -> Result<(usize, usize), ApplyError> {
    if keys.is_empty() {
        return Ok((0, 0));
    }
    let records: Vec<Record> = keys
        .iter()
        .map(|key| Record {
            key: key.clone(),
            apply: None,
            old_image: None,
        })
        .collect();
    let mut b = vec![Vec::new(); shape.positions().len()];
    let a = match side {
        Side::From => records,
        Side::Joined(position) => {
            b[position.index()] = records;
            Vec::new()
        }
    };
    let plan = JoinOneToOnePlan {
        shape: shape.clone(),
        a,
        b,
        truncate: None,
        fan_out,
        held_origin: Default::default(),
        holds_a: false,
        a_origins: Default::default(),
        held: Default::default(),
    };
    // A Re-derive page's segment is its read's; the page's own only stamps
    // Applies, of which it has none. Its target writes reach the target's
    // readers in `txn`, with an unknown origin, as a plain 1-1 build's do.
    let mut mutations = TargetMutations::new();
    let counts = apply_page(txn, &plan, 0, 0, &mut mutations).await?;
    mutations.flush(txn).await?;
    Ok(counts)
}

/// One batch of the `M` pass: up to `limit` keys of `b` after `after` (an
/// encoded key; `None` from the start) in `m_pk`'s order, as a page of `b`
/// Re-derives without the fan-out ([`rederive`]). `m_pk` is `b`'s primary
/// key, read once for the whole pass, so its collations hold across the
/// batches. Returns the last key it read, `None` when it read fewer than
/// `limit` keys: then the walk of `b` is done. A key with a `NULL` part is in
/// no batch's range; [`m_null_batch`] reads those.
pub(crate) async fn m_batch(
    txn: &Transaction<'_>,
    shape: &std::sync::Arc<JoinShape>,
    position: Position,
    m_pk: &[PrimaryKeyColumn],
    after: Option<&str>,
    limit: i64,
) -> Result<Option<String>, ApplyError> {
    let table = shape.joined_at(position).table();
    let idents: Vec<String> = m_pk
        .iter()
        .map(|c| format!("t.{}", quote_ident(&c.name)))
        .collect();
    let not_null: Vec<String> = idents.iter().map(|c| format!("{c} is not null")).collect();
    let order: Vec<String> = idents
        .iter()
        .zip(m_pk)
        .map(|(ident, c)| c.ordered(ident))
        .collect();
    let decoded: Vec<String> = match after {
        Some(after) => ddl::split_pk_key(m_pk, table, after)?
            .into_iter()
            .map(|part| part.map(|c| c.into_owned()).unwrap_or_default())
            .collect(),
        None => Vec::new(),
    };
    let after_cmp = if after.is_some() {
        format!(
            " and {}",
            crate::defs::backfill::pk_row_cmp(&idents, m_pk, ">", 1)
        )
    } else {
        String::new()
    };
    let mut params: Vec<&(dyn ToSql + Sync)> = vec![&limit];
    params.extend(decoded.iter().map(|v| v as &(dyn ToSql + Sync)));
    let started = crate::clock::now();
    let keys: Vec<String> = txn
        .query(
            &format!(
                "select ({k}) from {b} t where {not_null}{after_cmp} order by {order} limit $1",
                k = ddl::pk_key_sql_expr(m_pk, Some("t")),
                b = ddl::qualified_source_table(table),
                not_null = not_null.join(" and "),
                order = order.join(", "),
            ),
            &params,
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    metrics::record_build_statement(BuildStatement::ChunkKeys, crate::clock::elapsed(started));
    rederive(txn, shape, Side::Joined(position), &keys, false).await?;
    let full = i64::try_from(keys.len()).is_ok_and(|n| n >= limit);
    Ok(if full { keys.last().cloned() } else { None })
}

/// One batch of the `M` pass over the keys of `b` with a `NULL` part, which
/// no [`m_batch`] range holds: up to `limit` of them after `after` in their
/// encoded text's byte order, as a page of `b` Re-derives without the
/// fan-out. Only a `b` keyed by a nullable unique index (another transform's
/// target) has any; for every other `b` it reads nothing. Returns the last
/// key it read, `None` when it read fewer than `limit` keys.
pub(crate) async fn m_null_batch(
    txn: &Transaction<'_>,
    shape: &std::sync::Arc<JoinShape>,
    position: Position,
    m_pk: &[PrimaryKeyColumn],
    after: Option<&str>,
    limit: i64,
) -> Result<Option<String>, ApplyError> {
    let nullable: Vec<String> = m_pk
        .iter()
        .filter(|c| c.nullable)
        .map(|c| format!("t.{} is null", quote_ident(&c.name)))
        .collect();
    if nullable.is_empty() {
        return Ok(None);
    }
    let k = ddl::pk_key_sql_expr(m_pk, Some("t"));
    let keys: Vec<String> = txn
        .query(
            &format!(
                "select k from (select ({k}) as k from {b} t where {nullable}) n \
                 where $2::text is null or k > $2 collate \"C\" \
                 order by k collate \"C\" limit $1",
                b = ddl::qualified_source_table(shape.joined_at(position).table()),
                nullable = nullable.join(" or "),
            ),
            &[&limit, &after],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    rederive(txn, shape, Side::Joined(position), &keys, false).await?;
    let full = i64::try_from(keys.len()).is_ok_and(|n| n >= limit);
    Ok(if full { keys.last().cloned() } else { None })
}

/// One batch of the `M` pass over `M` itself: up to `limit` live entries
/// after `after` in key order, and a page of `b` Re-derives without the
/// fan-out of those whose `b` row is gone, which tombstones them. These are
/// entries of rows deleted before the build that no captured change will
/// reach: on a rebuild in place, rows deleted past capture. A row the probe
/// finds is one the walk of `b` re-derived, or one inserted since, whose
/// insert is a captured change its own page applies. `m_pk` is `b`'s primary
/// key, which the probe reads `b` by. Returns the last key it read, `None`
/// when it read fewer than `limit` entries.
pub(crate) async fn m_gone_batch(
    txn: &Transaction<'_>,
    shape: &std::sync::Arc<JoinShape>,
    position: Position,
    m_pk: &[PrimaryKeyColumn],
    after: Option<&str>,
    limit: i64,
) -> Result<Option<String>, ApplyError> {
    let key = quote_ident(schema::KEY_COLUMN);
    let tombstone = quote_ident(schema::TOMBSTONE_COLUMN);
    let started = crate::clock::now();
    let entries: Vec<String> = txn
        .query(
            &format!(
                "select l.{key} from {m} l where not l.{tombstone} {after} \
                 order by l.{key} limit $1",
                m = shape.joined_at(position).m_ident(),
                after = if after.is_some() {
                    format!("and l.{key} > $2")
                } else {
                    "and $2::text is null".to_string()
                },
            ),
            &[&limit, &after],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    let refs: Vec<&str> = entries.iter().map(String::as_str).collect();
    let present: HashSet<String> = if refs.is_empty() {
        HashSet::new()
    } else {
        let probe = super::super::apply::live_rows_query(
            shape.joined_at(position).table(),
            m_pk,
            &[],
            &refs,
        )?;
        super::super::ledger::query_by_entry_key(
            txn,
            &format!("select m.k from ({}) m", probe.docs),
            &probe.params(),
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect()
    };
    metrics::record_build_statement(BuildStatement::ChunkKeys, crate::clock::elapsed(started));
    let gone: Vec<String> = entries
        .iter()
        .filter(|key| !present.contains(*key))
        .cloned()
        .collect();
    rederive(txn, shape, Side::Joined(position), &gone, false).await?;
    let full = i64::try_from(entries.len()).is_ok_and(|n| n >= limit);
    Ok(if full { entries.last().cloned() } else { None })
}

/// Runs one build chunk, `(lo, hi]` of `a`'s primary key (encoded, as
/// `backfill_chunks` stores the bounds; `lo` `None` for the first chunk), in
/// `txn`, a `READ COMMITTED` transaction the caller commits. `range_pk` is
/// `a`'s key with the collations its plan job walked under.
///
/// A key quarantined for the definition (`poison`) is left out, as a plain 1-1
/// chunk leaves it out, and so is a key with a `NULL` part, which no range
/// holds.
pub(crate) async fn run_chunk(
    txn: &Transaction<'_>,
    shape: &JoinShape,
    range_pk: &[PrimaryKeyColumn],
    lo: Option<&str>,
    hi: &str,
) -> Result<ChunkOutcome, ApplyError> {
    let decode = |text: &str| -> Result<Vec<String>, ApplyError> {
        Ok(ddl::split_pk_key(range_pk, &shape.source_table, text)?
            .into_iter()
            .map(|part| part.map(|c| c.into_owned()).unwrap_or_default())
            .collect())
    };
    let (lo, hi) = (lo.map(decode).transpose()?, decode(hi)?);
    let idents: Vec<String> = range_pk
        .iter()
        .map(|c| format!("s.{}", quote_ident(&c.name)))
        .collect();
    let range = crate::defs::backfill::pk_range_where(&idents, range_pk, &lo);
    let bounds = crate::defs::backfill::range_params(&lo, &hi);
    let n = bounds.len();
    let a = ddl::qualified_source_table(&shape.source_table);
    let k_src = ddl::pk_key_sql_expr(&shape.pk, Some("s"));

    // 1. The range's keys and their rows' join keys, unlocked: the
    // Re-derives' part of K.
    let started = crate::clock::now();
    let not_null: Vec<String> = idents.iter().map(|c| format!("{c} is not null")).collect();
    let live_cols: Vec<String> = shape
        .key
        .iter()
        .map(|c| format!("(s.{})::text", quote_ident(&c.name)))
        .collect();
    let mut params = bounds.clone();
    params.push(&shape.source_table);
    params.push(&shape.target);
    let rows = txn
        .query(
            &format!(
                "select ({k_src}), {live} from {a} s where {range} and {not_null} \
                 and not exists (select 1 from poison p \
                                 join transform_definitions d on d.id = p.transform_id \
                                 where p.src_table = ${src} and p.key = ({k_src}) \
                                   and d.target_table = ${tgt})",
                live = live_cols.join(", "),
                not_null = not_null.join(" and "),
                src = n + 1,
                tgt = n + 2,
            ),
            &params,
        )
        .await?;
    metrics::record_build_statement(BuildStatement::ChunkKeys, crate::clock::elapsed(started));
    if rows.is_empty() {
        return Ok(ChunkOutcome::default());
    }
    let arity = shape.key.len();
    let records: Vec<Record> = rows
        .iter()
        .map(|row| Record {
            key: row.get(0),
            apply: None,
            old_image: None,
        })
        .collect();
    let live: Vec<Vec<Option<String>>> = rows.iter().map(|row| key_parts(row, 1, arity)).collect();
    let records = fold(&records);

    // 2. The lock row, K, then `J`.
    txn.execute(
        &super::super::join::lock_row_sql(&shape.lock, super::super::join::LockRowMode::Share),
        &[],
    )
    .await?;
    let mut k = shape.empty_keys();
    key_set(txn, shape, Side::From, &records, &live, &mut k).await?;
    // Test-only pause point. See `super::super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::super::interleave::pause_at(
        txn,
        super::super::interleave::PausePoint::BeforeJoin1Lock,
        &shape.target,
    )
    .await?;
    lock_keys(txn, shape, &chunk_skip_j(shape, &k)).await?;

    // 3. Insert-from-read: the entries of the rows that have none.
    let keys: Vec<&str> = records.keys().copied().collect();
    let inserted = insert_from_read(txn, shape, &range, &bounds, &keys, &k).await?;

    // 4. The rest: the page's entry lock, held-key check, read and I2.
    let remaining: BTreeMap<&str, &Record> = records
        .iter()
        .filter(|(key, _)| !inserted.contains(**key))
        .map(|(key, record)| (*key, *record))
        .collect();
    let (placeholders, _) =
        lock_side(txn, shape, Side::From, &remaining, 0, true, (&k, &k), &[]).await?;
    let rederived: Vec<String> = remaining.keys().map(|key| key.to_string()).collect();
    // A chunk writes only its own target, so no ring row of the table it
    // reads carries its xid: the snapshot stays as Postgres takes it.
    let read = rederive_read(
        txn,
        shape,
        Side::From,
        &shape.pk,
        &rederived,
        (&k, &k),
        0,
        true,
    )
    .await?;
    let changed = update_side(
        txn,
        shape,
        Side::From,
        &remaining,
        &placeholders,
        &read,
        true,
    )
    .await?;

    // 5. The target rows.
    // Test-only pause point. See `super::super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::super::interleave::pause_at(
        txn,
        super::super::interleave::PausePoint::BeforeJoin1Recompute,
        &shape.target,
    )
    .await?;
    let mut written_keys: Vec<&str> = inserted
        .iter()
        .chain(changed.iter())
        .map(String::as_str)
        .collect();
    written_keys.sort_unstable();
    written_keys.dedup();
    // The rows reach the target's readers in the chunk's transaction, with
    // an unknown origin, as a plain 1-1 build's do.
    let mut mutations = TargetMutations::new();
    // Planted bug: the chunk writes every row of the join, its `WHERE`
    // ignored. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let unfiltered = crate::plant::fires(
        crate::plant::Plant::Join1WhereBuildUnfiltered,
        shape.predicate.is_some(),
    )
    .then(|| {
        let mut unfiltered = shape.clone();
        unfiltered.predicate = None;
        unfiltered
    });
    #[cfg(any(test, feature = "test-util"))]
    let shape = unfiltered.as_ref().unwrap_or(shape);
    let (written, deleted) = write_target(
        txn,
        shape,
        &written_keys,
        Entries::Changed,
        WriteOrigin::All(&held::HeldOrigin::unknown()),
        &mut mutations,
    )
    .await?;
    mutations.flush(txn).await?;
    Ok(ChunkOutcome {
        keys: records.len(),
        written,
        deleted,
    })
}

/// Step 3 of a chunk: one statement reads the live rows of `keys` in the
/// chunk's range (`range`, bound by `bounds`) and inserts an entry for each
/// that has none, its basis the statement's `pg_current_snapshot()`, sorted
/// as a page inserts its placeholders. An entry is this transaction's own row
/// from the insert, so it is locked already. Returns the keys it inserted.
/// One whose join key isn't in `k` moved after the chunk's unlocked read, so
/// the chunk rolls back with [`ApplyError::JoinKeyMoved`] and its retry locks
/// that key.
async fn insert_from_read(
    txn: &Transaction<'_>,
    shape: &JoinShape,
    range: &str,
    bounds: &[&(dyn ToSql + Sync)],
    keys: &[&str],
    k: &PageKeys,
) -> Result<HashSet<String>, ApplyError> {
    let key = quote_ident(schema::KEY_COLUMN);
    let basis = quote_ident(schema::BASIS_COLUMN);
    let names: Vec<String> = shape
        .r_columns
        .iter()
        .map(|c| quote_ident(&c.name))
        .collect();
    let from_s: Vec<String> = names.iter().map(|n| format!("s.{n}")).collect();
    let k_src = ddl::pk_key_sql_expr(&shape.pk, Some("s"));
    let mut params: Vec<&(dyn ToSql + Sync)> = bounds.to_vec();
    let keys_param = params.len() + 1;
    params.push(&keys);
    let started = crate::clock::now();
    let rows = txn
        .query(
            &format!(
                "insert into {r} as l ({key}, {basis}{comma}{names}) \
                 select ({k_src}), pg_catalog.pg_current_snapshot(){comma}{from_s} \
                 from {a} s where {range} and ({k_src}) = any(${keys_param}::text[]) \
                 order by ({k_src}) collate \"C\" \
                 on conflict ({key}) do nothing \
                 returning l.{key}, {texts}",
                r = shape.r.ident,
                comma = if names.is_empty() { "" } else { ", " },
                names = names.join(", "),
                from_s = from_s.join(", "),
                a = ddl::qualified_source_table(&shape.source_table),
                texts = shape.key_texts(Side::From, "l").join(", "),
            ),
            &params,
        )
        .await?;
    metrics::record_build_statement(BuildStatement::ChunkLock, crate::clock::elapsed(started));
    // Planted bug: the chunk doesn't check the keys its insert-from-read
    // found. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let unchecked = crate::plant::fires(crate::plant::Plant::Join1ChunkNoKey, !rows.is_empty());
    #[cfg(not(any(test, feature = "test-util")))]
    let unchecked = false;
    let arity = shape.key.len();
    if !unchecked
        && rows
            .iter()
            .any(|row| chunk_moved_key(shape, &key_parts(row, 1, arity), k))
    {
        #[cfg(any(test, feature = "test-util"))]
        super::super::interleave::note_join_key_moved(txn).await;
        return Err(ApplyError::JoinKeyMoved {
            target: shape.target.clone(),
        });
    }
    Ok(rows.iter().map(|row| row.get(0)).collect())
}

/// The positions (their indexes) the planted `star_chunk_skip_j_last` and
/// `star_chunk_skip_j_first` leave out of a star chunk's `J` set and its
/// insert's late-key check, each with its plant: none for a chain. Each is
/// passed to `crate::plant::fires`, armed or not, so a baseline counts its
/// reaches. See `crate::plant`.
#[cfg(any(test, feature = "test-util"))]
fn chunk_skip(shape: &JoinShape) -> Vec<(crate::plant::Plant, usize)> {
    if !shape.is_star() {
        return Vec::new();
    }
    vec![
        (
            crate::plant::Plant::StarChunkSkipJLast,
            shape.positions.len() - 1,
        ),
        (crate::plant::Plant::StarChunkSkipJFirst, 0),
    ]
}

/// The keys a chunk locks in `J`: `k`, but under a planted bug a star's keys
/// at one position left out ([`chunk_skip`]).
fn chunk_skip_j(shape: &JoinShape, k: &PageKeys) -> PageKeys {
    #[cfg(any(test, feature = "test-util"))]
    for (plant, i) in chunk_skip(shape) {
        if crate::plant::fires(plant, !k[i].is_empty()) {
            let mut locked = k.clone();
            locked[i].clear();
            return locked;
        }
    }
    let _ = shape;
    k.clone()
}

/// Whether a key of a row the chunk's insert-from-read found isn't in `k`
/// ([`moved_key`]), but under a planted bug not when the only such key is at
/// the position [`chunk_skip`] names.
fn chunk_moved_key(shape: &JoinShape, parts: &[Option<String>], k: &PageKeys) -> bool {
    if !moved_key(shape, Side::From, parts, k) {
        return false;
    }
    #[cfg(any(test, feature = "test-util"))]
    {
        let skips = chunk_skip(shape);
        if !skips.is_empty() {
            let missing: Vec<usize> = shape
                .split_key(Side::From, parts)
                .into_iter()
                .filter(|(position, key)| !k[position.index()].contains(key))
                .map(|(position, _)| position.index())
                .collect();
            for (plant, i) in skips {
                if crate::plant::fires(plant, missing == [i]) {
                    return false;
                }
            }
        }
    }
    true
}
