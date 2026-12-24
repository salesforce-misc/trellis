//! The one seam every write to a Trellis-owned target table goes through.
//!
//! A target is never trigger-captured. A definition reading another's target
//! learns of its changes only from the rows the writer stages here, in the
//! write's own transaction (ADR-0002, "Multi-hop";
//! docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md#downstream-propagation-and-why-it-terminates).
//! Each staged key is the target's own row identity (`ddl::pk_key_sql_expr`),
//! and the staged rows commit or roll back with the write.
//!
//! # Why it is structural
//!
//! Every target writer takes a `&mut TargetMutations` and reports each
//! physically-changed key into it ([`TargetMutations::record`]). No writer
//! returns the changed keys, so a caller cannot forget to propagate them, and
//! a [`TargetMutations`] leaves a transaction only through
//! [`TargetMutations::into_staged`] (or [`TargetMutations::flush`]).
//!
//! The seam stages only for readers already applying when the writer checks.
//! A new reader's build waits on a fence for the writers that checked earlier
//! (docs/staging-and-claiming/builds.md#a-seam-fed-source-takes-a-fence),
//! found by their lock on the seam marker. The check therefore first takes
//! the transaction's id and the marker, in a statement of its own, so its
//! snapshot is taken after both: a writer that checked before its first
//! write would otherwise get an id above the fence, and one without the
//! marker would be invisible to it.
//!
//! # The image feed
//!
//! A target with an applying group-basis aggregate or `JOIN` reader
//! ([`TargetInfo::image_feed`]) stages each changed key as a
//! [`StagedChange::Cdc`] row, not a `Recompute`, and every reader of that
//! target consumes the same rows (one feed per target):
//!
//! - `old_image` is the key's prior image; `new_image` is re-read by key in
//!   [`TargetMutations::into_staged`] after every write, so no writer can
//!   hand in a wrong one: every recorded key is still row-locked by this
//!   transaction or gone. A key created and deleted in one transaction stages
//!   nothing. An aggregate group with no visible row is absent from both.
//! - `lsn` is the write token, `row_txid` the writer's transaction, and
//!   `origin_lsn` the earliest source commit behind the key's writes.
//!
//! [`TargetInfo`] is resolved once per transaction, so a writer that resolved
//! it before an image reader existed stages a `Recompute` (or nothing); the
//! reader's build fence covers it.
//!
//! # The write token
//!
//! A seam row's `lsn` is `pg_current_wal_insert_lsn()`, read once per
//! transaction in [`TargetMutations::into_staged`], after every row lock and
//! write the transaction took. Writers of one key serialize on its row lock
//! (on a 1-1 target, on its ledger entry first), so the later committer reads
//! the higher token and one key's images chain. A token read before the lock
//! would let a writer stage the newer image under the older token (the
//! `seam_token_early` plant). So no writer takes a row lock on a target after
//! reading the token.

use std::borrow::Cow;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::time::SystemTime;

use tokio_postgres::Transaction;
use tokio_postgres::types::{PgLsn, ToSql};

use super::append::{self, CdcOp, StagedChange};
use super::apply::{
    ApplyError, MAX_HOP_GEN, earliest_src_changed, live_row_columns, row_as_text_jsonb_sql,
};
use super::fold::earliest_origin;
use super::keyset::{ArmSql, Keyset};
use crate::defs::ddl::{self, PrimaryKeyColumn};

/// The sequence a seam writer reads before its check, whose lock names it
/// to a seam-fed build's fence (`super::build`'s `fence_settled`).
pub(crate) const SEAM_MARKER: &str = "seam_marker";

/// A seam writer's first statement: its transaction id and the seam
/// marker's lock, which Postgres holds until the transaction ends, through
/// a rolled-back savepoint (`super::retire::lock_writers_sql`).
const SEAM_CHECK_SQL: &str = "select pg_current_xact_id(), pg_sequence_last_value('seam_marker')";

/// One changed key's accumulated state — see [`TargetMutations::record`].
#[derive(Debug, Clone)]
struct KeyMutation {
    prior_image: Option<String>,
    hop_gen: i32,
    src_changed: Option<SystemTime>,
    /// The earliest source commit behind the key's writes, `None` if any is
    /// unknown: see [`StagedChange::Recompute::origin_lsn`].
    origin_lsn: Option<PgLsn>,
}

/// What [`TargetMutations`] knows about one target, resolved once per
/// accumulator (so once per Phase 3 transaction).
#[derive(Debug, Clone)]
struct TargetInfo {
    /// Whether anything consumes this target's changes: an applying definition
    /// reads it (as its source or a `JOIN`'s joined table).
    has_readers: bool,
    /// The target's live column list, only resolved when `has_readers`.
    image_columns: Vec<String>,
    /// `Some` when the target's feed carries exact images, so its rows are
    /// staged CDC-shaped (see the module doc's "The image feed").
    image_feed: Option<ImageFeed>,
}

/// What staging CDC-shaped rows for a target needs beyond its images.
#[derive(Debug, Clone)]
struct ImageFeed {
    /// The target's row identity, in declared order: what every writer's
    /// recorded key encodes (`ddl::pk_key_sql_expr`), used to re-read each
    /// key's new image.
    key_columns: Vec<PrimaryKeyColumn>,
}

/// Whether an applying definition that needs exact images reads `$1` (see
/// the module doc's "The image feed"): a `JOIN` transform (aggregate or 1-1,
/// where a joined table's change needs the old join key) with the table
/// on any side, or an aggregate on the group basis, which is the one kind of
/// definition with a hidden table named by its id in the catalog's schema
/// (`super::group_basis::hidden_table_name`). `reads` is the predicate that
/// the definition row reads a table ([`readers_of`]).
fn image_readers_sql(reads: fn(&str, &str) -> String) -> String {
    format!(
        "select exists (select 1 from transform_definitions d \
             where {} and {} \
               and (d.join_table is not null or exists ( \
                   select 1 from pg_catalog.pg_class c \
                   where c.relname = {} \
                     and c.relnamespace = (select relnamespace from pg_catalog.pg_class \
                                           where oid = 'transform_definitions'::regclass))))",
        reads("d", "$1"),
        crate::defs::model::applying_sql("d"),
        super::group_basis::hidden_table_name_sql("d.id"),
    )
}

/// Whether an applying definition reads `target` (as its source or a joined
/// table at any position), and whether one that needs exact images does
/// ([`image_readers_sql`]); `reads` is the predicate that a definition row
/// reads a table, [`crate::defs::catalog::reads_table_sql`].
async fn readers_of(
    txn: &Transaction<'_>,
    target: &str,
    reads: fn(&str, &str) -> String,
) -> Result<(bool, bool), ApplyError> {
    let row = txn
        .query_one(
            &format!(
                "select exists (select 1 from transform_definitions \
                 where {} and {}), ({})",
                reads("transform_definitions", "$1"),
                crate::defs::model::APPLYING_SQL,
                image_readers_sql(reads),
            ),
            &[&target],
        )
        .await?;
    Ok((row.get(0), row.get(1)))
}

/// Resolves the seam's [`ImageFeed`] for `target`, or `None` when its feed
/// stays image-less: no applying definition that needs images reads it
/// (`image_readers`).
///
/// An aggregate target qualifies like any other: its row identity is its
/// `UNIQUE NULLS NOT DISTINCT` grouping columns, which [`read_new_images`]
/// matches NULL-safely.
async fn resolve_image_feed(
    txn: &Transaction<'_>,
    target: &str,
    image_readers: bool,
) -> Result<Option<ImageFeed>, ApplyError> {
    if !image_readers {
        return Ok(None);
    }
    let key_columns = ddl::identity_key_columns(txn, target).await?;
    if key_columns.is_empty() {
        // Unreachable for a table Trellis created: a 1-1 target has a
        // primary key and an aggregate target its grouping-column
        // constraint. With no identity there is nothing to re-read a key by,
        // so the target falls back to image-less recomputes.
        return Ok(None);
    }
    Ok(Some(ImageFeed { key_columns }))
}

/// Every key one transaction changed in every target table it wrote, keyed
/// by the target's qualified identity (`transform_definitions.target_table`).
/// See the module doc comment.
#[derive(Debug, Default)]
#[must_use = "a TargetMutations must be staged (into_staged/flush) in the transaction that wrote it"]
pub struct TargetMutations {
    targets: HashMap<String, TargetInfo>,
    touched: BTreeMap<String, BTreeMap<String, KeyMutation>>,
    /// The targets whose own settle step this transaction has finished
    /// ([`Self::mark_settled`]).
    settled: HashSet<String>,
    /// Test-only: `Some(has_readers)` treats every target as read (or
    /// unread) without asking the catalog, for unit tests that drive a
    /// writer against a bare database with no Trellis schema in it.
    #[cfg(test)]
    assume_readers: Option<bool>,
    /// Planted bug `seam_token_early`: the write token read when the page
    /// began ([`Self::plant_early_token`]). See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    early_token: Option<PgLsn>,
}

/// [`TargetMutations::into_staged`]'s output: the downstream rows to append,
/// every target whose propagation would exceed [`MAX_HOP_GEN`] with the worst
/// hop generation seen, and the transaction's write token.
pub(crate) struct Propagation {
    pub changes: Vec<StagedChange>,
    pub hop_bound_tables: Vec<String>,
    pub worst_hop_gen: i32,
    /// `pg_current_wal_insert_lsn()`, read after every row lock and write
    /// this transaction took (see the module doc's "The write token"), or
    /// `None` when the transaction stages nothing. One token covers every
    /// key the transaction changed.
    pub write_token: Option<PgLsn>,
}

impl TargetMutations {
    pub fn new() -> Self {
        Self::default()
    }

    /// A [`TargetMutations`] that never consults the catalog and treats every
    /// target as read (with no image columns) — see `assume_readers`.
    #[cfg(test)]
    pub(crate) fn assuming_read() -> Self {
        Self {
            assume_readers: Some(true),
            ..Self::default()
        }
    }

    async fn info(
        &mut self,
        txn: &Transaction<'_>,
        target: &str,
    ) -> Result<&TargetInfo, ApplyError> {
        #[cfg(test)]
        if let Some(has_readers) = self.assume_readers {
            self.targets
                .entry(target.to_string())
                .or_insert(TargetInfo {
                    has_readers,
                    image_columns: Vec::new(),
                    image_feed: None,
                });
        }
        if !self.targets.contains_key(target) {
            // The transaction's id and the seam marker before the first
            // check, in a statement of its own (module doc, "Why it is
            // structural"). A no-op once it has both.
            let first = self.targets.is_empty();
            #[allow(unused_mut)]
            let mut marker_late = false;
            // Planted bug: the marker taken after the check. See
            // `crate::plant`.
            #[cfg(any(test, feature = "test-util"))]
            if first {
                marker_late = crate::plant::fires(crate::plant::Plant::SeamMarkerAfterCheck, true);
            }
            if marker_late {
                txn.execute("select pg_current_xact_id()", &[]).await?;
            } else if first {
                txn.execute(SEAM_CHECK_SQL, &[]).await?;
            }
            // Mirrors `catalog::dependents_of`'s own status filter: a reader
            // apply doesn't maintain yet is excluded from applies anyway, and
            // its build reads the target after this commit.
            let readers = readers_of(txn, target, crate::defs::catalog::reads_table_sql).await?;
            // Planted bug: only the source and the first joined table count
            // as a definition's reads, so a star reading the target at a
            // later position is no reader. See `crate::plant`.
            #[cfg(any(test, feature = "test-util"))]
            let readers = if crate::plant::visit(crate::plant::Plant::StarReadsFirstOnly) {
                let first = readers_of(txn, target, |d, table| {
                    format!("({d}.source_table = {table} or {d}.join_table = {table})")
                })
                .await?;
                if crate::plant::fires(crate::plant::Plant::StarReadsFirstOnly, first != readers) {
                    first
                } else {
                    readers
                }
            } else {
                readers
            };
            let (direct_readers, image_readers) = readers;
            let image_feed = resolve_image_feed(txn, target, image_readers).await?;
            let has_readers = direct_readers || image_feed.is_some();
            let image_columns = if has_readers {
                live_row_columns(txn, target).await?
            } else {
                Vec::new()
            };
            #[cfg(any(test, feature = "test-util"))]
            super::interleave::pause_at(txn, super::interleave::PausePoint::AfterSeamCheck, target)
                .await?;
            if marker_late {
                txn.execute(SEAM_CHECK_SQL, &[]).await?;
            }
            self.targets.insert(
                target.to_string(),
                TargetInfo {
                    has_readers,
                    image_columns,
                    image_feed,
                },
            );
        }
        Ok(&self.targets[target])
    }

    /// Planted bug `seam_token_early`: reads the write token now, before
    /// the page takes any row lock, for [`Self::into_staged`] to stage with
    /// instead of the token read after the last write. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    pub(crate) async fn plant_early_token(
        &mut self,
        txn: &Transaction<'_>,
    ) -> Result<(), ApplyError> {
        if crate::plant::armed() == Some(crate::plant::Plant::SeamTokenEarly) {
            self.early_token = Some(read_write_token(txn).await?);
        }
        Ok(())
    }

    /// The SQL expression (over `alias`) that renders one of `target`'s rows
    /// as the prior-image text a writer should capture, or `None` when no
    /// applying definition reads `target` and so nothing would ever consume it.
    /// Built with `apply::row_as_text_jsonb_sql`, the same rendering every
    /// other image in the ring uses.
    pub async fn image_sql(
        &mut self,
        txn: &Transaction<'_>,
        target: &str,
        alias: &str,
    ) -> Result<Option<String>, ApplyError> {
        let info = self.info(txn, target).await?;
        Ok(info
            .has_readers
            .then(|| row_as_text_jsonb_sql(alias, &info.image_columns)))
    }

    /// The columns [`Self::image_sql`] renders for `target`, or `None` when
    /// nothing reads it. For a writer that builds each prior image column by
    /// column rather than from one row alias (`super::group_basis`'s group
    /// writes).
    pub(crate) async fn image_columns(
        &mut self,
        txn: &Transaction<'_>,
        target: &str,
    ) -> Result<Option<Vec<String>>, ApplyError> {
        let info = self.info(txn, target).await?;
        Ok(info.has_readers.then(|| info.image_columns.clone()))
    }

    /// Records that this transaction physically changed (wrote or deleted)
    /// `key` in `target`. `prior_image` is the row before the write (see the
    /// module doc comment); pass `None` for a key the write created, or when
    /// [`Self::image_sql`] returned `None`.
    ///
    /// A key touched more than once in one transaction keeps its *first*
    /// prior image (the state every downstream consumer last saw), the
    /// highest `hop_gen`, the earliest `src_changed`, and the earliest
    /// `origin_lsn` (unknown if any is).
    pub fn record(
        &mut self,
        target: &str,
        key: String,
        prior_image: Option<String>,
        hop_gen: i32,
        src_changed: Option<SystemTime>,
        origin_lsn: Option<PgLsn>,
    ) {
        self.touched
            .entry(target.to_string())
            .or_default()
            .entry(key)
            .and_modify(|m| {
                m.hop_gen = m.hop_gen.max(hop_gen);
                m.src_changed = earliest_src_changed(m.src_changed, src_changed);
                m.origin_lsn = earliest_origin(m.origin_lsn, origin_lsn);
            })
            .or_insert(KeyMutation {
                prior_image,
                hop_gen,
                src_changed,
                origin_lsn,
            });
    }

    /// Records that `target`'s own settle step in this transaction is done:
    /// the transaction writes it no further. A truncate's clear, which runs
    /// before the step, doesn't count.
    pub(crate) fn mark_settled(&mut self, target: &str) {
        self.settled.insert(target.to_string());
    }

    /// Whether [`Self::mark_settled`] has marked `target`: a read of it now
    /// sees every write this transaction makes to it.
    pub(crate) fn settled(&self, target: &str) -> bool {
        self.settled.contains(target)
    }

    /// Turns every recorded key of a target with an applying reader into its
    /// downstream `Recompute` row at `hop_gen + 1`, or, for a target on the
    /// image feed, its CDC-shaped row (re-reading each key's new image; see
    /// the module doc). A key whose next hop
    /// would pass [`MAX_HOP_GEN`] is not staged; its target is reported in
    /// [`Propagation::hop_bound_tables`] instead, for the caller to fail the
    /// transaction with [`ApplyError::HopBoundExceeded`] (alongside any other
    /// hop-bounded rows it stages).
    ///
    /// Also reads [`Propagation::write_token`]. The caller must not take any
    /// further row lock on a target after this (see the module doc's "The
    /// write token"), so it is called after the last target write.
    pub(crate) async fn into_staged(
        mut self,
        txn: &Transaction<'_>,
    ) -> Result<Propagation, ApplyError> {
        let mut propagation = Propagation {
            changes: Vec::new(),
            hop_bound_tables: Vec::new(),
            worst_hop_gen: 0,
            write_token: None,
        };
        let touched = std::mem::take(&mut self.touched);
        for (target, keys) in touched {
            let info = self.info(txn, &target).await?;
            if !info.has_readers {
                continue;
            }
            let info = info.clone();
            // Every writer in this transaction has already taken its row
            // locks and written, so this is after the last of them. Read
            // once, before the first staged row, so a row built here can
            // carry it.
            let token = match propagation.write_token {
                Some(token) => token,
                None => {
                    let token = read_write_token(txn).await?;
                    // Planted bug: stage with the token read when the page
                    // began. See `crate::plant`. Unarmed, there is no early
                    // token to compare, so the stage itself counts as a
                    // reach.
                    #[cfg(any(test, feature = "test-util"))]
                    let token = match self.early_token {
                        Some(early)
                            if crate::plant::fires(
                                crate::plant::Plant::SeamTokenEarly,
                                early != token,
                            ) =>
                        {
                            early
                        }
                        Some(_) => token,
                        None => {
                            crate::plant::reach_pass(crate::plant::Plant::SeamTokenEarly);
                            token
                        }
                    };
                    propagation.write_token = Some(token);
                    token
                }
            };
            stage_target(txn, &target, &info, keys, token, &mut propagation).await?;
        }
        Ok(propagation)
    }

    /// [`Self::into_staged`] plus the append, for a writer outside the drain
    /// path (which folds its own hop-bound check into a wider one).
    pub async fn flush(self, txn: &Transaction<'_>) -> Result<(), ApplyError> {
        let mut propagation = self.into_staged(txn).await?;
        if !propagation.hop_bound_tables.is_empty() {
            propagation.hop_bound_tables.sort();
            propagation.hop_bound_tables.dedup();
            return Err(ApplyError::HopBoundExceeded {
                hop_gen: propagation.worst_hop_gen,
                tables: propagation.hop_bound_tables,
            });
        }
        append::append(txn, &propagation.changes).await?;
        Ok(())
    }
}

/// Stages one target's `keys` into `propagation`, as
/// [`TargetMutations::into_staged`] describes: a `Recompute` per key, or for
/// a target on the image feed a CDC-shaped row from the key's prior image and its
/// re-read new image, carrying `token`. A key past [`MAX_HOP_GEN`] is
/// reported instead.
async fn stage_target(
    txn: &Transaction<'_>,
    target: &str,
    info: &TargetInfo,
    keys: BTreeMap<String, KeyMutation>,
    token: PgLsn,
    propagation: &mut Propagation,
) -> Result<(), ApplyError> {
    let mut new_images = match &info.image_feed {
        Some(feed) => read_new_images(txn, target, &info.image_columns, feed, &keys).await?,
        None => HashMap::new(),
    };
    for (key, m) in keys {
        let next_hop = m.hop_gen + 1;
        if next_hop > MAX_HOP_GEN {
            propagation.hop_bound_tables.push(target.to_string());
            propagation.worst_hop_gen = propagation.worst_hop_gen.max(next_hop);
            continue;
        }
        let Some(new) = new_images.remove(&key) else {
            propagation.changes.push(StagedChange::Recompute {
                src_table: target.to_string(),
                key,
                hop_gen: next_hop,
                src_changed: m.src_changed,
                prior_image: m.prior_image,
                origin_lsn: m.origin_lsn,
            });
            continue;
        };
        // Planted bug: an image-fed key staged with neither image. See
        // `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        if crate::plant::fires(
            crate::plant::Plant::SeamImagelessRow,
            m.prior_image.is_some() || new.image.is_some(),
        ) {
            propagation.changes.push(StagedChange::Recompute {
                src_table: target.to_string(),
                key,
                hop_gen: next_hop,
                src_changed: m.src_changed,
                prior_image: None,
                origin_lsn: m.origin_lsn,
            });
            continue;
        }
        let op = match (&m.prior_image, &new.image) {
            (None, None) => continue,
            (None, Some(_)) => CdcOp::Insert,
            (Some(_), Some(_)) => CdcOp::Update,
            (Some(_), None) => CdcOp::Delete,
        };
        propagation.changes.push(StagedChange::Cdc {
            src_table: target.to_string(),
            key,
            op,
            lsn: Some(token),
            old_image: m.prior_image,
            new_image: new.image,
            origin_lsn: m.origin_lsn,
            src_changed: m.src_changed,
            hop_gen: next_hop,
        });
    }
    Ok(())
}

/// One key's state as [`read_new_images`] found it after the transaction's
/// last write.
struct NewImage {
    /// The row as this transaction left it, `None` if it deleted the row.
    image: Option<String>,
}

/// Re-reads every key in `keys` from `target` by its row identity, in one
/// statement, after every write this transaction made. A plain read that takes no row lock,
/// so it leaves the write token's "no lock after the token" rule intact.
///
/// Every key comes back: an absent row is a deleted one (this transaction
/// holds the deleted row's lock, so nothing else can have re-created it).
///
/// An aggregate target's key can carry a NULL grouping component (the
/// encoding `ddl::split_pk_key` decodes), matched as [`super::keyset`]
/// describes. Presence is read off `t.ctid`, since a key column can itself be
/// NULL on a row that exists.
async fn read_new_images(
    txn: &Transaction<'_>,
    target: &str,
    image_columns: &[String],
    feed: &ImageFeed,
    keys: &BTreeMap<String, KeyMutation>,
) -> Result<HashMap<String, NewImage>, ApplyError> {
    if keys.is_empty() {
        return Ok(HashMap::new());
    }
    let query = new_images_query(
        target,
        image_columns,
        &feed.key_columns,
        keys.keys().map(String::as_str),
    )?;
    let rows = super::ledger::query_by_entry_key(txn, &query.sql, &query.params()).await?;
    Ok(rows
        .into_iter()
        .map(|row| (row.get(0), NewImage { image: row.get(1) }))
        .collect())
}

/// [`read_new_images`]' statement and the arrays it binds.
pub(super) struct NewImagesQuery<'a> {
    pub(super) sql: String,
    keyset: Keyset<&'a str, Cow<'a, str>>,
}

impl NewImagesQuery<'_> {
    /// The bind parameters, in the order `sql` numbers them.
    fn params(&self) -> Vec<&(dyn ToSql + Sync)> {
        self.keyset
            .arms
            .values()
            .flat_map(|arm| std::iter::once(&arm.keys as _).chain(arm.params()))
            .collect()
    }
}

/// Builds [`read_new_images`]' statement: one `union all` arm per pattern of
/// `NULL` identity columns among `keys` ([`super::keyset`]), usually just
/// one, each a left join from the keys to the target on
/// [`ArmSql::bounded_matches`]. A condition in
/// a left join's `on` that names only the target filters the target's scan.
pub(super) fn new_images_query<'a>(
    target: &str,
    image_columns: &[String],
    pk: &[PrimaryKeyColumn],
    keys: impl IntoIterator<Item = &'a str>,
) -> Result<NewImagesQuery<'a>, ApplyError> {
    let keyset: Keyset<&'a str, Cow<'a, str>> = keys
        .into_iter()
        .map(|key| Ok((key, ddl::split_pk_key(pk, target, key)?)))
        .collect::<Result<_, ApplyError>>()?;
    let image = row_as_text_jsonb_sql("t", image_columns);
    let target_ident = ddl::qualified_target_table_ident(target);
    let mut start = 1;
    let selects: Vec<String> = keyset
        .arms
        .iter()
        .map(|(pattern, arm)| {
            let sql = ArmSql::new(pk, pattern, "k", start + 1).with_keys(start);
            start += 1 + arm.parts.len();
            format!(
                "select k.key, \
                        case when t.ctid is null then null \
                             else ({image})::text end \
                 from {} \
                 left join {target_ident} t on {}",
                sql.relation().expect("the keys' array"),
                sql.bounded_matches("t"),
            )
        })
        .collect();
    Ok(NewImagesQuery {
        sql: selects.join(" union all "),
        keyset,
    })
}

/// The current WAL insert position, as this transaction's write token — see
/// the module doc's "The write token".
async fn read_write_token(txn: &Transaction<'_>) -> Result<PgLsn, ApplyError> {
    Ok(txn
        .query_one("select pg_current_wal_insert_lsn()", &[])
        .await?
        .get(0))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_key_touched_twice_keeps_its_first_prior_image() {
        let mut m = TargetMutations::new();
        m.record(
            "public.t",
            "1".into(),
            Some("{\"g\":\"a\"}".into()),
            0,
            None,
            None,
        );
        m.record(
            "public.t",
            "1".into(),
            Some("{\"g\":\"b\"}".into()),
            3,
            None,
            None,
        );
        m.record("public.t", "2".into(), None, 1, None, None);
        assert_eq!(m.touched["public.t"].len(), 2);
        let key = &m.touched["public.t"]["1"];
        assert_eq!(key.prior_image.as_deref(), Some("{\"g\":\"a\"}"));
        assert_eq!(key.hop_gen, 3);
    }

    #[test]
    fn a_key_created_in_the_transaction_keeps_no_prior_image() {
        let mut m = TargetMutations::new();
        m.record("public.t", "1".into(), None, 0, None, None);
        m.record(
            "public.t",
            "1".into(),
            Some("{\"g\":\"a\"}".into()),
            0,
            None,
            None,
        );
        assert_eq!(m.touched["public.t"]["1"].prior_image, None);
    }

    async fn connect(dsn: &str) -> tokio_postgres::Client {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::defs::recorded_keys::TEST_TABLE_DDL)
            .await
            .expect("definition_keys");
        client
    }

    async fn wal_insert_lsn(client: &impl tokio_postgres::GenericClient) -> PgLsn {
        client
            .query_one("select pg_current_wal_insert_lsn()", &[])
            .await
            .expect("read the WAL insert position")
            .get(0)
    }

    /// Two writers of one key serialize on
    /// its row lock, so a token read after the lock orders the second writer
    /// above the first one's commit. Writer B is shaped like every real seam
    /// writer (`image_sql`, then the locking write, then `record`, then
    /// `into_staged`) and blocks on writer A's lock mid-write.
    ///
    /// - A's own token is below A's commit (caution 2: pre-commit).
    /// - A position B reads before its lock (where `image_sql` runs) is below
    ///   A's commit too, which is why the token must not be read there.
    /// - B's token is at or above a position read after A's commit returned,
    ///   so above A's commit record.
    #[tokio::test]
    async fn a_second_writer_of_a_key_takes_its_token_after_the_first_writers_commit() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut a = connect(db.dsn()).await;
        let mut b = connect(db.dsn()).await;
        a.batch_execute("create table t (id int primary key, v int); insert into t values (1, 0)")
            .await
            .expect("create and seed t");

        let txn_a = crate::fence::begin(&mut a).await.expect("begin A");
        let mut m_a = TargetMutations::assuming_read();
        txn_a
            .execute("update t set v = 1 where id = 1", &[])
            .await
            .expect("A's write");
        m_a.record("public.t", "1".into(), None, 0, None, None);
        let token_a = m_a
            .into_staged(&txn_a)
            .await
            .expect("stage A")
            .write_token
            .expect("A staged a row, so it read a token");

        let txn_b = crate::fence::begin(&mut b).await.expect("begin B");
        let mut m_b = TargetMutations::assuming_read();
        m_b.image_sql(&txn_b, "public.t", "t")
            .await
            .expect("B resolves its image expression before locking");
        let before_b_locks = wal_insert_lsn(&*txn_b).await;
        let (after_a_commits, written_b) = {
            let write_b = txn_b.execute("update t set v = 2 where id = 1", &[]);
            tokio::pin!(write_b);
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(100), &mut write_b)
                    .await
                    .is_err(),
                "B's write waits on A's row lock"
            );
            txn_a.commit().await.expect("commit A");
            let after_a_commits = wal_insert_lsn(&a).await;
            (after_a_commits, write_b.await.expect("B's write"))
        };
        assert_eq!(written_b, 1);
        m_b.record("public.t", "1".into(), None, 0, None, None);
        let token_b = m_b
            .into_staged(&txn_b)
            .await
            .expect("stage B")
            .write_token
            .expect("B staged a row, so it read a token");
        txn_b.commit().await.expect("commit B");

        assert!(
            token_a < after_a_commits,
            "A's token ({token_a}) is pre-commit, below A's commit (<= {after_a_commits})"
        );
        assert!(
            before_b_locks < after_a_commits,
            "a position B read before its lock ({before_b_locks}) is not ordered after A's \
             commit (<= {after_a_commits})"
        );
        assert!(
            token_b >= after_a_commits,
            "B's token ({token_b}) is at or above a position read after A committed \
             ({after_a_commits})"
        );
    }

    /// The token is read at staging time, after every write the transaction
    /// made, not when the first key was recorded.
    #[tokio::test]
    async fn the_token_follows_the_transactions_last_write() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = connect(db.dsn()).await;
        client
            .batch_execute("create table t (id int primary key, v int)")
            .await
            .expect("create t");

        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let mut m = TargetMutations::assuming_read();
        txn.execute("insert into t values (1, 0)", &[])
            .await
            .expect("first write");
        m.record("public.t", "1".into(), None, 0, None, None);
        let after_first_write = wal_insert_lsn(&*txn).await;
        txn.execute(
            "insert into t select g, 0 from generate_series(2, 100) g",
            &[],
        )
        .await
        .expect("last write");
        for id in 2..=100 {
            m.record("public.t", id.to_string(), None, 0, None, None);
        }
        let after_last_write = wal_insert_lsn(&*txn).await;
        let propagation = m.into_staged(&txn).await.expect("stage");
        let token = propagation.write_token.expect("rows staged, so a token");

        assert_eq!(propagation.changes.len(), 100);
        assert!(
            after_first_write < after_last_write,
            "the last write wrote WAL"
        );
        assert!(
            token >= after_last_write,
            "the token ({token}) is at or after the last write ({after_last_write})"
        );
    }

    /// `read_new_images` over a composite, mixed-type row identity (a text
    /// part carrying the composite separator, a `date` part) and a
    /// mixed-case column: an updated key comes back with its new image, and
    /// a deleted one with none.
    #[tokio::test]
    async fn read_new_images_matches_composite_mixed_type_keys() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = connect(db.dsn()).await;
        client
            .batch_execute(
                "set datestyle to 'ISO, YMD'; \
                 create table t (a text, b date, \"Grp\" int, primary key (a, b)); \
                 insert into t values ('x' || chr(31) || 'y', '2026-01-02', 1), \
                                      ('z', '2026-03-04', 2)",
            )
            .await
            .expect("create t");
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let key_columns = ddl::identity_key_columns(&*txn, "public.t")
            .await
            .expect("pk");
        let columns = live_row_columns(&*txn, "public.t").await.expect("columns");
        let key_sql = ddl::pk_key_sql_expr(&key_columns, Some("t"));
        let image = row_as_text_jsonb_sql("t", &columns);
        let before: Vec<(String, String)> = txn
            .query(
                &format!("select {key_sql}, ({image})::text from t order by \"Grp\" for update"),
                &[],
            )
            .await
            .expect("pre-lock")
            .into_iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        txn.batch_execute(
            "update t set \"Grp\" = 5 where a = 'x' || chr(31) || 'y'; \
             delete from t where a = 'z'",
        )
        .await
        .expect("write");
        let mut keys = BTreeMap::new();
        for (key, prior) in &before {
            keys.insert(
                key.clone(),
                KeyMutation {
                    prior_image: Some(prior.clone()),
                    hop_gen: 0,
                    src_changed: None,
                    origin_lsn: None,
                },
            );
        }
        let feed = ImageFeed { key_columns };
        let mut got = read_new_images(&txn, "public.t", &columns, &feed, &keys)
            .await
            .expect("re-read");
        let updated = got
            .remove(&before[0].0)
            .expect("the updated key comes back");
        assert_eq!(
            updated.image.as_deref(),
            Some(r#"{"a": "x\u001fy", "b": "2026-01-02", "Grp": "5"}"#)
        );
        let deleted = got
            .remove(&before[1].0)
            .expect("the deleted key comes back");
        assert_eq!(deleted.image, None);
        assert!(got.is_empty());
    }

    /// `read_new_images` over an aggregate target's row identity: `UNIQUE
    /// NULLS NOT DISTINCT` grouping columns whose keys carry NULL components
    /// (the NULL-component key encoding). A plain `=` match would never find a NULL
    /// group's row, and a presence test on a key column would read the row
    /// as deleted; either way an existing NULL group would stage as a delete.
    #[tokio::test]
    async fn read_new_images_matches_null_grouping_components() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table t (g int, h text, total int, unique nulls not distinct (g, h)); \
                 insert into t values (null, 'a', 1), (1, null, 2), (null, null, 3), (2, 'b', 4)",
            )
            .await
            .expect("create t");
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let key_columns = ddl::identity_key_columns(&*txn, "public.t")
            .await
            .expect("identity");
        assert!(
            key_columns.iter().all(|c| c.nullable),
            "an aggregate-style identity"
        );
        let columns = live_row_columns(&*txn, "public.t").await.expect("columns");
        let key_sql = ddl::pk_key_sql_expr(&key_columns, Some("t"));
        let image = row_as_text_jsonb_sql("t", &columns);
        let before: Vec<(String, String)> = txn
            .query(
                &format!("select {key_sql}, ({image})::text from t order by total for update"),
                &[],
            )
            .await
            .expect("pre-lock")
            .into_iter()
            .map(|r| (r.get(0), r.get(1)))
            .collect();
        txn.batch_execute(
            "update t set total = 10 where g is null and h = 'a'; \
             delete from t where g = 1 and h is null; \
             update t set total = 30 where g is null and h is null; \
             update t set total = 40 where g = 2",
        )
        .await
        .expect("write");
        let keys: BTreeMap<String, KeyMutation> = before
            .iter()
            .map(|(key, prior)| {
                (
                    key.clone(),
                    KeyMutation {
                        prior_image: Some(prior.clone()),
                        hop_gen: 0,
                        src_changed: None,
                        origin_lsn: None,
                    },
                )
            })
            .collect();
        let feed = ImageFeed { key_columns };
        let got = read_new_images(&txn, "public.t", &columns, &feed, &keys)
            .await
            .expect("re-read");
        let images: Vec<Option<&str>> = before
            .iter()
            .map(|(key, _)| got[key].image.as_deref())
            .collect();
        assert_eq!(
            images,
            vec![
                Some(r#"{"g": null, "h": "a", "total": "10"}"#),
                None,
                Some(r#"{"g": null, "h": null, "total": "30"}"#),
                Some(r#"{"g": "2", "h": "b", "total": "40"}"#),
            ],
        );
    }

    /// A batch of keys that includes NULL grouping components
    /// still re-reads through the target's `UNIQUE NULLS NOT DISTINCT`
    /// index, at a single-column and a composite identity. One NULL key
    /// must not switch the whole batch's match on that column to `is not
    /// distinct from`, which can't use the index: the plan would be a
    /// nested loop over a sequential scan of the target.
    #[tokio::test]
    async fn read_new_images_probes_the_index_when_a_batch_binds_a_null() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table single (g int, total int, unique nulls not distinct (g)); \
                 insert into single select g, g from generate_series(1, 200000) g; \
                 insert into single values (null, 0); \
                 analyze single; \
                 create table composite (g int, h text, total int, \
                                         unique nulls not distinct (g, h)); \
                 insert into composite select g, 'k' || g, g from generate_series(1, 200000) g; \
                 insert into composite values (null, 'k1', 0), (5, null, 0); \
                 analyze composite;",
            )
            .await
            .expect("seed large aggregate-style targets");
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        // Each table's 500-key batch: its NULL-bearing keys plus plain keys
        // spread across the table.
        let cases = [
            ("public.single", "t.g is null or t.g % 397 = 0"),
            (
                "public.composite",
                "t.g is null or t.h is null or t.g % 397 = 0",
            ),
        ];
        for (table, batch) in cases {
            let key_columns = ddl::identity_key_columns(&*txn, table)
                .await
                .expect("identity");
            let columns = live_row_columns(&*txn, table).await.expect("columns");
            let key_sql = ddl::pk_key_sql_expr(&key_columns, Some("t"));
            let keys: Vec<String> = txn
                .query(
                    &format!(
                        "select {key_sql} from {table} t where {batch} \
                         order by t.g nulls first limit 500"
                    ),
                    &[],
                )
                .await
                .expect("keys")
                .into_iter()
                .map(|row| row.get(0))
                .collect();
            let query = new_images_query(
                table,
                &columns,
                &key_columns,
                keys.iter().map(String::as_str),
            )
            .expect("query");
            assert_eq!(keys.len(), 500);
            assert_eq!(
                query.keyset.arms.len(),
                if table == "public.single" { 2 } else { 3 },
                "{table}: one arm per NULL pattern in the batch"
            );
            let plan: String = txn
                .query(&format!("explain {}", query.sql), &query.params())
                .await
                .expect("explain")
                .into_iter()
                .map(|row| row.get::<_, String>(0))
                .collect::<Vec<_>>()
                .join("\n");
            assert!(
                plan.contains("Index") && !plan.contains("Seq Scan"),
                "{table}: every arm should probe the identity index, got:\n{plan}"
            );
        }

        // An `is not distinct from` match over the same single-column batch
        // can only plan a sequential scan, so the difference above is real.
        let groups: Vec<Option<String>> = std::iter::once(None)
            .chain((1..500).map(|i| Some((i * 397).to_string())))
            .collect();
        let plan: String = txn
            .query(
                "explain select k.c0, t.total from unnest($1::text[]::int[]) as k(c0) \
                 left join single t on t.g is not distinct from k.c0",
                &[&groups],
            )
            .await
            .expect("explain")
            .into_iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>()
            .join("\n");
        assert!(
            plan.contains("Seq Scan"),
            "an `is not distinct from` match should not be able to probe the index, got:\n{plan}"
        );
    }

    /// `read_new_images` reads only its batch's rows of a
    /// single-column key's target whose statistics lag its size (analyzed at
    /// 100 rows, then grown to 400k with autovacuum off). Left to the join
    /// alone, the planner hashed a 5,000-key batch against a sequential scan
    /// of the target; the arm's `= any` restriction caps the target's side
    /// at the batch. The statement is explained the way [`read_new_images`]
    /// runs it, under `ENTRY_PLAN_SETTINGS`: with the bound alone,
    /// PostgreSQL 16 still scanned the target and filtered it (CI).
    ///
    /// A composite identity is left unrestricted, and with fresh statistics
    /// it must not be matched by comparing every row with every key: here an
    /// aggregate's nullable four-column identity at 1M rows, with
    /// `NULL`-bearing keys (so one arm per pattern). One `= any` per column
    /// made the planner expect a row from the target and loop over every key
    /// for each bounded row, 12.5M comparisons for 5,000 keys (316 ms against
    /// 16 ms).
    ///
    /// Either way every key must come back with its row.
    #[tokio::test]
    async fn read_new_images_reads_only_the_batch_while_target_statistics_lag() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut client = connect(db.dsn()).await;
        client
            .batch_execute(
                "create table single (id int primary key, total int) \
                     with (autovacuum_enabled = false); \
                 create table composite (g int, h text, i int, j text, total int, \
                                         unique nulls not distinct (g, h, i, j)) \
                     with (autovacuum_enabled = false); \
                 insert into single select i, i from generate_series(1, 100) i; \
                 analyze single; \
                 insert into single select i, i from generate_series(101, 400000) i; \
                 insert into composite select i, 'k' || i, i, 'j' || i, i \
                     from generate_series(1, 1000000) i; \
                 insert into composite values (null, 'k1', 1, 'j1', 0), (5, null, 5, 'j5', 0); \
                 analyze composite; \
                 create table pair (g int, h text, total int, primary key (g, h)) \
                     with (autovacuum_enabled = false); \
                 insert into pair select i, 'k' || i, i from generate_series(1, 100) i; \
                 analyze pair; \
                 insert into pair select i, 'k' || i, i from generate_series(101, 1000000) i;",
            )
            .await
            .expect("seed the targets");
        let txn = crate::fence::begin(&mut client).await.expect("begin");
        let cases = [
            ("public.single", "t.total % 79 = 0", 1, true),
            (
                "public.composite",
                "t.g is null or t.h is null or t.total % 79 = 0",
                3,
                false,
            ),
            ("public.pair", "t.total % 79 = 0", 1, false),
        ];
        for (table, batch, patterns, bounded) in cases {
            let key_columns = ddl::identity_key_columns(&*txn, table)
                .await
                .expect("identity");
            let columns = live_row_columns(&*txn, table).await.expect("columns");
            let key_sql = ddl::pk_key_sql_expr(&key_columns, Some("t"));
            let keys: BTreeMap<String, KeyMutation> = txn
                .query(
                    &format!(
                        "select {key_sql} from {table} t where {batch} \
                         order by t.total limit 5000"
                    ),
                    &[],
                )
                .await
                .expect("keys")
                .into_iter()
                .map(|row| {
                    (
                        row.get(0),
                        KeyMutation {
                            prior_image: None,
                            hop_gen: 0,
                            src_changed: None,
                            origin_lsn: None,
                        },
                    )
                })
                .collect();
            assert_eq!(keys.len(), 5000);
            let feed = ImageFeed { key_columns };
            let query = new_images_query(
                table,
                &columns,
                &feed.key_columns,
                keys.keys().map(String::as_str),
            )
            .expect("query");
            assert_eq!(
                query.keyset.arms.len(),
                patterns,
                "{table}: one arm per NULL pattern"
            );
            assert_eq!(
                query.sql.contains("= any("),
                bounded,
                "{table}: only a single-column key is bounded:\n{}",
                query.sql
            );
            let plan: String = crate::staging::ledger::query_by_entry_key(
                &txn,
                &format!("explain (analyze, timing off) {}", query.sql),
                &query.params(),
            )
            .await
            .expect("explain")
            .into_iter()
            .map(|row| row.get::<_, String>(0))
            .collect::<Vec<_>>()
            .join("\n");
            let target = &table["public.".len()..];
            let scans: Vec<&str> = plan
                .lines()
                .filter(|line| line.contains(&format!(" on {target} ")))
                .collect();
            assert!(
                !scans.is_empty(),
                "{table}: no scan of the target in:\n{plan}"
            );
            for scan in scans {
                let rows: f64 = scan
                    .split("rows=")
                    .nth(1)
                    .and_then(|rest| rest.split(' ').next())
                    .and_then(|rows| rows.parse().ok())
                    .expect("a row estimate");
                assert!(
                    !scan.contains("Seq Scan") && rows <= keys.len() as f64,
                    "{table}: the target must be read through the batch's keys, got:\n{plan}"
                );
            }
            let filtered: u64 = plan
                .lines()
                .filter_map(|line| line.split("Rows Removed by Join Filter: ").nth(1))
                .map(|n| n.trim().parse::<u64>().expect("a row count"))
                .sum();
            assert!(
                filtered < keys.len() as u64,
                "{table}: the target must be matched to the keys without comparing \
                 every row with every key, got:\n{plan}"
            );
            // What the scans actually read, not what the planner expected
            // them to.
            let read = testkit::plan::rows_read(&plan, target);
            assert!(
                read <= 2 * keys.len() as u64,
                "{table}: the target must be read for the batch's keys alone, \
                 {read} rows read, got:\n{plan}"
            );
            let before = seq_scans_in_txn(&txn, table).await;
            let got = read_new_images(&txn, table, &columns, &feed, &keys)
                .await
                .expect("re-read");
            assert_eq!(
                seq_scans_in_txn(&txn, table).await,
                before,
                "{table}: read_new_images must not scan the target, as its plan above doesn't"
            );
            let missing: Vec<&String> = keys
                .keys()
                .filter(|key| got.get(*key).is_none_or(|new| new.image.is_none()))
                .collect();
            assert!(
                missing.is_empty(),
                "{table}: every key finds its own row, missing {missing:?}"
            );
        }
    }

    /// How many sequential scans of `table` this transaction has started so
    /// far (`pg_stat_xact_user_tables` counts the open transaction's own).
    /// The plan test explains its statement through `query_by_entry_key`;
    /// this checks that [`read_new_images`] runs it that way too, which
    /// PostgreSQL 16 would otherwise plan as a scan of a stale target.
    async fn seq_scans_in_txn(txn: &Transaction<'_>, table: &str) -> i64 {
        txn.query_one(
            "select seq_scan from pg_stat_xact_user_tables where relid = $1::text::regclass",
            &[&table],
        )
        .await
        .expect("the transaction's scan count")
        .get(0)
    }
}
