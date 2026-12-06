//! Quarantine: isolate, evict, park, release. The design is
//! docs/staging-and-claiming/06-cleanup-and-reclaim.md#quarantine-when-a-change-deterministically-kills-its-worker;
//! storage, fuses, release and retry are ADR-0003.
//!
//! - **Failure classification**: [`classify`] is what [`super::apply::drain_once`]
//!   consults on every Phase-3 failure. [`FailureClass`] mirrors the table at
//!   docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md#failure-classification,
//!   except its claim-lost row (see [`is_claim_lost`]).
//! - **Isolation and eviction**: [`isolate_and_evict`] pins a non-transient
//!   failure on a key and the definition whose apply it fails in.
//! - **Parking**: [`park_batch_contribution`] holds a poisoned key's later
//!   changes for that definition. [`super::apply::compute`] and
//!   [`super::apply::apply_and_mark_drained`] call it, because it must run in
//!   the same Phase-3 transaction as the rest of the batch's apply.
//! - **Release**: [`release_key`] is the operator-driven undo.
//! - **Purge**: [`purge_dropped_table`] is
//!   docs/staging-and-claiming/06-cleanup-and-reclaim.md#the-one-sanctioned-exception-to-immutability.

use std::borrow::Cow;
use std::collections::{BTreeSet, HashMap, HashSet, VecDeque};
use std::ops::Range;
use std::time::SystemTime;

use tokio_postgres::types::{PgLsn, Type};
use tokio_postgres::{GenericClient, Transaction};

use crate::defs::alias_readers::AliasReaders;
use crate::defs::ast::{KeySpace, TransformDef};
use crate::defs::catalog;
use crate::defs::ddl::{self, DdlError};
use crate::defs::model::{StoredStatus, TransformStatus};
use crate::locks::{ColumnPauseLock, ColumnPauseOp};
use crate::pool::Pool;

use super::append::{self, RING_SIZE, StagedChange, ring_table_name};
use super::apply::{self, ApplyError, DirectFocus};
use super::fold::FoldedChange;

/// The whole-key fuse's threshold: a key evicts once [`record_key_death`]
/// returns a count at or past this many. `0` disables eviction entirely (see
/// [`isolate_and_evict`]), so a poisoning key then wedges its batch. No
/// option sets it (ADR-0003); issue #862 tracks making it configurable.
pub const DEFAULT_DEATH_THRESHOLD: i32 = 5;

/// The column fuse's threshold
/// (docs/decisions/0003-quarantine-storage-and-api.md#fuse-per-column-then-transform-wide).
/// Named separately from [`DEFAULT_DEATH_THRESHOLD`] because it counts
/// something else: distinct poisoned rows for one `(transform, column)` pair,
/// not repeated attempts against one key.
pub const DEFAULT_COLUMN_DEATH_THRESHOLD: i32 = DEFAULT_DEATH_THRESHOLD;

/// The transform-wide fuse's threshold
/// (docs/decisions/0003-quarantine-storage-and-api.md#fuse-per-column-then-transform-wide):
/// it counts distinct keys poisoned for one definition (see
/// `quarantine_if_crossed`).
pub const DEFAULT_TRANSFORM_DEATH_THRESHOLD: i32 = DEFAULT_DEATH_THRESHOLD;

// ---------------------------------------------------------------------
// Failure classification
// ---------------------------------------------------------------------

/// Which row of the table at
/// docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md#failure-classification
/// an [`ApplyError`] falls into, decided by [`classify`]. The claim-lost row
/// has no variant: a lost claim classifies [`FailureClass::Isolate`], and
/// callers check [`is_claim_lost`] first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FailureClass {
    /// Retry; charge nothing to any key.
    Transient,
    /// Reload the schema and retry; back off on consecutive misses only.
    VersionFenceMiss,
    /// Never quarantine. The drain pauses every definition the failure
    /// reaches, and the rest of the batch commits (`staging::halt`).
    Halting,
    /// Everything else: isolate before blaming (see [`isolate_and_evict`]).
    Isolate,
}

/// Classifies `err` per the table at
/// docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md#failure-classification.
///
/// **The innermost [`ApplyError`] decides.** An `ApplyError`
/// can nest another on its [`std::error::Error::source`] chain, as
/// `ApplyError::Backfill(BackfillError::Propagation(Box<ApplyError>))` does
/// when a backfill's downstream propagation fails. The wrapper says only
/// where the failure surfaced; the innermost says what it is, so a
/// structural `Ddl(NoPrimaryKey)` is [`FailureClass::Halting`] whether it
/// arrives bare or wrapped.
pub fn classify(err: &ApplyError) -> FailureClass {
    // The reach of the plants that read a column an image lacks as `NULL`:
    // the correct path fails the page instead, and the error doesn't say
    // which path's statement raised it, so it counts for both.
    #[cfg(any(test, feature = "test-util"))]
    if super::one_to_one_render::is_data_exception(err)
        && pg_message(err).is_some_and(|m| m.contains(super::one_to_one_render::UNIMAGED_COLUMN))
    {
        crate::plant::reach_plant(crate::plant::Plant::O2oWhereColumnNotImaged);
        crate::plant::reach_plant(crate::plant::Plant::GbWhereColumnNotImaged);
    }
    match innermost_apply_error(err) {
        ApplyError::VersionFenceMiss { .. } => FailureClass::VersionFenceMiss,
        ApplyError::HopBoundExceeded { .. }
        | ApplyError::GroupBasisUnsupported { .. }
        | ApplyError::JoinOneToOneHalt { .. } => FailureClass::Halting,
        // A truncate the drain can't raise a floor for is no key's
        // fault: every page holding it reproduces it.
        ApplyError::TruncateWithoutLsn { .. } => FailureClass::Halting,
        // A source key the drain can't use: none, a type
        // `ddl::source_primary_key` can't use, one define recorded that has
        // no index now, or only a deferrable one. Every key on that source
        // reproduces it alone, so isolating would charge, and eventually
        // evict, each of them. "The table is gone" is ruled out earlier:
        // `drain_once` handles `ApplyError::SourceTableDropped` before it
        // classifies.
        ApplyError::Ddl(DdlError::NoPrimaryKey { .. })
        | ApplyError::Ddl(DdlError::RecordedKeyMissing { .. })
        | ApplyError::Ddl(DdlError::DeferrablePrimaryKey { .. })
        | ApplyError::Ddl(DdlError::UnsupportedPrimaryKeyType { .. }) => FailureClass::Halting,
        // Postgres refused the drain's role a read or write, for
        // row-level security (every Trellis session runs with `row_security
        // = off`, so a statement the policies would filter raises instead)
        // or for a missing privilege. It is about the role and a table,
        // never a row, so every key on that table reproduces it.
        _ if is_insufficient_privilege(err) => {
            #[cfg(any(test, feature = "test-util"))]
            crate::plant::reach(crate::plant::Marker::PrivilegeHalts);
            FailureClass::Halting
        }
        _ if is_transient(err) => FailureClass::Transient,
        // The write fence refused the page: this process doesn't own the
        // instance (ADR-0023). Nothing about a key; every page reproduces
        // it, and no write of this process commits, a charge included.
        _ if is_fence_refusal(err) => FailureClass::Transient,
        _ => FailureClass::Isolate,
    }
}

/// Whether `err`'s chain holds the write fence's refusal
/// ([`crate::locks::CALL_FENCE_REFUSED_SQLSTATE`]), or the `25P02` a
/// statement sent behind a refused pipelined fence fails with
/// (`crate::fence`): Trellis propagates every other failed statement, so
/// only the fence leaves a transaction failed for the next one.
fn is_fence_refusal(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut link: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(err) = link {
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.code().is_some_and(|code| {
                code.code() == crate::locks::CALL_FENCE_REFUSED_SQLSTATE
                    || *code == tokio_postgres::error::SqlState::IN_FAILED_SQL_TRANSACTION
            });
        }
        link = err.source();
    }
    false
}

/// Whether `err` is a 1-1 `JOIN` page's [`ApplyError::JoinKeyMoved`]: a
/// transient failure with its own retry budget (`super::apply`'s
/// `retry_or_surface`), because a hot key can move on several attempts in a
/// row without anything being wrong.
pub(crate) fn is_join_key_moved(err: &ApplyError) -> bool {
    matches!(innermost_apply_error(err), ApplyError::JoinKeyMoved { .. })
}

/// The last [`ApplyError`] on `err`'s [`std::error::Error::source`] chain,
/// `err` itself if it nests none. See [`classify`].
pub(super) fn innermost_apply_error(err: &ApplyError) -> &ApplyError {
    let mut innermost = err;
    let mut link = std::error::Error::source(err);
    while let Some(err) = link {
        if let Some(apply) = err.downcast_ref::<ApplyError>() {
            innermost = apply;
        }
        link = err.source();
    }
    innermost
}

/// Whether `err` is a lost claim, bare or wrapped in another [`ApplyError`]:
/// decided by the innermost one, as [`classify`] decides the class. A lost
/// claim classifies [`FailureClass::Isolate`], so every caller that must
/// never isolate one checks this first; matching only a bare `ClaimLost`
/// would isolate a wrapped one and charge every key in the page a death.
pub(super) fn is_claim_lost(err: &ApplyError) -> bool {
    matches!(innermost_apply_error(err), ApplyError::ClaimLost)
}

/// Whether `err` is a transient Postgres or pool failure, whichever
/// [`ApplyError`] variant wraps it. The same deadlock or dropped connection
/// arrives through `ApplyError::Db`, a nested module's error or a pool
/// checkout, so this walks the [`std::error::Error::source`] chain rather
/// than matching one variant. The first [`tokio_postgres::Error`] on the
/// chain decides: by its SQLSTATE ([`is_transient_sqlstate`]), or as a lost
/// connection however it was reported. A dropped connection arrives either
/// with no SQLSTATE (the socket closed first) or as the server's own `FATAL`
/// (`08xxx`, `57P01` from `pg_terminate_backend`, `57P02`, `57P03`, `57P05`,
/// `25P03`, `25P04`), and [`crate::error_code::classify_pg_error`] maps both
/// to [`crate::error_code::ErrorCode::Connectivity`]. A pool timeout is
/// transient too: it is load or a briefly unreachable server, not anything a
/// record did. So is [`ApplyError::LedgerEntryCollected`], a ledger entry
/// lock that lost a key to the tombstone GC, whose retry finds the key gone
/// and inserts it afresh.
fn is_transient(err: &ApplyError) -> bool {
    is_transient_error(err)
}

/// [`is_transient`] over any error's [`std::error::Error::source`] chain, for
/// a caller whose error isn't an [`ApplyError`]: a backfill chunk's
/// (`defs::chunk_queue::fail_chunk`) is classified by the same rule.
pub(crate) fn is_transient_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut link: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(err) = link {
        if let Some(ApplyError::LedgerEntryCollected { .. } | ApplyError::JoinKeyMoved { .. }) =
            err.downcast_ref::<ApplyError>()
        {
            return true;
        }
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return is_transient_sqlstate(pg.code())
                || crate::error_code::classify_pg_error(pg)
                    == crate::error_code::ErrorCode::Connectivity;
        }
        if let Some(deadpool_postgres::PoolError::Timeout(_)) =
            err.downcast_ref::<deadpool_postgres::PoolError>()
        {
            return true;
        }
        link = err.source();
    }
    false
}

/// Whether the first [`tokio_postgres::Error`] on `err`'s
/// [`std::error::Error::source`] chain is `42501` (`insufficient_privilege`):
/// row-level security that applies to a session running with `row_security
/// = off` ("query would be affected by row-level security policy for table
/// ..."), or a plain "permission denied". See [`classify`].
pub(crate) fn is_insufficient_privilege(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut link: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(err) = link {
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.code() == Some(&tokio_postgres::error::SqlState::INSUFFICIENT_PRIVILEGE);
        }
        link = err.source();
    }
    false
}

/// The server's own message of the first [`tokio_postgres::Error`] on
/// `err`'s source chain, if it has one.
pub(crate) fn pg_message(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut link: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(err) = link {
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.as_db_error().map(|db| cap_message(db.message()));
        }
        link = err.source();
    }
    None
}

/// The longest error text a pause reason or status line carries.
const MAX_MESSAGE_CHARS: usize = 300;

/// `message`, cut to at most [`MAX_MESSAGE_CHARS`] characters by dropping
/// its middle, with a count of what was dropped. Postgres can print a whole
/// value in an error, before what failed (`"2000…0" is out of range for type
/// double precision`, 1,300 digits long) or after it (`invalid input syntax
/// for type integer: "…"`), so both ends are kept. Capping a capped message
/// changes nothing.
pub(crate) fn cap_message(message: &str) -> String {
    let total = message.chars().count();
    if total <= MAX_MESSAGE_CHARS {
        return message.to_string();
    }
    let marker = |cut: usize| format!(" ... ({cut} characters cut) ... ");
    // The marker for `total` is at least as long as the one for any count cut.
    let kept = MAX_MESSAGE_CHARS - marker(total).chars().count();
    let tail = kept / 3;
    let head: String = message.chars().take(kept - tail).collect();
    let end: String = message.chars().skip(total - tail).collect();
    format!("{head}{}{end}", marker(total - kept))
}

/// The SQLSTATE of the first [`tokio_postgres::Error`] on `err`'s
/// [`std::error::Error::source`] chain, if it has one: what `poison.sqlstate`
/// records for a held key, so [`release_retyped_keys`] can tell a
/// value that didn't fit a column (`22003`) from any other failure.
pub(crate) fn sqlstate_of(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut link: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(err) = link {
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.code().map(|code| code.code().to_string());
        }
        link = err.source();
    }
    None
}

/// The transient SQLSTATEs (`40001`/`40P01`, lock-not-available, statement
/// timeout), plus a dropped connection: [`tokio_postgres::Error::code`] is
/// `None` for a failure that never reached the server.
///
/// Plus class `53` (insufficient resources: `53000`, `53100` `disk_full`,
/// `53300` `too_many_connections`, `53400`) and `58030` (`io_error`): the
/// server ran short of something, or could not extend or read a file.
/// `53300` arrives on a pool checkout (`PoolError::Backend`) or an unpooled
/// page session's connect. None of them says anything about a record: the
/// same key applies cleanly once the condition clears, so charging keys
/// would quarantine a healthy transform over a full disk. The callers retry
/// with a backoff and no charge, and the condition may last minutes.
///
/// Except `53200` (`out_of_memory`), which one huge row can cause on its
/// own. Retried as transient, that row would hold its page, and so the ring
/// and every definition, forever. Isolation pins it on the row instead; a
/// server-wide shortage that a smaller probe survives charges no one.
fn is_transient_sqlstate(code: Option<&tokio_postgres::error::SqlState>) -> bool {
    use tokio_postgres::error::SqlState;
    match code {
        Some(code) => {
            *code == SqlState::T_R_SERIALIZATION_FAILURE
                || *code == SqlState::T_R_DEADLOCK_DETECTED
                || *code == SqlState::LOCK_NOT_AVAILABLE
                || *code == SqlState::QUERY_CANCELED
                || (code.code().starts_with("53") && *code != SqlState::OUT_OF_MEMORY)
                || *code == SqlState::IO_ERROR
        }
        None => true,
    }
}

/// Whether `err` is Postgres's "the table named in this query doesn't
/// exist" (`42P01`) — the live-truth signal [`super::apply::compute`] uses
/// to raise [`ApplyError::SourceTableDropped`] instead of a generic
/// database error, so [`super::apply::drain_once`] can route it to
/// [`purge_dropped_table`] rather than the ordinary isolate/evict path.
pub(super) fn is_undefined_table(err: &tokio_postgres::Error) -> bool {
    err.code() == Some(&tokio_postgres::error::SqlState::UNDEFINED_TABLE)
}

// ---------------------------------------------------------------------
// The poison marker
// ---------------------------------------------------------------------

/// Which definitions each of `candidates` (a folded batch's non-truncate
/// `(src_table, key)` pairs) is poisoned for, per the `poison` marker table:
/// the read [`super::apply::compute`] runs before evaluating anything. Whole-key
/// poison is per transform: a poisoned key is left out of the apply of
/// each definition it's poisoned for, and every other reader applies it as
/// usual. A pair poisoned for no definition is absent from the map.
///
/// **`candidates` must already carry the canonical `src_table` identity**
/// ([`CanonicalSrcTables`]): `poison` is keyed on it, so a raw bare spelling
/// matches nothing here and an evicted key is re-evaluated and re-poisoned.
/// The caller looks the returned map up with the same canonical pairs.
pub(super) async fn poisoned_keys_among(
    pool: &Pool,
    candidates: &[(&str, &str)],
) -> Result<HashMap<(String, String), HashSet<i64>>, ApplyError> {
    let mut poisoned: HashMap<(String, String), HashSet<i64>> = HashMap::new();
    if candidates.is_empty() {
        return Ok(poisoned);
    }
    let client = pool.get().await?;
    let src_tables: Vec<&str> = candidates.iter().map(|(t, _)| *t).collect();
    let keys: Vec<&str> = candidates.iter().map(|(_, k)| *k).collect();
    let rows = client
        .query(
            "select distinct p.src_table, p.key, p.transform_id from poison p \
             join unnest($1::text[], $2::text[]) as u(src_table, key) \
               on p.src_table = u.src_table and p.key = u.key",
            &[&src_tables, &keys],
        )
        .await?;
    for row in rows {
        poisoned
            .entry((row.get(0), row.get(1)))
            .or_default()
            .insert(row.get(2));
    }
    Ok(poisoned)
}

/// What a definition's parked changes for one held key tell [`release_key`]:
/// the fields of one `poison_held` row it stages the key's `Recompute` from.
/// A definition holds one row per `(src_table, key)`, and each park
/// merges into it ([`HeldKey::merge`]) rather than adding a row per segment,
/// so a key held for good costs one row however often it changes.
///
/// The park's SQL ([`MERGE_HELD_ROW`]) merges the same way, field for field.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct HeldKey {
    /// The spelling the earliest parked change was held under, which the
    /// `Recompute` is staged under.
    pub(crate) src_table: String,
    /// The segment of the earliest parked change.
    pub(crate) seg_seq: i64,
    /// The earliest parked change's pre-image (a recompute's prior-image
    /// hint): the state readers last saw.
    pub(crate) prior_image: Option<String>,
    /// The earliest origin, or `None` (unknown) once any parked change's is
    /// unknown ([`super::fold::earliest_origin`]).
    pub(crate) origin_lsn: Option<PgLsn>,
    /// The earliest known source-change time. `Some` exactly when some parked
    /// change was a source change, so it also decides the `Recompute`'s
    /// `hop_gen`.
    pub(crate) src_changed: Option<SystemTime>,
    /// The deepest parked `hop_gen`.
    pub(crate) hop_gen: i32,
}

impl HeldKey {
    /// One parked change, before any merge.
    pub(crate) fn parked(
        src_table: &str,
        seg_seq: i64,
        prior_image: Option<String>,
        origin_lsn: Option<PgLsn>,
        src_changed: Option<SystemTime>,
        hop_gen: i32,
    ) -> Self {
        HeldKey {
            src_table: src_table.to_string(),
            seg_seq,
            prior_image,
            origin_lsn,
            src_changed,
            hop_gen,
        }
    }

    /// Merges a later-parked change (`other`) into this held row: the earlier
    /// segment's image and spelling, the earliest origin (unknown if either is)
    /// and source-change time, and the deepest `hop_gen`. On a segment tie the
    /// row already held wins, as the park's `on conflict` does. Every other
    /// field is order-free, so a key's row is the same whatever order its parks
    /// commit in.
    pub(crate) fn merge(self, other: HeldKey) -> HeldKey {
        let (first, second) = if other.seg_seq < self.seg_seq {
            (other, self)
        } else {
            (self, other)
        };
        HeldKey {
            src_table: first.src_table,
            seg_seq: first.seg_seq,
            prior_image: first.prior_image,
            origin_lsn: super::fold::earliest_origin(first.origin_lsn, second.origin_lsn),
            src_changed: super::apply::earliest_src_changed(first.src_changed, second.src_changed),
            hop_gen: first.hop_gen.max(second.hop_gen),
        }
    }

    /// The image-less `Recompute` a release stages for `key` from this row:
    /// see [`release_key`]'s doc comment for what each field carries.
    pub(crate) fn recompute(self, key: &str) -> StagedChange {
        let hop_gen = self.recompute_hop_gen();
        StagedChange::Recompute {
            src_table: self.src_table,
            key: key.to_string(),
            hop_gen,
            src_changed: self.src_changed,
            prior_image: self.prior_image,
            origin_lsn: self.origin_lsn,
        }
    }

    /// The deepest parked `hop_gen`, or 0 if any parked change was a source
    /// change.
    fn recompute_hop_gen(&self) -> i32 {
        if self.src_changed.is_some() {
            0
        } else {
            self.hop_gen
        }
    }
}

/// The `on conflict` clause every park into `poison_held` ends with: merges
/// the parked change (`excluded`) into the key's held row (`h`), as
/// [`HeldKey::merge`] does, plus the union of `agg_groups`, which it leaves
/// out. Every right-hand side reads `h` as it was before the update, so
/// `old_image` compares the old `seg_seq`.
pub(crate) const MERGE_HELD_ROW: &str = "on conflict (transform_id, src_table, key) do update set \
         seg_seq = least(h.seg_seq, excluded.seg_seq), \
         old_image = case when excluded.seg_seq < h.seg_seq \
                          then excluded.old_image else h.old_image end, \
         origin_lsn = case when h.origin_lsn is null or excluded.origin_lsn is null \
                           then null else least(h.origin_lsn, excluded.origin_lsn) end, \
         src_changed = least(h.src_changed, excluded.src_changed), \
         hop_gen = greatest(h.hop_gen, excluded.hop_gen), \
         agg_groups = case when h.agg_groups is null and excluded.agg_groups is null then null \
                           else array(select distinct g \
                                      from unnest(coalesce(h.agg_groups, '{}') \
                                                  || coalesce(excluded.agg_groups, '{}')) g) \
                      end";

/// Parks `changes` — a batch's own folded contribution for keys already
/// poisoned for a definition, each paired with that definition's id — into
/// `poison_held`. A definition holds one row per key: the first park
/// inserts it, and every later one merges into it ([`MERGE_HELD_ROW`],
/// [`HeldKey::merge`]), keeping what [`release_key`] stages the key's
/// `Recompute` from. Must run **inside the same Phase-3 transaction**
/// as the rest of the batch's apply, before the drained mark: this is what
/// keeps a held key's band blocked for as long as the definition holds it
/// (docs/staging-and-claiming/06-cleanup-and-reclaim.md#quarantine-when-a-change-deterministically-kills-its-worker,
/// point 4).
///
/// **Lock order (ADR-0002 I5).** The definitions' rows are locked first,
/// in id order, then each held row in `(transform_id, src_table, key)`
/// order, so two pages parking overlapping keys queue on their first shared
/// row rather than deadlock. Two pages parking the same key contend for its
/// one row, and the second merges into what the first committed. A page
/// takes the definitions' rows before this, with every other definition row
/// it needs, in one id order (`super::apply::apply_page`), so there the
/// statement waits for nothing.
///
/// **Parks only while the definition still holds the key.** `changes` were
/// chosen from `poison` when the page was computed, outside this transaction.
/// A resume or a release since then deleted the key's
/// `poison` and `poison_held` rows, and a row parked after that would be held
/// for a key nothing holds: no release would ever name it, and it would block
/// every watermark token from then on (`converge`'s condition 4). The resume
/// or release re-derives the key from its live row, so the skipped change
/// is covered. The definitions' rows are locked `for key share` first, the
/// lock the insert's foreign key takes anyway: a resume holds its definition's
/// row `for update` while it deletes, so a page that parks for it either
/// parks before the resume deletes (and the resume deletes its rows too) or
/// waits for the resume to commit and then finds the key no longer held. A
/// release ([`release_key`]) bumps the version fence of the key's table
/// first, which waits for this page to commit, since the page holds that
/// fence `for share` until then; the release then reads the parked row and
/// releases it too. A page that read the fence before the release and
/// reaches it after misses it and computes again.
pub(super) async fn park_batch_contribution(
    txn: &Transaction<'_>,
    floors: &crate::defs::floor::Floors,
    seg_seq: i64,
    changes: &[(i64, FoldedChange)],
) -> Result<(), ApplyError> {
    if changes.is_empty() {
        return Ok(());
    }
    let mut ids: Vec<i64> = changes.iter().map(|(id, _)| *id).collect();
    ids.sort_unstable();
    ids.dedup();
    txn.execute(
        "select 1 from transform_definitions where id = any($1) order by id for key share",
        &[&ids],
    )
    .await?;
    let mut ordered: Vec<&(i64, FoldedChange)> = changes.iter().collect();
    ordered.sort_by(|(a_id, a), (b_id, b)| {
        (a_id, &a.src_table, &a.key).cmp(&(b_id, &b.src_table, &b.key))
    });
    let statement = format!(
        "insert into poison_held as h \
             (transform_id, src_table, key, seg_seq, old_image, origin_lsn, src_changed, \
              hop_gen, agg_groups) \
         select $1::bigint, $2::text, $3::text, $4::bigint, $5::text::jsonb, $6::pg_lsn, \
                $7::timestamptz, $8::integer, \
                case when $10::text[] is not null then array( \
                    select distinct (select jsonb_object_agg(c, i -> c) \
                                     from unnest($10::text[]) c)::text \
                    from unnest($9::text[]) as r(x) \
                    cross join lateral (values (x::jsonb -> 'o'), (x::jsonb -> 'n'), \
                                               (x::jsonb -> 'x' -> 'old'), \
                                               (x::jsonb -> 'x' -> 'new')) as v(i) \
                    where jsonb_typeof(i) = 'object') end \
         where exists (select 1 from poison p \
                       where p.transform_id = $1 and p.src_table = $2 and p.key = $3) \
         {MERGE_HELD_ROW}"
    );
    // A group-basis definition keeps the groups of every image the
    // parked change's ring rows hold (`FoldedChange::group_sides`), as
    // objects of its `GROUP BY` columns, for the release's recompute.
    // A `JOIN` keeps the cells of the change's side, as objects of the
    // side's cell columns.
    let mut definitions: HashMap<i64, Option<crate::defs::model::Definition>> = HashMap::new();
    for id in &ids {
        definitions.insert(*id, catalog::definition_by_id_in(txn, floors, *id).await?);
    }
    let cell_columns = |id: i64, src_table: &str| -> Option<Vec<String>> {
        let def = definitions.get(&id)?.as_ref()?;
        if super::join::applies(&def.def) {
            let side = crate::defs::join::side_of_table(&def.def, src_table)?;
            return Some(crate::defs::join::side_key_columns(&def.def, side));
        }
        super::group_basis::route(&def.def, &def.source_columns)
            .map(|shape| shape.group_columns().to_vec())
    };
    for (transform_id, change) in ordered {
        let group_columns = cell_columns(*transform_id, &change.src_table);
        // A recompute's prior-image hint rides in `old_image`,
        // exactly as it does in the ring, so `release_key` hands it on.
        let old_image = if change.old_image.is_none() && change.new_image.is_none() {
            &change.prior_image
        } else {
            &change.old_image
        };
        txn.execute(
            &statement,
            &[
                transform_id,
                &change.src_table,
                &change.key,
                &seg_seq,
                old_image,
                &change.origin_lsn,
                &change.src_changed,
                &change.hop_gen,
                &change.group_sides,
                &group_columns,
            ],
        )
        .await?;
    }
    Ok(())
}

/// Clears `key_deaths` for every `(src_table, key)` pair in `keys`, inside a
/// successful apply's own transaction, so a transient death does not
/// accumulate toward a false eviction.
///
/// Per transform, a definition the key is poisoned for skipped it, so
/// its counter is kept: only the definitions the key isn't poisoned for
/// applied it.
///
/// **`keys` must already carry the canonical `src_table` identity**, as
/// [`poisoned_keys_among`]'s candidates must: [`record_key_death`] writes
/// under it, so clearing by a raw bare spelling would delete nothing.
pub(super) async fn clear_key_deaths(
    txn: &Transaction<'_>,
    keys: &[(String, String)],
) -> Result<u64, ApplyError> {
    if keys.is_empty() {
        return Ok(0);
    }
    let src_tables: Vec<&str> = keys.iter().map(|(t, _)| t.as_str()).collect();
    let ks: Vec<&str> = keys.iter().map(|(_, k)| k.as_str()).collect();
    // A cleared counter that carried a retry count is an automatic
    // retry of a held key that applied cleanly: the caller counts it once the
    // page commits.
    let retried = txn
        .query_one(
            "with cleared as (\
                 delete from key_deaths d \
                 using unnest($1::text[], $2::text[]) as u(src_table, key) \
                 where d.src_table = u.src_table and d.key = u.key \
                   and not exists (select 1 from poison p \
                                   where p.transform_id = d.transform_id \
                                     and p.src_table = d.src_table and p.key = d.key) \
                 returning d.retry_attempts) \
             select count(*) filter (where retry_attempts > 0) from cleared",
            &[&src_tables, &ks],
        )
        .await?
        .get::<_, i64>(0);
    Ok(u64::try_from(retried).unwrap_or(0))
}

// ---------------------------------------------------------------------
// Isolate before blaming
// ---------------------------------------------------------------------

/// Increments `key_deaths` for `transform_id`'s `(src_table, key)` and
/// returns the new count — an upsert, since the counter's row may not exist
/// yet for a key's first attributed failure. Per transform: each
/// definition a key fails for counts its own deaths toward its own eviction.
///
/// `src_table` is the canonical identity, not the ring spelling: two
/// spellings of one source would keep two counters for one row, and the fuse
/// would take up to twice as many failures to fire.
async fn record_key_death(
    client: &impl GenericClient,
    transform_id: i64,
    src_table: &str,
    key: &str,
    last_error: &str,
) -> Result<i32, ApplyError> {
    let row = client
        .query_one(
            "insert into key_deaths \
                 (transform_id, src_table, key, deaths, last_error, last_death_at) \
             values ($1, $2, $3, 1, $4, now()) \
             on conflict (transform_id, src_table, key) do update set \
                 deaths = key_deaths.deaths + 1, \
                 last_error = excluded.last_error, \
                 last_death_at = now() \
             returning deaths",
            &[&transform_id, &src_table, &key, &last_error],
        )
        .await?;
    Ok(row.get(0))
}

/// One key [`isolate_and_evict`]'s probe loop reproduced an
/// [`FailureClass::Isolate`] failure for, attributed to one definition. It
/// carries both spellings of its source table: quarantine's counter and
/// marker tables are keyed on `canonical_src_table`, while matching the key
/// back to its ring row (its parked contribution) needs `raw_src_table`, the
/// spelling `folded` holds.
#[derive(Clone)]
struct PoisonedProbe {
    /// The ring row's own `src_table`, verbatim.
    raw_src_table: String,
    /// [`qualified_src_table`] of the above — quarantine's canonical key.
    canonical_src_table: String,
    key: String,
    /// The definition whose apply the failure is attributed to.
    culprit: Culprit,
    /// The SQLSTATE of the record's failure alone ([`sqlstate_of`]), which
    /// the key's `poison` row keeps.
    sqlstate: Option<String>,
}

/// A definition [`attribute`] found a pinned key's failure in: the one its
/// key is charged and, past the threshold, poisoned for.
#[derive(Clone)]
struct Culprit {
    transform_id: i64,
    /// Its bare target, for logs.
    target: String,
    /// Its `fuse_rearmed_at` when attribution read it, before probing it. A
    /// resume stamps a new one and deletes the definition's poison, so an
    /// eviction that finds it changed would poison the rebuilt definition
    /// for a failure of the one before it, and is skipped ([`evict_for`]).
    epoch: Option<SystemTime>,
    last_error: String,
}

/// Marks `transform_id`'s `(src_table, key)` poisoned (idempotent — a
/// re-eviction after release refreshes the marker rather than erroring) and
/// parks this batch's own folded contribution for it, in one transaction.
/// `contribution` is the one [`FoldedChange`] this batch folded for the key,
/// if any.
async fn evict_key(
    txn: &Transaction<'_>,
    floors: &crate::defs::floor::Floors,
    seg_seq: i64,
    probe: &PoisonedProbe,
    contribution: Option<&FoldedChange>,
) -> Result<(), ApplyError> {
    let culprit = &probe.culprit;
    crate::instance_log::warn!(
        transform = %culprit.target,
        src_table = %probe.canonical_src_table,
        key = %probe.key,
        last_error = %culprit.last_error,
        "evicting a key to the poison table for one definition; it crossed the row-level \
         death threshold, and every other definition reading it keeps applying it"
    );
    txn.execute(
        "insert into poison (transform_id, src_table, key, last_error, sqlstate, retry_attempts) \
         values ($1, $2, $3, $4, $5, coalesce( \
             (select retry_attempts from key_deaths \
              where transform_id = $1 and src_table = $2 and key = $3), 0)) \
         on conflict (transform_id, src_table, key) do update set \
             last_error = excluded.last_error, sqlstate = excluded.sqlstate, \
             poisoned_at = now(), retry_attempts = excluded.retry_attempts",
        &[
            &culprit.transform_id,
            &probe.canonical_src_table,
            &probe.key,
            &culprit.last_error,
            &probe.sqlstate,
        ],
    )
    .await?;
    if let Some(change) = contribution {
        // `poison_held` is keyed on the same canonical identity as the
        // `poison` row just written, so the contribution is parked under it,
        // not the ring row's own spelling: `release_key`'s canonical delete
        // would miss a bare-spelled row, and `converge` would gate on that
        // orphan forever.
        let mut parked = change.clone();
        parked.src_table = probe.canonical_src_table.clone();
        park_batch_contribution(txn, floors, seg_seq, &[(culprit.transform_id, parked)]).await?;
    }
    Ok(())
}

/// A key [`isolate_and_evict`] reproduced a failure for and charged a death,
/// but that is still below the row-level death threshold — so it stays in the
/// batch, un-evicted. Carried out of [`isolate_and_evict`] so the caller's
/// log can tell "pinned this key, `deaths` of `threshold` from eviction"
/// from "reproduced nothing".
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChargedKey {
    /// The bare target of the definition the death was charged to.
    pub transform: String,
    /// Canonical identity — the one the `key_deaths` row is under.
    pub src_table: String,
    pub key: String,
    /// The key's death count *after* this charge.
    pub deaths: i32,
}

/// What [`isolate_and_evict`] concluded about a failed batch.
#[derive(Debug)]
pub enum IsolationOutcome {
    /// `threshold == 0`: the row-level fuse is disabled (per
    /// [`DEFAULT_DEATH_THRESHOLD`]'s doc comment), so nothing was probed or
    /// charged.
    FuseDisabled,
    /// No single key reproduced an isolate-eligible failure on its own that
    /// could be attributed to a definition: the failure is not
    /// attributable to a key, so nothing was charged.
    NothingReproduced {
        /// Whether the search settled that no key fails alone: no record
        /// failed alone, and no probe of a lone record hit a transient error
        /// or a version fence miss, which would leave its record
        /// unjudged. Only a settled search may pause a definition
        /// (`pause_definitions_failing_alone`).
        settled: bool,
    },
    /// Isolation ran [`MAX_ISOLATION_PROBES`] probes without pinning the
    /// failure on any key, and stopped with parts of the batch unprobed.
    /// Nothing was charged. Distinct from [`Self::NothingReproduced`],
    /// which means every part of the batch that could hold a failing key was
    /// probed.
    ProbeLimitReached { probes: usize },
    /// Isolation stopped after [`MAX_CONSECUTIVE_TRANSIENT_PROBES`] probes in
    /// a row hit a transient error, without pinning the failure on any key.
    /// Nothing was charged. A lock or deadlock storm says
    /// nothing about the batch's records, and each probe in it can wait out a
    /// whole `lock_timeout`, so isolation stops rather than spending the rest
    /// of [`MAX_ISOLATION_PROBES`] on it; the page is retried on a later
    /// drain, once the storm may have passed.
    TransientStorm { probes: usize },
    /// At least one key reproduced the failure alone and was charged a death,
    /// but none reached the threshold, so nothing was evicted. Every entry in
    /// `charged` is below the threshold.
    ChargedBelowThreshold { charged: Vec<ChargedKey> },
    /// At least one key crossed the threshold and was poisoned for the
    /// definition it fails in: [`super::apply::drain_once`] recomputes the
    /// batch, which now leaves the key out of that definition's apply only,
    /// and reapplies it. `evicted` counts the `(definition, key)`
    /// pairs poisoned. `charged` lists any *other* keys that reproduced the
    /// failure in the same probe pass but stayed below the threshold.
    Evicted {
        evicted: usize,
        charged: Vec<ChargedKey>,
    },
}

/// How many [`ChargedKey`]s [`describe_charged_keys`] spells out before
/// summarizing the rest as a count: a batch where every key fails would
/// otherwise put the whole batch into one log line.
const DESCRIBED_CHARGED_KEYS: usize = 5;

/// Renders `charged` for a log field, e.g.
/// `gizmo_view: public.gizmos key=2 (1/5 deaths), gizmo_view: public.gizmos key=7 (3/5 deaths)`,
/// capped at [`DESCRIBED_CHARGED_KEYS`] entries plus an "and N more" tail.
pub(crate) fn describe_charged_keys(charged: &[ChargedKey], threshold: i32) -> String {
    let mut out = charged
        .iter()
        .take(DESCRIBED_CHARGED_KEYS)
        .map(|c| {
            format!(
                "{}: {} key={} ({}/{} deaths)",
                c.transform, c.src_table, c.key, c.deaths, threshold
            )
        })
        .collect::<Vec<_>>()
        .join(", ");
    if charged.len() > DESCRIBED_CHARGED_KEYS {
        out.push_str(&format!(
            ", and {} more",
            charged.len() - DESCRIBED_CHARGED_KEYS
        ));
    }
    out
}

/// Whether `deaths` charged to `probe`'s key poison it, given the drain's
/// row-level `threshold`: the one place that decision is made. Both the
/// partition of a page's charges ([`partition_by_threshold`]) and the
/// eviction's re-check under the definition's row lock
/// ([`still_charged_to_threshold`]) ask it. A retried key is
/// poisoned on its first failure without a different threshold: its retry's
/// release wrote its `deaths` one below this one ([`release_key_as`]).
fn crosses_threshold(_probe: &PoisonedProbe, deaths: i32, threshold: i32) -> bool {
    deaths >= threshold
}

/// Whether `probe`'s key is still charged to its threshold, read under the
/// definition's row lock ([`evict_for`]) and so after every release that
/// committed before it. A [`release_key`] deletes the key's
/// `key_deaths` row, so an eviction whose isolation charged the key before
/// the release finds the row gone, or counting only the deaths charged after
/// it, and poisons nothing: the operator's release stands. A key that fails
/// again after its release is charged from 1 again and crosses the threshold
/// again on its own deaths. A clean apply that clears the count
/// ([`clear_key_deaths`]) in the same window skips the key the same way, as
/// a cleared count means. The same canonical `src_table` as the charge and
/// the release.
async fn still_charged_to_threshold(
    txn: &Transaction<'_>,
    probe: &PoisonedProbe,
    threshold: i32,
) -> Result<bool, ApplyError> {
    let deaths: Option<i32> = txn
        .query_opt(
            "select deaths from key_deaths \
             where transform_id = $1 and src_table = $2 and key = $3",
            &[
                &probe.culprit.transform_id,
                &probe.canonical_src_table,
                &probe.key,
            ],
        )
        .await?
        .map(|row| row.get(0));
    let charged = deaths.is_some_and(|deaths| crosses_threshold(probe, deaths, threshold));
    if !charged {
        crate::instance_log::debug!(
            transform = %probe.culprit.target,
            src_table = %probe.canonical_src_table,
            key = %probe.key,
            deaths,
            "not poisoning a key whose death count a release or a clean apply reset \
             after isolation charged it"
        );
    }
    Ok(charged)
}

/// Splits each charged probe (paired with its post-charge death count) into
/// "evict now" ([`crosses_threshold`]) and "charged, still below threshold".
fn partition_by_threshold(
    charged: Vec<(PoisonedProbe, i32)>,
    threshold: i32,
) -> (Vec<PoisonedProbe>, Vec<ChargedKey>) {
    let mut evict_now = Vec::new();
    let mut below = Vec::new();
    for (probe, deaths) in charged {
        if crosses_threshold(&probe, deaths, threshold) {
            evict_now.push(probe);
        } else {
            below.push(ChargedKey {
                transform: probe.culprit.target,
                src_table: probe.canonical_src_table,
                key: probe.key,
                deaths,
            });
        }
    }
    (evict_now, below)
}

/// The most probes one [`isolate_and_evict`] call runs.
///
/// Bisection finds one failing key in about `2 * log2(n)` probes, at most 34 for a
/// page at the default `drain_batch_cap` of 100,000 records; this cap leaves
/// room for about seven such keys in a page that size, and for many more in a
/// smaller one. It bounds the cases where bisection alone is not cheap:
/// most of a page failing on its own (up to `2n` probes to find them all),
/// a run of probes that each hit a transient error, or a dead end's
/// single-record probes (see [`Bisector`]). Hitting it charges
/// whatever keys were already pinned; the keys it didn't reach are probed
/// again on the batch's next failed drain.
pub const MAX_ISOLATION_PROBES: usize = 256;

/// How many probes in a row may hit a transient error before one
/// [`isolate_and_evict`] call stops, ending
/// [`IsolationOutcome::TransientStorm`] unless it already pinned a key.
///
/// A probe that hits a lock timeout has waited a whole
/// [`crate::locks::LOCK_TIMEOUT`] (30 s) first, so without this limit a lock
/// storm could take all [`MAX_ISOLATION_PROBES`] probes, about 2 hours on
/// one page. Three bounds it at 90 seconds, the same three lock timeouts a
/// page's own lock-timeout retries get (`apply`'s `LOCK_RETRY_BUDGET`). A
/// deadlock or serialization failure fails fast, so the bound only matters
/// for lock waits. Outside a storm, a clean or failing probe resets the
/// count.
///
/// One record whose every run hits a transient error (a target row held
/// locked by a long transaction) also stops the search, since bisection
/// probes that record's shrinking runs one after another. That costs nothing:
/// the page's own apply waits on the same record, so the page can't commit
/// until the lock goes, however much of it isolation evicted.
pub const MAX_CONSECUTIVE_TRANSIENT_PROBES: usize = 3;

/// What one isolation probe of a run of records showed.
#[derive(Debug)]
enum ProbeVerdict<E> {
    /// The run computed and applied cleanly (and was rolled back).
    Clean,
    /// The run failed with a [`FailureClass::Isolate`] error, carried here:
    /// something in it fails, alone or together with others in the run.
    Failed(E),
    /// The run failed in a way that says nothing about its records: a
    /// version fence miss. For a run of several records that means "look
    /// closer", the same as [`Self::Failed`]; for a single record it means
    /// "not reproduced".
    Unknown,
    /// The run hit a transient error: handled exactly as [`Self::Unknown`],
    /// except that [`MAX_CONSECUTIVE_TRANSIENT_PROBES`] of these in a row stop
    /// the search.
    Transient,
}

/// What a [`Bisector`] found.
#[derive(Debug)]
struct Bisection<E> {
    /// Each single-record run that failed on its own, as its index and its
    /// error, in index order.
    failing: Vec<(usize, E)>,
    /// How many probes ran.
    probes: usize,
    /// Whether it stopped at the probe limit with runs still unprobed.
    exhausted: bool,
    /// Whether it stopped after [`MAX_CONSECUTIVE_TRANSIENT_PROBES`] probes
    /// in a row hit a transient error, with runs still unprobed.
    transient_storm: bool,
    /// Whether a probe of a lone record came back
    /// [`ProbeVerdict::Transient`] or [`ProbeVerdict::Unknown`], so that
    /// record wasn't judged: the search didn't settle whether it fails
    /// alone.
    unsettled_single: bool,
}

/// One entry on a [`Bisector`]'s stack of work still to do.
#[derive(Debug)]
enum Pending {
    /// Probe `run`. `half_of` is the index in [`Bisector::splits`] of the
    /// failing run it is a half of, or `None` for a run split because it
    /// hit a transient error, or for a lone record.
    Run {
        run: Range<usize>,
        half_of: Option<usize>,
    },
    /// Probe each record of `region` alone: the fallback for a dead end (see
    /// [`Bisector`]). `step` counts the records already handed out; they run
    /// from [`Bisector::dead_end_offset`] (modulo the region's length) up,
    /// wrapping around to the region's start.
    Singles { region: Range<usize>, step: usize },
}

/// A failing run that [`Bisector`] split, and how many of its two halves
/// have come back clean.
#[derive(Debug)]
struct Split {
    run: Range<usize>,
    clean_halves: u8,
}

/// Adaptive group testing over records `0..n`: probes the two
/// halves of the batch, and splits and probes again only the halves that fail,
/// down to single records. A single record that fails is reported in
/// [`Bisection::failing`]; nothing larger ever is, so the caller can only
/// blame a record that was shown to fail on its own.
///
/// The caller drives it: [`Self::next_run`] names the next run of records to
/// probe, and [`Self::record`] takes what that probe showed. The batch as a
/// whole is never probed: it already failed, which is why this runs. At most
/// `max_probes` runs are handed out; past that, [`Bisection::exhausted`] is
/// set.
///
/// With `k` records that fail alone, this takes at most about
/// `2 * k * log2(n)` probes, two per halving on each failing record's path,
/// covering `2n` records in total for one failing record.
///
/// **Dead ends.** A failing run whose halves both come back clean fails only
/// through records on both sides of the split. That is a failure that only
/// appears in combination, or a record that fails alone masked by a
/// batch-mate in its own half: an aggregate group's sum, say, where one
/// record's delta alone crosses a check and a batch-mate's negative delta
/// cancels it. Bisection can't tell the two apart and would miss the masked
/// record on every drain, so at a dead end each record of both halves is
/// probed alone, within `max_probes`. A dead end high in a large batch has
/// more records than the probe limit leaves room for, so those probes start
/// at `dead_end_offset` into the dead end and wrap around:
/// [`isolate_and_evict`] picks the offset at random on each call, so across
/// repeated drains of a wedged page every record is eventually probed alone
/// (in about `len / max_probes` drains), where a fixed start would miss a
/// masked record past the window on every drain. Everything else runs
/// lowest index first, and [`Bisection::failing`] is in index order however
/// the records were reached.
struct Bisector<E> {
    /// Work still to do. A stack, so the search is depth first and lowest
    /// index first: a failing record is pinned (and so charged) before the
    /// probe limit can stop the search, and in the batch's own order.
    pending: Vec<Pending>,
    /// Every failing run split so far, for detecting dead ends.
    splits: Vec<Split>,
    /// The `half_of` of the run [`Self::next_run`] handed out last.
    current_half_of: Option<usize>,
    /// Where a dead end's single-record probes start, modulo its length.
    dead_end_offset: usize,
    max_probes: usize,
    /// How many of the latest probes in a row were
    /// [`ProbeVerdict::Transient`].
    consecutive_transient: usize,
    found: Bisection<E>,
}

impl<E> Bisector<E> {
    fn new(n: usize, max_probes: usize, dead_end_offset: usize) -> Self {
        let mut bisector = Bisector {
            pending: Vec::new(),
            splits: Vec::new(),
            current_half_of: None,
            dead_end_offset,
            max_probes,
            consecutive_transient: 0,
            found: Bisection {
                failing: Vec::new(),
                probes: 0,
                exhausted: false,
                transient_storm: false,
                unsettled_single: false,
            },
        };
        match n {
            0 => {}
            1 => bisector.pending.push(Pending::Run {
                run: 0..1,
                half_of: None,
            }),
            // The whole batch already failed with an isolate-class error.
            _ => bisector.split(0..n, true),
        }
        bisector
    }

    /// Pushes `run`'s two halves, the lower on top so it is probed first.
    /// `failed` records `run` as a failing split, whose halves both coming
    /// back clean is a dead end; a run that only hit a transient error is not.
    fn split(&mut self, run: Range<usize>, failed: bool) {
        let mid = run.start + run.len() / 2;
        let half_of = failed.then(|| {
            self.splits.push(Split {
                run: run.clone(),
                clean_halves: 0,
            });
            self.splits.len() - 1
        });
        self.pending.push(Pending::Run {
            run: mid..run.end,
            half_of,
        });
        self.pending.push(Pending::Run {
            run: run.start..mid,
            half_of,
        });
    }

    /// The next run to probe, counted as a probe, or `None` once the search
    /// is done, has hit the probe limit, or has seen
    /// [`MAX_CONSECUTIVE_TRANSIENT_PROBES`] transient probes in a row.
    fn next_run(&mut self) -> Option<Range<usize>> {
        if self.pending.is_empty() {
            return None;
        }
        if self.consecutive_transient >= MAX_CONSECUTIVE_TRANSIENT_PROBES {
            self.found.transient_storm = true;
            return None;
        }
        if self.found.probes == self.max_probes {
            self.found.exhausted = true;
            return None;
        }
        self.found.probes += 1;
        match self.pending.pop()? {
            Pending::Run { run, half_of } => {
                self.current_half_of = half_of;
                Some(run)
            }
            Pending::Singles { region, step } => {
                self.current_half_of = None;
                let len = region.len();
                let index = region.start + (self.dead_end_offset % len + step) % len;
                if step + 1 < len {
                    self.pending.push(Pending::Singles {
                        region,
                        step: step + 1,
                    });
                }
                Some(index..index + 1)
            }
        }
    }

    /// What probing `run` (the last [`Self::next_run`]) showed.
    fn record(&mut self, run: Range<usize>, verdict: ProbeVerdict<E>) {
        let half_of = self.current_half_of.take();
        if matches!(verdict, ProbeVerdict::Transient) {
            self.consecutive_transient += 1;
        } else {
            self.consecutive_transient = 0;
        }
        match verdict {
            ProbeVerdict::Clean => {
                if let Some(index) = half_of {
                    let split = &mut self.splits[index];
                    split.clean_halves += 1;
                    if split.clean_halves == 2 {
                        let dead_end = split.run.clone();
                        self.probe_halves_alone(dead_end);
                    }
                }
            }
            ProbeVerdict::Failed(err) if run.len() == 1 => {
                self.found.failing.push((run.start, err))
            }
            ProbeVerdict::Unknown | ProbeVerdict::Transient if run.len() == 1 => {
                self.found.unsettled_single = true;
            }
            ProbeVerdict::Failed(_) => self.split(run, true),
            ProbeVerdict::Unknown | ProbeVerdict::Transient => self.split(run, false),
        }
    }

    /// A dead end at `run`: queues each record of its halves to be probed
    /// alone, skipping a half that is one record (already probed alone).
    fn probe_halves_alone(&mut self, run: Range<usize>) {
        let mid = run.start + run.len() / 2;
        let region = match run.len() {
            // Both halves are single records.
            0..=2 => return,
            // The lower half is a single record.
            3 => mid..run.end,
            _ => run,
        };
        self.pending.push(Pending::Singles { region, step: 0 });
    }

    fn finish(mut self) -> Bisection<E> {
        // A dead end's single-record probes can wrap around; everything else
        // already finds records in index order.
        self.found.failing.sort_by_key(|(index, _)| *index);
        self.found
    }
}

/// A fresh random [`Bisector::dead_end_offset`] for one isolation call, so a
/// dead end larger than the probe limit is probed from a different place on
/// each drain. No crate dependency: [`RandomState`] is randomly keyed per
/// instance.
///
/// [`RandomState`]: std::collections::hash_map::RandomState
fn random_dead_end_offset() -> usize {
    use std::hash::BuildHasher;
    std::collections::hash_map::RandomState::new().hash_one(std::time::SystemTime::now()) as usize
}

/// Computes and applies `records` inside a transaction that always rolls
/// back (so it never commits the drained mark), checking its deferred
/// constraints before the rollback as COMMIT would, and returns the
/// error it failed with, if any. `Err` only for failing to check out a connection or
/// open the transaction. `focus`, and `at`'s `skip_frozen`, are
/// [`apply::compute_page`]'s.
async fn probe_records(
    pool: &Pool,
    at: ProbeSite<'_>,
    records: &[FoldedChange],
    focus: Option<&apply::ProbeFocus<'_>>,
    definitions: Option<apply::DefinitionFocus<'_>>,
) -> Result<Option<ApplyError>, ApplyError> {
    let plan = match apply::compute_page(pool, records, focus, definitions, at.skip_frozen).await {
        Ok(plan) => plan,
        Err(err) => return Ok(Some(err)),
    };
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    let outcome =
        apply::apply_and_mark_drained(&txn, at.seg_seq, at.claimed_by, &plan, at.wake_channel)
            .await;
    // A probe never commits, so a deferred constraint or constraint
    // trigger an application put on a target would never fire in it, and a
    // page failing at COMMIT would reproduce on no key. Checking every
    // deferred constraint here, as COMMIT would, reproduces it per key.
    // None of Trellis's own tables declares a deferrable one.
    let outcome = match outcome {
        Ok(_) => txn
            .batch_execute("set constraints all immediate")
            .await
            .map_err(ApplyError::from),
        Err(err) => Err(err),
    };
    let _ = txn.rollback().await;
    Ok(outcome.err())
}

/// Attributes an isolate-eligible failure in `folded` to the specific key(s)
/// that fail on their own, and charges each one death
/// (docs/staging-and-claiming/06-cleanup-and-reclaim.md#quarantine-when-a-change-deterministically-kills-its-worker,
/// point 1). Every probe computes and applies a run of `folded`'s records
/// inside a transaction that always rolls back (skipping the drained mark).
///
/// **Bisection.** [`Bisector`] decides which runs are probed, dead ends
/// included, and [`MAX_ISOLATION_PROBES`] caps the total. Only a single
/// record that fails alone is ever charged. A dead end high in a large page
/// spends the rest of the limit on single records and ends
/// `ProbeLimitReached` unless a key was pinned; a failure that only appears
/// in combination charges nothing.
///
/// **A transient error or version fence miss inside a probe** says nothing
/// about the probed records. For a run of several records it is treated like
/// a failure, so bisection looks inside it rather than skipping a half that
/// may hold a failing key; for a single record it is not a reproduction and
/// charges nothing. Probing smaller runs is also what gives a probe
/// that hit lock contention or a statement timeout its best chance of an
/// answer. A database that keeps failing transiently stops the search after
/// [`MAX_CONSECUTIVE_TRANSIENT_PROBES`] such probes in a row,
/// or propagates as `Err` once checking out a connection fails.
///
/// **Logged at start and end**: isolation holds the page's buckets for as
/// long as it runs, so its cost is worth seeing on every call.
///
/// `folded`'s truncates are never probed.
///
/// **Charged to a definition, not to the key.** A record that fails
/// alone is probed again to find which definition's apply it fails in
/// (`attribute`), and its death,
/// its eviction and the whole-transform fuse are those definitions' alone. A
/// record that fails only when several definitions apply it together is
/// charged to the ones in every failing combination, and to nobody when no
/// one is (two separate failing pairs, say).
///
/// Returns (see [`IsolationOutcome`]'s variants):
/// - `Ok(FuseDisabled)` if `threshold == 0`, without probing anything.
/// - `Ok(NothingReproduced { .. })` if no single key reproduced an
///   isolate-eligible failure. Nothing is charged: the drain pauses a
///   definition whose share of the page fails alone
///   (`pause_definitions_failing_alone`), or else surfaces the *original*
///   failure it already holds, unmodified.
/// - `Ok(ProbeLimitReached { .. })` if the probe limit stopped isolation
///   before it pinned any key; handled as `NothingReproduced` is.
/// - `Ok(TransientStorm { .. })` if [`MAX_CONSECUTIVE_TRANSIENT_PROBES`]
///   probes in a row hit a transient error before it pinned any key.
/// - `Ok(ChargedBelowThreshold { .. })` if keys reproduced and were charged
///   but none reached `threshold`; the caller surfaces the original failure,
///   exactly as for `NothingReproduced`, but can say which keys it pinned.
/// - `Ok(Evicted { .. })` if at least one key crossed the death threshold and
///   was poisoned for the definition it fails in.
/// - `Err(_)` if a probe itself hit a [`FailureClass::Halting`] error: it
///   propagates immediately, unattributed to any key, and the caller halts
///   on it as for one on the whole batch (`staging::halt`). Likewise
///   `Err(ApplyError::ClaimLost)` if a probe found the claim gone, with
///   nothing charged.
///
/// **One charge per drain call**: when no key reaches `threshold`,
/// `apply::classify_and_retry` surfaces the original failure, which ends
/// that drain call. So a key that fails deterministically, alone in its
/// batch, is charged once per drain call and evicted on the `threshold`-th
/// separate drain cycle. (A key that stays below the threshold while another
/// key in the same probe pass is evicted is charged again within the call,
/// since the retry without the evicted key re-fails on it.) Retrying within
/// the call until the key is evicted would spend the call's whole
/// `MAX_APPLY_ATTEMPTS` budget (also 5) on one key. Either way a key's death
/// count is how many observed attempts have failed for it, cleared by any
/// clean drain that applies it.
///
/// **`skip_frozen`** computes every probe as
/// `apply::compute_page` does with it: a drain that Postgres refused a read
/// or write probes the page as its own retries compute it, skipping the
/// tables no unfrozen definition reads. Without that, a probe would read the
/// refused table again and halt on its `42501`, and a key failing elsewhere
/// in the page would go uncharged on every drain.
pub async fn isolate_and_evict(
    pool: &Pool,
    seg_seq: i64,
    claimed_by: &str,
    wake_channel: &str,
    folded: &[FoldedChange],
    threshold: i32,
    skip_frozen: bool,
) -> Result<IsolationOutcome, ApplyError> {
    if threshold == 0 {
        return Ok(IsolationOutcome::FuseDisabled);
    }
    let started = crate::clock::now();
    crate::instance_log::info!(
        seg_seq,
        records = folded.len(),
        "isolating a failed batch: probing its records for the keys that fail alone"
    );
    let mut stats = IsolationStats::default();
    let at = ProbeSite {
        seg_seq,
        claimed_by,
        wake_channel,
        skip_frozen,
    };
    let result = isolate_and_evict_probing(pool, at, folded, threshold, &mut stats).await;
    log_isolation_finished(
        seg_seq,
        folded.len(),
        &stats,
        &result,
        crate::clock::elapsed(started),
    );
    result
}

/// What one [`isolate_and_evict`] call's probing did, for its end-of-call
/// log line: filled in as it goes, so a call that stops on an error still
/// reports the probes it spent.
#[derive(Debug, Default)]
struct IsolationStats {
    probes: usize,
    /// Why the search stopped short, or `None` if it ran to completion.
    stopped: Option<IsolationStop>,
}

/// Why a [`Bisector`] search stopped with runs still unprobed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IsolationStop {
    ProbeLimit,
    TransientStorm,
}

impl IsolationOutcome {
    /// This outcome's name, for a log field.
    fn label(&self) -> &'static str {
        match self {
            IsolationOutcome::FuseDisabled => "FuseDisabled",
            IsolationOutcome::NothingReproduced { .. } => "NothingReproduced",
            IsolationOutcome::ProbeLimitReached { .. } => "ProbeLimitReached",
            IsolationOutcome::TransientStorm { .. } => "TransientStorm",
            IsolationOutcome::ChargedBelowThreshold { .. } => "ChargedBelowThreshold",
            IsolationOutcome::Evicted { .. } => "Evicted",
        }
    }
}

/// [`isolate_and_evict`]'s end-of-call log line. `records` is
/// the batch's record count; `pinned` counts the keys it charged, evicted
/// or not. `info`, or `warn` when the search stopped short or on an error:
/// either leaves part of the batch unprobed.
fn log_isolation_finished(
    seg_seq: i64,
    records: usize,
    stats: &IsolationStats,
    result: &Result<IsolationOutcome, ApplyError>,
    elapsed: std::time::Duration,
) {
    let elapsed_ms = elapsed.as_millis() as u64;
    let probes = stats.probes;
    let search = match stats.stopped {
        None => "complete",
        Some(IsolationStop::ProbeLimit) => "stopped at the probe limit",
        Some(IsolationStop::TransientStorm) => "stopped on consecutive transient errors",
    };
    match result {
        Ok(outcome) => {
            let pinned = match outcome {
                IsolationOutcome::ChargedBelowThreshold { charged } => charged.len(),
                IsolationOutcome::Evicted { evicted, charged } => evicted + charged.len(),
                _ => 0,
            };
            let outcome = outcome.label();
            if stats.stopped.is_some() {
                crate::instance_log::warn!(
                    seg_seq,
                    records,
                    probes,
                    outcome,
                    pinned,
                    search,
                    elapsed_ms,
                    "isolation finished without probing the whole batch; keys it did not reach \
                     are not charged this drain"
                );
            } else {
                crate::instance_log::info!(
                    seg_seq,
                    records,
                    probes,
                    outcome,
                    pinned,
                    search,
                    elapsed_ms,
                    "isolation finished"
                );
            }
        }
        Err(err) => crate::instance_log::warn!(
            seg_seq,
            records,
            probes,
            outcome = "error",
            search,
            elapsed_ms,
            error = %err,
            "isolation stopped on an error"
        ),
    }
}

/// [`isolate_and_evict`] past its fuse check and start-of-call log.
async fn isolate_and_evict_probing(
    pool: &Pool,
    at: ProbeSite<'_>,
    folded: &[FoldedChange],
    threshold: i32,
    stats: &mut IsolationStats,
) -> Result<IsolationOutcome, ApplyError> {
    let seg_seq = at.seg_seq;
    // Every counter and marker write below lands under the canonical
    // identity of the ring row's `src_table`, resolved once per distinct
    // source table. The raw spelling is still what ring rows are matched on
    // (`contribution` below): `folded`'s strings are the ring's.
    let mut canonical_srcs = CanonicalSrcTables::default();

    let probeable = |c: &FoldedChange| !c.is_truncate;
    let candidates: Cow<'_, [FoldedChange]> = if folded.iter().all(probeable) {
        Cow::Borrowed(folded)
    } else {
        Cow::Owned(folded.iter().filter(|c| probeable(c)).cloned().collect())
    };

    let mut bisector = Bisector::new(
        candidates.len(),
        MAX_ISOLATION_PROBES,
        random_dead_end_offset(),
    );
    while let Some(run) = bisector.next_run() {
        stats.probes += 1;
        let records = &candidates[run.clone()];
        let Some(err) = probe_records(pool, at, records, None, None).await? else {
            bisector.record(run, ProbeVerdict::Clean);
            continue;
        };
        // A probe that finds its claim gone reproduced the lost
        // claim, not this run's failure, and every later probe would
        // reproduce it too, charging every key in the page a death. Stop and
        // surface it, as `apply::classify_and_retry` does for a page's own
        // `ClaimLost`: whoever holds the buckets now re-drains the page, and
        // a genuinely failing key is charged then.
        if is_claim_lost(&err) {
            return Err(err);
        }
        let verdict = match classify(&err) {
            // Unattributed to any key: `apply::classify_and_retry` halts
            // on it as on the page's own.
            FailureClass::Halting => return Err(err),
            FailureClass::Isolate => {
                if let [change] = records {
                    // The column fuse (ADR-0003), alongside the row-level
                    // charge below and never instead of it (see
                    // `attribute_column_failure`). Only a single record's
                    // failure is attributed, since a run's names no one key;
                    // and it is attributed as each key is pinned, so a
                    // column fuse that trips mid-isolation pauses the column
                    // for the probes after it.
                    let canonical = canonical_srcs.get(pool, &change.src_table).await?;
                    attribute_column_failure(pool, &canonical, change, &err).await?;
                }
                ProbeVerdict::Failed(err)
            }
            FailureClass::Transient => ProbeVerdict::Transient,
            FailureClass::VersionFenceMiss => ProbeVerdict::Unknown,
        };
        bisector.record(run, verdict);
    }
    let bisection = bisector.finish();
    let settled = !bisection.unsettled_single && bisection.failing.is_empty();
    stats.stopped = if bisection.transient_storm {
        Some(IsolationStop::TransientStorm)
    } else if bisection.exhausted {
        Some(IsolationStop::ProbeLimit)
    } else {
        None
    };

    // A record that fails alone is charged to the definition(s) it
    // fails in, never to the key across every reader of its table.
    let mut poisoned: Vec<PoisonedProbe> = Vec::with_capacity(bisection.failing.len());
    for (index, err) in bisection.failing {
        let change = &candidates[index];
        let canonical = canonical_srcs.get(pool, &change.src_table).await?;
        let culprits = attribute(pool, at, change, &canonical, &err, stats).await?;
        if culprits.is_empty() {
            crate::instance_log::warn!(
                seg_seq,
                src_table = %canonical,
                key = %change.key,
                error = %err,
                "a key fails alone, but not in any one definition's apply; charging nothing"
            );
        }
        for culprit in culprits {
            poisoned.push(PoisonedProbe {
                raw_src_table: change.src_table.clone(),
                canonical_src_table: canonical.clone(),
                key: change.key.clone(),
                culprit,
                sqlstate: sqlstate_of(&err),
            });
        }
    }

    if poisoned.is_empty() {
        return Ok(match stats.stopped {
            Some(IsolationStop::TransientStorm) => IsolationOutcome::TransientStorm {
                probes: bisection.probes,
            },
            Some(IsolationStop::ProbeLimit) => IsolationOutcome::ProbeLimitReached {
                probes: bisection.probes,
            },
            None => IsolationOutcome::NothingReproduced { settled },
        });
    }

    let mut charged: Vec<(PoisonedProbe, i32)> = Vec::with_capacity(poisoned.len());
    {
        let mut client = pool.get().await?;
        crate::fence::in_transaction(&mut client, async |txn| {
            for probe in poisoned {
                let deaths = record_key_death(
                    txn,
                    probe.culprit.transform_id,
                    &probe.canonical_src_table,
                    &probe.key,
                    &probe.culprit.last_error,
                )
                .await?;
                charged.push((probe, deaths));
            }
            Ok::<_, ApplyError>(())
        })
        .await?;
    }
    let (evict_now, charged) = partition_by_threshold(charged, threshold);

    if evict_now.is_empty() {
        return Ok(IsolationOutcome::ChargedBelowThreshold { charged });
    }

    // One definition at a time, in id order, so two concurrent evictions
    // spanning the same definitions take their fuse gates
    // (`take_fuse_gate`) in one order. Each definition's gate is taken before
    // its definition row and its `poison` rows, so no transaction holding one
    // of those waits on a gate another transaction holding it waits on.
    let mut by_transform: std::collections::BTreeMap<i64, Vec<&PoisonedProbe>> =
        std::collections::BTreeMap::new();
    for probe in &evict_now {
        by_transform
            .entry(probe.culprit.transform_id)
            .or_default()
            .push(probe);
    }
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    let mut evicted = 0;
    for (transform_id, mut probes) in by_transform {
        // Test-only pause point. See `super::interleave`.
        #[cfg(any(test, feature = "test-util"))]
        super::interleave::pause_at(
            &*txn,
            super::interleave::PausePoint::BeforeEvictionLocks,
            &probes[0].culprit.target,
        )
        .await?;
        if !evict_for(&txn, transform_id, probes[0].culprit.epoch).await? {
            continue;
        }
        // Its keys in key order, the order a page parks its held rows in
        // (`park_batch_contribution`), so the two never wait on each other's
        // rows in opposite orders (ADR-0002 I5).
        probes.sort_by(|a, b| {
            (&a.canonical_src_table, &a.key).cmp(&(&b.canonical_src_table, &b.key))
        });
        for probe in probes {
            let contribution = folded.iter().find(|c| {
                !c.is_truncate && c.src_table == probe.raw_src_table && c.key == probe.key
            });
            // A release that committed after isolation charged this
            // key, before `evict_for` locked the definition, deleted the
            // charge. Read it now, under the lock, or the poison written
            // below would undo the release.
            if !still_charged_to_threshold(&txn, probe, threshold).await? {
                continue;
            }
            evict_key(&txn, pool.floors(), seg_seq, probe, contribution).await?;
            evicted += 1;
        }
        quarantine_if_crossed(&txn, transform_id, &not_frozen_sql()).await?;
    }
    txn.commit().await?;

    if evicted == 0 {
        // Nothing was poisoned: every culprit's definition was frozen or
        // resumed while isolation probed it, or its key's count was deleted
        // (a release) or cleared (a clean apply) before the eviction locked
        // the definition. The retry recomputes without the frozen or resumed
        // definitions, and with the released keys; if the failure is still
        // there, the next isolation charges it afresh.
        return Ok(IsolationOutcome::ChargedBelowThreshold { charged });
    }
    Ok(IsolationOutcome::Evicted { evicted, charged })
}

/// Where [`isolate_and_evict`]'s probes run: the page's segment and claim,
/// and whether they skip the tables no unfrozen definition reads
/// (`skip_frozen`).
#[derive(Clone, Copy)]
struct ProbeSite<'a> {
    seg_seq: i64,
    claimed_by: &'a str,
    wake_channel: &'a str,
    skip_frozen: bool,
}

// ---------------------------------------------------------------------
// A definition whose share of a page fails alone
// ---------------------------------------------------------------------

/// How many of a page's keys a [`ApplyError::DefinitionFailsAlone`]
/// reason names before counting the rest.
const DESCRIBED_FAILING_KEYS: usize = 5;

/// [`ApplyError::DefinitionFailsAlone`]'s `detail`: Postgres's `message`,
/// then `tables` and `keys`, the first [`DESCRIBED_FAILING_KEYS`] of them
/// spelled out, e.g. `numeric field overflow (tables public.m; keys public.m
/// key=3, public.m key=4)`.
fn describe_failing_share(message: &str, tables: &[String], keys: &[String]) -> String {
    let message = cap_message(message);
    let mut detail = format!(
        "{message} (tables {}; keys {}",
        tables.join(", "),
        keys.iter()
            .take(DESCRIBED_FAILING_KEYS)
            .cloned()
            .collect::<Vec<_>>()
            .join(", ")
    );
    if keys.len() > DESCRIBED_FAILING_KEYS {
        detail.push_str(&format!(
            ", and {} more",
            keys.len() - DESCRIBED_FAILING_KEYS
        ));
    }
    detail.push(')');
    detail
}

/// The SQLSTATE classes Postgres defines (its `errcodes.txt`). A code of
/// any other class is one an application raised itself (`RAISE ... USING
/// ERRCODE`), which [`pauses_on_sqlstate`] counts as a refusal, except
/// Trellis's own ([`crate::locks::CALL_FENCE_REFUSED_SQLSTATE`]).
const POSTGRES_SQLSTATE_CLASSES: &[&str] = &[
    "00", "01", "02", "03", "08", "09", "0A", "0B", "0F", "0L", "0P", "0Z", "20", "21", "22", "23",
    "24", "25", "26", "27", "28", "2B", "2D", "2F", "34", "38", "39", "3B", "3D", "3F", "40", "42",
    "44", "53", "54", "55", "57", "58", "72", "F0", "HV", "P0", "XX",
];

/// Whether a page failing with `sqlstate` may pause a definition whose share
/// fails alone: a data exception (class `22`), an integrity violation (class
/// `23`), a plain `RAISE` (`P0001`) or a code the application defined.
/// Those say something about the data or a target-side refusal, which
/// "fix the data, or the trigger or constraint" remedies. Anything else (a
/// resource limit such as `53200` or `54xxx`, an internal error `XX000`, a
/// session ended by `transaction_timeout`) stays a drain holdup.
fn pauses_on_sqlstate(sqlstate: &str) -> bool {
    let Some(class) = sqlstate.get(..2) else {
        return false;
    };
    class == "22"
        || class == "23"
        || sqlstate == "P0001"
        || (sqlstate.len() == 5
            && !POSTGRES_SQLSTATE_CLASSES.contains(&class)
            && sqlstate != crate::locks::CALL_FENCE_REFUSED_SQLSTATE)
}

/// What a page-level probe of some definitions' shares showed.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ShareProbe {
    /// It applied (and was rolled back).
    Clean,
    /// It failed with a [`FailureClass::Isolate`] error of this SQLSTATE.
    Failed { sqlstate: Option<String> },
    /// It hit a transient error or a version fence miss: unjudged.
    Unsettled,
}

/// Whether a page whose failure has `page_sqlstate`, and whose isolation
/// charged no key, may have its definitions' shares probed: the failure is
/// one [`pauses_on_sqlstate`] allows, and isolation settled that no key
/// fails alone (`settled`, see [`IsolationOutcome::NothingReproduced`]).
fn may_probe_shares(page_sqlstate: Option<&str>, settled: bool) -> bool {
    settled && page_sqlstate.is_some_and(pauses_on_sqlstate)
}

/// The definitions whose share fails alone, from each one's probe in
/// `solos`, if they may be paused once the page applies without them: every
/// probe settled, at least one failed, and each that failed did with the
/// page's own `page_sqlstate`. `None` leaves the page a holdup: no share
/// fails alone (only a combination of definitions does), a probe went
/// unjudged, or a share fails with another error than the page did.
fn shares_failing_alone(page_sqlstate: &str, solos: &[(i64, ShareProbe)]) -> Option<BTreeSet<i64>> {
    let mut failing = BTreeSet::new();
    for (id, probe) in solos {
        match probe {
            ShareProbe::Clean => {}
            ShareProbe::Unsettled => return None,
            ShareProbe::Failed { sqlstate } if sqlstate.as_deref() == Some(page_sqlstate) => {
                failing.insert(*id);
            }
            ShareProbe::Failed { .. } => return None,
        }
    }
    (!failing.is_empty()).then_some(failing)
}

/// A definition reading some of a page's tables.
struct PageReader {
    id: i64,
    target: String,
    /// The page's canonical tables it reads, sorted.
    tables: BTreeSet<String>,
}

/// After a page failed and isolation charged no key (`settled` as
/// [`IsolationOutcome::NothingReproduced`] says), pauses every definition
/// whose share of the page fails alone, with an
/// [`ApplyError::DefinitionFailsAlone`] reason, so the page commits for
/// everyone else on the drain's retry. Returns the bare targets it paused,
/// in id order: empty when it paused nothing, and the page stays a holdup.
///
/// It pauses only when every one of these holds:
///
/// 1. The page's error `err` has a SQLSTATE [`pauses_on_sqlstate`] allows,
///    and isolation settled ([`may_probe_shares`]).
/// 2. Applying the page with one definition's share alone, for each
///    definition reading its tables, settles for every one, and those that
///    fail do with the page's SQLSTATE ([`shares_failing_alone`]).
/// 3. Applying the page without those definitions is clean.
///
/// One rule whatever the cause: an aggregate whose sum overflows only for
/// several of the page's rows of one group, a target trigger or constraint
/// that refuses two rows of one definition. A failure only several
/// definitions together reproduce pauses nothing. Every probe computes and
/// applies the page in a transaction that always rolls back, as
/// isolation's do; a halting error or a lost claim in one propagates, as in
/// isolation.
#[allow(clippy::too_many_arguments)]
pub(super) async fn pause_definitions_failing_alone(
    pool: &Pool,
    seg_seq: i64,
    claimed_by: &str,
    wake_channel: &str,
    folded: &[FoldedChange],
    settled: bool,
    skip_frozen: bool,
    err: &ApplyError,
) -> Result<Vec<String>, ApplyError> {
    let page_sqlstate = sqlstate_of(err);
    if !may_probe_shares(page_sqlstate.as_deref(), settled) {
        return Ok(Vec::new());
    }
    let page_sqlstate = page_sqlstate.expect("may_probe_shares checked it");
    let at = ProbeSite {
        seg_seq,
        claimed_by,
        wake_channel,
        skip_frozen,
    };
    let candidates: Vec<FoldedChange> = folded.iter().filter(|c| !c.is_truncate).cloned().collect();

    // The definitions reading the page's tables, with the tables each reads.
    let mut canonical_srcs = CanonicalSrcTables::default();
    let mut readers: std::collections::BTreeMap<i64, PageReader> =
        std::collections::BTreeMap::new();
    let mut tables: BTreeSet<String> = BTreeSet::new();
    for change in &candidates {
        tables.insert(canonical_srcs.get(pool, &change.src_table).await?);
    }
    for table in &tables {
        for def in catalog::transforms_for_source(pool, table).await? {
            readers
                .entry(def.id)
                .or_insert_with(|| PageReader {
                    id: def.id,
                    target: def.def.target.clone(),
                    tables: BTreeSet::new(),
                })
                .tables
                .insert(table.clone());
        }
    }
    if readers.is_empty() || readers.len() >= MAX_ISOLATION_PROBES {
        return Ok(Vec::new());
    }

    let mut solos = Vec::with_capacity(readers.len());
    for id in readers.keys() {
        let probe = probe_shares(pool, at, &candidates, apply::DefinitionFocus::Only(*id)).await?;
        let unsettled = probe == ShareProbe::Unsettled;
        solos.push((*id, probe));
        if unsettled {
            break;
        }
    }
    let Some(failing) = shares_failing_alone(&page_sqlstate, &solos) else {
        return Ok(Vec::new());
    };
    let without = probe_shares(
        pool,
        at,
        &candidates,
        apply::DefinitionFocus::Without(&failing),
    )
    .await?;
    if without != ShareProbe::Clean {
        crate::instance_log::debug!(
            seg_seq,
            failing = ?failing,
            without = ?without,
            "definitions fail alone on a page, but it doesn't apply without them; pausing \
             nothing"
        );
        return Ok(Vec::new());
    }

    // Planted bug: pause every reader of the page, the innocent ones too.
    // See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let failing: BTreeSet<i64> = if crate::plant::fires(
        crate::plant::Plant::IsolationPausesEveryReader,
        readers.len() > failing.len(),
    ) {
        readers.keys().copied().collect()
    } else {
        failing
    };
    let message = pg_message(err).unwrap_or_else(|| err.to_string());
    let mut pauses = Vec::with_capacity(failing.len());
    for id in &failing {
        let reader = &readers[id];
        let mut keys: Vec<String> = candidates
            .iter()
            .filter_map(|change| {
                let table = canonical_srcs.canonical(&change.src_table)?;
                reader
                    .tables
                    .contains(table)
                    .then(|| format!("{table} key={}", change.key))
            })
            .collect();
        keys.sort();
        keys.dedup();
        let tables: Vec<String> = reader.tables.iter().cloned().collect();
        let reason = ApplyError::DefinitionFailsAlone {
            target: reader.target.clone(),
            sqlstate: page_sqlstate.clone(),
            detail: describe_failing_share(&message, &tables, &keys),
        };
        pauses.push((
            reader.id,
            super::pause_message::PauseReason::Halt {
                table: tables.join(", "),
                text: reason.to_string(),
            },
        ));
    }
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    let paused: Vec<String> = crate::defs::lifecycle::pause_many(&txn, pauses)
        .await?
        .into_iter()
        .map(|(id, _)| readers[&id].target.clone())
        .collect();
    if !paused.is_empty() {
        record_halting_stop(&txn, &err.to_string()).await?;
    }
    txn.commit().await?;
    Ok(paused)
}

/// Applies `records` with only the shares `definitions` keeps, rolled back
/// ([`probe_records`]). A halting error or a lost claim propagates.
async fn probe_shares(
    pool: &Pool,
    at: ProbeSite<'_>,
    records: &[FoldedChange],
    definitions: apply::DefinitionFocus<'_>,
) -> Result<ShareProbe, ApplyError> {
    let Some(err) = probe_records(pool, at, records, None, Some(definitions)).await? else {
        return Ok(ShareProbe::Clean);
    };
    if is_claim_lost(&err) {
        return Err(err);
    }
    Ok(match classify(&err) {
        FailureClass::Halting => return Err(err),
        FailureClass::Isolate => ShareProbe::Failed {
            sqlstate: sqlstate_of(&err),
        },
        FailureClass::Transient | FailureClass::VersionFenceMiss => ShareProbe::Unsettled,
    })
}

/// The definitions a record that fails alone (`change`, of canonical source
/// `src_table`, with error `err`) fails in, each probed on its own.
/// Its readers are those of its source that aren't already poisoned for its
/// key:
///
/// 1. With one reader, it's that one.
/// 2. Otherwise each reader is probed alone, the others left out, and every
///    one that fails is charged.
/// 3. If none fails alone and the failure is a data exception, the record
///    is applied again with all of them: if that is clean too, its failure is
///    gone (a column fuse tripped since bisection pinned it) and nobody is
///    charged. Otherwise it fails only
///    when several of them apply it together. With two, it's both of them.
///    With three or more, each is left out in turn, the others applying the record, and every one whose
///    absence makes the failure go away is charged: it is in every failing
///    combination. One that is in none of them (two separate failing pairs,
///    say) leaves nobody charged, as bisection charges nobody for a failure
///    only a combination of records reproduces, and the page is a drain
///    holdup ([`super::holdup`]).
///
/// A probe that hits a transient error or a version fence miss charges
/// nothing for what it probed, and the combinations step 3 infers from step
/// 2's probes need every one of them settled. One that hits a halting error
/// or a lost claim propagates, as bisection's own do. Each probe counts
/// toward [`MAX_ISOLATION_PROBES`]. At the limit, the definitions the probes
/// had pinned are charged and nobody else is on this drain.
///
/// Every probe runs on the failure path only: a page that applies runs none.
async fn attribute(
    pool: &Pool,
    at: ProbeSite<'_>,
    change: &FoldedChange,
    src_table: &str,
    err: &ApplyError,
    stats: &mut IsolationStats,
) -> Result<Vec<Culprit>, ApplyError> {
    let readers = catalog::transforms_for_source(pool, src_table).await?;
    let (poisoned, epochs) = {
        let client = pool.get().await?;
        let poisoned: HashSet<i64> = client
            .query(
                "select transform_id from poison where src_table = $1 and key = $2",
                &[&src_table, &change.key],
            )
            .await?
            .iter()
            .map(|row| row.get(0))
            .collect();
        let epochs: HashMap<i64, Option<SystemTime>> = client
            .query("select id, fuse_rearmed_at from transform_definitions", &[])
            .await?
            .iter()
            .map(|row| (row.get(0), row.get(1)))
            .collect();
        (poisoned, epochs)
    };
    let culprit = |id: i64, target: &str, last_error: String| Culprit {
        transform_id: id,
        target: target.to_string(),
        epoch: epochs.get(&id).copied().flatten(),
        last_error: cap_message(&last_error),
    };
    let direct: Vec<&crate::defs::model::Definition> = readers
        .iter()
        .filter(|def| !poisoned.contains(&def.id))
        .collect();
    let probe = Probe {
        at,
        change,
        src_table,
    };

    // 1. The one direct reader.
    match direct.as_slice() {
        [] => return Ok(Vec::new()),
        [def] => return Ok(vec![culprit(def.id, &def.def.target, err.to_string())]),
        _ => {}
    }

    // 2. Each direct reader alone.
    let mut culprits = Vec::new();
    let mut settled = true;
    for def in &direct {
        match probe.run(pool, DirectFocus::Only(def.id), stats).await? {
            Probed::Failed(def_err) => {
                culprits.push(culprit(def.id, &def.def.target, def_err.to_string()));
            }
            Probed::Clean => {}
            Probed::Unsettled | Probed::OutOfProbes => settled = false,
        }
    }
    if !culprits.is_empty() || !settled {
        return Ok(culprits);
    }

    // 3. Only together — unless it no longer fails at all: a column
    // fuse that tripped since bisection pinned the record (its own
    // attribution, or a batch-mate's) leaves it nothing to fail on, and
    // every reader would be charged for a failure that is gone. Only a data
    // exception is attributed to a column, so only one is probed again.
    if super::one_to_one_render::is_data_exception(err) {
        match probe.run_whole(pool, stats).await? {
            Probed::Failed(_) => {}
            Probed::Clean | Probed::Unsettled | Probed::OutOfProbes => return Ok(Vec::new()),
        }
    }
    // With two, leaving either out is the other's probe alone, which step 2
    // ran: it's both.
    if direct.len() == 2 {
        return Ok(direct
            .iter()
            .map(|def| culprit(def.id, &def.def.target, err.to_string()))
            .collect());
    }
    for def in &direct {
        match probe.run(pool, DirectFocus::AllBut(def.id), stats).await? {
            Probed::Clean => culprits.push(culprit(def.id, &def.def.target, err.to_string())),
            Probed::Failed(_) | Probed::Unsettled => {}
            Probed::OutOfProbes => break,
        }
    }
    Ok(culprits)
}

/// The record one of [`attribute`]'s probes applies, and where.
struct Probe<'a> {
    at: ProbeSite<'a>,
    change: &'a FoldedChange,
    /// The record's canonical source.
    src_table: &'a str,
}

/// What one of [`attribute`]'s probes settled.
enum Probed {
    /// The record applied.
    Clean,
    /// It failed with an [`FailureClass::Isolate`] error.
    Failed(ApplyError),
    /// It hit a transient error or a version fence miss, which says nothing
    /// about the work it probed.
    Unsettled,
    /// [`MAX_ISOLATION_PROBES`] were spent before it ran.
    OutOfProbes,
}

impl Probe<'_> {
    /// Applies the record with only the readers `direct` keeps
    /// ([`apply::ProbeFocus`]). A halting error or a lost claim propagates.
    async fn run(
        &self,
        pool: &Pool,
        direct: DirectFocus,
        stats: &mut IsolationStats,
    ) -> Result<Probed, ApplyError> {
        let focus = apply::ProbeFocus {
            src_table: self.src_table,
            key: &self.change.key,
            direct,
        };
        self.run_focused(pool, Some(&focus), stats).await
    }

    /// Applies the record with every reader its poison leaves in.
    async fn run_whole(
        &self,
        pool: &Pool,
        stats: &mut IsolationStats,
    ) -> Result<Probed, ApplyError> {
        self.run_focused(pool, None, stats).await
    }

    async fn run_focused(
        &self,
        pool: &Pool,
        focus: Option<&apply::ProbeFocus<'_>>,
        stats: &mut IsolationStats,
    ) -> Result<Probed, ApplyError> {
        if stats.probes >= MAX_ISOLATION_PROBES {
            stats.stopped.get_or_insert(IsolationStop::ProbeLimit);
            return Ok(Probed::OutOfProbes);
        }
        stats.probes += 1;
        let records = std::slice::from_ref(self.change);
        let Some(err) = probe_records(pool, self.at, records, focus, None).await? else {
            return Ok(Probed::Clean);
        };
        if is_claim_lost(&err) {
            return Err(err);
        }
        Ok(match classify(&err) {
            FailureClass::Halting => return Err(err),
            FailureClass::Isolate => Probed::Failed(err),
            FailureClass::Transient | FailureClass::VersionFenceMiss => Probed::Unsettled,
        })
    }
}

/// Takes `transform_id`'s fuse gate and its definition row, and says whether
/// it may still be poisoned: it isn't frozen, and no resume has
/// stamped a new `fuse_rearmed_at` since attribution read `epoch`. A resume
/// deletes the definition's poison and rebuilds it, so a key its old self
/// failed on must not land after the resume and hold a key of the rebuilt
/// one. The row lock (`for no key update`, the lock the fuse's own status
/// write takes) holds off a resume until this transaction ends, and the gate
/// comes first, as everywhere the fuse takes it.
async fn evict_for(
    txn: &Transaction<'_>,
    transform_id: i64,
    epoch: Option<SystemTime>,
) -> Result<bool, ApplyError> {
    take_fuse_gate(txn, transform_id).await?;
    let current = txn
        .query_opt(
            "select 1 from transform_definitions \
             where id = $1 and fuse_rearmed_at is not distinct from $2 \
               and status = any($3) \
             for no key update",
            &[&transform_id, &epoch, &StoredStatus::dispatchable()],
        )
        .await?;
    if current.is_none() {
        crate::instance_log::debug!(
            transform_id,
            "not poisoning a key for a definition frozen or resumed while isolation probed it"
        );
    }
    Ok(current.is_some())
}

/// Resolves a ring row's raw `src_table` to the fully-qualified identity
/// [`catalog::transforms_for_source`]/[`catalog::dependents_of`] require
/// (ADR-0011: `schema_nodes` keys on qualified identity, so a bare lookup
/// there silently finds nothing rather than erroring). The drain never emits
/// a bare `src_table`, but a hand-staged row can carry one.
///
/// **An unresolvable name falls through to the raw spelling rather than
/// erroring**, unlike `apply::qualified_schema_node_key`, which propagates
/// [`catalog::CatalogError::SourceTableNotFound`]. Every caller here is
/// diagnosing an already-failed batch: a new `ApplyError` would replace the
/// failure being quarantined with a secondary one, and could abort the
/// eviction transaction. The shape that hits it is a ring row naming a
/// source table dropped since.
///
/// **This is the canonical key every quarantine counter and marker table is
/// written and read under**: `poison`, `poison_held`, `key_deaths` and
/// `column_failures` (ADR-0003). An unresolvable spelling keeps its raw key,
/// which is self-consistent: nothing else can resolve it either.
pub(super) async fn qualified_src_table(
    pool: &Pool,
    src_table: &str,
) -> Result<String, ApplyError> {
    if src_table.contains('.') {
        return Ok(src_table.to_string());
    }
    match catalog::resolve_graph_identity(pool, src_table).await {
        Ok(qualified) => Ok(qualified),
        Err(catalog::CatalogError::SourceTableNotFound(_)) => Ok(src_table.to_string()),
        Err(err) => Err(err.into()),
    }
}

/// A memo over [`qualified_src_table`] for callers that resolve a whole
/// folded batch's `src_table`s at once: a batch carries many changes per
/// source table, and the resolution is a pure function of the catalog for
/// the duration of one batch. An already-qualified spelling costs no round
/// trip.
#[derive(Default)]
pub(super) struct CanonicalSrcTables {
    cache: HashMap<String, String>,
}

impl CanonicalSrcTables {
    /// The canonical (qualified, where resolvable) identity for `src_table`,
    /// resolving and memoizing it on first sight.
    pub(super) async fn get(&mut self, pool: &Pool, src_table: &str) -> Result<String, ApplyError> {
        if let Some(canonical) = self.cache.get(src_table) {
            return Ok(canonical.clone());
        }
        let canonical = qualified_src_table(pool, src_table).await?;
        self.cache.insert(src_table.to_string(), canonical.clone());
        Ok(canonical)
    }

    /// The already-resolved canonical identity for `src_table`, or `None` if
    /// [`Self::get`] was never called for it: a lookup with no `&mut self`
    /// and no `.await`, for a per-change hot loop over pre-resolved tables.
    pub(super) fn canonical(&self, src_table: &str) -> Option<&str> {
        self.cache.get(src_table).map(String::as_str)
    }
}

// ---------------------------------------------------------------------
// Whole-transform fuse
// (docs/decisions/0003-quarantine-storage-and-api.md#fuse-per-column-then-transform-wide)
// ---------------------------------------------------------------------
//
// Whole-key poison is per transform, so a definition's `poison` rows are the
// distinct-evicted-key count its fuse needs: no counter table of its own. A
// resume deletes the rows ([`resume_transform`]), which re-arms the fuse.
//
// What `poison` cannot supply is serialization between two concurrent
// evictions for one definition: each counts inside its own transaction and
// cannot see the other's uncommitted insert, so two workers landing the 4th
// and 5th eviction at once would both count 4 and neither trip. That is what
// `transform_fuse_gate`/[`take_fuse_gate`] adds: one row lock per definition,
// taken before any counting.

/// Takes `transform_id`'s whole-transform-fuse gate on `txn` and holds it
/// until that transaction ends: every eviction about to ask "has this
/// definition crossed [`DEFAULT_TRANSFORM_DEATH_THRESHOLD`]?" passes through
/// this one row first, so two of them for the same definition can never both
/// answer from a snapshot taken before the other's `poison` insert landed.
///
/// An `INSERT ... ON CONFLICT DO UPDATE`, not a `SELECT ... FOR UPDATE`: the
/// gate row may not exist yet, and `FOR UPDATE` over zero rows locks nothing,
/// so two concurrent first evictions would both pass. `ON CONFLICT` covers
/// both halves: Postgres's speculative insertion makes the losing inserter
/// wait on the winner's transaction, and `DO UPDATE` (not `DO NOTHING`, which
/// takes no row lock once the row exists) makes every later caller wait on
/// the row lock.
///
/// No `RETURNING` and no maintained count: the threshold decision stays a
/// `count(*)` over the definition's `poison` rows.
async fn take_fuse_gate(txn: &Transaction<'_>, transform_id: i64) -> Result<(), ApplyError> {
    txn.execute(
        "insert into transform_fuse_gate (transform_id, checks, last_checked_at) \
         values ($1, 1, now()) \
         on conflict (transform_id) do update set \
             checks = transform_fuse_gate.checks + 1, \
             last_checked_at = now()",
        &[&transform_id],
    )
    .await?;
    Ok(())
}

/// Checks whether `transform_id`'s whole-transform fuse has crossed
/// [`DEFAULT_TRANSFORM_DEATH_THRESHOLD`] distinct keys poisoned for it, and
/// quarantines it if so, in `txn` — the transaction that just poisoned its
/// key(s), so the count sees them before they commit.
///
/// **Concurrent evictions for one definition are serialized first** by
/// [`take_fuse_gate`], before the count runs. Reading `poison` from `txn`
/// sees this transaction's own new rows but not a sibling's uncommitted
/// ones. The gate's row lock orders the two: the second does not begin
/// counting until the first has committed, and, READ COMMITTED taking a
/// fresh snapshot per statement, its count then includes the sibling's rows.
///
/// Never relabels a freeze: a definition already frozen
/// ([`StoredStatus::Quarantined`] or [`StoredStatus::Paused`]) is left
/// alone (no write, no log line), including when the freeze landed after the
/// eviction read its candidates (see [`quarantine_if_crossed`]).
///
/// `pub` only so a test can drive two overlapping eviction transactions
/// through it: the race is between one transaction's `poison` insert and its
/// commit, which two full drains can't be made to interleave on.
/// [`isolate_and_evict`] takes the same two steps itself, with the
/// definition row's staleness check between them (`evict_for`).
#[cfg(any(test, feature = "internals"))]
pub async fn trip_transform_fuse_if_crossed(
    txn: &Transaction<'_>,
    transform_id: i64,
) -> Result<(), ApplyError> {
    take_fuse_gate(txn, transform_id).await?;
    quarantine_if_crossed(txn, transform_id, &not_frozen_sql()).await?;
    Ok(())
}

/// A SQL predicate over a definition's row `t`: it isn't frozen. The states
/// a drain's eviction may quarantine a definition from: an applying one,
/// and one building.
fn not_frozen_sql() -> String {
    let frozen = [StoredStatus::Paused, StoredStatus::Quarantined]
        .map(|status| format!("'{}'", status.as_str()))
        .join(", ");
    format!("t.status not in ({frozen})")
}

/// The `poison_held.seg_seq` a build's parked re-derive ([`evict_build_key`])
/// is held under. No batch has it, and it sorts after every one, so a batch's
/// parked change merged into the same held row ([`HeldKey::merge`]) keeps its
/// pre-image there: [`release_key`] hands on the earliest parked change's
/// prior image, the image readers last saw, which the build's re-derive
/// doesn't know.
pub(crate) const BUILD_PARK_SEG_SEQ: i64 = i64::MAX;

/// Quarantines `key` of `src_table` (canonical) for the building definition
/// `transform_id`, because a backfill chunk narrowed its failure, `last_error` with
/// SQLSTATE `sqlstate`, to that key alone (`defs::chunk_queue::fail_chunk`), in the
/// caller's transaction. It is the chunk-shaped counterpart of a drain's eviction
/// ([`isolate_and_evict`]):
///
/// - a `poison` row, so the build's chunks leave the key out of their writes
///   and, once the definition applies, the drain leaves it out of the
///   definition's apply;
/// - a death in `key_deaths`, with the error;
/// - a parked re-derive in `poison_held`, so [`release_key`] re-stages the
///   key as a re-derive once its cause is fixed. It carries the WAL insert
///   position as its origin, so, like a batch's parked change, it holds
///   every watermark token taken from then on until the release drains
///   (`converge`'s condition 4).
///
/// The key is evicted on its first failure, where a drain's needs
/// [`DEFAULT_DEATH_THRESHOLD`]: the chunk has already reproduced the failure
/// alone, on the key's current row. The whole-transform fuse is checked
/// once the caller has committed, by [`trip_build_fuse`].
pub(crate) async fn evict_build_key(
    txn: &Transaction<'_>,
    transform_id: i64,
    src_table: &str,
    key: &str,
    last_error: &str,
    sqlstate: Option<&str>,
) -> Result<(), ApplyError> {
    record_key_death(txn, transform_id, src_table, key, last_error).await?;
    txn.execute(
        "insert into poison (transform_id, src_table, key, last_error, sqlstate) \
         values ($1, $2, $3, $4, $5) \
         on conflict (transform_id, src_table, key) do update set \
             last_error = excluded.last_error, sqlstate = excluded.sqlstate, \
             poisoned_at = now()",
        &[&transform_id, &src_table, &key, &last_error, &sqlstate],
    )
    .await?;
    txn.execute(
        &format!(
            "insert into poison_held as h (transform_id, src_table, key, seg_seq, origin_lsn) \
             values ($1, $2, $3, $4, pg_current_wal_insert_lsn()) \
             {MERGE_HELD_ROW}"
        ),
        &[&transform_id, &src_table, &key, &BUILD_PARK_SEG_SEQ],
    )
    .await?;
    Ok(())
}

/// Checks the building definition `definition_id`'s whole-transform fuse
/// after a build quarantined one of its keys ([`evict_build_key`]), in a
/// transaction of its own. A build whose chunks fail on
/// [`DEFAULT_TRANSFORM_DEATH_THRESHOLD`] keys is quarantined like a live
/// definition whose drain does, so a failure that only looks like a data
/// error (it narrows to whichever key a chunk tries alone) stops after that
/// many keys. Only the building definition's own count is checked:
/// its keys are poisoned for it alone. Returns whether it was quarantined.
///
/// Separate from the eviction's transaction so the fuse's gate is never taken
/// while the chunk queue holds the definition row, which the drain's fuse
/// takes after the gate.
pub(crate) async fn trip_build_fuse(pool: &Pool, definition_id: i64) -> Result<bool, ApplyError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    take_fuse_gate(&txn, definition_id).await?;
    let tripped = quarantine_if_crossed(&txn, definition_id, "t.status = 'backfilling'").await?;
    txn.commit().await?;
    Ok(tripped)
}

/// Checks definition `definition_id`'s whole-transform fuse after a drain's
/// page held keys of it in its own transaction (a 1-1 `JOIN`'s fan-out,
/// `super::join_one_to_one::held`), in a transaction of its own once the
/// page has committed, as [`trip_build_fuse`] does for a build: the gate is
/// never taken under the page's locks. Freezes it from any state that isn't
/// frozen, as a drain's eviction does. Returns whether it was quarantined.
pub(crate) async fn trip_drain_fuse(pool: &Pool, definition_id: i64) -> Result<bool, ApplyError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    take_fuse_gate(&txn, definition_id).await?;
    let tripped = quarantine_if_crossed(&txn, definition_id, &not_frozen_sql()).await?;
    txn.commit().await?;
    Ok(tripped)
}

/// Quarantines definition `id` if the keys poisoned for it have crossed
/// [`DEFAULT_TRANSFORM_DEATH_THRESHOLD`]. Returns whether it did.
///
/// The caller nominated `id` from an earlier, unlocked read, so by the time
/// this runs the row may have moved on: an operator may have paused it, or
/// paused and resumed it. The verdict is one conditional
/// `UPDATE` that re-checks, against the row as it is when the write happens,
/// both that the definition is still in a state the fuse may freeze and that
/// its count crosses the threshold. Under READ COMMITTED a row changed by a
/// transaction that commits while this `UPDATE` waits on it is re-evaluated
/// against the committed version, so a pause that lands mid-statement is seen
/// too. A paused definition therefore stays `paused`, the way
/// [`crate::defs::lifecycle::pause_transform`] leaves a quarantined one
/// `quarantined`: both triggers are the same freeze, and the label records
/// which one fired first. A resume deletes the definition's `poison` rows, so
/// a resumed definition's count starts again from zero.
///
/// `may_freeze` is a SQL predicate over the definition's row `t` saying
/// which states it may be frozen from: any that isn't frozen
/// ([`not_frozen_sql`]) for a drain's eviction, `backfilling` for a build's
/// ([`trip_build_fuse`]).
async fn quarantine_if_crossed(
    txn: &Transaction<'_>,
    id: i64,
    may_freeze: &str,
) -> Result<bool, ApplyError> {
    const COUNT: &str = "(select count(*) from poison p where p.transform_id = t.id)";
    let tripped = txn
        .query_opt(
            &format!(
                "update transform_definitions t set status = $1 \
                 where t.id = $2 and {may_freeze} and {COUNT} >= $3 \
                 returning split_part(t.target_table, '.', 2), {COUNT}"
            ),
            &[
                &StoredStatus::Quarantined.as_str(),
                &id,
                &(DEFAULT_TRANSFORM_DEATH_THRESHOLD as i64),
            ],
        )
        .await?;
    let Some(row) = tripped else {
        return Ok(false);
    };
    let target: String = row.get(0);
    let poisoned_count: i64 = row.get(1);
    crate::instance_log::warn!(
        transform = %target,
        poisoned_count,
        "whole-transform fuse tripped; quarantining"
    );
    Ok(true)
}

// ---------------------------------------------------------------------
// Column-level fuse
// (docs/decisions/0003-quarantine-storage-and-api.md#fuse-per-column-then-transform-wide)
// ---------------------------------------------------------------------
//
// An independent tier: it never changes [`isolate_and_evict`]'s return value
// or the row-level fuse. [`attribute_column_failure`] is bookkeeping called
// alongside the per-key charge, and a definition with nothing paused pays
// one small indexed lookup per batch (`paused_columns_for`).
//
// **Scope**: only [`crate::defs::ast::KeySpace::OneToOne`] definitions, and
// a 1-1 `JOIN`'s rows its pages hold (`super::join_one_to_one::held`).
// [`crate::defs::ast::KeySpace::Aggregate`] fields are never attributed here
// and never paused by the fuse: the group basis (`staging::group_basis`)
// can't skip one column and keep accumulating the others.

/// Attributes `err`, the failure of `change` (of canonical source
/// `src_table`) applied alone, to the `(transform, column)` pairs it fails
/// in and charges each toward that pair's fuse, if `err` is a data exception
/// (SQLSTATE class 22, `one_to_one_render::is_data_exception`). Anything
/// else (a DDL/key-shape failure, a constraint on the target) is left to the
/// row-level fuse.
///
/// The per-field probe names the pairs: each
/// [`crate::defs::ast::KeySpace::OneToOne`] definition reading `src_table`
/// evaluates each of its fields alone over the record's row
/// (`one_to_one_render::failing_fields`): an Apply's new image, or a
/// Re-derive's live source row. A field is charged unless a field it reads
/// by alias fails too, since then its failure is that field's
/// ([`AliasReaders`]): pausing that field pauses its readers with it.
async fn attribute_column_failure(
    pool: &Pool,
    src_table: &str,
    change: &FoldedChange,
    err: &ApplyError,
) -> Result<(), ApplyError> {
    if !super::one_to_one_render::is_data_exception(err) {
        return Ok(());
    }
    // Qualify first: `transforms_for_source` finds nothing for a bare
    // `src_table` (`qualified_src_table`).
    let qualified = qualified_src_table(pool, src_table).await?;
    let candidates: Vec<_> = catalog::transforms_for_source(pool, &qualified)
        .await?
        .into_iter()
        .filter(|def| matches!(def.def.key_space, KeySpace::OneToOne))
        .collect();
    if candidates.is_empty() {
        return Ok(());
    }
    let Some(image) = super::apply::record_row_image(pool, change).await? else {
        return Ok(());
    };
    let columns = {
        let client = pool.get().await?;
        super::one_to_one_render::image_columns(&**client, &qualified).await?
    };
    for def in candidates {
        let paused = paused_columns_for(pool, &def.def).await?;
        let render = super::one_to_one_render::OneToOneRender::new(&def.def, &columns, &paused)?;
        let failing = {
            let client = pool.get().await?;
            // The qualified target: `def.def.target` is bare, and a bare
            // name resolves against the session's `search_path`, which is
            // Trellis's schema alone, so it would find no columns and the
            // probe would drop the assignment cast it copies.
            let target_columns =
                super::one_to_one_render::image_columns(&**client, &def.target_table).await?;
            super::one_to_one_render::failing_fields(&**client, &render, &target_columns, &image)
                .await?
        };
        let readers = AliasReaders::of(&def.def);
        let mut explained: HashSet<String> = HashSet::new();
        for (field, _) in &failing {
            let mut closure = HashSet::from([field.clone()]);
            readers.close(&mut closure);
            closure.remove(field);
            explained.extend(closure);
        }
        // `column_failures` is keyed on the canonical identity: its primary
        // key is what makes `column_deaths` count distinct failing rows, and
        // a second spelling would let one row charge the counter twice.
        for (field, error) in failing {
            if explained.contains(&field) {
                continue;
            }
            charge_column_failure(
                pool,
                &def.def.target,
                &field,
                &qualified,
                &change.key,
                &error,
            )
            .await?;
        }
    }
    Ok(())
}

/// Every column [`super::apply::compute`] must currently exclude from
/// evaluation and writes for `def`'s target, read once per definition per
/// batch: a paused column freezes at its last computed value (ADR-0003).
/// Empty for a transform with nothing paused.
///
/// Closed over `def`'s alias readers ([`AliasReaders::close`]):
/// a field reading a paused field by alias is held out too, so it keeps its
/// value rather than being evaluated over the paused field's absence and
/// written NULL. Its `column_status` row ([`cascade_pause`]) says the same
/// for `status`; the closure here also covers a reader whose row hasn't
/// committed yet ([`pause_column`] writes the paused field's row before its
/// cascade runs).
///
/// The Re-derive build's chunks need the same exclusion: a (re-)executed
/// chunk must not overwrite a column paused since.
pub(crate) async fn paused_columns_for(
    pool: &Pool,
    def: &TransformDef,
) -> Result<HashSet<String>, ApplyError> {
    let client = pool.get().await?;
    let rows = client
        .query(
            "select column_name from column_status where transform_table = $1",
            &[&def.target],
        )
        .await?;
    let mut paused: HashSet<String> = rows.into_iter().map(|row| row.get(0)).collect();
    if !paused.is_empty() {
        AliasReaders::of(def).close(&mut paused);
    }
    Ok(paused)
}

/// Records one distinct poisoned row's failure for `(transform, column)` and
/// charges its counter — but only if `(src_table, key)` hasn't already been
/// recorded for this exact pair (`column_failures`' primary key makes the
/// insert idempotent). This is what makes the column fuse count distinct
/// poisoned rows, not retry attempts: one stubborn key charges this counter
/// once however often it is probed, so it can never cross the threshold
/// alone. Trips the fuse
/// ([`trip_column_fuse`]) once the count reaches
/// [`DEFAULT_COLUMN_DEATH_THRESHOLD`], and again on a row charged already
/// while the count is still there, since only a trip that failed leaves it
/// there.
pub(crate) async fn charge_column_failure(
    pool: &Pool,
    transform: &str,
    column: &str,
    src_table: &str,
    key: &str,
    error: &str,
) -> Result<(), ApplyError> {
    let error = &cap_message(error);
    // The charge's connection goes back before any trip: the trip takes
    // connections of its own (and nests one more under its cascade), and a
    // drain thread must never hold more than two pooled connections at once
    // (`crate::pool::MAX_BACKGROUND_HELD`).
    let mut client = pool.get().await?;
    let trip = crate::fence::in_transaction(&mut client, async |client| {
        let inserted = client
            .execute(
                "insert into column_failures (transform_table, column_name, src_table, key, error) \
                 values ($1, $2, $3, $4, $5) \
                 on conflict (transform_table, column_name, src_table, key) do nothing",
                &[&transform, &column, &src_table, &key, &error],
            )
            .await?;
        if inserted == 0 {
            // This row was charged already. If its charge reached the
            // threshold and the trip then failed, the count is still at or
            // past it: the trip resets it in the transaction that writes the
            // pause, and that transaction's first lock is a fence bump that
            // can wait out the lock timeout behind a writer in flight. Trip
            // now, rather than wait for another row's failure.
            let deaths: Option<i32> = client
                .query_opt(
                    "select deaths from column_deaths \
                     where transform_table = $1 and column_name = $2",
                    &[&transform, &column],
                )
                .await?
                .map(|row| row.get(0));
            Ok(deaths.is_some_and(|deaths| deaths >= DEFAULT_COLUMN_DEATH_THRESHOLD))
        } else {
            let row = client
                .query_one(
                    "insert into column_deaths (transform_table, column_name, deaths, last_error, last_death_at) \
                     values ($1, $2, 1, $3, now()) \
                     on conflict (transform_table, column_name) do update set \
                         deaths = column_deaths.deaths + 1, \
                         last_error = excluded.last_error, \
                         last_death_at = now() \
                     returning deaths",
                    &[&transform, &column, &error],
                )
                .await?;
            let deaths: i32 = row.get(0);
            Ok::<_, ApplyError>(deaths >= DEFAULT_COLUMN_DEATH_THRESHOLD)
        }
    })
    .await?;
    drop(client);
    if trip {
        trip_column_fuse(pool, transform, column, error).await?;
    }
    Ok(())
}

/// Trips the column fuse for `(transform, column)`: pauses it
/// (`column_status`, `local_fuse = true` — this pair's *own* fuse tripped,
/// as opposed to a pause it only inherited via [`cascade_pause`]), resets
/// its counter, and cascades the pause to every dependent reader.
///
/// Does **not** clear `column_failures`: those rows are what
/// [`Trellis::sample_quarantined`] reads for a `transform.column` target,
/// the evidence of why it paused. Once paused, [`super::apply::compute`]
/// leaves the column out, so no new failure is attributed to it;
/// [`resume_column`] clears them.
async fn trip_column_fuse(
    pool: &Pool,
    transform: &str,
    column: &str,
    last_error: &str,
) -> Result<(), ApplyError> {
    crate::instance_log::warn!(
        transform = %transform,
        column = %column,
        last_error = %last_error,
        "column fuse tripped; pausing it and cascading the pause to its dependents"
    );
    let fence = pause_fence(pool, transform).await?;
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    bump_pause_fence(&*txn, &fence).await?;
    crate::locks::lock_column_pauses(
        &*txn,
        pool.schema(),
        ColumnPauseLock::Exclusive,
        ColumnPauseOp::Fuse,
    )
    .await?;
    let mark: String = txn
        .query_one(
            "insert into column_status \
                 (transform_table, column_name, paused_at, last_error, local_fuse, cascade_pending) \
             values ($1, $2, now(), $3, true, true) \
             on conflict (transform_table, column_name) do update set \
                 local_fuse = true, last_error = excluded.last_error, cascade_pending = true \
             returning xmin::text",
            &[&transform, &column, &last_error],
        )
        .await?
        .get(0);
    txn.execute(
        "delete from column_deaths where transform_table = $1 and column_name = $2",
        &[&transform, &column],
    )
    .await?;
    txn.commit().await?;

    cascade_pause(pool, transform, column, &mark, None).await
}

/// The sources whose version fences a `column_status` pause of `transform`
/// bumps ([`bump_pause_fence`]), in name order: its definition's, when it is
/// a 1-1 definition, and every table of a 1-1 `JOIN` (the `FROM` table and
/// the joined table at each position), whose pages of any of them write its
/// fields, since only those plans hold a paused column out of their writes
/// (`super::apply::compute`, `super::join_one_to_one::plan_for`). None for an
/// aggregate's column, or a target no definition has.
async fn pause_fence(pool: &Pool, transform: &str) -> Result<Vec<String>, ApplyError> {
    let Some(def) = catalog::definition_by_target(pool, transform).await? else {
        return Ok(Vec::new());
    };
    let mut sources = match def.def.key_space {
        KeySpace::OneToOne => vec![def.source_table],
        KeySpace::JoinOneToOne(_) => {
            let client = pool.get().await?;
            let joined = catalog::joined_tables_of(&**client, def.id).await?;
            let joined = star_fence_planted(joined);
            std::iter::once(def.source_table).chain(joined).collect()
        }
        _ => Vec::new(),
    };
    sources.sort();
    sources.dedup();
    Ok(sources)
}

/// `joined`, a definition's joined tables by position, as [`pause_fence`]
/// and [`lock_frozen`] fence them: all of them, or with the
/// `star_fence_first_only` plant armed, only the first. See `crate::plant`.
fn star_fence_planted(joined: Vec<String>) -> Vec<String> {
    #[cfg(any(test, feature = "test-util"))]
    if crate::plant::fires(crate::plant::Plant::StarFenceFirstOnly, joined.len() > 1) {
        return joined.into_iter().take(1).collect();
    }
    joined
}

/// Bumps `sources`' version fences in one statement, in table-name order
/// (`super::build::bump_version_fences`), in the transaction that writes a
/// `column_status` pause:
/// [`pause_column`], [`trip_column_fuse`] and each pair [`cascade_pause`]
/// reaches. The pause holds the column out of every write from
/// its commit on, not just out of the writers that start after it:
///
/// - A page reads the paused columns in Phase 2, after it reads the fence,
///   and Phase 3 holds the fence `for share` to its commit. One that read
///   the column as live and reaches the fence after the pause commits
///   misses it and computes again, with the column left out. One that
///   holds the fence already commits before the pause does, since the bump
///   waits for it.
/// - A 1-1 build chunk takes the fence `for share` first thing in its
///   transaction (`super::build::run_rederive`), so it either commits before
///   the pause or finds the fence moved and plans again.
///
/// So `PAUSE` returns with no write of the column still to land. The bump is
/// the transaction's first lock, as for a column resume: it
/// waits for the writers in flight, and holding anything they might wait on
/// meanwhile could close a cycle.
async fn bump_pause_fence(txn: &impl GenericClient, sources: &[String]) -> Result<(), ApplyError> {
    super::build::bump_version_fences(txn, sources).await?;
    Ok(())
}

/// Pauses every direct and transitive dependent of `(transform, column)`,
/// including a field of the same definition that reads it by alias, so no
/// reader silently consumes a frozen value (ADR-0003, "Propagation"). A
/// breadth-first walk over [`crate::defs::catalog::column_dependents`],
/// recorded into `column_pause_cascades` so [`resume_column`] can tell a
/// purely cascaded pause from one with its own (`local_fuse`) reason to stay
/// paused. The dependency graph is acyclic, so the walk terminates.
///
/// Each dependent's edge and row commit together, fenced against its
/// definition's writers in flight ([`bump_pause_fence`]), so a pair can wait
/// out the lock timeout and fail the walk part-way. The walk is
/// idempotent, so running it again finishes the job:
///
/// - It walks every dependent's dependents, whether this walk paused it or
///   found it paused already, once each (a visited set). A dependent already
///   paused (by an earlier cascade, or its own `local_fuse`) still gets this
///   walk's edge recorded, so un-cascading `transform`/`column` later can't
///   resume it out from under a *different* still-live reason.
/// - A pair whose edge and row are both there already is skipped without a
///   transaction: a retry doesn't bump the fences of the pairs it already
///   reached, nor wait on their writers again.
/// - A pair commits only while its upstream column is still paused, read
///   under the column-pause lock, taken after the fence bump, so a walk
///   racing that column's [`resume_column`] can't pause a reader the resume
///   already released. The walk goes no further down that branch.
/// - The same read, under the same lock, checks the reader's definition
///   still has the field and the field still reads the upstream column, as
///   the walk listed it before any lock and an edit may have committed
///   since. A pair that fails it is skipped the same way.
///
/// A pause records the walk as owed (`column_status.cascade_pending`) in
/// the transaction that writes its own row, and the walk clears it once it
/// has reached every dependent. [`complete_pause_cascades`] finishes the
/// walk of any pause still marked.
///
/// `mark` is the root row's `xmin` as the walk's caller read it: the
/// pause's own commit, or [`complete_pause_cascades`]'s read of the marked
/// row. The walk clears the mark only while the row still has that `xmin`.
/// A pause of the same column that commits while this walk runs writes the
/// row again, so its mark outlives this walk and stays until a walk started
/// after it finishes; a walk that started earlier may have read the graph
/// before a reader only the later one reaches. A row written for any other
/// reason meanwhile keeps its mark too, and the next capture pass walks it
/// again, which costs a read per pair.
///
/// `lock_timeout`, when set, caps each pair's lock waits below the
/// session's ([`complete_pause_cascades`] runs on the staging worker's
/// maintenance loop, which nothing else seals for).
async fn cascade_pause(
    pool: &Pool,
    transform: &str,
    column: &str,
    mark: &str,
    lock_timeout: Option<std::time::Duration>,
) -> Result<(), ApplyError> {
    let mut visited: HashSet<(String, String)> = HashSet::new();
    let mut queue: VecDeque<(String, String)> = VecDeque::new();
    visited.insert((transform.to_string(), column.to_string()));
    queue.push_back((transform.to_string(), column.to_string()));

    while let Some((upstream_transform, upstream_column)) = queue.pop_front() {
        let deps = catalog::column_dependents(pool, &upstream_transform, &upstream_column).await?;
        // Test-only pause point. See `super::interleave`. The walk
        // holds nothing here, and nothing but the pair's own lock waits
        // keeps an edit of a reader it listed from committing.
        #[cfg(any(test, feature = "test-util"))]
        if !deps.is_empty() {
            // In a transaction of its own: the hook lifts the session's
            // lock timeout for the pause with `set_config(..., true)`.
            let mut client = pool.get().await?;
            let txn = client.transaction().await?;
            super::interleave::pause_at(
                &*txn,
                super::interleave::PausePoint::AfterCascadeDependentsRead,
                &upstream_transform,
            )
            .await?;
            txn.commit().await?;
        }
        for (downstream_transform, downstream_column) in deps {
            if !cascaded_already(
                pool,
                (&downstream_transform, &downstream_column),
                (&upstream_transform, &upstream_column),
            )
            .await?
                && !pause_dependent(
                    pool,
                    (&downstream_transform, &downstream_column),
                    (&upstream_transform, &upstream_column),
                    lock_timeout,
                )
                .await?
            {
                // The upstream column was resumed under this walk.
                continue;
            }
            let pair = (downstream_transform, downstream_column);
            if visited.insert(pair.clone()) {
                queue.push_back(pair);
            }
        }
    }

    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    txn.execute(
        "update column_status set cascade_pending = false \
         where transform_table = $1 and column_name = $2 and cascade_pending \
           and xmin::text = $3",
        &[&transform, &column, &mark],
    )
    .await?;
    txn.commit().await?;
    Ok(())
}

/// Whether [`cascade_pause`] reached `downstream` from `upstream` already:
/// its edge and its row commit together, so both being there means the
/// pair's transaction committed and nothing has resumed it since.
async fn cascaded_already(
    pool: &Pool,
    (downstream_transform, downstream_column): (&str, &str),
    (upstream_transform, upstream_column): (&str, &str),
) -> Result<bool, ApplyError> {
    Ok(pool
        .get()
        .await?
        .query_opt(
            "select 1 from column_pause_cascades e \
             join column_status s \
               on s.transform_table = e.downstream_transform \
              and s.column_name = e.downstream_column \
             where e.downstream_transform = $1 and e.downstream_column = $2 \
               and e.upstream_transform = $3 and e.upstream_column = $4",
            &[
                &downstream_transform,
                &downstream_column,
                &upstream_transform,
                &upstream_column,
            ],
        )
        .await?
        .is_some())
}

/// One pair of [`cascade_pause`]: records the edge from `upstream` and
/// pauses `downstream`, in a transaction whose first lock bumps
/// `downstream`'s definition's source fences ([`bump_pause_fence`]; two, in
/// name order, for a 1-1 `JOIN`, as a page takes them), so no transaction
/// holds the fences of two definitions. It then takes the column-pause lock
/// exclusive ([`crate::locks::lock_column_pauses`]), as every write of a
/// pause does, so a definition being defined or edited to read
/// `downstream`'s column either reads this pause or commits before the walk
/// goes on to read the graph. False, with nothing written,
/// when `upstream` is no longer paused: the read of its row is made under
/// the lock, so a [`resume_column`] deleting it has committed already, and
/// one that comes later waits for this commit and then deletes the edge with
/// the rest. Also false when `downstream` no longer reads `upstream`
/// ([`catalog::reads_column`]): the walk listed it before it took any lock,
/// and an `ALTER TRANSFORM` of its definition may have dropped the field or
/// its read since.
async fn pause_dependent(
    pool: &Pool,
    (downstream_transform, downstream_column): (&str, &str),
    (upstream_transform, upstream_column): (&str, &str),
    lock_timeout: Option<std::time::Duration>,
) -> Result<bool, ApplyError> {
    let fence = pause_fence(pool, downstream_transform).await?;
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    if let Some(timeout) = lock_timeout {
        crate::locks::set_local_lock_timeout(&*txn, timeout).await?;
    }
    bump_pause_fence(&*txn, &fence).await?;
    // Test-only pause point. See `super::interleave`.
    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        &*txn,
        super::interleave::PausePoint::AfterCascadeFenceBump,
        downstream_transform,
    )
    .await?;
    crate::locks::lock_column_pauses(
        &*txn,
        pool.schema(),
        ColumnPauseLock::Exclusive,
        ColumnPauseOp::Cascade,
    )
    .await?;
    let upstream_paused = txn
        .query_opt(
            "select 1 from column_status \
             where transform_table = $1 and column_name = $2",
            &[&upstream_transform, &upstream_column],
        )
        .await?
        .is_some();
    // The walk listed this reader before it took any lock, so an edit of
    // the reader's definition may have committed since. Every edit
    // holds the lock exclusive, so what is committed now stays so until this
    // pair commits.
    if !upstream_paused
        || !catalog::reads_column(
            &*txn,
            pool.floors(),
            (downstream_transform, downstream_column),
            (upstream_transform, upstream_column),
        )
        .await?
    {
        txn.rollback().await?;
        return Ok(false);
    }
    txn.execute(
        "insert into column_pause_cascades \
             (downstream_transform, downstream_column, upstream_transform, upstream_column) \
         values ($1, $2, $3, $4) \
         on conflict do nothing",
        &[
            &downstream_transform,
            &downstream_column,
            &upstream_transform,
            &upstream_column,
        ],
    )
    .await?;
    let newly_paused = txn
        .execute(
            "insert into column_status (transform_table, column_name, paused_at, last_error, local_fuse) \
             values ($1, $2, now(), $3, false) \
             on conflict (transform_table, column_name) do nothing",
            &[
                &downstream_transform,
                &downstream_column,
                &cascade_reason(upstream_transform, upstream_column),
            ],
        )
        .await?;
    txn.commit().await?;
    if newly_paused > 0 {
        crate::instance_log::warn!(
            transform = %downstream_transform,
            column = %downstream_column,
            upstream_transform = %upstream_transform,
            upstream_column = %upstream_column,
            "column paused via cascade from an upstream pause"
        );
    }
    Ok(true)
}

/// Finishes the cascade of every column pause still marked as owing one
/// (`column_status.cascade_pending`). A pause writes its own row
/// and the mark in one transaction, then walks its dependents
/// ([`cascade_pause`]), each pair in a transaction of its own whose fence
/// bump can wait out the lock timeout behind a writer in flight. A walk that
/// fails part-way, or whose process dies, leaves the mark, and a reader of
/// the paused column unpaused. An operator's `PAUSE` returns
/// the error and can be re-run, but a column fuse trip has no caller to
/// retry it, and its column, now paused, stops failing, so no new charge
/// trips it again. An `ALTER TRANSFORM` that pauses a field at birth
/// walks it once it commits ([`cascade_edit_pauses`]), but the
/// edit has already committed, so a walk that fails there leaves its mark
/// to this.
///
/// The staging worker's capture pass calls this each pass, as it releases
/// the keys a followed type rename held. That pass runs on the maintenance
/// loop, which nothing else seals for, so each pair's lock waits here are
/// capped at [`CASCADE_COMPLETION_LOCK_TIMEOUT`] rather than the session's
/// 30 s: a writer that still holds a reader's fence fails that pause's walk
/// after a second, and the walk is tried again next pass. A walk that
/// fails is logged, and the rest still run; its mark stays until a walk
/// finishes. Returns how many walks finished. Only reading the marks
/// fails the call.
pub async fn complete_pause_cascades(pool: &Pool) -> Result<usize, ApplyError> {
    walk_marked_pauses(pool, None, Some(CASCADE_COMPLETION_LOCK_TIMEOUT)).await
}

/// Walks the cascade of each of `transform`'s column pauses marked as owing
/// one (`column_status.cascade_pending`), right after an `ALTER TRANSFORM`
/// of `transform` that marked them commits, as [`pause_column`]
/// walks its own pause right after its commit. The edit's own transaction
/// can't run the walk: it holds its definition's source fence, and each
/// reader's pair bumps that reader's own ([`pause_dependent`]). So the walk
/// runs here, with nothing else held, and its readers stop applying the
/// edited field's frozen value by the time the edit returns.
///
/// The edit has committed by then, so it shouldn't fail for its walk: a walk
/// that fails is logged and keeps its mark, which the capture pass's
/// [`complete_pause_cascades`] finishes. Each pair waits for its locks as
/// long as the session's lock timeout, as a `PAUSE`'s walk does. Returns how
/// many walks finished. Only reading the marks fails the call.
pub async fn cascade_edit_pauses(pool: &Pool, transform: &str) -> Result<usize, ApplyError> {
    walk_marked_pauses(pool, Some(transform), None).await
}

/// Walks ([`cascade_pause`]) each column pause marked as owing its cascade,
/// of `transform` when given and of every target otherwise, in
/// `(transform, column)` order, with each pair's lock waits capped at
/// `lock_timeout` when given. Logs a walk that fails and goes on to the
/// next. Returns how many walks finished.
async fn walk_marked_pauses(
    pool: &Pool,
    transform: Option<&str>,
    lock_timeout: Option<std::time::Duration>,
) -> Result<usize, ApplyError> {
    let pending: Vec<(String, String, String)> = pool
        .get()
        .await?
        .query_typed(
            "select transform_table, column_name, xmin::text from column_status \
             where cascade_pending and ($1::text is null or transform_table = $1) \
             order by transform_table, column_name",
            &[(&transform, Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect();
    let mut finished = 0;
    for (transform, column, mark) in &pending {
        crate::instance_log::info!(
            transform = %transform,
            column = %column,
            "walking a column pause's owed cascade"
        );
        match cascade_pause(pool, transform, column, mark, lock_timeout).await {
            Ok(()) => finished += 1,
            Err(err) => crate::instance_log::warn!(
                transform = %transform,
                column = %column,
                error = %err,
                "couldn't finish a column pause's cascade; the capture pass retries it"
            ),
        }
    }
    Ok(finished)
}

/// How long each pair of a walk [`complete_pause_cascades`] runs waits for a
/// lock (its fence bump, behind the writers in flight) before the walk gives
/// up until the next pass. The same order as `RETYPE_LOCK_TIMEOUT`, the
/// staging worker's other wait on a writer: long enough for a page or a
/// build chunk to finish, short enough that a writer holding a fence for
/// the whole session lock timeout can't stall sealing for as long.
pub const CASCADE_COMPLETION_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(1);

/// Pauses one calculated column deliberately: the operator-driven trigger
/// (`PAUSE TRANSFORM <target>.<column>`) for the column-pause state
/// [`trip_column_fuse`] reaches automatically. One freeze with several
/// triggers (ADR-0014): it writes the same `column_status` row, runs the
/// same [`cascade_pause`], and is recovered by the same [`resume_column`].
///
/// **Frozen from the moment it returns**. The transaction that
/// writes the column's row bumps its definition's source's version fence
/// first, and so does each pair [`cascade_pause`] reaches
/// ([`bump_pause_fence`]). A page or build chunk that read the column as
/// live before the pause either commits before the pause does, or finds the
/// fence moved and plans again with the column left out. So no write of the
/// column lands after the call returns, and the call waits for the writers
/// in flight, as a column resume does.
///
/// **A reader defined after it**. Define and `ALTER TRANSFORM`
/// pause a field that reads a column paused when they run, with the row and
/// edge [`cascade_pause`] would write. The transaction that writes the
/// column's row takes the column-pause lock exclusive after its fence bump
/// ([`crate::locks::lock_column_pauses`]); a define reading paused columns
/// holds it shared to its commit. So a define either reads this pause, or
/// commits before it and is in the graph [`cascade_pause`] walks. An edit
/// that pauses a field which already has readers takes it exclusive too,
/// and marks the field as owing its cascade, which it walks
/// once it commits ([`cascade_edit_pauses`]).
///
/// **`local_fuse` is set even though no fuse tripped.** It records "this
/// pair has a reason of its own to stay paused", which stops a
/// [`resume_column`] of an upstream column from un-pausing this one.
/// `column_status.last_error` is left null, so a reader
/// ([`crate::Trellis::quarantine_status`]) sees it as it sees a cascaded
/// pause: paused, with no error of its own.
///
/// Idempotent (ADR-0014): pausing an already-paused column succeeds,
/// upgrading a cascade-only pause to one with its own reason and re-walking
/// the cascade. Pause runs on Trellis's own connections, not in a caller's
/// migration transaction, so a replayed migration has to be safe to re-run.
///
/// The caller ([`crate::Trellis::apply`]) checks that `transform` and
/// `column` exist: `column_status` has no foreign key onto either, so this
/// would write a row naming nothing.
#[tracing::instrument(
    name = "quarantine.pause_column",
    skip(pool),
    fields(transform = %transform, column = %column)
)]
pub async fn pause_column(pool: &Pool, transform: &str, column: &str) -> Result<(), ApplyError> {
    let mark = {
        let fence = pause_fence(pool, transform).await?;
        let mut client = pool.get().await?;
        let txn = client.transaction().await?;
        bump_pause_fence(&*txn, &fence).await?;
        crate::locks::lock_column_pauses(
            &*txn,
            pool.schema(),
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Pause,
        )
        .await?;
        let mark: String = txn
            .query_one(
                "insert into column_status \
                     (transform_table, column_name, paused_at, local_fuse, cascade_pending) \
                 values ($1, $2, now(), true, true) \
                 on conflict (transform_table, column_name) do update set \
                     local_fuse = true, cascade_pending = true \
                 returning xmin::text",
                &[&transform, &column],
            )
            .await?
            .get(0);
        txn.commit().await?;
        mark
    };
    crate::instance_log::info!(
        transform = %transform,
        column = %column,
        "column paused by request; cascading the pause to its dependents"
    );
    cascade_pause(pool, transform, column, &mark, None).await
}

/// Resumes a paused column: clears its counter and its `column_status` row
/// and outgoing cascade edges, starts a field build that rewrites its value
/// across every existing row, then un-cascades every dependent
/// this pause reached, but only a dependent with no other reason to stay
/// paused (no `local_fuse` of its own, and no other
/// `column_pause_cascades` edge into it). Returns
/// every `(transform, column)` pair actually resumed, `transform`/`column`
/// itself first, in the order resumed.
///
/// **Sibling readers**. A field of the same definition that
/// reads a resumed field by alias was paused with it ([`cascade_pause`]).
/// One with no other reason to stay paused is released in the same
/// transaction, and the field build covers every such reader, so it is
/// rebuilt from the resumed field rather than left frozen at its value from
/// before the pause. One that also reads a field still paused stays paused
/// (its other cascade edge), and the build's chunks leave it out
/// ([`paused_columns_for`]'s closure) until that field's resume.
///
/// **The field build** (`super::build::start_field_build`). Each 1-1 pair's
/// unpause and its field build's registration commit together: the
/// definition moves `live -> backfilling` (one already under a Re-derive
/// build keeps building) and the drain workers rewrite the column in the
/// background, so the call returns at once and the definition reads
/// `backfilling` until the column is rebuilt. The column applies from that
/// commit, as a new definition does under the Re-derive build:
/// every page after it writes the column from its change's image, and each
/// chunk rewrites it under the keys' entry lock, so a row changed while the
/// build runs needs no catch-up. An aggregate's column is never held out of
/// Apply (only a 1-1 plan drops paused columns, `apply::compute`), so its
/// resume only unpauses it.
///
/// Errors with [`ApplyError::ColumnNotPaused`] if `(transform, column)`
/// isn't currently paused — resuming a live column is caller error, not a
/// silent no-op — and with [`ApplyError::ColumnAwaitingCapture`] if it is
/// an `ALTER TRANSFORM` field still awaiting its capture widen. A
/// dependent in that state reached through the cascade stays paused too,
/// and so do its own readers, until its field build's start releases it and
/// un-cascades from it (`super::build::release_awaiting_capture`).
/// A field that reads another field of its definition still paused, by
/// alias, stays paused: the resume drops only its own reason
/// (`local_fuse`), leaves the cascade's, and resumes nothing. The resume of
/// the field it reads releases and rebuilds it.
///
/// Errors with [`ApplyError::DefinitionNotLive`], with no side effects, if
/// `transform` doesn't apply (`super::build::takes_field_build`, a field
/// build's precondition: `live`, or under a Re-derive build), such as a
/// paused definition. The same check applies per pair in the cascade queue,
/// where it does not abort the call: the pairs before it are resumed and
/// committed already. A pair whose definition has not started building
/// (`waiting_to_backfill`) is released by deleting its row: its build reads
/// the paused set when its chunks run, so it writes the column without a
/// field build. One whose definition is frozen can't be released, and the
/// walk has deleted its edge: it is held as a pause of its own with a reason
/// that says so ([`hold_orphaned_pause`]), for its `RESUME` once the
/// definition applies, and logged.
#[tracing::instrument(
    name = "quarantine.resume_column",
    skip(pool),
    fields(transform = %transform, column = %column, resumed = tracing::field::Empty)
)]
pub async fn resume_column(
    pool: &Pool,
    transform: &str,
    column: &str,
) -> Result<Vec<(String, String)>, ApplyError> {
    {
        let client = pool.get().await?;
        // ADR-0024 rule 3: a definition this release can't run resumes only
        // under a release that can, whole.
        catalog::refuse_unrunnable(&**client, pool.floors(), transform, "resume a column of")
            .await?;
        let awaiting_capture: Option<bool> = client
            .query_opt(
                "select awaiting_capture from column_status \
                 where transform_table = $1 and column_name = $2",
                &[&transform, &column],
            )
            .await?
            .map(|row| row.get(0));
        match awaiting_capture {
            None => {
                return Err(ApplyError::ColumnNotPaused {
                    transform: transform.to_string(),
                    column: column.to_string(),
                });
            }
            // Only the field build's release may unpause it.
            Some(true) => {
                return Err(ApplyError::ColumnAwaitingCapture {
                    transform: transform.to_string(),
                    column: column.to_string(),
                });
            }
            Some(false) => {}
        }

        // Gate before any mutation: a blocked resume must leave
        // `column_deaths`, `column_failures` and `column_status` untouched.
        // A missing definition (a dangling `column_status` row) falls
        // through to the walk's own lookup.
        if let Some(def) = catalog::definition_by_target(pool, transform).await? {
            let build: Option<String> = client
                .query_one(
                    "select build from transform_definitions where id = $1",
                    &[&def.id],
                )
                .await?
                .get(0);
            if !super::build::takes_field_build(def.status, build.as_deref()) {
                return Err(ApplyError::DefinitionNotLive {
                    transform: transform.to_string(),
                });
            }
            // The field rebuilds from the live schema, so it resumes
            // only while define would accept its definition.
            refuse_unless_valid(pool, transform, &def).await?;
        }

        {
            // One transaction, committed before the locked one below takes
            // its own fence (`crate::fence`).
            let mut client = client;
            let txn = client.transaction().await?;
            txn.execute(
                "delete from column_deaths where transform_table = $1 and column_name = $2",
                &[&transform, &column],
            )
            .await?;
            txn.execute(
                "delete from column_failures where transform_table = $1 and column_name = $2",
                &[&transform, &column],
            )
            .await?;
            txn.commit().await?;
        }

        // Whether it stays paused with a sibling, read and acted on under
        // the column-pause lock: a resume of that sibling running at
        // the same time reads this column's `local_fuse` to decide whether
        // to release it. Without the lock, this could read the sibling
        // paused, that resume read `local_fuse` still set and keep this
        // column paused, and this then clear it: a pause with no reason
        // left, which no resume of the sibling would release.
        let mut locked = pool.get().await?;
        let txn = locked.transaction().await?;
        crate::locks::lock_column_pauses(
            &*txn,
            pool.schema(),
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Resume,
        )
        .await?;
        if reads_paused_sibling(&*txn, pool, transform, column).await? {
            // Test-only pause point. See `super::interleave`.
            #[cfg(any(test, feature = "test-util"))]
            super::interleave::pause_at(
                &*txn,
                super::interleave::PausePoint::BeforeSiblingHeldResume,
                transform,
            )
            .await?;
            txn.execute(
                "update column_status set local_fuse = false \
                 where transform_table = $1 and column_name = $2",
                &[&transform, &column],
            )
            .await?;
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %transform,
                column = %column,
                "column reads a field still paused; it stays paused with it"
            );
            return Ok(Vec::new());
        }
        txn.rollback().await?;
    }

    let queue = VecDeque::from([(transform.to_string(), column.to_string())]);
    let resumed = resume_pairs(pool, transform, queue).await?;

    tracing::Span::current().record("resumed", resumed.len());
    crate::instance_log::info!(resumed = ?resumed, "resumed paused column(s)");
    Ok(resumed)
}

/// The reason (`column_status.last_error`) a column paused by the cascade
/// from `upstream_transform.upstream_column` gives.
pub(crate) fn cascade_reason(upstream_transform: &str, upstream_column: &str) -> String {
    format!("paused because upstream column '{upstream_transform}.{upstream_column}' is paused")
}

/// Restates the reason `transform.column` gives for its pause once one of
/// the edges into it is gone and others are left: if its
/// `last_error` names an upstream column it no longer has an edge from, it
/// names the first one it still has. A row with a reason of its own
/// (`local_fuse`), one awaiting its capture, and one with no edge left are
/// left as they are. The caller holds the column-pause lock.
pub(crate) async fn restate_cascade_reason(
    txn: &impl GenericClient,
    transform: &str,
    column: &str,
) -> Result<(), tokio_postgres::Error> {
    let rows = txn
        .query(
            "select s.last_error, c.upstream_transform, c.upstream_column \
             from column_status s \
             join column_pause_cascades c \
               on c.downstream_transform = s.transform_table \
              and c.downstream_column = s.column_name \
             where s.transform_table = $1 and s.column_name = $2 \
               and not s.local_fuse and not s.awaiting_capture \
             order by c.upstream_transform, c.upstream_column",
            &[&transform, &column],
        )
        .await?;
    let reasons: Vec<String> = rows
        .iter()
        .map(|row| cascade_reason(row.get(1), row.get(2)))
        .collect();
    let Some(first) = reasons.first() else {
        return Ok(());
    };
    let current: Option<String> = rows[0].get(0);
    if current.is_some_and(|current| reasons.contains(&current)) {
        return Ok(());
    }
    txn.execute(
        "update column_status set last_error = $3 \
         where transform_table = $1 and column_name = $2",
        &[&transform, &column, first],
    )
    .await?;
    Ok(())
}

/// What [`uncascade`] released.
pub(crate) struct Uncascaded {
    /// The columns of the walked definition no longer paused: the seeds,
    /// and every sibling released with them.
    pub released: Vec<String>,
    /// Readers in other definitions whose last reason to stay paused went
    /// with the edges deleted. Their rows are still there, for
    /// [`resume_pairs`].
    pub dependents: Vec<(String, String)>,
}

/// Un-cascades from `seeds`, columns of `target` whose pause is gone (the
/// caller deleted their rows), in `txn`: deletes the edges that leave them,
/// and releases each reader left with no reason to stay paused (no
/// `local_fuse`, no other edge into it, and not awaiting its capture,
/// which its own field build's start releases). A reader in `target`
/// is released in `txn` and walked from in turn; one in
/// another definition is returned in [`Uncascaded::dependents`]. A reader
/// still paused through another edge has its reason restated
/// ([`restate_cascade_reason`]).
///
/// Two paths end a column's pause this way, and both must: a resume
/// ([`resume_column`]), and the release of a field that awaited its capture
/// (`super::build::release_awaiting_capture`), which may have
/// passed a pause on to readers after the resume that took its own edge
/// away left it in place.
pub(crate) async fn uncascade(
    txn: &impl GenericClient,
    target: &str,
    seeds: Vec<String>,
) -> Result<Uncascaded, tokio_postgres::Error> {
    let mut released = seeds.clone();
    let mut frontier = seeds;
    let mut dependents = Vec::new();
    while let Some(upstream) = frontier.pop() {
        let affected = txn
            .query(
                "delete from column_pause_cascades \
                 where upstream_transform = $1 and upstream_column = $2 \
                 returning downstream_transform, downstream_column",
                &[&target, &upstream],
            )
            .await?;
        for row in affected {
            let downstream_transform: String = row.get(0);
            let downstream_column: String = row.get(1);
            let status = txn
                .query_opt(
                    "select local_fuse, awaiting_capture from column_status \
                     where transform_table = $1 and column_name = $2",
                    &[&downstream_transform, &downstream_column],
                )
                .await?;
            let Some(status) = status else {
                // Already resumed by some other path (shouldn't happen
                // within one walk, but tolerate it rather than panic).
                continue;
            };
            let (local_fuse, awaiting_capture): (bool, bool) = (status.get(0), status.get(1));
            // A field awaiting its capture widen stays paused; with
            // this cascade gone, its field build's start unpauses it.
            if local_fuse || awaiting_capture {
                continue;
            }
            let remaining: i64 = txn
                .query_one(
                    "select count(*) from column_pause_cascades \
                     where downstream_transform = $1 and downstream_column = $2",
                    &[&downstream_transform, &downstream_column],
                )
                .await?
                .get(0);
            if remaining > 0 {
                // Still paused through another edge: its reason names one.
                restate_cascade_reason(txn, &downstream_transform, &downstream_column).await?;
                continue;
            }
            if downstream_transform == target {
                txn.execute(
                    "delete from column_status \
                     where transform_table = $1 and column_name = $2",
                    &[&target, &downstream_column],
                )
                .await?;
                released.push(downstream_column.clone());
                frontier.push(downstream_column);
            } else {
                dependents.push((downstream_transform, downstream_column));
            }
        }
    }
    Ok(Uncascaded {
        released,
        dependents,
    })
}

/// Resumes each pair of `queue`, and the dependents in other definitions
/// each releases, in a transaction apiece ([`resume_column`]'s walk past
/// its first column). `transform` is the definition the walk began in. A
/// pair stays paused, as the walk goes on, when its definition can't take a
/// field build (one that hasn't started building needs none, and is
/// released) or no longer validates, judged on the definition read under
/// the column-pause lock; it is then held as a pause of its own
/// ([`hold_orphaned_pause`]). Returns the pairs resumed, in order.
pub(crate) async fn resume_pairs(
    pool: &Pool,
    transform: &str,
    mut queue: VecDeque<(String, String)>,
) -> Result<Vec<(String, String)>, ApplyError> {
    let mut resumed = Vec::new();
    while let Some((t, c)) = queue.pop_front() {
        let Some(def) = catalog::definition_by_target(pool, &t).await? else {
            continue;
        };
        // Test-only pause point. See `super::interleave`. The walk
        // holds nothing here: an edit of `t`'s definition can commit.
        #[cfg(any(test, feature = "test-util"))]
        {
            // In a transaction of its own: the hook lifts the session's
            // lock timeout for the pause with `set_config(..., true)`.
            let mut client = pool.get().await?;
            let txn = client.transaction().await?;
            super::interleave::pause_at(
                &*txn,
                super::interleave::PausePoint::AfterResumePairDefinitionRead,
                &t,
            )
            .await?;
            txn.commit().await?;
        }
        let fence = pause_fence(pool, &t).await?;
        let mut client = pool.get().await?;
        let txn = client.transaction().await?;
        // The unpause and the field build's registration commit together:
        // the column applies from this commit, and the build's
        // chunks rewrite it under the keys' entry lock, so nothing needs a
        // catch-up. See this function's doc comment. The version fences
        // keep a page that read the column paused from applying after this
        // commit (`super::build::bump_version_fence`), both tables' for a
        // 1-1 `JOIN`, in name order ([`pause_fence`]). The bump is this
        // transaction's first lock: it waits for the pages in flight, and
        // one of them can be waiting on a transaction that wants the
        // definition row, so holding that row here would close a cycle.
        // A rollback below takes the bump back with it.
        let one_to_one = matches!(def.def.key_space, KeySpace::OneToOne);
        let join1 = matches!(def.def.key_space, KeySpace::JoinOneToOne(_));
        bump_pause_fence(&*txn, &fence).await?;
        // The column-pause lock, exclusive, after the fence and before the
        // definition row, as every write of pause state takes it: this
        // deletes `t`'s rows one by one, in walk order, and a define or
        // edit reading them holds the lock too, so it reads either before
        // this starts or after it commits. See
        // `crate::locks::lock_column_pauses` for the order.
        crate::locks::lock_column_pauses(
            &*txn,
            pool.schema(),
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Resume,
        )
        .await?;
        let Some(row) = txn
            .query_opt(
                "select status, build from transform_definitions where id = $1 for update",
                &[&def.id],
            )
            .await?
        else {
            // Dropped (`DROP TRANSFORM`) since the lookup above: there is
            // nothing left of it to resume, and its rows went with it.
            txn.rollback().await?;
            continue;
        };
        let status_text: String = row.get(0);
        let status = StoredStatus::from_row(&status_text)?;
        let build: Option<String> = row.get(1);
        // A definition that has not started building has built nothing the
        // column's pause held out: its build reads the paused set when its
        // chunks run, after this commit. Releasing the pair is deleting its
        // row; there is no field build to start.
        let unbuilt = status == StoredStatus::WaitingToBackfill;
        if !unbuilt && !super::build::takes_field_build(status, build.as_deref()) {
            // A dependent the cascade reached needn't be applying
            // (`column_dependents` doesn't filter on status), and the first
            // pair's definition can have left the state since its gate.
            // Earlier pairs in the queue may be resumed and committed, so
            // this pair alone is left paused rather than the call aborted.
            // The walk that reached it deleted its edge, so it is held as a
            // pause of its own (`hold_orphaned_pause`). A build that already
            // ran its chunks with the column held out can't be told to
            // write it now, and a field build waits on the definition
            // applying.
            txn.rollback().await?;
            crate::instance_log::warn!(
                transform = %t,
                column = %c,
                status = %status_text,
                "dependent column stays paused: its definition can't take a field build"
            );
            hold_orphaned_pause(
                pool,
                &t,
                &c,
                &format!(
                    "its definition is {status_text} and can't take a field build yet; \
                     RESUME it once the definition is live"
                ),
            )
            .await?;
            continue;
        }
        // The definition as it stands under the lock and its row's: an
        // `ALTER TRANSFORM` that dropped or edited a field since the lookup
        // above has committed (it takes both), and the build below must
        // cover the fields as they are now.
        let Some(def) = catalog::definition_by_id_in(&*txn, pool.floors(), def.id).await? else {
            txn.rollback().await?;
            continue;
        };
        if !def.def.fields.iter().any(|f| f.name == c) {
            if t != transform {
                // A reader's field the cascade reached, dropped by an edit
                // since: its pause rows went with it.
                txn.rollback().await?;
                continue;
            }
            return Err(ApplyError::ColumnNotPaused {
                transform: def.def.target.clone(),
                column: c.to_string(),
            });
        }
        // A dependent the cascade reaches is re-validated as the
        // resumed field's definition was at the gate in `resume_column`, on
        // the definition just read: an edit committed before the lock is
        // what the answer is about, and none can commit after it. One
        // define would refuse now stays paused, as a dependent still
        // mid-build does above. Nothing is written yet, so it rolls back
        // before it is held.
        if t != transform {
            match refuse_unless_valid_in(&txn, pool.schema(), pool.floors(), &t, &def).await {
                Ok(()) => {}
                Err(ApplyError::ResumeRefused { reason, .. }) => {
                    txn.rollback().await?;
                    crate::instance_log::warn!(
                        transform = %t,
                        column = %c,
                        error = %reason,
                        "dependent column stays paused: its definition no longer validates"
                    );
                    // A refusal define doesn't make (a redefined source
                    // key) never validates "again" by itself: its own text
                    // names the repair.
                    let why = if reason.is_define_refusal() {
                        format!(
                            "its definition no longer validates ({reason}); \
                             RESUME it once the definition validates again"
                        )
                    } else {
                        format!("its definition can't be resumed: {reason}")
                    };
                    hold_orphaned_pause(pool, &t, &c, &why).await?;
                    continue;
                }
                Err(err) => return Err(err),
            }
        }

        txn.execute(
            "delete from column_status where transform_table = $1 and column_name = $2",
            &[&t, &c],
        )
        .await?;
        // Test-only pause point. See `super::interleave`.
        #[cfg(any(test, feature = "test-util"))]
        super::interleave::pause_at(
            &*txn,
            super::interleave::PausePoint::AfterResumedColumnDeleted,
            &t,
        )
        .await?;
        // Un-cascade from `c`, and from each sibling this releases with it:
        // a field of this definition that reads a released
        // one by alias, and has no other reason to stay paused, is released
        // in this same transaction and rebuilt by the same field build. A
        // dependent in another definition goes on the queue.
        let Uncascaded {
            released,
            dependents,
        } = uncascade(&*txn, &t, vec![c.clone()]).await?;
        queue.extend(dependents);
        // The build covers every field reading a released one by alias,
        // whether or not it had a cascade edge: one still held out by
        // another paused field it reads is left out of the build's chunks
        // (`paused_columns_for`), and that field's own resume builds it.
        if one_to_one && !unbuilt {
            let mut fields: HashSet<String> = released.iter().cloned().collect();
            AliasReaders::of(&def.def).close(&mut fields);
            let fields: Vec<String> = def
                .def
                .fields
                .iter()
                .filter(|f| fields.contains(&f.name))
                .map(|f| f.name.clone())
                .collect();
            super::build::start_field_build(&*txn, def.id, status, &fields).await?;
        }
        // A 1-1 `JOIN` has no field build: it is rebuilt in place, which
        // writes every field that isn't paused, under the definition row
        // taken above and then its lock row ([`super::build::BuildStarts::stamp`],
        // last), as a rebuild's start takes them.
        if join1 && !unbuilt {
            let started = super::build::start_rebuilds(&*txn, vec![def.id]).await?;
            started.stamp(&*txn).await?;
        }
        txn.commit().await?;
        resumed.extend(released.into_iter().map(|field| (t.clone(), field)));
    }

    Ok(resumed)
}

/// Holds `(transform, column)` as a pause of its own when a walk that
/// resumed its upstream column has deleted its last edge and then can't
/// release it: its definition can't take a field build, or no
/// longer validates. Its row is there, with no `local_fuse`, no edge and not
/// awaiting a capture, and `last_error` still says it waits on the upstream,
/// which no longer holds; nothing would release it, and its definition would
/// go live with the field held out. Setting `local_fuse` makes the pause
/// its own, as an operator's, and the reason (`why`) says why and when its
/// `RESUME` is the way out: once the definition is live, or validates again.
/// The row's readers, if any, keep their edges from it.
///
/// A row that has a reason after all (another pause took it over meanwhile,
/// or it was released) is left as it is.
async fn hold_orphaned_pause(
    pool: &Pool,
    transform: &str,
    column: &str,
    why: &str,
) -> Result<(), ApplyError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    crate::locks::lock_column_pauses(
        &*txn,
        pool.schema(),
        ColumnPauseLock::Exclusive,
        ColumnPauseOp::Resume,
    )
    .await?;
    let held = txn
        .execute(
            "update column_status s set local_fuse = true, last_error = $3 \
             where s.transform_table = $1 and s.column_name = $2 \
               and not s.local_fuse and not s.awaiting_capture \
               and not exists ( \
                   select 1 from column_pause_cascades c \
                   where c.downstream_transform = s.transform_table \
                     and c.downstream_column = s.column_name)",
            &[
                &transform,
                &column,
                &format!("paused: the upstream column it read was resumed, but {why}"),
            ],
        )
        .await?;
    txn.commit().await?;
    if held > 0 {
        crate::instance_log::warn!(
            transform = %transform,
            column = %column,
            "column held paused on its own: its upstream was resumed and it could not be released"
        );
    }
    Ok(())
}

/// Re-runs define-time validation for `definition` against the live schema
/// ([`catalog::revalidate`]), on a transaction of its own that
/// changes nothing, as a field resume's gate: [`ApplyError::ResumeRefused`]
/// for `transform` while define would refuse it.
async fn refuse_unless_valid(
    pool: &Pool,
    transform: &str,
    definition: &crate::defs::model::Definition,
) -> Result<(), ApplyError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    refuse_unless_valid_in(&txn, pool.schema(), pool.floors(), transform, definition).await
}

/// [`refuse_unless_valid`] on a transaction the caller holds, which it
/// changes nothing in.
async fn refuse_unless_valid_in(
    txn: &tokio_postgres::Transaction<'_>,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    transform: &str,
    definition: &crate::defs::model::Definition,
) -> Result<(), ApplyError> {
    match catalog::revalidate(txn, schema, floors, definition).await {
        Ok(_) => Ok(()),
        Err(err) if err.is_database_failure() => Err(err.into()),
        Err(reason) => Err(ApplyError::ResumeRefused {
            transform: transform.to_string(),
            reason: Box::new(reason),
            status: definition.status.reported(false),
        }),
    }
}

/// Whether `column` of `transform` reads another of its fields that is
/// still paused, by alias, directly or through others: Apply
/// holds it out with that field whatever its own row says
/// ([`paused_columns_for`]).
async fn reads_paused_sibling(
    client: &impl GenericClient,
    pool: &Pool,
    transform: &str,
    column: &str,
) -> Result<bool, ApplyError> {
    let Some(def) = catalog::definition_by_target(pool, transform).await? else {
        return Ok(false);
    };
    let mut others: HashSet<String> = client
        .query(
            "select column_name from column_status \
             where transform_table = $1 and column_name <> $2",
            &[&transform, &column],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    AliasReaders::of(&def.def).close(&mut others);
    Ok(others.contains(column))
}

/// Resumes a whole-transform-frozen definition.
///
/// **One resume for both pause triggers.** `target`'s status must be
/// [`StoredStatus::Quarantined`] (the poison fuse tripped it) or
/// [`StoredStatus::Paused`] (`PAUSE TRANSFORM`, or a pause Trellis made);
/// otherwise [`ApplyError::TransformNotPaused`], checked before any
/// mutation. The recovery is the same for both
/// (docs/decisions/0014-pause-and-drop-a-transform.md#resume-reconciles-with-source-not-by-catch-up).
///
/// This function itself only schedules that reconciliation. It drops the
/// definition to [`StoredStatus::WaitingToBackfill`], unless a definition
/// whose target it reads isn't `live`: then it records a resume
/// request and returns, and the staging worker resumes it once every such
/// upstream is ([`resume_locked`]'s step 0). The staging worker's next pass
/// then starts a Re-derive build for it (`super::build::start_ready_builds`):
/// a 1-1 build keeps the ledger and its sweep drops the keys
/// deleted while it was frozen, and an aggregate's or a `JOIN`'s plan job
/// rewrites its groups in one absolute write. The target is left exactly as
/// the freeze left it until then.
///
/// Deletes the definition's unclaimed, undone `backfill_chunks` rows too:
/// the fresh backfill makes them redundant, and a pause only
/// withheld them from dispatch. Chunks a worker still holds are left for that
/// worker; however it gives one up, it is discarded rather than handed out
/// again or used to complete the definition
/// (`defs::chunk_queue::finish_chunk`/`release_chunk`/`reclaim_stale_chunks`).
///
/// **Releases every key the definition holds**
/// (docs/decisions/0003-quarantine-storage-and-api.md#resume-releases-the-transforms-held-keys):
/// its own `poison`, `poison_held` and `key_deaths` rows are deleted in the
/// same transaction, which also re-arms the fuse. `fuse_rearmed_at` is
/// stamped as the resume's epoch: a backfill chunk of the old build is stale
/// against it, and an eviction whose attribution read the old one poisons
/// nothing (`evict_for`).
#[tracing::instrument(name = "quarantine.resume_transform", skip(pool), fields(transform = %target))]
pub async fn resume_transform(pool: &Pool, target: &str) -> Result<(), ApplyError> {
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;

    // `target` is the transform's name in either spelling
    // ([`catalog::target_match_sql`]); everything below is keyed by the bare
    // suffix, so normalize once.
    let original = target;
    let Some(target) = catalog::bare_target_name(&*txn, original).await? else {
        return Err(ApplyError::TransformNotFound {
            transform: original.to_string(),
        });
    };
    let target = target.as_str();
    let not_found = || ApplyError::TransformNotFound {
        transform: original.to_string(),
    };
    let fenced_source: String = txn
        .query_opt(
            "select source_table from transform_definitions \
             where split_part(target_table, '.', 2) = $1",
            &[&target],
        )
        .await?
        .ok_or_else(not_found)?
        .get(0);
    let Some((id, status)) = lock_frozen(
        &txn,
        "split_part(d.target_table, '.', 2)",
        &target,
        &fenced_source,
    )
    .await?
    else {
        return Err(not_found());
    };
    // ADR-0024 rules 3 and 4: only a release that runs the definition
    // resumes it, rebuilding it; this one refuses with the reason its pause
    // records. Read under the row lock taken above, so a definition this
    // release can't run is never parsed by the resume below.
    catalog::refuse_unrunnable(&*txn, pool.floors(), original, "resume").await?;
    if !status.is_frozen() {
        return Err(ApplyError::TransformNotPaused {
            transform: target.to_string(),
        });
    }
    match resume_locked(
        &txn,
        pool.schema(),
        pool.floors(),
        target,
        id,
        &fenced_source,
        status,
        false,
    )
    .await?
    {
        ResumeStep::Resumed => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                from = %status.as_str(),
                to = %StoredStatus::WaitingToBackfill.as_str(),
                "transform resumed; re-parked for a fresh backfill"
            );
        }
        ResumeStep::Retyping(copies) => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                copies = ?copies,
                "transform resume accepted; the staging worker re-types its copies, then rebuilds it"
            );
        }
        ResumeStep::Waiting(upstream) => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                upstream = %upstream.name,
                "transform resume accepted; it waits for its upstream to be live, then the \
                 staging worker rebuilds it"
            );
        }
        ResumeStep::Draining => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                "transform resume accepted; it waits for the changes staged before an enum \
                 relabel or re-type to drain, then the staging worker rebuilds it"
            );
        }
    }
    Ok(())
}

/// The first steps of a resume of the definition sourced from
/// `fenced_source` and found by `column = value` (`column` an expression over the definition row `d`): bumps the source's version
/// fence, then locks the definition's row and reads its id and status.
/// `None` if it's gone, or was dropped and defined again on another source.
///
/// The drain skips a table whose key can't be used while every
/// definition reading it is frozen, judged under the fence of each reader's
/// source (`staging::apply::source_key_for_apply`). The bump makes a page
/// that judged this definition frozen miss its fence if it reaches it after
/// the resume commits, so it can't skip rows the rebuild needs. It is the
/// transaction's first lock: it waits for the pages holding the
/// fence, and holding the definition row meanwhile could close a cycle
/// through one queued on a transaction that wants it.
///
/// A `JOIN` reads more than one table, and a page of any may judge it, so
/// the fence of its joined table at every position is bumped too, all in
/// table-name order.
async fn lock_frozen(
    txn: &Transaction<'_>,
    column: &str,
    value: &(dyn tokio_postgres::types::ToSql + Sync),
    fenced_source: &str,
) -> Result<Option<(i64, StoredStatus)>, ApplyError> {
    let joined = catalog::joined_tables_array_sql("d");
    let fenced_join: Vec<String> = txn
        .query_opt(
            &format!("select {joined} from transform_definitions d where {column} = $1"),
            &[value],
        )
        .await?
        .map(|row| row.get(0))
        .unwrap_or_default();
    let bumped = star_fence_planted(fenced_join.clone());
    let fenced: Vec<&str> = std::iter::once(fenced_source)
        .chain(bumped.iter().map(String::as_str))
        .collect();
    super::build::bump_version_fences(txn, &fenced).await?;
    let row = txn
        .query_opt(
            &format!(
                "select d.id, d.source_table, d.status, {joined} from transform_definitions d \
                 where {column} = $1 for update of d"
            ),
            &[value],
        )
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let source_table: String = row.get(1);
    if source_table != fenced_source || row.get::<_, Vec<String>>(3) != fenced_join {
        // Dropped and defined again on other sources between the two
        // reads: not the definition the caller resumed.
        return Ok(None);
    }
    let status_text: String = row.get(2);
    let status = StoredStatus::from_row(&status_text)?;
    Ok(Some((row.get(0), status)))
}

/// What [`resume_locked`] did.
#[derive(Debug)]
enum ResumeStep {
    /// The definition is resumed: `waiting_to_backfill`, its rebuild
    /// scheduled.
    Resumed,
    /// Some of its typed copies have to be re-typed first (their labels);
    /// it stays paused with a resume request.
    Retyping(Vec<String>),
    /// An upstream of it isn't `live` ([`upstream_not_live`]); it stays
    /// paused with a resume request until every upstream is.
    Waiting(Upstream),
    /// It was paused for a relabelled enum value or a column re-typed to
    /// another enum, and a change staged before that is still pending on a
    /// table it reads
    /// ([`relabel_changes_pending`]); it stays paused with a resume request
    /// until none is.
    Draining,
}

/// A definition in this instance whose target another definition reads:
/// as its source or a `JOIN`'s joined table.
#[derive(Debug)]
struct Upstream {
    /// Its bare target, the name `RESUME TRANSFORM` takes.
    name: String,
    /// Its target, `schema.table`.
    table: String,
}

/// The first upstream (by id) of definition `id` on `source_table`,
/// that isn't `live`, if any. A resume waits for every upstream to
/// be `live`, so its rebuild reads whole upstream targets and each
/// downstream rebuild starts only after its upstream's has finished.
/// Definitions form no cycle (`catalog::reject_if_table_cycle`), so every
/// chain of waits ends at a definition with none.
async fn upstream_not_live(
    client: &impl GenericClient,
    id: i64,
    source_table: &str,
) -> Result<Option<Upstream>, ApplyError> {
    let joined = catalog::joined_tables_of(client, id).await?;
    let mut tables: Vec<String> = vec![source_table.to_string()];
    tables.extend(joined);
    let upstreams = client
        .query(
            "select id, split_part(target_table, '.', 2), target_table, status \
             from transform_definitions where target_table = any($1) and id <> $2 order by id",
            &[&tables, &id],
        )
        .await?;
    let live = StoredStatus::Live.as_str();
    // `live` as the operator reads it (`catalog::reported_statuses`):
    // an upstream stored `live` that reads one that isn't reports
    // `catching_up`, and its target may still change under a rebuild above
    // it. Derived only when every upstream is stored `live`. An upstream that
    // reports `catching_up` only for a paused column it reads keeps applying,
    // so it doesn't hold the resume.
    let reported = if upstreams.iter().all(|row| row.get::<_, &str>(3) == live) {
        Some(catalog::reported_statuses_ignoring_column_pauses(client).await?)
    } else {
        None
    };
    Ok(upstreams
        .into_iter()
        .find(|row| match &reported {
            Some(reported) => reported.get(&row.get::<_, i64>(0)) != Some(&TransformStatus::Live),
            None => row.get::<_, &str>(3) != live,
        })
        .map(|row| Upstream {
            name: row.get(1),
            table: row.get(2),
        }))
}

/// The `capture_failure` of a definition whose resume waits for `upstream`
/// to be `live`.
fn waiting_failure(upstream: &Upstream) -> String {
    format!(
        "resuming: waiting for transform {name}, whose target {table} this definition reads, \
         to be live; then the staging worker rebuilds this definition, which stays paused \
         until then. Resume {name} if it is paused, or pause this definition to withdraw its \
         resume",
        name = upstream.name,
        table = upstream.table,
    )
}

/// Records that definition `id`'s resume waits for `upstream` to be `live`:
/// a resume request (`resume_requests`), which
/// [`finish_requested_resumes`] completes once every upstream is, and the
/// `capture_failure` that says so, which replaces whatever reason it was
/// paused for, as [`request_retype`]'s does.
async fn request_wait(
    txn: &Transaction<'_>,
    id: i64,
    upstream: &Upstream,
) -> Result<(), ApplyError> {
    txn.execute(
        "insert into resume_requests (transform_id) values ($1) \
         on conflict (transform_id) do update set requested_at = now(), timeout_cancels = 0",
        &[&id],
    )
    .await?;
    let columns: Vec<String> = Vec::new();
    set_capture_failure(
        txn,
        id,
        &upstream.table,
        &columns,
        &waiting_failure(upstream),
    )
    .await
}

/// Whether definition `id` (on `source_table`) was paused for a relabelled
/// enum value or a column re-typed to another enum
/// (`capture_failures.relabel_lsn`) and a change at or
/// below that position is still pending on its source or joined table
/// ([`super::converge::table_rows_pending_through`]), an image-less
/// `recompute` included. Such a change holds the old label as text, which
/// no longer casts to the type: applied after the resume, or re-derived by
/// its key, it would fail and hold its key again. While the definition is paused the drain skips its share of
/// each one, so the resume waits for that rather than discarding them.
async fn relabel_changes_pending(
    txn: &Transaction<'_>,
    id: i64,
    source_table: &str,
) -> Result<bool, ApplyError> {
    let Some(row) = txn
        .query_opt(
            &format!(
                "select f.relabel_lsn, {} from capture_failures f \
                 join transform_definitions d on d.id = f.transform_id \
                 where f.transform_id = $1 and f.relabel_lsn is not null",
                catalog::joined_tables_array_sql("d")
            ),
            &[&id],
        )
        .await?
    else {
        return Ok(false);
    };
    let gate: crate::PgLsn = row.get(0);
    let joined: Vec<String> = row.get(1);
    for table in std::iter::once(source_table).chain(joined.iter().map(String::as_str)) {
        if super::converge::table_rows_pending_through(txn, table, gate).await? {
            return Ok(true);
        }
    }
    Ok(false)
}

/// The `capture_failure` of a definition whose resume waits for the changes
/// staged before an enum relabel or re-type to drain
/// ([`relabel_changes_pending`]).
const DRAINING_FAILURE: &str = "resuming: waiting for the changes staged before an enum value \
     this definition reads was renamed, or its column re-typed to another enum, to drain, since \
     they name the old label; then the staging worker rebuilds this definition from the source, \
     which stays paused until then";

/// Records that definition `id`'s resume waits for the changes staged before
/// an enum relabel or re-type to drain: a resume request, which
/// [`finish_requested_resumes`] completes once none is pending, and the
/// `capture_failure` that says so. The record's `relabel_lsn` stays, so the
/// completion still rebuilds as a relabel's resume.
async fn request_drain(
    txn: &Transaction<'_>,
    id: i64,
    source_table: &str,
) -> Result<(), ApplyError> {
    txn.execute(
        "insert into resume_requests (transform_id) values ($1) \
         on conflict (transform_id) do update set requested_at = now(), timeout_cancels = 0",
        &[&id],
    )
    .await?;
    set_capture_failure(txn, id, source_table, &[], DRAINING_FAILURE).await
}

/// What holds a resume back before it checks anything.
enum Hold {
    /// An upstream isn't `live` ([`upstream_not_live`]).
    Upstream(Upstream),
    /// The changes staged before an enum relabel or re-type still drain
    /// ([`relabel_changes_pending`]).
    Draining,
}

/// What holds back a resume of definition `id` (on `source_table`), in the
/// order a resume meets it: an upstream first, then a relabel's changes.
/// [`resume_locked`] and the staging worker's check before it re-types
/// ([`finish_requested_resume`]) both wait on it.
async fn resume_hold(
    txn: &Transaction<'_>,
    id: i64,
    source_table: &str,
) -> Result<Option<Hold>, ApplyError> {
    if let Some(upstream) = upstream_not_live(txn, id, source_table).await? {
        return Ok(Some(Hold::Upstream(upstream)));
    }
    if relabel_changes_pending(txn, id, source_table).await? {
        return Ok(Some(Hold::Draining));
    }
    Ok(None)
}

/// A resume's checks of `definition`, in `txn`, refusing as define would:
/// a 1-1 target keyed by another key than its source's now is re-keyed in
/// place, and a table whose key changed while the definition was paused has
/// it re-recorded or refuses
/// ([`crate::defs::recorded_keys::rekey_for_resume`]), so the re-validation
/// ([`catalog::revalidate`], [`catalog::check_owned_tables`]) and the
/// rebuild see the key define would key by now. The caller's savepoint
/// decides what of the re-keying is kept: [`resume_locked`] keeps it unless
/// it refuses, and [`finish_requested_resume`]'s check before it re-types
/// never does, since `resume_locked` re-keys under the definition's row
/// lock. Both refuse alike, so the check refuses exactly the resumes
/// `resume_locked` would.
async fn rekey_and_revalidate(
    txn: &Transaction<'_>,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    definition: &crate::defs::model::Definition,
) -> Result<catalog::Revalidated, catalog::CatalogError> {
    crate::defs::recorded_keys::rekey_for_resume(txn, definition).await?;
    let revalidated = catalog::revalidate(txn, schema, floors, definition).await?;
    catalog::check_owned_tables(txn, schema, definition, &revalidated).await?;
    Ok(revalidated)
}

/// A resume of frozen definition `id` (bare target `target`, qualified
/// source `source_table`), in `txn`, which [`lock_frozen`] has locked it
/// in. Every resume goes through here: the operator's
/// ([`resume_transform`]), the capture pass's of a definition whose upstream
/// went live ([`resume_caused_definitions`]), and the staging worker's
/// completion of one that had copies to re-type
/// ([`finish_requested_resumes`]).
///
/// 0. **It waits for its upstreams**: if a definition whose target
///    it reads isn't `live` ([`upstream_not_live`]), the operator's resume
///    (and the capture pass's of a definition whose cause went live), with
///    `from_pass` false, records a resume request and a `capture_failure`
///    naming that upstream ([`request_wait`]), and returns
///    [`ResumeStep::Waiting`] without re-validating anything: the
///    definition stays paused, and [`finish_requested_resumes`] comes back
///    here once every upstream is `live`. The worker's own call returns that
///    too, writing nothing, and its caller leaves the request.
/// 1. **It re-validates the definition against the live schema**
///    ([`catalog::revalidate`]), before it changes anything, and
///    refuses with [`ApplyError::ResumeRefused`] while define would refuse
///    it: a key, join or `GROUP BY` column of a type or collation define
///    refuses, a `JOIN` whose `ON` columns no longer match, a redefined
///    source key. A whole-transform resume also refuses a
///    1-1 definition whose ledger table doesn't exist
///    ([`catalog::check_ledger_table`]); a column resume doesn't make
///    that check.
/// 2. **It compares each column Trellis created with a type from the
///    source (typed copies, and calculated, aggregate and contribution
///    columns) with the type define would give it now**
///    ([`crate::defs::copies`]). If any differ, the
///    copies are re-typed before the rebuild, by the staging worker, under
///    `ACCESS EXCLUSIVE` (a table rewrite for `integer` to `bigint`). So the
///    operator's resume, `from_pass` false, only records a resume request
///    and replaces the definition's `capture_failure` with one saying so,
///    and returns [`ResumeStep::Retyping`]; the definition stays paused until
///    the worker has re-typed them and comes back here. The worker's own
///    call, `from_pass` true, returns that too if a copy drifted again
///    since, and its caller rolls back.
/// 3. **Otherwise it completes the resume** ([`complete_resume`]).
#[allow(clippy::too_many_arguments)]
async fn resume_locked(
    txn: &Transaction<'_>,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    target: &str,
    id: i64,
    source_table: &str,
    status: StoredStatus,
    from_pass: bool,
) -> Result<ResumeStep, ApplyError> {
    let Some(definition) = catalog::definition_by_id_in(txn, floors, id).await? else {
        return Err(ApplyError::TransformNotFound {
            transform: target.to_string(),
        });
    };
    match resume_hold(txn, id, source_table).await? {
        Some(Hold::Upstream(upstream)) => {
            if !from_pass {
                request_wait(txn, id, &upstream).await?;
            }
            return Ok(ResumeStep::Waiting(upstream));
        }
        Some(Hold::Draining) => {
            if !from_pass {
                request_drain(txn, id, source_table).await?;
            }
            return Ok(ResumeStep::Draining);
        }
        None => {}
    }
    // Under a savepoint: a refusal keeps none of the re-keying, and the
    // caller still records the refusal in `txn`.
    txn.batch_execute("savepoint resume_rekey").await?;
    let checked = rekey_and_revalidate(txn, schema, floors, &definition).await;
    let revalidated = match checked {
        Ok(revalidated) => {
            txn.batch_execute("release savepoint resume_rekey").await?;
            revalidated
        }
        Err(err) if err.is_database_failure() => {
            return Err(err.into());
        }
        Err(reason) => {
            txn.batch_execute("rollback to savepoint resume_rekey")
                .await?;
            return Err(ApplyError::ResumeRefused {
                transform: target.to_string(),
                reason: Box::new(reason),
                status: status.reported(false),
            });
        }
    };
    let drifted: Vec<crate::defs::copies::CopyState> =
        crate::defs::copies::resume_states(txn, schema, &definition)
            .await?
            .into_iter()
            .filter(|s| s.drifted())
            .collect();
    if !drifted.is_empty() {
        let labels: Vec<String> = drifted.iter().map(|s| s.copy.label()).collect();
        if !from_pass {
            request_retype(txn, id, source_table, &drifted).await?;
        }
        return Ok(ResumeStep::Retyping(labels));
    }
    // Under a savepoint too: a refusal it makes (a target objects outside
    // Trellis depend on, whose emptying they refuse) keeps none of its
    // writes, so a caller can still record the refusal in `txn`.
    txn.batch_execute("savepoint resume_complete").await?;
    match complete_resume(
        txn,
        schema,
        floors,
        id,
        source_table,
        status,
        &definition,
        &revalidated,
    )
    .await
    {
        Ok(()) => {
            txn.batch_execute("release savepoint resume_complete")
                .await?;
        }
        Err(ApplyError::ResumeRefused { reason, status, .. }) => {
            txn.batch_execute("rollback to savepoint resume_complete")
                .await?;
            return Err(ApplyError::ResumeRefused {
                transform: target.to_string(),
                reason,
                status,
            });
        }
        Err(err) => return Err(err),
    }
    Ok(ResumeStep::Resumed)
}

/// Records that definition `id`'s resume waits on the staging worker to
/// re-type `drifted` (`resume_requests`), and says so in its
/// `capture_failure`, which [`complete_resume`] deletes. It replaces
/// whatever reason the definition was paused for: the operator has dealt
/// with that, and the request is what holds it now.
async fn request_retype(
    txn: &Transaction<'_>,
    id: i64,
    source_table: &str,
    drifted: &[crate::defs::copies::CopyState],
) -> Result<(), ApplyError> {
    txn.execute(
        "insert into resume_requests (transform_id) values ($1) \
         on conflict (transform_id) do update set requested_at = now(), timeout_cancels = 0",
        &[&id],
    )
    .await?;
    let (columns, error) = retyping_failure(source_table, drifted.iter());
    set_capture_failure(txn, id, source_table, &columns, &error).await
}

/// The columns of `source_table` and the `capture_failure` text that report
/// a resume waiting on the staging worker to re-type `drifted`
/// ([`request_retype`]). The staging worker rewrites it on a transient
/// retry ([`record_transient_retry`]).
fn retyping_failure<'a>(
    source_table: &str,
    drifted: impl Iterator<Item = &'a crate::defs::copies::CopyState> + Clone,
) -> (Vec<String>, String) {
    let mut columns: Vec<String> = Vec::new();
    for column in drifted
        .clone()
        .flat_map(|s| s.copy.columns_of(source_table))
    {
        if !columns.iter().any(|c| c == column) {
            columns.push(column.to_string());
        }
    }
    let changes: Vec<String> = drifted
        .map(|s| {
            format!(
                "{} from {} to {}",
                s.copy.label(),
                s.copy_type.display,
                s.live_type.display
            )
        })
        .collect();
    let error = format!(
        "resuming: the staging worker is re-typing the columns Trellis created to the types \
         define would give them now ({}), then it rebuilds the definition. It stays paused \
         until then",
        changes.join(", ")
    );
    (columns, error)
}

/// Sets definition `id`'s `capture_failure` (kind `capture`), replacing
/// every reason it has with `error`: what a resume in progress, or one the staging worker couldn't
/// finish, reports. It drops any upstream resume recorded as the pause's
/// cause (`caused_by`): the definition has been resumed, by the
/// operator or by the capture pass ([`resume_caused_definitions`]), so what
/// holds it now is its own resume.
async fn set_capture_failure(
    client: &impl GenericClient,
    id: i64,
    source_table: &str,
    columns: &[String],
    error: &str,
) -> Result<(), ApplyError> {
    client
        .execute(
            "insert into capture_failures (transform_id, source_table, columns, error, kind) \
             values ($1, $2, $3, $4, 'capture') \
             on conflict (transform_id) do update \
             set source_table = excluded.source_table, columns = excluded.columns, \
                 kind = excluded.kind, caused_by = null, detected_at = now()",
            &[
                &id,
                &source_table,
                &columns,
                &super::pause_message::NO_REASON_YET,
            ],
        )
        .await?;
    super::pause_message::replace_reasons(
        client,
        id,
        &[super::pause_message::Reason::standing(
            source_table,
            columns,
            error,
        )],
    )
    .await?;
    Ok(())
}

/// The resume itself, once [`resume_locked`] has re-validated definition
/// `id` and found every copy current: see [`resume_transform`]'s doc for
/// the rebuild it schedules. It also records the live source column types
/// and key column types the rebuild builds from
/// ([`catalog::record_source_columns`],
/// [`crate::defs::key_types::record_definition`]), so the capture pass
/// compares later changes against them, and deletes any resume request.
#[allow(clippy::too_many_arguments)]
async fn complete_resume(
    txn: &Transaction<'_>,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    id: i64,
    source_table: &str,
    status: StoredStatus,
    definition: &crate::defs::model::Definition,
    revalidated: &catalog::Revalidated,
) -> Result<(), ApplyError> {
    let (restored, relabelled): (bool, Option<crate::PgLsn>) = txn
        .query_opt(
            "select restored, relabel_lsn from capture_failures where transform_id = $1",
            &[&id],
        )
        .await?
        .map_or((false, None), |row| (row.get(0), row.get(1)));
    // A definition paused during a Re-derive build is no longer under one.
    // The staging worker's next pass starts a new one
    // (`staging::build::start_ready_builds`).
    crate::defs::lifecycle::start_over(txn, id).await?;
    // The rebuild casts each source value through its live type,
    // and the capture pass compares the key columns against what it builds
    // from. Define records the same facts in its row's insert
    // (`create_definition_inner`), so it shares only the key types' call.
    catalog::record_source_columns(txn, id, &revalidated.source_columns).await?;
    if let Some(sides) = &revalidated.join {
        catalog::record_join_columns(txn, id, &sides.joined_value_types()).await?;
    }
    // After both, whose enum tokens it records the type OIDs of.
    let joined: Vec<&str> = revalidated
        .join
        .iter()
        .flat_map(catalog::JoinSides::joined_tables)
        .collect();
    crate::defs::key_types::record_definition(
        txn,
        id,
        &definition.def,
        source_table,
        &joined,
        true,
    )
    .await?;
    // A definition paused by a logical restore starts over on this
    // database's own positions. The rebuild below keeps the ledger's
    // `__applied_lsn`, which is right for an ordinary one and would skip
    // every later change to a key the dump held.
    if restored {
        reset_ordering_state(txn, schema, id, &definition.target_table).await?;
    }
    // A definition paused for a relabelled enum value, or a
    // column re-typed to another enum, rebuilds without casting any label it
    // stored; its copies were re-typed without a cast
    // ([`crate::defs::copies::CopyState::discards_values`]). Its resume
    // waited until every change staged before the change had drained
    // ([`relabel_changes_pending`]);
    // those still in their ring slot are discarded, since a group-basis or
    // JOIN rebuild reads the images in the ring. A 1-1 ledger keyed by a
    // source key with an enum column holds the old label as `__from_key`,
    // which the rebuild's sweep would cast: such a target starts again from
    // empty.
    if let Some(gate) = relabelled {
        let mut tables = vec![source_table.to_string()];
        tables.extend(joined.iter().map(|table| table.to_string()));
        discard_drained_changes(txn, &tables, gate).await?;
        if matches!(definition.def.key_space, KeySpace::OneToOne) {
            empty_if_keyed_by_an_enum(
                txn,
                source_table,
                &definition.target_table,
                definition.status.reported(false),
            )
            .await?;
        }
    }
    // Discard the definition's leftover unclaimed backfill chunks.
    // The pause only withheld them from `claim_chunks`; unfrozen, they
    // would be handed out again and re-run work the fresh backfill parked
    // below already does. In the same transaction as the status drop, so no
    // claim can see the definition dispatchable with them still present, and
    // `claim_chunks`' `for update skip locked` never waits on these rows.
    //
    // A chunk a worker still holds is left alone, as a pause leaves it: that
    // worker may still be writing its range. The `fuse_rearmed_at` stamp
    // above marks it stale: however that worker gives it
    // up (finishing, failing or dying), the chunk queue deletes it rather
    // than completing the definition or freeing it for a rerun.
    txn.execute(
        "delete from backfill_chunks \
         where definition_id = $1 and not done and claimed_by is null",
        &[&id],
    )
    .await?;
    // Waits out any write such a chunk still has in flight, which holds the
    // chunk's row `for key share` until it commits
    // (`defs::chunk_queue::ClaimFence`). Every write that chunk
    // makes then commits before this resume does, while the definition is
    // frozen, and the rebuild overwrites it. One that starts later sees the
    // stamp above and writes nothing, so none can land after the rebuild has
    // gone live and readers have attached to the target.
    txn.execute(
        "select 1 from backfill_chunks \
         where definition_id = $1 and not done order by id for update",
        &[&id],
    )
    .await?;

    // A JOIN's hidden tables and a group-basis aggregate's partials are
    // fully derived, so the resume drops and recreates them at the shape
    // define would give them now (a re-typed column included), rather than
    // check them, and its build writes every row afresh. The visible target
    // is kept: the build's absolute write replaces the rows the source still
    // has and removes the others. After the wait above, so a build or
    // rebuild that passed its fence before the pause commits first and is
    // overwritten, rather than this `ACCESS EXCLUSIVE` waiting inside the
    // resume while it holds the definition row.
    let (def, columns) = (&definition.def, &revalidated.source_columns);
    let (from, join) = (&definition.source_table, revalidated.join.as_ref());
    catalog::create_hidden_tables(txn, schema, id, def, from, columns, join, true).await?;
    // ADR-0024: the rebuild writes this release's layout, so the floor is
    // this release's for the definition as it stands.
    crate::defs::floor::stamp(txn, floors, id, &definition.def).await?;

    // Release every key this definition holds: the rebuild re-derives each
    // from the source, so its parked work is superseded, not replayed. Only
    // this definition's rows; deleting them also re-arms its
    // whole-transform fuse.
    for table in ["poison", "poison_held", "key_deaths"] {
        txn.execute(
            &format!("delete from {table} where transform_id = $1"),
            &[&id],
        )
        .await?;
    }
    // A transform paused by a schema change stops being reported as
    // such the moment it is resumed. Its columns count for capture again from
    // here, so the next reconcile widens the source's capture to them before
    // the rebuild may start, or, if a column is still
    // missing, pauses it again with the reason
    // (`staging::schema_change::pause_readers_of_missing`). A key column
    // changed again since the re-validation above is the next pass's to
    // pause (`pause_readers_of_retyped`), against the types just recorded.
    // The capture the definition was paused over is recorded afresh by
    // the next pass, which installs it again if the triggers were disrupted.
    txn.execute(
        "delete from capture_triggers where table_name in \
             (select source_table from capture_failures where transform_id = $1)",
        &[&id],
    )
    .await?;
    // A partitioned source whose root is no longer the one recorded
    // (dropped and created again, swapped in by renames, renamed away) is seen
    // as new by the next pass: its recorded tree and queued corrections name
    // the old root's nodes, and the resume's rebuild covers the new tree.
    for row in txn
        .query(
            "select source_table from capture_failures where transform_id = $1",
            &[&id],
        )
        .await?
    {
        let table: String = row.get(0);
        txn.execute(
            "delete from partition_corrections where table_name = $1 and exists ( \
                 select 1 from partition_sources s where s.table_name = $1 \
                   and s.root_oid::oid is distinct from pg_catalog.to_regclass($2)::oid)",
            &[&table, &crate::defs::ddl::regclass_arg(&table)],
        )
        .await?;
        txn.execute(
            "delete from partition_sources s where s.table_name = $1 \
               and s.root_oid::oid is distinct from pg_catalog.to_regclass($2)::oid",
            &[&table, &crate::defs::ddl::regclass_arg(&table)],
        )
        .await?;
    }
    txn.execute(
        "delete from capture_failures where transform_id = $1",
        &[&id],
    )
    .await?;
    txn.execute(
        "delete from resume_requests where transform_id = $1",
        &[&id],
    )
    .await?;
    crate::instance_log::debug!(transform_id = id, from = %status.as_str(), "resume completed");
    Ok(())
}

/// Deletes the ring rows of `tables` with an `origin_lsn` at or below `gate`
/// that every definition has drained: their segment is `drained`
/// and its fence saw them. They wait in their slot until a later segment
/// reuses it, and a group-basis or JOIN rebuild names groups from the old
/// images of every row there (`super::group_basis`), casting their text.
/// After a relabel, below `gate` that text may name a label that no longer
/// exists. A drained row has reached every definition it will, so no
/// reader loses a change.
async fn discard_drained_changes(
    txn: &Transaction<'_>,
    tables: &[String],
    gate: crate::PgLsn,
) -> Result<(), ApplyError> {
    for slot in 0..super::append::RING_SIZE {
        let ring = super::append::ring_table_name(slot)?;
        txn.execute(
            &format!(
                "delete from {ring} r \
                 where r.src_table = any($1) and r.origin_lsn <= $2 \
                   and exists (select 1 from segments s \
                               where s.ring_slot = $3 and s.state = 'drained' \
                                 and pg_visible_in_snapshot(r.row_txid, s.fence_snapshot)) \
                   and not exists (select 1 from segments s \
                                   where s.ring_slot = $3 and s.state <> 'drained')"
            ),
            &[&tables, &gate, &slot],
        )
        .await?;
    }
    Ok(())
}

/// Empties the 1-1 target `target` (qualified) and its ledger when the
/// row-identity key of `source_table` has a
/// column of an enum type. Its ledger's `__from_key` is that key as
/// text, and after a relabel an entry may name a label that no longer
/// exists, which the rebuild's sweep would cast to the key's type. Emptied,
/// the target is rebuilt as define builds it: every key from the source,
/// with no sweep (`super::build`), so no stored label is ever cast. Its
/// readers see it empty until the rebuild has written each key.
async fn empty_if_keyed_by_an_enum(
    txn: &Transaction<'_>,
    source_table: &str,
    target: &str,
    status: crate::defs::model::TransformStatus,
) -> Result<(), ApplyError> {
    let key: Vec<String> = ddl::identity_key_columns(txn, source_table)
        .await?
        .into_iter()
        .map(|c| c.name)
        .collect();
    let keyed_by_an_enum: bool = txn
        .query_one(
            "select exists (select 1 from pg_catalog.pg_attribute a \
                 join pg_catalog.pg_type t on t.oid = a.atttypid \
                 where a.attrelid = pg_catalog.to_regclass($1) and a.attname = any($2) \
                   and a.attnum > 0 and not a.attisdropped and t.typtype = 'e')",
            &[&ddl::regclass_arg(source_table), &key],
        )
        .await?
        .get(0);
    if !keyed_by_an_enum {
        return Ok(());
    }
    let mut tables = Vec::new();
    for table in [
        target.to_string(),
        crate::defs::ledger::ledger_table_name(target),
    ] {
        let arg = ddl::regclass_arg(&table);
        let exists: bool = txn
            .query_one("select pg_catalog.to_regclass($1) is not null", &[&arg])
            .await?
            .get(0);
        if exists {
            tables.push(arg);
        }
    }
    if !tables.is_empty() {
        // A foreign key into the target refuses the truncate: the one
        // refusal for objects outside Trellis depending on it.
        if let Err(err) = txn
            .batch_execute(&format!("truncate {}", tables.join(", ")))
            .await
        {
            return Err(
                match catalog::CatalogError::from_truncate_failure(err, target) {
                    catalog::CatalogError::Db(err) => err.into(),
                    reason => ApplyError::ResumeRefused {
                        transform: target.to_string(),
                        reason: Box::new(reason),
                        status,
                    },
                },
            );
        }
    }
    Ok(())
}

/// Resets the ordering state of definition `id` (target `target`, qualified)
/// that a logical restore left holding the original database's WAL positions
/// and transaction ids (ADR-0002 I2): the 1-1 ledger's and the group
/// ledger's `__applied_lsn` and `__basis`, and the truncate floors of the
/// target and of the hidden tables. A group-basis aggregate's and a JOIN's
/// hidden tables (a 1-1 `JOIN`'s `R` and `M` included) are recreated by the
/// resume itself, with no basis or stamp, so only their floors are deleted
/// here. Entries keep their other columns, so the rebuild still diffs each
/// key against what it contributed.
async fn reset_ordering_state(
    txn: &Transaction<'_>,
    schema: &str,
    id: i64,
    target: &str,
) -> Result<(), ApplyError> {
    let ledger = crate::defs::ledger::ledger_table_name(target);
    if txn
        .query_one(
            "select pg_catalog.to_regclass($1) is not null",
            &[&ddl::regclass_arg(&ledger)],
        )
        .await?
        .get::<_, bool>(0)
    {
        txn.batch_execute(&format!(
            "update {ledger} set \"__applied_lsn\" = null, \"__basis\" = null \
             where \"__applied_lsn\" is not null or \"__basis\" is not null",
            ledger = ddl::regclass_arg(&ledger),
        ))
        .await?;
    }
    let hidden = super::group_basis::hidden_table_ident(schema, id);
    let mut floors = vec![target.to_string(), hidden];
    floors.extend(crate::defs::join_one_to_one::HiddenTable::floor_keys(
        schema, id,
    ));
    floors.extend(crate::defs::join::HiddenTable::ALL.iter().map(|table| {
        format!(
            "{}.{}",
            crate::pool::quote_ident(schema),
            crate::pool::quote_ident(&table.name(id))
        )
    }));
    txn.execute(
        "delete from ledger_truncate_floor where target_table = any($1)",
        &[&floors],
    )
    .await?;
    Ok(())
}

/// How long the staging worker waits for the lock on a table whose copies
/// it re-types before it leaves the re-type for its next pass: a resume's,
/// or one it makes in place (`staging::schema_change`).
pub(crate) const RETYPE_LOCK_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);

/// The staging worker's resume of every definition a resume's re-type of
/// its upstream's target paused: run at the start of each
/// capture pass, before [`finish_requested_resumes`], so a re-type it
/// requests is done in the same pass. One `RESUME` of the head of a chain
/// carries the whole chain.
///
/// A definition paused with a cause (`capture_failures.caused_by`,
/// recorded by `staging::schema_change::pause_readers_of_retyped`) waits
/// until that upstream definition is `live`: its rebuild has finished,
/// so the rebuild of this one reads a target that is whole, and each
/// downstream rebuild starts only after the one above it. Then it takes the
/// path an operator's `RESUME` takes ([`lock_frozen`], [`resume_locked`]),
/// in one transaction:
///
/// - **No copy drifted:** the definition is resumed, `waiting_to_backfill`.
/// - **Another upstream isn't `live`** (a `JOIN`'s joined table): a resume
///   request is recorded and the
///   cause cleared ([`request_wait`]), and [`finish_requested_resumes`]
///   completes it once every upstream is.
/// - **Copies to re-type:** a resume request is recorded and the cause
///   cleared ([`request_retype`]). The [`finish_requested_resumes`] that
///   follows re-types them and completes the resume, and its
///   [`record_retype_causes`] makes the next definition down record this
///   one as its cause: the chain goes on one level per upstream rebuild.
/// - **Refused:** the schema changed after the pause and define would now
///   refuse the definition ([`ApplyError::ResumeRefused`]). Its
///   `capture_failure` takes the refusal ([`refused_resume_text`], the text
///   of a refused request), which clears the cause, so the next pass doesn't
///   try again. It stays paused. Nothing below it was paused, since its
///   target was never re-typed.
///
/// **The durable queue is `caused_by` plus `resume_requests`.** Each
/// transition is one transaction that moves a definition from the first to
/// the second (or out of both), so a crash leaves one of them and the next
/// pass goes on from it. Under the definition's lock, the step re-reads that
/// it is still frozen, still has no request and still has the same cause,
/// with the upstream still `live`: a concurrent operator `RESUME` (which
/// deletes the record) or a change of the record wins. Any other pause
/// reason replaces the record without a cause (`set_capture_failure`), so it
/// is never resumed here.
///
/// A definition's own failure is logged and doesn't stop the others. Errs
/// only when the candidates can't be read.
pub(crate) async fn resume_caused_definitions(
    client: &mut tokio_postgres::Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
) -> Result<(), tokio_postgres::Error> {
    let candidates: Vec<(i64, i64)> = client
        .query_typed(
            &caused_candidates_sql(),
            &[(&StoredStatus::Live.as_str(), Type::TEXT)],
        )
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1)))
        .collect();
    for (id, upstream) in candidates {
        if let Err(err) = resume_caused_definition(client, schema, floors, id, upstream).await {
            crate::instance_log::warn!(
                transform_id = id,
                upstream_id = upstream,
                error = %err,
                "a definition waiting on its upstream's resume couldn't be resumed; \
                 retrying next pass"
            );
        }
    }
    Ok(())
}

/// The frozen definitions with a cause and no resume request, as `(id,
/// cause)` in id order, whose cause has the status `$1`.
fn caused_candidates_sql() -> String {
    let frozen = [StoredStatus::Paused, StoredStatus::Quarantined]
        .map(|status| format!("'{}'", status.as_str()))
        .join(", ");
    format!(
        "select d.id, f.caused_by \
         from capture_failures f \
         join transform_definitions d on d.id = f.transform_id \
         join transform_definitions u on u.id = f.caused_by \
         where d.status in ({frozen}) and u.status = $1 \
           and not exists (select 1 from resume_requests r where r.transform_id = d.id) \
         order by d.id"
    )
}

/// [`resume_caused_definitions`] for definition `id`, paused with `upstream`
/// as its cause.
async fn resume_caused_definition(
    client: &mut tokio_postgres::Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    id: i64,
    upstream: i64,
) -> Result<(), ApplyError> {
    let txn = crate::fence::begin(client).await?;
    let row = txn
        .query_opt(
            "select source_table, split_part(target_table, '.', 2) \
             from transform_definitions where id = $1",
            &[&id],
        )
        .await?;
    let Some(row) = row else {
        return Ok(());
    };
    let source_table: String = row.get(0);
    let target: String = row.get(1);
    let Some((_, status)) = lock_frozen(&txn, "d.id", &id, &source_table).await? else {
        return Ok(());
    };
    // Re-read under the lock: an operator's `RESUME` that committed first
    // has deleted the record, a re-pause or a refusal has replaced it.
    let still_waiting: bool = txn
        .query_one(
            "select exists (select 1 from capture_failures f \
                            join transform_definitions u on u.id = f.caused_by \
                            where f.transform_id = $1 and f.caused_by = $2 and u.status = $3) \
                    and not exists (select 1 from resume_requests where transform_id = $1)",
            &[&id, &upstream, &StoredStatus::Live.as_str()],
        )
        .await?
        .get(0);
    if !status.is_frozen() || !still_waiting {
        return Ok(());
    }
    match resume_locked(
        &txn,
        schema,
        floors,
        &target,
        id,
        &source_table,
        status,
        false,
    )
    .await
    {
        Ok(ResumeStep::Resumed) => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                upstream_id = upstream,
                to = %StoredStatus::WaitingToBackfill.as_str(),
                "transform resumed once its upstream was live; re-parked for a fresh backfill"
            );
        }
        Ok(ResumeStep::Waiting(waiting_on)) => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                upstream_id = upstream,
                waiting_on = %waiting_on.name,
                "transform resume requested once its upstream was live; it waits for another \
                 upstream to be live"
            );
        }
        Ok(ResumeStep::Draining) => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                upstream_id = upstream,
                "transform resume requested once its upstream was live; it waits for the \
                 changes staged before an enum relabel or re-type to drain"
            );
        }
        Ok(ResumeStep::Retyping(copies)) => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                upstream_id = upstream,
                copies = ?copies,
                "transform resume requested once its upstream was live; the staging worker \
                 re-types its copies, then rebuilds it"
            );
        }
        Err(ApplyError::ResumeRefused { reason, .. }) => {
            // `resume_locked` refuses before it writes anything, so the
            // transaction, and the lock it holds, are still good for the
            // record that ends the wait.
            let columns: Vec<String> = Vec::new();
            let error = refused_resume_text(&reason);
            set_capture_failure(&*txn, id, &source_table, &columns, &error).await?;
            txn.commit().await?;
            crate::instance_log::warn!(
                transform_id = id,
                upstream_id = upstream,
                "a definition waiting on its upstream's resume was refused its own: {error}"
            );
        }
        Err(err) => return Err(err),
    }
    Ok(())
}

/// The staging worker's half of every resume [`resume_transform`] left
/// waiting on re-typed copies (`resume_requests`): run at the start of
/// each capture pass, before it reads the catalog, so a resume it completes
/// is `waiting_to_backfill` in that pass's snapshot.
///
/// For each request, in id order, it first waits for the definition's
/// upstreams: while one isn't `live` ([`upstream_not_live`]) it
/// leaves the request, rewriting the `capture_failure` only when the
/// upstream it names changes ([`rewrite_waiting`]). It leaves the request
/// too while a change staged before the enum relabel or re-type the
/// definition was paused for is pending ([`relabel_changes_pending`]), so a
/// re-type that deletes a key's rows waits for it. Then it re-validates the
/// definition (a schema changed since the `RESUME` is caught here too), and
/// runs
/// [`crate::defs::copies::retype_statements`], one table per transaction,
/// under a [`RETYPE_LOCK_TIMEOUT`] `lock_timeout`, and then completes the
/// resume in one transaction through [`resume_locked`], which deletes the
/// request. Each step is idempotent: a copy already re-typed isn't re-typed
/// again, so a crash anywhere leaves the request for the next pass.
///
/// - A table whose lock it can't get within the timeout is left for the next
///   pass, the request kept: re-typing takes `ACCESS EXCLUSIVE`, which every
///   reader of the target waits behind while it is queued. So is one whose
///   re-type fails any other transient way ([`is_transient_error`]: a
///   deadlock, a serialization failure, a cancelled statement, a lost
///   connection), which says nothing about whether its values convert. Each
///   such retry rewrites the `resuming: ...` text with the last error
///   ([`record_transient_retry`]). A statement cancelled by a
///   `statement_timeout` (57014) is also counted, and the
///   [`RETYPE_TIMEOUT_CANCEL_LIMIT`]th ends the request
///   ([`retype_cancelled_error`]): Trellis honours the operator's timeout
///   and doesn't retry a rewrite it can't finish forever.
/// - A re-validation that now fails, or a re-type that fails (a value the
///   new type can't hold, a view on the column), ends the request: the
///   definition stays paused, its `capture_failure` says why, and the next
///   `RESUME` tries again. The failing table's copies keep their types;
///   another table's, re-typed before it in its own transaction, keep their
///   new ones, which the definition, still paused, never reads, and which
///   the next resume finds current. The target keeps its rows: for values
///   that can't be converted, the message names `DROP TRANSFORM` and define
///   again as the repair ([`retype_failed_error`]).
/// - The transaction that re-types the definition's target also records
///   which of its columns it re-typed ([`record_retype_causes`]), so the
///   pass's pause of a definition chained off the target names this resume
///   as its cause.
///
/// A request's own failure is logged and doesn't stop the others. Errs only
/// when the requests can't be read.
pub(crate) async fn finish_requested_resumes(
    client: &mut tokio_postgres::Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
) -> Result<(), tokio_postgres::Error> {
    let ids: Vec<i64> = client
        .query_typed(
            "select transform_id from resume_requests order by transform_id",
            &[],
        )
        .await?
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    for id in ids {
        if let Err(err) = finish_requested_resume(client, schema, floors, id).await {
            crate::instance_log::warn!(
                transform_id = id,
                error = %err,
                "a requested resume couldn't be finished; retrying next pass"
            );
        }
    }
    Ok(())
}

/// [`finish_requested_resumes`] for definition `id`.
async fn finish_requested_resume(
    client: &mut tokio_postgres::Client,
    schema: &str,
    floors: &crate::defs::floor::Floors,
    id: i64,
) -> Result<(), ApplyError> {
    // What to re-type, read with the re-validation in one snapshot.
    let (source_table, target, statements, retrying) = {
        let mut txn = crate::fence::begin(client).await?;
        let row = txn
            .query_opt(
                "select source_table, split_part(target_table, '.', 2), status \
                 from transform_definitions where id = $1",
                &[&id],
            )
            .await?;
        let frozen = row.as_ref().is_some_and(|row| {
            StoredStatus::from_persisted(row.get(2)).is_some_and(StoredStatus::is_frozen)
        });
        let Some(row) = row.filter(|_| frozen) else {
            // Dropped, or resumed some other way: nothing waits on this.
            txn.execute(
                "delete from resume_requests where transform_id = $1",
                &[&id],
            )
            .await?;
            txn.commit().await?;
            return Ok(());
        };
        let source_table: String = row.get(0);
        let target: String = row.get(1);
        let Some(definition) = catalog::definition_by_id_in(&*txn, floors, id).await? else {
            return Ok(());
        };
        // Nothing is re-validated or re-typed until every upstream is
        // live: its re-type may change the types this definition's copies
        // take from it. Nor while the changes staged before an enum change
        // still drain ([`relabel_changes_pending`]): a re-type to another
        // enum deletes a key's rows, which only the resume's rebuild writes
        // back, so the target keeps them until the resume goes on to it. The
        // request keeps its `resuming: waiting ...` text.
        match resume_hold(&txn, id, &source_table).await? {
            Some(Hold::Upstream(upstream)) => {
                let error = waiting_failure(&upstream);
                let current: Option<String> = txn
                    .query_opt(
                        "select error from capture_failures where transform_id = $1",
                        &[&id],
                    )
                    .await?
                    .map(|row| row.get(0));
                drop(txn);
                if current.as_deref() != Some(error.as_str()) {
                    rewrite_waiting(client, id, &source_table, &upstream, &error).await?;
                }
                return Ok(());
            }
            Some(Hold::Draining) => return Ok(()),
            None => {}
        }
        // A 1-1 target's ledger is checked here too, before anything is
        // re-typed under `ACCESS EXCLUSIVE` that `resume_locked` would then
        // refuse. It re-validates the definition as `resume_locked`'s
        // re-keying leaves it (a 1-1 target re-keyed to its source's key,
        // and a key that changed while it was paused), which it undoes
        // here: `resume_locked` re-keys it under the definition's row lock.
        let checked = {
            let rekeyed = txn.savepoint("resume_precheck").await?;
            let checked = rekey_and_revalidate(&rekeyed, schema, floors, &definition).await;
            rekeyed.rollback().await?;
            checked
        };
        match checked {
            Ok(_) => {}
            Err(err) if err.is_database_failure() => {
                return Err(err.into());
            }
            Err(reason) => {
                drop(txn);
                end_request(client, id, &source_table, &refused_resume_text(&reason)).await?;
                return Ok(());
            }
        }
        let states = crate::defs::copies::resume_states(&*txn, schema, &definition).await?;
        let retrying = retyping_failure(&source_table, states.iter().filter(|s| s.drifted()));
        // Each table's statements, with the columns of the definition's
        // target they re-type: what a definition chained off the target
        // reads.
        let mut by_table: std::collections::BTreeMap<String, Vec<crate::defs::copies::CopyState>> =
            std::collections::BTreeMap::new();
        for state in states {
            by_table
                .entry(state.copy.table.clone())
                .or_default()
                .push(state);
        }
        let mut statements: Vec<(String, Vec<String>, Vec<RetypedColumn>)> = Vec::new();
        for states in by_table.into_values() {
            let columns: Vec<RetypedColumn> = states
                .iter()
                .filter(|s| s.drifted() && s.copy.table_name == definition.target_table)
                .map(|s| RetypedColumn {
                    table: s.copy.table_name.clone(),
                    column: s.copy.column.clone(),
                    old_type: s.copy_type.display.clone(),
                    new_type: s.live_type.display.clone(),
                    new_type_oid: s.live_type.oid,
                })
                .collect();
            for (sql, labels) in crate::defs::copies::retype_statements(&states) {
                statements.push((sql, labels, columns.clone()));
            }
        }
        txn.commit().await?;
        (source_table, target, statements, retrying)
    };

    let mut retyped: Vec<String> = Vec::new();
    for (sql, labels, columns) in statements {
        let txn = crate::fence::begin(client).await?;
        crate::locks::set_local_lock_timeout(&*txn, RETYPE_LOCK_TIMEOUT).await?;
        let retyped_now = async {
            lock_column_readers(&txn, floors, &columns).await?;
            txn.batch_execute(&sql).await?;
            record_retype_causes(&txn, id, &columns).await?;
            pause_refused_readers(&txn, floors, schema, &columns).await
        }
        .await;
        match retyped_now {
            Ok(()) => {
                txn.commit().await?;
                crate::instance_log::info!(transform_id = id, copies = ?labels, "re-typed copies for a resume");
                retyped.extend(labels);
            }
            Err(err) if is_transient_error(&err) => {
                drop(txn);
                crate::instance_log::info!(
                    transform_id = id,
                    copies = ?labels,
                    error = %err,
                    "re-typing copies for a resume failed transiently (its table's lock, say); \
                     retrying next pass"
                );
                let retry = TransientRetry {
                    target: &target,
                    labels: &labels,
                    retyped: &retyped,
                    retrying: &retrying,
                    error: &err
                        .as_db_error()
                        .map(|db| db.message().to_string())
                        .unwrap_or_else(|| err.to_string()),
                    timeout_cancel: is_timeout_cancel(err.code()),
                };
                record_transient_retry(client, id, &source_table, &retry).await?;
                return Ok(());
            }
            Err(err) => {
                txn.rollback().await?;
                end_request(
                    client,
                    id,
                    &source_table,
                    &retype_failed_error(
                        &target,
                        &labels,
                        &err.as_db_error()
                            .map(ToString::to_string)
                            .unwrap_or_else(|| err.to_string()),
                        &retyped,
                    ),
                )
                .await?;
                return Ok(());
            }
        }
    }

    let txn = crate::fence::begin(client).await?;
    let Some((locked, status)) = lock_frozen(&txn, "d.id", &id, &source_table).await? else {
        return Ok(());
    };
    let requested: bool = txn
        .query_one(
            "select exists (select 1 from resume_requests where transform_id = $1)",
            &[&locked],
        )
        .await?
        .get(0);
    if !status.is_frozen() || !requested {
        return Ok(());
    }
    match resume_locked(
        &txn,
        schema,
        floors,
        &target,
        id,
        &source_table,
        status,
        true,
    )
    .await
    {
        Ok(ResumeStep::Resumed) => {
            txn.commit().await?;
            crate::instance_log::info!(
                transform = %target,
                to = %StoredStatus::WaitingToBackfill.as_str(),
                "transform resumed once its copies were re-typed; re-parked for a fresh backfill"
            );
        }
        // A copy drifted again since, or an upstream stopped being live:
        // the next pass re-types it, or waits.
        Ok(ResumeStep::Retyping(_) | ResumeStep::Waiting(_) | ResumeStep::Draining) => {}
        Err(ApplyError::ResumeRefused { reason, .. }) => {
            drop(txn);
            end_request(client, id, &source_table, &refused_resume_text(&reason)).await?;
        }
        Err(err) => return Err(err),
    }
    Ok(())
}

/// What a resume the staging worker refused records for the operator
/// ([`end_request`]): define's own refusal is fixed in the schema, a refusal
/// only a resume makes ([`catalog::CatalogError::is_define_refusal`]) by
/// dropping the definition and defining it again.
fn refused_resume_text(reason: &catalog::CatalogError) -> String {
    if reason.is_define_refusal() {
        format!(
            "the resume was refused: define would refuse the definition as the schema stands \
             now: {reason}. Fix that and resume it again, or drop the definition and define it \
             again"
        )
    } else {
        format!("the resume was refused: {reason}")
    }
}

/// A column of a definition's target that its resume re-types
/// ([`finish_requested_resume`]), from `old_type` to `new_type`
/// (`format_type`): a definition chained off the target that reads it may
/// pause for it.
#[derive(Debug, Clone)]
struct RetypedColumn {
    /// The target, `schema.table`.
    table: String,
    column: String,
    old_type: String,
    new_type: String,
    /// `new_type`'s OID, which the capture pass compares the column's type
    /// with.
    new_type_oid: u32,
}

/// Records, in the re-type's own transaction, that definition `id`'s resume
/// re-typed `columns` of its target (`retype_causes`), replacing an earlier
/// re-type's record of the same column. The capture pass then records `id`
/// as the cause on the pause of each definition chained off the target
/// that the re-type pauses
/// (`staging::schema_change::pause_readers_of_retyped`), and names this
/// resume in its `capture_failure`. Also deletes the records of a
/// definition that's gone. Takes no lock on any definition's row (see
/// the `retype_causes` table's migration).
async fn record_retype_causes(
    txn: &Transaction<'_>,
    id: i64,
    columns: &[RetypedColumn],
) -> Result<(), tokio_postgres::Error> {
    if columns.is_empty() {
        return Ok(());
    }
    txn.execute(
        "delete from retype_causes r where not exists \
         (select 1 from transform_definitions d where d.id = r.transform_id)",
        &[],
    )
    .await?;
    for c in columns {
        txn.execute(
            "insert into retype_causes \
                 (table_name, column_name, transform_id, old_type, new_type, new_type_oid) \
             values ($1, $2, $3, $4, $5, $6::int8) \
             on conflict (table_name, column_name) do update \
             set transform_id = excluded.transform_id, old_type = excluded.old_type, \
                 new_type = excluded.new_type, new_type_oid = excluded.new_type_oid, \
                 retyped_at = now()",
            &[
                &c.table,
                &c.column,
                &id,
                &c.old_type,
                &c.new_type,
                &i64::from(c.new_type_oid),
            ],
        )
        .await?;
    }
    Ok(())
}

/// Locks the definition row of every definition that reads one of
/// `columns` (`for no key update`, in id order), before the re-type takes
/// `ACCESS EXCLUSIVE` on the target: [`pause_refused_readers`] may pause
/// any of them once the re-type ran. A definition's row comes before a
/// table lock, as elsewhere (a build's start and an `ALTER TRANSFORM` lock
/// the definition row and then read or re-type a table), so a
/// transaction holding a reader's row and reading the target never waits
/// on a re-type that waits on it. The wait for a row ends at the re-type's
/// `lock_timeout` with nothing held on the target, and the pass retries.
/// Locking the valid readers too keeps one of them from being edited (an
/// `ALTER TRANSFORM` adding a `SUM`) against the old type while the re-type
/// commits.
async fn lock_column_readers(
    txn: &Transaction<'_>,
    floors: &crate::defs::floor::Floors,
    columns: &[RetypedColumn],
) -> Result<(), tokio_postgres::Error> {
    let Some(first) = columns.first() else {
        return Ok(());
    };
    let upstream = first.table.rsplit('.').next().unwrap_or(&first.table);
    let names: Vec<String> = columns.iter().map(|c| c.column.clone()).collect();
    let ids: Vec<i64> = catalog::column_readers(txn, floors, upstream, &names)
        .await?
        .into_iter()
        .map(|(id, _)| id)
        .collect();
    if !ids.is_empty() {
        txn.execute(
            "select 1 from transform_definitions where id = any($1) order by id \
             for no key update",
            &[&ids],
        )
        .await?;
    }
    Ok(())
}

/// Pauses, in the re-type's own transaction, each definition that reads one
/// of `columns` (re-typed by a definition's resume) and that define would
/// now refuse, recording the refusal as its `capture_failure`. Their
/// rows are locked before the re-type ([`lock_column_readers`]). It
/// has no cause: the resume of the definition that re-typed the column
/// doesn't release it, and its own resume refuses until the operator
/// redefines it. A reader that stays valid is left to the cause mechanism
/// ([`record_retype_causes`]).
async fn pause_refused_readers(
    txn: &Transaction<'_>,
    floors: &crate::defs::floor::Floors,
    schema: &str,
    columns: &[RetypedColumn],
) -> Result<(), tokio_postgres::Error> {
    let Some(first) = columns.first() else {
        return Ok(());
    };
    let upstream = first.table.rsplit('.').next().unwrap_or(&first.table);
    let names: Vec<String> = columns.iter().map(|c| c.column.clone()).collect();
    let refused = catalog::refused_readers(txn, floors, schema, upstream, &names).await?;
    for reader in refused {
        let retyped: Vec<String> = columns
            .iter()
            .map(|c| {
                format!(
                    "{}.{} from {} to {}",
                    c.table, c.column, c.old_type, c.new_type
                )
            })
            .collect();
        let error = format!(
            "{}. A resume of {} re-typed {}. A resume re-validates the definition as define \
             would, and refuses until that is fixed. Fix it, then resume the definition to \
             rebuild it, or drop the definition and define it again",
            reader.reason,
            first.table,
            retyped.join(", "),
        );
        let reason =
            super::pause_message::PauseReason::capture_of(&first.table, names.clone(), error);
        match crate::defs::lifecycle::pause(txn, reader.id, &reason).await {
            Ok(_) => {}
            Err(err) => {
                if let Ok(err) = err.into_db_error() {
                    return Err(err);
                }
            }
        }
    }
    Ok(())
}

/// The `capture_failure` of a definition (bare target `target`) whose
/// resume couldn't re-type `labels` (`error`, Postgres's) after it re-typed
/// `retyped`. The definition stays paused and its target keeps its rows:
/// when a value can't be converted, the repair is to
/// drop the definition and define it again, which builds the target from
/// empty. Trellis doesn't empty the target itself, because the application
/// reads it.
fn retype_failed_error(target: &str, labels: &[String], error: &str, retyped: &[String]) -> String {
    // The error can spell out the value that couldn't be converted.
    let error = cap_message(error);
    // Each table is re-typed in its own transaction, so the copies of a
    // table re-typed before this one keep their new types; the next resume
    // finds them current.
    let kept = if retyped.is_empty() {
        String::new()
    } else {
        format!(" ({} were re-typed already)", retyped.join(", "))
    };
    format!(
        "the resume couldn't re-type Trellis's columns {} to the types define would give them \
         now: {error}. They keep their types{kept}, the target keeps its rows, and the definition \
         stays paused. If the cause can be removed (a view on the column, say), remove it and \
         resume the definition again. If the values can't be converted, DROP TRANSFORM {target} \
         and define it again, which builds the target from empty: Trellis doesn't empty a \
         target on its own, since the application reads it",
        labels.join(", "),
    )
}

/// How many times one resume request's re-type may be cancelled by a
/// `statement_timeout` (SQLSTATE 57014) before the request ends.
/// Trellis honours the operator's `statement_timeout` and sets none of its
/// own, so a rewrite that outlasts it is cancelled and retried on the next
/// capture pass, blocking the target's readers for up to the timeout each
/// time; the request ends after this many cancellations
/// (`resume_requests.timeout_cancels`).
pub(crate) const RETYPE_TIMEOUT_CANCEL_LIMIT: i32 = 3;

/// Whether a re-type that failed with `code` was cancelled by a
/// `statement_timeout`: `QUERY_CANCELED` (57014) alone counts toward
/// [`RETYPE_TIMEOUT_CANCEL_LIMIT`]. The other transient errors keep their
/// retry on the next pass without a count: a lock timeout (`55P03`) never
/// held the lock, and a lost connection says nothing about the rewrite.
fn is_timeout_cancel(code: Option<&tokio_postgres::error::SqlState>) -> bool {
    code == Some(&tokio_postgres::error::SqlState::QUERY_CANCELED)
}

/// One transient failure of a resume's re-type of `labels`
/// ([`finish_requested_resume`]), for [`record_transient_retry`].
struct TransientRetry<'a> {
    /// The definition's bare target.
    target: &'a str,
    /// The copies the failed statement re-types.
    labels: &'a [String],
    /// The copies of earlier tables, already re-typed.
    retyped: &'a [String],
    /// The `resuming: ...` columns and text, as the request recorded them.
    retrying: &'a (Vec<String>, String),
    /// Postgres's message for the failure.
    error: &'a str,
    /// Whether it was a cancelled statement ([`is_timeout_cancel`]).
    timeout_cancel: bool,
}

/// Records a transient failure of definition `id`'s re-type, in one
/// transaction locked as [`end_request`] locks: the definition's
/// `capture_failure` gets the last error, and, for a cancelled statement,
/// the attempt count, with `resume_requests.timeout_cancels` counting it. The
/// [`RETYPE_TIMEOUT_CANCEL_LIMIT`]th cancellation ends the request instead
/// ([`retype_cancelled_error`]). Does nothing if the request is gone by
/// then: a `RESUME` completed it, or the definition was dropped, and must
/// not get a stale record or a count.
async fn record_transient_retry(
    client: &mut tokio_postgres::Client,
    id: i64,
    source_table: &str,
    retry: &TransientRetry<'_>,
) -> Result<(), ApplyError> {
    let txn = crate::fence::begin(client).await?;
    if lock_frozen(&txn, "d.id", &id, source_table)
        .await?
        .is_none()
    {
        return Ok(());
    }
    let cancels: Option<i32> = if retry.timeout_cancel {
        txn.query_opt(
            "update resume_requests set timeout_cancels = timeout_cancels + 1 \
             where transform_id = $1 returning timeout_cancels",
            &[&id],
        )
        .await?
        .map(|row| row.get(0))
    } else {
        txn.query_opt(
            "select timeout_cancels from resume_requests where transform_id = $1",
            &[&id],
        )
        .await?
        .map(|row| row.get(0))
    };
    let Some(cancels) = cancels else {
        return Ok(());
    };
    let (columns, resuming) = retry.retrying;
    if retry.timeout_cancel && cancels >= RETYPE_TIMEOUT_CANCEL_LIMIT {
        txn.execute(
            "delete from resume_requests where transform_id = $1",
            &[&id],
        )
        .await?;
        let ended = retype_cancelled_error(retry);
        set_capture_failure(&*txn, id, source_table, &[], &ended).await?;
        txn.commit().await?;
        crate::instance_log::warn!(transform_id = id, "a requested resume ended: {ended}");
        return Ok(());
    }
    let attempt = if retry.timeout_cancel {
        format!("attempt {cancels} of {RETYPE_TIMEOUT_CANCEL_LIMIT}, last error")
    } else {
        "last error".to_string()
    };
    let text = format!(
        "{resuming}. The last re-type failed ({attempt}: {}); the staging worker \
         tries again on its next pass",
        retry.error
    );
    set_capture_failure(&*txn, id, source_table, columns, &text).await?;
    txn.commit().await?;
    Ok(())
}

/// The `capture_failure` of a definition whose resume's re-type of
/// `retry.labels` was cancelled [`RETYPE_TIMEOUT_CANCEL_LIMIT`] times by a
/// `statement_timeout`. The definition stays paused, the copies keep
/// their types and the target its rows. Both remedies are named: raise the
/// timeout, restart Trellis and resume again, or drop the definition and
/// define it again, which isn't subject to the re-type rewrite.
///
/// The restart is part of the first remedy: a `statement_timeout` set on a
/// role or database reaches only connections opened after it, and the
/// staging worker re-types on its long-lived producer session
/// (`staging::session::ProducerSession`). A `pg_cancel_backend` of the
/// re-type is a 57014 too, so the message says "cancelled" and quotes
/// Postgres's reason for the last one.
fn retype_cancelled_error(retry: &TransientRetry<'_>) -> String {
    let kept = if retry.retyped.is_empty() {
        String::new()
    } else {
        format!(" ({} were re-typed already)", retry.retyped.join(", "))
    };
    let target = retry.target;
    format!(
        "the resume couldn't re-type Trellis's columns {} of the target table {target}: the \
         re-type was cancelled {RETYPE_TIMEOUT_CANCEL_LIMIT} times, by a statement_timeout \
         on Trellis's role or database or a cancel request (last: {}). Trellis honours the \
         timeout. They keep their types{kept}, the target keeps its rows, and the definition \
         stays paused. Raise statement_timeout for Trellis's role or database, restart \
         Trellis so its staging worker connects with the new value (a role or database \
         setting reaches only new connections), and resume the definition again, and the \
         re-type can finish. Or DROP TRANSFORM {target} and define it again, which builds the \
         target from empty and isn't subject to the re-type rewrite",
        retry.labels.join(", "),
        retry.error,
    )
}

/// Rewrites the `capture_failure` of definition `id`, whose resume request
/// waits for an upstream, to `error`, naming the upstream it waits for now,
/// in a transaction of its own. Locked as [`end_request`] locks, and
/// does nothing if the request is gone by then: an operator's `PAUSE`
/// withdrew it (`defs::lifecycle::pause_transform`), and its text stands.
async fn rewrite_waiting(
    client: &mut tokio_postgres::Client,
    id: i64,
    source_table: &str,
    upstream: &Upstream,
    error: &str,
) -> Result<(), ApplyError> {
    let txn = crate::fence::begin(client).await?;
    if lock_frozen(&txn, "d.id", &id, source_table)
        .await?
        .is_none()
    {
        return Ok(());
    }
    let requested: bool = txn
        .query_one(
            "select exists (select 1 from resume_requests where transform_id = $1)",
            &[&id],
        )
        .await?
        .get(0);
    if requested {
        let columns: Vec<String> = Vec::new();
        set_capture_failure(&*txn, id, &upstream.table, &columns, error).await?;
        txn.commit().await?;
    }
    Ok(())
}

/// Ends definition `id`'s resume request without resuming it, in a
/// transaction of its own: it stays paused, with `error` as its
/// `capture_failure`. Locked as a resume locks ([`lock_frozen`]: the fence
/// bump first, then the definition's row), so it serializes with a
/// `RESUME` or a drop of the same definition. Does nothing if the request
/// is gone by then: a `RESUME` completed it (the definition is no longer
/// paused, and must not get a record), or the definition was dropped.
async fn end_request(
    client: &mut tokio_postgres::Client,
    id: i64,
    source_table: &str,
    error: &str,
) -> Result<(), ApplyError> {
    let txn = crate::fence::begin(client).await?;
    if lock_frozen(&txn, "d.id", &id, source_table)
        .await?
        .is_none()
    {
        return Ok(());
    }
    let ended = txn
        .execute(
            "delete from resume_requests where transform_id = $1",
            &[&id],
        )
        .await?
        == 1;
    if !ended {
        return Ok(());
    }
    let columns: Vec<String> = Vec::new();
    set_capture_failure(&*txn, id, source_table, &columns, error).await?;
    txn.commit().await?;
    crate::instance_log::warn!(transform_id = id, "a requested resume ended: {error}");
    Ok(())
}

// ---------------------------------------------------------------------
// Release
// ---------------------------------------------------------------------

/// Operator-driven release ([`crate::app::Trellis::release_key`]), one
/// transaction: stages one image-less `Recompute` of `(src_table, key)` into
/// the active batch, then deletes the key's `poison_held` row, its marker,
/// and its death counter for the definition whose bare target is `transform`
/// (whole-key poison is per transform, and so is its release). Another
/// definition holding the same key keeps holding it. If the key's cause is
/// still there, the `Recompute` fails like the change before it did, and the
/// key is poisoned again once it reaches [`DEFAULT_DEATH_THRESHOLD`].
///
/// The `Recompute` reaches every reader of the key's table, not only
/// `transform`: one that doesn't hold the key re-derives it from the live
/// row, which is idempotent, and one that does parks it, as it parks every
/// change to a key it holds.
///
/// The parked changes are discarded, not replayed. A replayed CDC row would carry
/// the releaser's `row_txid`, not its source transaction's, and a ledger target
/// decides whether a change is already counted by that id (ADR-0002 I2), so a
/// replay could regress an entry a later Re-derive already moved past. The
/// `Recompute` re-derives the key from its current row instead, on every target
/// that reads it. It carries what the parked changes told a reader beyond the
/// current row, which every park merged into the key's one held row ([`HeldKey`]):
///
/// - the earliest parked change's pre-image (a recompute's own hint, or a
///   CDC change's old image) as its prior image, the state readers last saw;
/// - the parked changes' earliest `origin_lsn` (unknown if any is) and
///   `src_changed`, and their deepest `hop_gen` (0 if any is a source
///   change), so the key's band stays blocked until the release drains.
///
/// A key marked poisoned with nothing parked is re-derived the same way,
/// with no prior image and an unknown origin.
///
/// **Concurrency.** Three things write a definition's held keys: a drain
/// page parks a change for one ([`park_batch_contribution`]), an eviction
/// poisons one ([`isolate_and_evict`], a build chunk's [`evict_build_key`]),
/// and a resume or drop deletes them all. The release serializes with each:
///
/// - its first lock is a bump of the version fence of the key's
///   table, the canonical name the drain fences its pages on. It waits for
///   every page holding the fence, so a page that parked a change for the
///   key has committed, and the reads below see its row (ADR-0002 I1). A
///   page that read the fence before the release and applies after it
///   misses the fence and computes again, finding the key no longer held,
///   and one that read the key as held but the fence after the release parks
///   nothing ([`park_batch_contribution`] parks only while the key's
///   `poison` row is there). So no page can park a change for the key after
///   the release has deleted its rows, which would leave a held row no
///   release names, blocking every watermark token (`converge`'s condition
///   4);
/// - it then takes the definition's row `for no key update`, the lock an
///   eviction takes before it poisons a key (`evict_for`, and a build
///   chunk's `for update`), and that a resume's `for update` and a drop's
///   delete conflict with. The key's rows are read only after it: an
///   eviction that committed first is released with the rest, and a resume
///   or drop that committed first leaves nothing held, so the release
///   refuses ([`ApplyError::KeyNotHeld`]) or finds no definition
///   ([`ApplyError::TransformNotFound`]). An eviction whose isolation
///   charged the key before the release but that locks the definition after
///   it re-reads the key's death counter, which the release deleted, and
///   poisons nothing ([`still_charged_to_threshold`]). A key that
///   fails again is charged from 1 again.
///
/// Neither lock is held while a page waits on one of the release's, since a
/// page takes its fences before any other lock: the release takes the
/// fence, then the definition row, the order a page takes them in.
///
/// `src_table` may be either spelling of the table, and `key` is the
/// key text [`crate::app::Trellis::sample_quarantined`] reports. Errors with
/// [`ApplyError::TransformNotFound`] for an unknown `transform`, and with
/// [`ApplyError::KeyNotHeld`], changing nothing, when the transform holds no
/// such key. A first lock that waits out the session's `lock_timeout` is
/// [`ApplyError::ReleaseLockTimeout`], also changing nothing: retryable.
/// Returns how many held rows it deleted: 1 for a key with parked changes,
/// 0 for one only marked poisoned (one more for a key also held
/// under its other spelling).
pub async fn release_key(
    pool: &Pool,
    transform: &str,
    src_table: &str,
    key: &str,
) -> Result<usize, ApplyError> {
    // Either spelling of the transform's name; the release is keyed by the
    // bare suffix.
    let bare = {
        let client = pool.get().await?;
        catalog::bare_target_name(&**client, transform).await?
    };
    let Some(bare) = bare else {
        return Err(ApplyError::TransformNotFound {
            transform: transform.to_string(),
        });
    };
    release_key_as(pool, &bare, src_table, key, None).await
}

/// The automatic retry's release of one held key ([`retry_held_keys`]):
/// [`release_key`], provided the key is still held under the
/// `poisoned_at` the pass judged it due by. A key poisoned again since
/// (an operator released it and it failed back in, or another staging
/// worker's pass retried it first) has a later `poisoned_at` and so a later
/// due time: it is left held, [`ApplyError::KeyNotHeld`], rather than retried
/// ahead of its backoff. Read under the definition's row lock, which every
/// eviction takes before it poisons a key.
pub async fn retry_held_key(
    pool: &Pool,
    transform: &str,
    src_table: &str,
    key: &str,
    poisoned_at: SystemTime,
) -> Result<usize, ApplyError> {
    release_key_as(pool, transform, src_table, key, Some(poisoned_at)).await
}

/// [`release_key`], or, with `retry` (the `poisoned_at` of
/// [`retry_held_key`]), the release of the automatic retry. A retry carries
/// the key's attempt count through the release: it writes the key's death
/// counter one below the death threshold, with the count plus one, so the
/// key is poisoned again on its first failure ([`still_charged_to_threshold`]
/// and [`partition_by_threshold`] read the counter), and the new
/// `poison` row keeps the count ([`evict_key`]) for the longer backoff. An
/// operator's release deletes the counter, count included.
async fn release_key_as(
    pool: &Pool,
    transform: &str,
    src_table: &str,
    key: &str,
    retry: Option<SystemTime>,
) -> Result<usize, ApplyError> {
    // Quarantine's tables are keyed canonically, but an operator may hand
    // this either spelling of a source. Matching both keeps the release
    // total: a partial one would leave orphaned parked work `converge`
    // gates on forever. The `Recompute` is staged under the first held
    // row's own stored `src_table`, so a held row keyed raw goes back onto
    // the ring as it left it.
    let names = canonical_and_raw(pool, src_table).await?;
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    // The first lock after that: see the doc comment's "Concurrency". `names[0]`
    // is the canonical name, the one a page's fence read set keys the
    // table's changes on. A name that resolves to no table bumps a fence no
    // page reads, and the release then refuses and rolls it back.
    // A page that holds the fence past the lock timeout makes the release
    // give up: name that wait, retryable, rather than return a raw
    // `55P03`. The bump never landed, and dropping `txn` rolls it back.
    if let Err(err) = super::build::bump_version_fence(&*txn, &names[0]).await {
        if crate::locks::is_lock_not_available(&err) {
            return Err(ApplyError::ReleaseLockTimeout {
                transform: transform.to_string(),
                src_table: src_table.to_string(),
                key: key.to_string(),
            });
        }
        return Err(err.into());
    }
    let transform_id: i64 = txn
        .query_opt(
            "select id from transform_definitions where split_part(target_table, '.', 2) = $1 \
             for no key update",
            &[&transform],
        )
        .await?
        .ok_or_else(|| ApplyError::TransformNotFound {
            transform: transform.to_string(),
        })?
        .get(0);

    if let Some(poisoned_at) = retry {
        let still_due = txn
            .query_opt(
                "select 1 from poison \
                 where transform_id = $3 and src_table = any($1::text[]) and key = $2 \
                   and poisoned_at = $4",
                &[&names, &key, &transform_id, &poisoned_at],
            )
            .await?
            .is_some();
        if !still_due {
            // Dropping `txn` rolls the fence bump back.
            return Err(ApplyError::KeyNotHeld {
                transform: transform.to_string(),
                src_table: src_table.to_string(),
                key: key.to_string(),
            });
        }
    }

    // A held row of a 1-1 `JOIN`'s `FROM` table is re-derived here, under
    // its `J` lock, before its rows are deleted.
    if let Some(definition) =
        catalog::definition_by_id_in(&*txn, pool.floors(), transform_id).await?
    {
        super::join_one_to_one::held::release(&txn, pool, &definition, transform, &names[0], key)
            .await?;
    }
    let marked = txn
        .query(
            "delete from poison \
             where transform_id = $3 and src_table = any($1::text[]) and key = $2 \
             returning src_table, retry_attempts",
            &[&names, &key, &transform_id],
        )
        .await?;
    let held = txn
        .query(
            "delete from poison_held \
             where transform_id = $3 and src_table = any($1::text[]) and key = $2 \
             returning src_table, seg_seq, old_image::text, origin_lsn, src_changed, hop_gen, \
                       agg_groups",
            &[&names, &key, &transform_id],
        )
        .await?;
    if marked.is_empty() && held.is_empty() {
        // Dropping `txn` rolls the fence bump back.
        return Err(ApplyError::KeyNotHeld {
            transform: transform.to_string(),
            src_table: src_table.to_string(),
            key: key.to_string(),
        });
    }
    // One held row per spelling the key was parked under, merged as
    // a park would have merged them under one.
    let merged = held
        .iter()
        .map(|row| {
            HeldKey::parked(
                row.get(0),
                row.get(1),
                row.get(2),
                row.get(3),
                row.get(4),
                row.get(5),
            )
        })
        .reduce(HeldKey::merge);
    let staged = match merged {
        Some(merged) => merged.recompute(key),
        None => StagedChange::Recompute {
            src_table: marked[0].get(0),
            key: key.to_string(),
            hop_gen: 0,
            src_changed: None,
            prior_image: None,
            origin_lsn: None,
        },
    };
    append::append(&txn, std::slice::from_ref(&staged)).await?;

    // On a group-basis aggregate the release recomputes every group
    // the key could owe: those its parked changes named, and its current
    // row's. The parked changes are discarded. The version fence above keeps
    // every page of the source out until this commits, and the groups are
    // locked after it, the order a page takes them in.
    let definition = catalog::definition_by_id_in(&*txn, pool.floors(), transform_id).await?;
    if let Some(definition) = &definition {
        let groups: Vec<String> = held
            .iter()
            .flat_map(|row| row.get::<_, Option<Vec<String>>>(6).unwrap_or_default())
            .collect();
        // On a `JOIN`, the cells of the key's side, carried into `T`
        // under the `J` locks.
        if !super::group_basis::release(&txn, pool.schema(), definition, &groups, key).await? {
            super::join::release(&txn, pool.schema(), definition, &names[0], &groups, key).await?;
        }
    }

    txn.execute(
        "delete from key_deaths \
         where transform_id = $3 and src_table = any($1::text[]) and key = $2",
        &[&names, &key, &transform_id],
    )
    .await?;
    if retry.is_some() {
        let attempts = marked
            .iter()
            .map(|row| row.get::<_, i32>(1))
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        txn.execute(
            "insert into key_deaths (transform_id, src_table, key, deaths, retry_attempts) \
             values ($1, $2, $3, $4, $5)",
            &[
                &transform_id,
                &names[0],
                &key,
                &(DEFAULT_DEATH_THRESHOLD - 1).max(0),
                &attempts,
            ],
        )
        .await?;
    }

    #[cfg(any(test, feature = "test-util"))]
    super::interleave::pause_at(
        &*txn,
        super::interleave::PausePoint::BeforeReleaseCommit,
        &names[0],
    )
    .await?;
    txn.commit().await?;
    crate::instance_log::info!(
        transform,
        src_table = %names[0],
        key,
        held_rows = held.len(),
        "released a held key; a recompute re-derives it from its current row"
    );
    Ok(held.len())
}

/// Releases the keys the capture pass asked for when it followed a renamed
/// type (`capture::baseline::follow_renamed_types`): for each
/// `retype_releases` row, every key its definition holds whose failure had
/// the row's SQLSTATE (`42704`, a cast by the type's old name), each
/// through [`release_key`], so its parked work is applied again. A key held
/// for any other failure stays held, and so does one whose failure Trellis
/// recorded no SQLSTATE for.
///
/// The staging worker runs it after each capture pass, so a release the
/// pass's transaction asked for is made even if the worker stopped in
/// between. A row is kept, and its release run again after each pass, for
/// [`RETYPE_RELEASE_WINDOW`] after the pass asked for it: a drain that
/// reproduced a key's failure before the rename was followed can commit the key's
/// eviction after this read the keys held, and the next pass's release
/// finds it. A row is deleted once all its keys are released and the window
/// has passed, and only if no pass asked again since it was read
/// (`requested_at`). A release that waits out its lock timeout
/// ([`ApplyError::ReleaseLockTimeout`]), or fails otherwise, keeps the row
/// for the next pass. A row whose definition was dropped is deleted. Errs
/// only when the rows can't be read or deleted.
pub(crate) async fn release_retyped_keys(pool: &Pool) -> Result<(), ApplyError> {
    let requests = {
        let mut client = pool.get().await?;
        crate::fence::in_transaction(&mut client, async |txn| {
            txn.execute_typed(
                "delete from retype_releases r where not exists \
                 (select 1 from transform_definitions d where d.id = r.transform_id)",
                &[],
            )
            .await
        })
        .await?;
        client
            .query_typed(
                "select r.transform_id, r.sqlstate, r.requested_at, \
                        split_part(d.target_table, '.', 2) \
                 from retype_releases r join transform_definitions d on d.id = r.transform_id \
                 order by r.transform_id, r.sqlstate",
                &[],
            )
            .await?
    };
    for request in requests {
        let id: i64 = request.get(0);
        let sqlstate: String = request.get(1);
        let requested_at: SystemTime = request.get(2);
        let transform: String = request.get(3);
        let keys = pool
            .get()
            .await?
            .query(
                "select src_table, key from poison \
                 where transform_id = $1 and sqlstate = $2 order by src_table, key",
                &[&id, &sqlstate],
            )
            .await?;
        let mut done = true;
        let mut released = 0usize;
        for row in keys {
            let src_table: String = row.get(0);
            let key: String = row.get(1);
            match release_key(pool, &transform, &src_table, &key).await {
                Ok(_) => released += 1,
                // Released or dropped meanwhile.
                Err(ApplyError::KeyNotHeld { .. } | ApplyError::TransformNotFound { .. }) => {}
                Err(err) => {
                    done = false;
                    crate::instance_log::warn!(
                        transform = %transform,
                        src_table = %src_table,
                        key = %key,
                        error = %err,
                        "couldn't release a key held for a value its column couldn't hold before \
                         Trellis re-typed it; retrying next pass"
                    );
                }
            }
        }
        if released > 0 {
            crate::instance_log::info!(
                transform = %transform,
                sqlstate = %sqlstate,
                released,
                "released the keys held for values their columns couldn't hold before Trellis \
                 re-typed them"
            );
        }
        if done {
            let mut client = pool.get().await?;
            crate::fence::in_transaction(&mut client, async |txn| {
                txn.execute(
                    "delete from retype_releases \
                     where transform_id = $1 and sqlstate = $2 and requested_at = $3 \
                       and requested_at < now() - $4::float8 * interval '1 second'",
                    &[
                        &id,
                        &sqlstate,
                        &requested_at,
                        &RETYPE_RELEASE_WINDOW.as_secs_f64(),
                    ],
                )
                .await
            })
            .await?;
        }
    }
    Ok(())
}

/// How long [`release_retyped_keys`] keeps releasing the keys a followed
/// rename asked for: twice the session lock timeout. An eviction that
/// reproduced a failure from before the rename was followed commits within it unless
/// its own lock waits, each short of the timeout (one that reaches it rolls
/// the eviction back), add up to more. A key evicted later than that stays
/// held until it is released by hand.
pub(crate) const RETYPE_RELEASE_WINDOW: std::time::Duration =
    std::time::Duration::from_secs(2 * crate::locks::LOCK_TIMEOUT.as_secs());

/// Asks, in the transaction that completes a build of `upstream`'s target,
/// for the release of every key each direct reader of that target holds:
/// each definition whose source, or `JOIN` side, is the target
/// (`upstream_releases`, released by [`release_upstream_rebuilt_keys`] after
/// the next capture pass). A reader can hold a key for a failure the
/// upstream caused while it was rebuilt (its copy held values of two widths
/// at once, say); the build has repaired it, and a key that still fails is
/// held again on its first failure.
///
/// Takes no lock on any definition row: the request rows are locked in
/// reader id order, and nothing else locks them while holding a definition
/// row.
pub(crate) async fn request_upstream_releases(
    client: &impl GenericClient,
    upstream: i64,
) -> Result<(), tokio_postgres::Error> {
    client
        .execute(
            &format!(
                "insert into upstream_releases (transform_id) \
             select r.id from transform_definitions u join transform_definitions r \
               on {} \
             where u.id = $1 \
             order by r.id \
             on conflict (transform_id) do update \
               set requested_at = now(), first_read_at = null",
                catalog::reads_table_sql("r", "u.target_table")
            ),
            &[&upstream],
        )
        .await?;
    Ok(())
}

/// Releases the keys the completion of an upstream build asked for
/// ([`request_upstream_releases`]): for each `upstream_releases` row,
/// every key its definition holds, whatever the failure, each through the
/// automatic retry's release ([`retry_held_key`]): the key's death counter
/// is written one below the threshold, so a key whose failure persists is
/// held again on its first failure, with its attempt count raised. A paused
/// or quarantined definition keeps its keys held, as its resume releases
/// them.
///
/// The staging worker runs it after each capture pass, so a release the
/// build's transaction asked for is made even if the worker stopped in
/// between. A row is kept, and its release run again after each pass, for
/// [`UPSTREAM_RELEASE_WINDOW`] after the build asked for it: a drain that
/// read the upstream before the build committed can commit the key's
/// eviction after the first release read the keys held. A later release of
/// the same request takes only keys held since before the first one read
/// them (`first_read_at`), so a key its retry held again is not retried
/// again; a key whose eviction began after the first release read the keys
/// stays held until it is released by hand or retried. A row is deleted
/// once its keys are released and the window has passed, and only if no
/// build asked again since it was read (`requested_at`); a build that asks
/// again starts its keys over. A release that waits out its lock timeout,
/// or fails otherwise, keeps the row for the next pass. A row whose
/// definition was dropped is deleted. Errs only when the rows can't be
/// read, stamped or deleted.
pub(crate) async fn release_upstream_rebuilt_keys(pool: &Pool) -> Result<(), ApplyError> {
    let requests = {
        let mut client = pool.get().await?;
        crate::fence::in_transaction(&mut client, async |txn| {
            txn.execute_typed(
                "delete from upstream_releases r where not exists \
                 (select 1 from transform_definitions d where d.id = r.transform_id)",
                &[],
            )
            .await
        })
        .await?;
        client
            .query_typed(
                "select r.transform_id, r.requested_at, r.first_read_at, \
                        split_part(d.target_table, '.', 2) \
                 from upstream_releases r join transform_definitions d on d.id = r.transform_id \
                 order by r.transform_id",
                &[],
            )
            .await?
    };
    for request in requests {
        let id: i64 = request.get(0);
        let requested_at: SystemTime = request.get(1);
        let first_read_at: Option<SystemTime> = request.get(2);
        let transform: String = request.get(3);
        // `statement_timestamp()` is no later than the snapshot this read
        // takes: an eviction that began before it and commits after the
        // read has an earlier `poisoned_at`, and a later release finds it.
        // A frozen definition reads no row, so nothing is released and its
        // request is never stamped.
        let keys = pool
            .get()
            .await?
            .query(
                &format!(
                    "select p.src_table, p.key, p.poisoned_at, statement_timestamp() \
                     from transform_definitions t \
                     left join poison p on p.transform_id = t.id \
                       and ($2::timestamptz is null or p.poisoned_at < $2) \
                     where t.id = $1 and {} \
                     order by p.src_table, p.key",
                    not_frozen_sql(),
                ),
                &[&id, &first_read_at],
            )
            .await?;
        let read_at: Option<SystemTime> = keys.first().map(|row| row.get(3));
        let mut done = true;
        let mut released = 0usize;
        for row in &keys {
            let (Some(src_table), Some(key), Some(poisoned_at)) = (
                row.get::<_, Option<String>>(0),
                row.get::<_, Option<String>>(1),
                row.get::<_, Option<SystemTime>>(2),
            ) else {
                continue;
            };
            match retry_held_key(pool, &transform, &src_table, &key, poisoned_at).await {
                Ok(_) => released += 1,
                // Released, held again since the read, or dropped meanwhile.
                Err(ApplyError::KeyNotHeld { .. } | ApplyError::TransformNotFound { .. }) => {}
                Err(err) => {
                    done = false;
                    crate::instance_log::warn!(
                        transform = %transform,
                        src_table = %src_table,
                        key = %key,
                        error = %err,
                        "couldn't release a key held while its upstream was rebuilt; \
                         retrying next pass"
                    );
                }
            }
        }
        if released > 0 {
            crate::instance_log::info!(
                transform = %transform,
                released,
                "retried the held keys of a definition whose upstream's build completed"
            );
        }
        let mut client = pool.get().await?;
        crate::fence::in_transaction(&mut client, async |txn| {
            if let (None, Some(read_at)) = (first_read_at, read_at) {
                txn.execute(
                    "update upstream_releases set first_read_at = $3 \
                     where transform_id = $1 and requested_at = $2 and first_read_at is null",
                    &[&id, &requested_at, &read_at],
                )
                .await?;
            }
            if done {
                txn.execute(
                    "delete from upstream_releases \
                     where transform_id = $1 and requested_at = $2 \
                       and requested_at < now() - $3::float8 * interval '1 second'",
                    &[&id, &requested_at, &UPSTREAM_RELEASE_WINDOW.as_secs_f64()],
                )
                .await?;
            }
            Ok::<_, tokio_postgres::Error>(())
        })
        .await?;
    }
    Ok(())
}

/// How long [`release_upstream_rebuilt_keys`] keeps releasing the keys a
/// completed upstream build asked for: [`RETYPE_RELEASE_WINDOW`], for the
/// same reason (an eviction from a drain that read the upstream before the
/// build committed commits within it).
pub(crate) const UPSTREAM_RELEASE_WINDOW: std::time::Duration = RETYPE_RELEASE_WINDOW;

/// The opt-in automatic retry of held keys
/// ([`TrellisOptions::held_key_retry`](crate::TrellisOptions::held_key_retry)).
///
/// The staging worker releases a held key on its own once it has been held
/// for its backoff: `initial_backoff` after the key was poisoned, doubling
/// with every retry that is poisoned again, up to `max_backoff`. A key whose
/// cause went away (a parent row arriving, a constraint fixed, a value that
/// fits again) then leaves quarantine without an operator; one that is still
/// bad is poisoned again on its first failure, with the longer backoff.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct HeldKeyRetry {
    /// How long a key is held before its first retry. Default one minute.
    pub initial_backoff: std::time::Duration,
    /// The longest a key is held between retries. Default 24 hours.
    pub max_backoff: std::time::Duration,
    /// The most keys one pass releases, so a pass never stages a flood of
    /// recomputes at once. The pass runs on the housekeeping cadence
    /// ([`ClientOptions::housekeeping_interval`](crate::ClientOptions::housekeeping_interval)).
    /// Default 100.
    pub batch: usize,
}

impl Default for HeldKeyRetry {
    fn default() -> Self {
        Self {
            initial_backoff: std::time::Duration::from_secs(60),
            max_backoff: std::time::Duration::from_secs(24 * 60 * 60),
            batch: 100,
        }
    }
}

/// The longest backoff a [`HeldKeyRetry`] applies, whatever its
/// `max_backoff`: 100 years, which a `SystemTime` and a Postgres `interval`
/// both hold, so a policy that means "practically never" (a
/// `Duration::MAX` cap) can't overflow the due time.
const BACKOFF_CEILING: std::time::Duration =
    std::time::Duration::from_secs(100 * 365 * 24 * 60 * 60);

impl HeldKeyRetry {
    /// How long a key that has been retried `attempts` times is held before
    /// its next retry: `initial_backoff * 2^attempts`, capped at
    /// `max_backoff`.
    pub fn backoff(&self, attempts: u32) -> std::time::Duration {
        let cap = self.cap();
        let factor = 1u32.checked_shl(attempts).unwrap_or(u32::MAX);
        self.initial_backoff
            .checked_mul(factor)
            .unwrap_or(cap)
            .min(cap)
    }

    /// `max_backoff`, at most [`BACKOFF_CEILING`].
    fn cap(&self) -> std::time::Duration {
        self.max_backoff.min(BACKOFF_CEILING)
    }

    /// The initial backoff and the cap in seconds, the two parameters
    /// [`retry_due_sql`] takes.
    pub(crate) fn sql_backoffs(&self) -> (f64, f64) {
        let cap = self.cap();
        (
            self.initial_backoff.min(cap).as_secs_f64(),
            cap.as_secs_f64(),
        )
    }
}

/// The SQL that is `poison`'s (alias `p`) due time under a retry policy, the
/// parameters numbered `initial` and `cap` the backoffs in seconds
/// ([`HeldKeyRetry::sql_backoffs`]): [`HeldKeyRetry::backoff`] in SQL, after
/// `poisoned_at`.
pub(crate) fn retry_due_sql(initial: u8, cap: u8) -> String {
    format!(
        "(p.poisoned_at + least(${initial}::float8 \
           * power(2::float8, least(p.retry_attempts, 60)), ${cap}::float8) \
           * interval '1 second')"
    )
}

/// What one [`retry_held_keys`] pass did.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct RetryPass {
    /// Keys the pass released.
    pub released: usize,
    /// The pass found the drain behind (the ring's backlog bound, as for a
    /// build chunk, `build::chunk_allowed`) and released nothing.
    pub yielded: bool,
}

/// One pass of the automatic retry: releases up to `policy.batch` of
/// the held keys that are due, the longest-held first, each through the same
/// path as [`release_key`] (it bumps the key's table fence, locks the
/// definition row and stages one `Recompute`) with the attempt count carried
/// ([`release_key_as`]). `now` is the time due is judged at: `None` for the
/// database's clock, a time for a test to drive the pass.
///
/// The pass yields to the drain: while the ring holds more than twice
/// `drain_batch_cap` sealed rows, or the next seal has no slot, it releases nothing
/// ([`build::chunk_allowed`](super::build::chunk_allowed)), so retries never
/// compete with live changes. A release whose fence wait runs out the lock
/// timeout ([`ApplyError::ReleaseLockTimeout`]) ends the pass too: a page
/// holding the fence that long is a busy drain, and the pass runs on the
/// maintenance loop, which must not sit out a lock timeout per key. A
/// definition that is paused or quarantined keeps its keys held, as a resume
/// releases them. A key whose release fails otherwise is left for the next
/// pass.
pub async fn retry_held_keys(
    pool: &Pool,
    policy: &HeldKeyRetry,
    drain_batch_cap: usize,
    now: Option<SystemTime>,
) -> Result<RetryPass, ApplyError> {
    let due = {
        let client = pool.get().await?;
        match super::build::chunk_allowed(&**client, drain_batch_cap).await {
            Ok(true) => {}
            Ok(false) => {
                return Ok(RetryPass {
                    released: 0,
                    yielded: true,
                });
            }
            Err(crate::defs::chunk_queue::ChunkQueueError::Db(err)) => return Err(err.into()),
            Err(_) => return Ok(RetryPass::default()),
        }
        let (initial, cap) = policy.sql_backoffs();
        client
            .query(
                &format!(
                    "select split_part(t.target_table, '.', 2), p.src_table, p.key, \
                            p.poisoned_at \
                     from poison p join transform_definitions t on t.id = p.transform_id \
                     where {} and {due} <= coalesce($3::timestamptz, now()) \
                     order by {due}, p.transform_id, p.src_table, p.key \
                     limit $4",
                    not_frozen_sql(),
                    due = retry_due_sql(1, 2),
                ),
                &[
                    &initial,
                    &cap,
                    &now,
                    &i64::try_from(policy.batch).unwrap_or(i64::MAX),
                ],
            )
            .await?
    };
    let mut released = 0;
    for row in due {
        let transform: String = row.get(0);
        let src_table: String = row.get(1);
        let key: String = row.get(2);
        let poisoned_at: SystemTime = row.get(3);
        match retry_held_key(pool, &transform, &src_table, &key, poisoned_at).await {
            Ok(_) => released += 1,
            // Released by an operator, poisoned again since the read above
            // (so not due), or dropped meanwhile.
            Err(ApplyError::KeyNotHeld { .. } | ApplyError::TransformNotFound { .. }) => {}
            Err(err @ ApplyError::ReleaseLockTimeout { .. }) => {
                crate::instance_log::info!(
                    error = %err,
                    "ending a retry pass of held keys early; the drain holds their table's fence"
                );
                break;
            }
            Err(err) => {
                crate::instance_log::warn!(
                    transform = %transform,
                    src_table = %src_table,
                    key = %key,
                    error = %err,
                    "couldn't retry a held key; trying again next pass"
                );
            }
        }
    }
    if released > 0 {
        crate::metrics::increment_held_key_retries(released as u64);
        crate::instance_log::info!(released, "retried held keys whose backoff was up");
    }
    Ok(RetryPass {
        released,
        yielded: false,
    })
}

/// The keys one definition holds in quarantine: its `poison` rows,
/// each a source key whose changes the definition's apply leaves out until
/// a release (`release_key`), a resume or a drop. `None` where a
/// definition holds none. `status` reports it per definition, and
/// `self_check` with every report, so a definition that reads `live` can't
/// hide a held key. The keys themselves are paged by `sample_quarantined`.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct HeldKeys {
    /// How many keys the definition holds.
    pub count: u64,
    /// The earliest `poisoned_at` among them: when the key held longest was
    /// last poisoned. A key poisoned again (after a release, or a drain that
    /// charged it again) counts from then.
    pub oldest_poisoned_at: SystemTime,
    /// The most automatic retries ([`HeldKeyRetry`]) any held key has had
    /// since it last applied cleanly; 0 if the option is off or none has
    /// been retried.
    pub max_retry_attempts: u32,
    /// When the next automatic retry of any of these keys is due, which
    /// may be past if the staging worker hasn't reached it yet. `None`
    /// where the connection that reports it has no
    /// [`TrellisOptions::held_key_retry`](crate::TrellisOptions::held_key_retry)
    /// (so `self_check`, which has none, never reports one).
    pub next_retry_at: Option<SystemTime>,
}

/// The [`HeldKeys`] of definition `transform_id`, in one read of its
/// `poison` rows (their primary key leads with the definition's id).
pub(crate) async fn held_keys(
    client: &impl GenericClient,
    transform_id: i64,
) -> Result<Option<HeldKeys>, tokio_postgres::Error> {
    let row = client
        .query_one(
            "select count(*), min(poisoned_at), coalesce(max(retry_attempts), 0) \
             from poison where transform_id = $1",
            &[&transform_id],
        )
        .await?;
    Ok(held_keys_from(row.get(0), row.get(1), row.get(2), None))
}

/// A [`HeldKeys`] from a `count(*)`, `min(poisoned_at)` and
/// `max(retry_attempts)` over a definition's `poison` rows, and the earliest
/// due time under a retry policy if the caller has one; `None` when there
/// are no rows.
pub(crate) fn held_keys_from(
    count: i64,
    oldest: Option<SystemTime>,
    max_retry_attempts: i32,
    next_retry_at: Option<SystemTime>,
) -> Option<HeldKeys> {
    oldest.map(|oldest_poisoned_at| HeldKeys {
        count: u64::try_from(count).unwrap_or(0),
        oldest_poisoned_at,
        max_retry_attempts: u32::try_from(max_retry_attempts).unwrap_or(0),
        next_retry_at,
    })
}

// ---------------------------------------------------------------------
// The one sanctioned exception to immutability
// ---------------------------------------------------------------------

/// **The only sanctioned write to a sealed batch's rows**
/// (docs/staging-and-claiming/06-cleanup-and-reclaim.md#the-one-sanctioned-exception-to-immutability):
/// deletes `src_table`'s rows from every ring table and from the quarantine
/// track, since a staged row naming a table Postgres no longer has raises
/// [`ApplyError::SourceTableDropped`] on every apply. Invoked only from
/// [`super::apply::drain_once`], on a live `42P01` from a query against
/// `src_table` itself, so there is nothing to reload and check again.
///
/// **Every purge pauses the table's readers**: each definition that
/// reads it and isn't paused for a capture failure yet
/// (`staging::schema_change::unpaused_readers`) pauses with the capture pass's
/// gone-table reason, in the purge's own transaction, so no commit leaves
/// staged changes deleted with a reader still running on what's left. The
/// table may come back under its name (a rename away and back), and then no
/// pass would see it gone; the pause is what makes `RESUME` rebuild it. A
/// table nobody reads purges with no pause. The pauses read the catalog and
/// lock the readers' rows (in id order) before any delete, and are idempotent
/// against a pass pausing the same readers concurrently: a reader the pass
/// paused first keeps its record and gets no second reason of the same text.
///
/// The quarantine deletes match both the canonical identity and the raw ring
/// spelling, as [`release_key`]'s do: a leftover `poison_held` row for a
/// table that no longer exists can never be released or drained, so a
/// partial purge re-wedges what this call unwedges. The ring deletes stay on
/// the raw spelling alone: the string the wedged rows hold, which
/// `SourceTableDropped` reported. A dropped table is usually one
/// [`qualified_src_table`] can't resolve, so the canonical name is the raw
/// one; the array covers a table that is gone but that the catalog still
/// names, with bare quarantine rows and qualified ring rows.
///
/// **Residual:** [`canonical_and_raw`] derives the canonical name from the
/// given one, so it never adds the bare suffix to a qualified spelling. A
/// bare quarantine row for a table whose bare suffix is ambiguous across two
/// schemas, or unresolvable, survives a purge keyed on the qualified ring
/// spelling. Stripping to the bare suffix would bring back the ambiguity
/// ADR-0011 prevents: a purge of `archive.orders` would delete a bare
/// `orders` row that may belong to `public.orders`.
pub async fn purge_dropped_table(pool: &Pool, src_table: &str) -> Result<(), ApplyError> {
    let names = canonical_and_raw(pool, src_table).await?;
    let mut client = pool.get().await?;
    let txn = client.transaction().await?;
    pause_readers_of_purged(&txn, pool, &names).await?;
    for slot in 0..RING_SIZE {
        let table = ring_table_name(slot)?;
        txn.execute(
            &format!("delete from {table} where src_table = $1"),
            &[&src_table],
        )
        .await?;
    }
    txn.execute(
        "delete from poison where src_table = any($1::text[])",
        &[&names],
    )
    .await?;
    txn.execute(
        "delete from poison_held where src_table = any($1::text[])",
        &[&names],
    )
    .await?;
    txn.execute(
        "delete from key_deaths where src_table = any($1::text[])",
        &[&names],
    )
    .await?;
    txn.commit().await?;
    Ok(())
}

/// [`purge_dropped_table`]'s pauses, in its transaction: every unpaused
/// reader of the table under any of `names` (its canonical identity first),
/// for the pass's gone-table reason.
async fn pause_readers_of_purged(
    txn: &Transaction<'_>,
    pool: &Pool,
    names: &[String],
) -> Result<(), ApplyError> {
    let catalog = crate::capture::columns::load_catalog_for(txn, pool.floors()).await?;
    let table = &names[0];
    let readers: BTreeSet<i64> = names
        .iter()
        .flat_map(|name| super::schema_change::unpaused_readers(&catalog, name))
        .collect();
    if readers.is_empty() {
        return Ok(());
    }
    let text = crate::capture::triggers::gone_error(table);
    let reason = crate::staging::pause_message::PauseReason::Disruption {
        table: table.clone(),
        text: text.clone(),
    };
    let pauses = readers.into_iter().map(|id| (id, reason.clone()));
    for (id, _) in crate::defs::lifecycle::pause_many(txn, pauses).await? {
        crate::instance_log::warn!(transform_id = id, table = %table, "definition paused: {text}");
    }
    Ok(())
}

/// `src_table` plus its canonical identity, deduped, canonical first: the
/// match set for the deletes that must be total (a release, a purge).
/// Counting and charging key strictly on the canonical identity, so two
/// spellings share one budget.
async fn canonical_and_raw(pool: &Pool, src_table: &str) -> Result<Vec<String>, ApplyError> {
    let canonical = qualified_src_table(pool, src_table).await?;
    if canonical == src_table {
        return Ok(vec![canonical]);
    }
    Ok(vec![canonical, src_table.to_string()])
}

// ---------------------------------------------------------------------
// The halting-stop metric
// ---------------------------------------------------------------------

/// Increments `halting_stops`' single row and records `reason`: the
/// halting-stop counter of
/// docs/staging-and-claiming/05-apply-and-exactly-once-deltas.md#failure-classification,
/// which keeps "halted" and "slow" distinguishable.
///
/// Runs in the transaction that pauses the halt's closure
/// (`staging::halt::halt_closure`), and only when it paused one, so
/// the count is of episodes, not of attempts.
pub async fn record_halting_stop(txn: &Transaction<'_>, reason: &str) -> Result<(), ApplyError> {
    txn.execute(
        "update halting_stops \
             set stop_count = stop_count + 1, last_reason = $1, last_stopped_at = now() \
             where id",
        &[&reason],
    )
    .await?;
    Ok(())
}

/// [`record_halting_stop`]'s counterpart read: the current stop count and
/// last reason, for an operator dashboard or health check.
#[derive(Debug, Clone)]
#[cfg(any(test, feature = "internals"))]
pub struct HaltingStopStats {
    pub stop_count: i64,
    pub last_reason: Option<String>,
    pub last_stopped_at: Option<SystemTime>,
}

#[cfg(any(test, feature = "internals"))]
pub async fn halting_stop_stats(pool: &Pool) -> Result<HaltingStopStats, ApplyError> {
    let client = pool.get().await?;
    let row = client
        .query_one(
            "select stop_count, last_reason, last_stopped_at from halting_stops where id",
            &[],
        )
        .await?;
    Ok(HaltingStopStats {
        stop_count: row.get(0),
        last_reason: row.get(1),
        last_stopped_at: row.get(2),
    })
}

#[cfg(test)]
mod unit_tests {
    use super::*;
    use crate::defs::model::Definition;

    fn probe(src: &str, key: &str) -> PoisonedProbe {
        PoisonedProbe {
            raw_src_table: src.trim_start_matches("public.").to_string(),
            canonical_src_table: src.to_string(),
            key: key.to_string(),
            culprit: Culprit {
                transform_id: 1,
                target: "t".to_string(),
                epoch: None,
                last_error: "boom".to_string(),
            },
            sqlstate: None,
        }
    }

    /// `ceil(log2(n))`: how many halvings take `n` records down to one.
    fn halvings(n: usize) -> usize {
        (usize::BITS - (n - 1).leading_zeros()) as usize
    }

    /// Drives a [`Bisector`] over `n` records with a synthetic probe:
    /// `verdict` decides each run's outcome from its range alone.
    fn bisect_with(
        n: usize,
        max_probes: usize,
        verdict: impl Fn(&Range<usize>) -> ProbeVerdict<()>,
    ) -> Bisection<()> {
        bisect_from(n, max_probes, 0, verdict)
    }

    /// [`bisect_with`], with dead ends' single-record probes starting at
    /// `dead_end_offset`.
    fn bisect_from(
        n: usize,
        max_probes: usize,
        dead_end_offset: usize,
        verdict: impl Fn(&Range<usize>) -> ProbeVerdict<()>,
    ) -> Bisection<()> {
        let mut bisector = Bisector::new(n, max_probes, dead_end_offset);
        while let Some(run) = bisector.next_run() {
            let outcome = verdict(&run);
            bisector.record(run, outcome);
        }
        bisector.finish()
    }

    /// A run fails when it holds any of `poisoned`, each of which fails alone.
    fn fails_alone(poisoned: &[usize]) -> impl Fn(&Range<usize>) -> ProbeVerdict<()> + '_ {
        move |run| {
            if poisoned.iter().any(|p| run.contains(p)) {
                ProbeVerdict::Failed(())
            } else {
                ProbeVerdict::Clean
            }
        }
    }

    fn failing_indexes(found: &Bisection<()>) -> Vec<usize> {
        found.failing.iter().map(|(index, ())| *index).collect()
    }

    /// One poisoned record, the only failure in a page at the
    /// default `drain_batch_cap`, is found in two probes per halving (34),
    /// not one probe per record (100,000), wherever it sits in the page.
    #[test]
    fn bisect_finds_the_one_poisoned_record_in_two_probes_per_halving() {
        let n = 100_000;
        for p in [0, 1, 49_999, 50_000, 73_421, n - 1] {
            let found = bisect_with(n, MAX_ISOLATION_PROBES, fails_alone(&[p]));
            assert_eq!(failing_indexes(&found), vec![p]);
            assert!(
                found.probes <= 2 * halvings(n),
                "record {p}: {} probes, more than 2 per halving ({})",
                found.probes,
                2 * halvings(n)
            );
            assert!(!found.exhausted);
        }
    }

    /// Two poisoned records are both found, in at most two probes
    /// per halving each, whether their paths split at the top or share every
    /// halving but the last.
    #[test]
    fn bisect_finds_two_poisoned_records() {
        let n = 100_000;
        for poisoned in [[17, 90_000], [500, 501], [0, n - 1]] {
            let found = bisect_with(n, MAX_ISOLATION_PROBES, fails_alone(&poisoned));
            assert_eq!(failing_indexes(&found), poisoned.to_vec());
            assert!(
                found.probes <= 2 * 2 * halvings(n),
                "{poisoned:?}: {} probes",
                found.probes
            );
            assert!(!found.exhausted);
        }
    }

    #[test]
    fn bisect_probes_a_single_record_batch_once_and_an_empty_one_never() {
        let found = bisect_with(1, MAX_ISOLATION_PROBES, fails_alone(&[0]));
        assert_eq!((failing_indexes(&found), found.probes), (vec![0], 1));
        let found = bisect_with(1, MAX_ISOLATION_PROBES, fails_alone(&[]));
        assert_eq!((failing_indexes(&found), found.probes), (vec![], 1));
        let found = bisect_with(0, MAX_ISOLATION_PROBES, fails_alone(&[]));
        assert_eq!((failing_indexes(&found), found.probes), (vec![], 0));
    }

    /// Two records that are fine alone but fail together: bisection follows
    /// the pair down until the halving that splits it, where neither half
    /// fails. That dead end probes each record of both halves alone, finds
    /// nothing to blame, and blames nothing. Deep in the search that is a few
    /// probes; at the top of a large page it is the rest of the probe limit.
    #[test]
    fn bisect_blames_nothing_for_a_failure_that_only_appears_in_combination() {
        let n = 100_000;
        let pair = |a: usize, b: usize| {
            move |run: &Range<usize>| {
                if run.contains(&a) && run.contains(&b) {
                    ProbeVerdict::Failed(())
                } else {
                    ProbeVerdict::Clean
                }
            }
        };
        // Split deep in the search: a small dead end.
        let found = bisect_with(n, MAX_ISOLATION_PROBES, pair(10, 11));
        assert!(found.failing.is_empty(), "{:?}", found.failing);
        assert!(!found.exhausted);
        assert!(found.probes <= 2 * halvings(n), "{} probes", found.probes);
        // Split by the first halving: the dead end is the whole page.
        for (a, b) in [(10, 60_000), (49_999, 50_000)] {
            let found = bisect_with(n, MAX_ISOLATION_PROBES, pair(a, b));
            assert!(found.failing.is_empty(), "({a}, {b}): {:?}", found.failing);
            assert!(found.exhausted);
            assert_eq!(found.probes, MAX_ISOLATION_PROBES);
        }
        // A two-record page: its halves are single records, already probed
        // alone, so the dead end costs nothing more.
        let found = bisect_with(2, MAX_ISOLATION_PROBES, pair(0, 1));
        assert_eq!((found.failing.len(), found.probes), (0, 2));
    }

    /// A dead end larger than the probe limit is probed from
    /// `dead_end_offset` and wraps around, so a masked record out of reach of
    /// one call's window is reached by a call with another offset, and random
    /// offsets reach it within a bounded number of calls.
    #[test]
    fn bisect_rotates_a_large_dead_ends_single_record_probes() {
        let n = 100_000;
        let masked = |k: usize| {
            move |run: &Range<usize>| {
                let holds = |i: usize| run.contains(&i);
                if holds(k) && (!holds(5) || holds(90_000)) {
                    ProbeVerdict::Failed(())
                } else {
                    ProbeVerdict::Clean
                }
            }
        };
        // Record 30,000 is masked by record 5 in the lower half, and 90,000
        // in the upper half completes the failure: a dead end at the top.
        // Out of reach from offset 0: the window is records 0..254.
        let found = bisect_from(n, MAX_ISOLATION_PROBES, 0, masked(30_000));
        assert!(found.failing.is_empty());
        assert!(found.exhausted);
        // An offset whose window covers it finds it.
        let found = bisect_from(n, MAX_ISOLATION_PROBES, 29_900, masked(30_000));
        assert_eq!(failing_indexes(&found), vec![30_000]);
        // The window wraps from the dead end's last record to its first.
        let found = bisect_from(n, MAX_ISOLATION_PROBES, n - 100, masked(50));
        assert_eq!(failing_indexes(&found), vec![50]);
        // The offset is taken modulo the dead end's length.
        let found = bisect_from(n, MAX_ISOLATION_PROBES, 3 * n + 29_900, masked(30_000));
        assert_eq!(failing_indexes(&found), vec![30_000]);

        // Seeded offsets (splitmix64), one per call as `isolate_and_evict`
        // draws them: the masked record is found well within the bound. Each
        // call's window covers 254 of 100,000 records, so about 394 calls are
        // expected; 4,000 is ten times that.
        let mut seed: u64 = 0x655;
        let mut next_offset = || {
            seed = seed.wrapping_add(0x9E37_79B9_7F4A_7C15);
            let mut z = seed;
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            (z ^ (z >> 31)) as usize
        };
        let calls = (1..=4_000)
            .find(|_| {
                let found = bisect_from(n, MAX_ISOLATION_PROBES, next_offset(), masked(30_000));
                assert!(found.probes <= MAX_ISOLATION_PROBES);
                !found.failing.is_empty()
            })
            .expect("a masked record out of one window's reach is found within 4,000 calls");
        assert!(
            calls > 1,
            "the first seeded offset should not happen to cover it"
        );
    }

    /// A record that fails alone, masked inside its half by a
    /// batch-mate (a run fails only if it holds `k` without `m`, or `k`, `m`
    /// and `r` together, as an aggregate sum crossing a check might). The
    /// failing run whose halves both come back clean is a dead end, and
    /// probing its records alone pins `k`, as probing every record alone
    /// did before bisection.
    #[test]
    fn bisect_pins_a_record_masked_by_a_batch_mate_in_its_half() {
        let masked = |k: usize, m: usize, r: usize| {
            move |run: &Range<usize>| {
                let holds = |i: usize| run.contains(&i);
                if holds(k) && (!holds(m) || holds(r)) {
                    ProbeVerdict::Failed(())
                } else {
                    ProbeVerdict::Clean
                }
            }
        };
        // Halves {0, 1} and {2, 3} both pass: two half probes, four singles.
        let found = bisect_with(4, MAX_ISOLATION_PROBES, masked(1, 0, 3));
        assert_eq!(failing_indexes(&found), vec![1]);
        assert_eq!(found.probes, 6);
        assert!(!found.exhausted);

        // A dead end deep in a large page is small and cheap.
        let n = 100_000;
        let found = bisect_with(n, MAX_ISOLATION_PROBES, masked(1001, 1000, 1010));
        assert_eq!(failing_indexes(&found), vec![1001]);
        assert!(!found.exhausted);
        assert!(
            found.probes <= 2 * halvings(n) + 8,
            "{} probes",
            found.probes
        );

        // A dead end at the top of a large page: the single-record probes
        // reach a masked record near its start before the probe limit, and
        // the limit stops them past that.
        let found = bisect_with(n, MAX_ISOLATION_PROBES, masked(100, 5, 90_000));
        assert_eq!(failing_indexes(&found), vec![100]);
        assert!(found.exhausted);
        // Only single records are probed past the first two halves.
        let found = bisect_with(n, MAX_ISOLATION_PROBES, masked(1000, 5, 90_000));
        assert!(found.failing.is_empty());
        assert!(found.exhausted);
    }

    /// A transient error or a fence miss says nothing about the run.
    /// Bisection looks inside a run that hit one rather than skipping a half
    /// that may hold a failing record, and never blames a single record for
    /// one.
    #[test]
    fn bisect_looks_inside_a_transient_run_and_never_blames_a_record_for_it() {
        let n = 1000;
        // Record 100 makes every run holding it miss the fence; 900 fails
        // alone, and so does 150, which shares 100's half. (A record that
        // makes every run holding it hit a *transient* error stops the
        // search instead: see `bisect_stops_after_consecutive_transient_probes`.)
        let found = bisect_with(n, MAX_ISOLATION_PROBES, |run| {
            if run.contains(&900) || run.contains(&150) {
                ProbeVerdict::Failed(())
            } else if run.contains(&100) {
                ProbeVerdict::Unknown
            } else {
                ProbeVerdict::Clean
            }
        });
        assert_eq!(failing_indexes(&found), vec![150, 900]);
        assert!(!found.exhausted);
        assert!(!found.transient_storm);

        // A run that misses the fence on every probe is searched down to
        // single records, none of which is blamed. Fence misses don't count
        // toward the transient stop.
        let found = bisect_with(8, MAX_ISOLATION_PROBES, |_| ProbeVerdict::Unknown);
        assert!(found.failing.is_empty());
        assert_eq!(
            found.probes, 14,
            "every run of a full binary tree over 8 but the root"
        );
        assert!(!found.transient_storm);
    }

    /// A pool whose every checkout fails with a connection error (no
    /// SQLSTATE: transient), without any I/O until then: the socket
    /// directory doesn't exist.
    fn unreachable_pool() -> Pool {
        let config = crate::config::Config::from_dsn(
            "host=/nonexistent/trellis-issue-670 port=1 user=nobody dbname=nothing".to_string(),
        )
        .expect("valid dsn");
        Pool::new(&config).expect("a lazy pool")
    }

    fn folded_key(key: &str) -> FoldedChange {
        FoldedChange {
            src_table: "public.orders".to_string(),
            key: key.to_string(),
            new_image: Some(format!(r#"{{"id": {key}}}"#)),
            old_image: None,
            src_changed: Some(std::time::SystemTime::UNIX_EPOCH),
            origin_lsn: None,
            lsn: None,
            hop_gen: 0,
            first_seen: std::time::SystemTime::UNIX_EPOCH,
            is_truncate: false,
            prior_image: None,
            row_count: 1,
            has_recompute: false,
            ends_in_delete: false,
            last_change: None,
            group_sides: Vec::new(),
        }
    }

    fn event_field<'a>(
        event: &'a crate::client::log_capture::CapturedEvent,
        name: &str,
    ) -> &'a str {
        event
            .fields
            .get(name)
            .map(|v| v.trim_matches('"'))
            .unwrap_or_else(|| panic!("no `{name}` field on {event:?}"))
    }

    /// Isolation logs its start, with the batch's record count,
    /// and its end, with the probes it used, its outcome, the keys it
    /// pinned, whether the search completed, and how long it took. It also
    /// shows the transient stop end to end: every probe's compute fails to
    /// get a connection (transient), so isolation stops after
    /// [`MAX_CONSECUTIVE_TRANSIENT_PROBES`] probes rather than all
    /// [`MAX_ISOLATION_PROBES`], and says so.
    #[tokio::test]
    async fn isolation_logs_its_start_and_end_and_stops_on_a_transient_storm() {
        let (_guard, captured) = crate::client::log_capture::install_capture();
        let pool = unreachable_pool();
        let folded: Vec<FoldedChange> = (1..=64).map(|k| folded_key(&k.to_string())).collect();

        let outcome = isolate_and_evict(
            &pool,
            7,
            "worker-a",
            "wake",
            &folded,
            DEFAULT_DEATH_THRESHOLD,
            false,
        )
        .await
        .expect("a transient storm is an outcome, not an error");
        assert!(
            matches!(
                outcome,
                IsolationOutcome::TransientStorm {
                    probes: MAX_CONSECUTIVE_TRANSIENT_PROBES
                }
            ),
            "{outcome:?}"
        );

        let events = captured.0.lock().unwrap().clone();
        let isolation: Vec<_> = events
            .iter()
            .filter(|e| {
                e.fields
                    .get("message")
                    .is_some_and(|m| m.contains("isolat"))
            })
            .collect();
        assert_eq!(isolation.len(), 2, "{events:?}");
        let (start, end) = (isolation[0], isolation[1]);
        assert_eq!(start.level, tracing::Level::INFO);
        assert_eq!(
            event_field(start, "message"),
            "isolating a failed batch: probing its records for the keys that fail alone"
        );
        assert_eq!(event_field(start, "seg_seq"), "7");
        assert_eq!(event_field(start, "records"), "64");

        assert_eq!(end.level, tracing::Level::WARN, "the search stopped short");
        assert_eq!(event_field(end, "seg_seq"), "7");
        assert_eq!(event_field(end, "records"), "64");
        assert_eq!(
            event_field(end, "probes"),
            MAX_CONSECUTIVE_TRANSIENT_PROBES.to_string()
        );
        assert_eq!(event_field(end, "outcome"), "TransientStorm");
        assert_eq!(event_field(end, "pinned"), "0");
        assert_eq!(
            event_field(end, "search"),
            "stopped on consecutive transient errors"
        );
        event_field(end, "elapsed_ms")
            .parse::<u64>()
            .expect("elapsed_ms is a number");
    }

    /// The end-of-isolation line for a search that ran to
    /// completion is `info` and counts every key it pinned, evicted or only
    /// charged; one that stopped on an error is `warn` with the error.
    #[test]
    fn isolation_end_log_counts_pinned_keys_and_reports_errors() {
        let (_guard, captured) = crate::client::log_capture::install_capture();
        let complete = IsolationStats {
            probes: 20,
            stopped: None,
        };
        let charged = ChargedKey {
            transform: "order_totals".to_string(),
            src_table: "public.orders".to_string(),
            key: "3".to_string(),
            deaths: 1,
        };
        // Ten records, two evicted, one more charged below the threshold.
        let evicted = IsolationOutcome::Evicted {
            evicted: 2,
            charged: vec![charged.clone()],
        };
        log_isolation_finished(
            7,
            10,
            &complete,
            &Ok(evicted),
            std::time::Duration::from_millis(1500),
        );
        log_isolation_finished(
            7,
            10,
            &complete,
            &Ok(IsolationOutcome::ChargedBelowThreshold {
                charged: vec![charged],
            }),
            std::time::Duration::from_millis(5),
        );
        log_isolation_finished(
            7,
            10,
            &IsolationStats {
                probes: 4,
                stopped: None,
            },
            &Err(ApplyError::ClaimLost),
            std::time::Duration::from_millis(5),
        );

        let events = captured.0.lock().unwrap().clone();
        let summary: Vec<_> = events
            .iter()
            .map(|e| {
                (
                    e.level,
                    event_field(e, "outcome").to_string(),
                    e.fields.get("pinned").cloned(),
                    event_field(e, "probes").to_string(),
                )
            })
            .collect();
        assert_eq!(
            summary,
            vec![
                (
                    tracing::Level::INFO,
                    "Evicted".to_string(),
                    Some("3".to_string()),
                    "20".to_string()
                ),
                (
                    tracing::Level::INFO,
                    "ChargedBelowThreshold".to_string(),
                    Some("1".to_string()),
                    "20".to_string()
                ),
                (
                    tracing::Level::WARN,
                    "error".to_string(),
                    None,
                    "4".to_string()
                ),
            ],
            "{events:?}"
        );
        assert_eq!(event_field(&events[0], "elapsed_ms"), "1500");
        assert_eq!(event_field(&events[0], "search"), "complete");
        assert_eq!(
            event_field(&events[2], "error"),
            ApplyError::ClaimLost.to_string()
        );
    }

    /// A probe of a lone record that hits a transient error or a version
    /// fence miss leaves the search unsettled; one of a larger run doesn't,
    /// since its halves are probed.
    #[test]
    fn bisect_records_a_lone_records_unjudged_probe() {
        let found = bisect_with(8, MAX_ISOLATION_PROBES, fails_alone(&[]));
        assert!(!found.unsettled_single);
        for unjudged in [ProbeVerdict::Transient, ProbeVerdict::Unknown] {
            let unjudged = std::cell::RefCell::new(Some(unjudged));
            // Records 2 and 3 fail only together; record 2's own probe is
            // the one that goes unjudged.
            let found = bisect_with(8, MAX_ISOLATION_PROBES, |run| {
                if *run == (2..3)
                    && let Some(verdict) = unjudged.borrow_mut().take()
                {
                    return verdict;
                }
                if run.contains(&2) && run.contains(&3) {
                    ProbeVerdict::Failed(())
                } else {
                    ProbeVerdict::Clean
                }
            });
            assert!(found.failing.is_empty());
            assert!(found.unsettled_single);
            assert!(!found.transient_storm);
        }
        // A transient run of several records is split, not left unjudged.
        let first = std::cell::Cell::new(true);
        let found = bisect_with(8, MAX_ISOLATION_PROBES, |run| {
            if run.len() > 1 && first.replace(false) {
                ProbeVerdict::Transient
            } else {
                ProbeVerdict::Clean
            }
        });
        assert!(!found.unsettled_single);
    }

    /// Rule 6 of #2130: only a data exception, an integrity violation, a
    /// plain `RAISE` or an application's own code may pause a definition.
    #[test]
    fn only_data_and_refusal_sqlstates_pause_a_definition() {
        for sqlstate in [
            "22003", "22008", "22012", "23505", "23514", "P0001", "45000", "UX001",
        ] {
            assert!(pauses_on_sqlstate(sqlstate), "{sqlstate}");
        }
        for sqlstate in [
            "53200", "54000", "54001", "XX000", "25P04", "40001", "55P03", "57014", "42501",
            "P0004", "P0002", "08006", "",
        ] {
            assert!(!pauses_on_sqlstate(sqlstate), "{sqlstate}");
        }
        // Trellis's own code, though no Postgres class: a call fence's refusal.
        assert!(!pauses_on_sqlstate(
            crate::locks::CALL_FENCE_REFUSED_SQLSTATE
        ));
    }

    /// A paused share's reason spells out its first keys and counts the
    /// rest.
    #[test]
    fn a_failing_shares_reason_caps_its_keys() {
        let tables = vec!["public.m".to_string()];
        let keys: Vec<String> = (1..=7).map(|k| format!("public.m key={k}")).collect();
        assert_eq!(
            describe_failing_share("value out of range", &tables, &keys[..2]),
            "value out of range (tables public.m; keys public.m key=1, public.m key=2)"
        );
        assert_eq!(
            describe_failing_share("value out of range", &tables, &keys),
            "value out of range (tables public.m; keys public.m key=1, public.m key=2, \
             public.m key=3, public.m key=4, public.m key=5, and 2 more)"
        );
    }

    /// A message with a huge value in it (a `float8` overflow prints its
    /// whole 1,300-digit sum) is cut to a bounded reason that keeps both
    /// ends: the value's start and what failed.
    #[test]
    fn a_failing_shares_reason_caps_a_huge_message() {
        let tables = vec!["public.m".to_string()];
        let keys = vec!["public.m key=1".to_string()];
        let huge = format!(
            "\"2{}1.1\" is out of range for type double precision",
            "0".repeat(1300)
        );
        let detail = describe_failing_share(&huge, &tables, &keys);
        assert!(detail.chars().count() < 350, "{detail}");
        assert!(detail.starts_with("\"2000"), "{detail}");
        assert!(
            detail.contains(" ... (1079 characters cut) ... 000"),
            "{detail}"
        );
        assert!(
            detail.ends_with(
                "0001.1\" is out of range for type double precision \
                 (tables public.m; keys public.m key=1)"
            ),
            "{detail}"
        );
        let capped = cap_message(&huge);
        assert_eq!(capped.chars().count(), MAX_MESSAGE_CHARS, "{capped}");
        assert_eq!(cap_message(&capped), capped);
        assert_eq!(cap_message("short"), "short");
    }

    /// The cut counts and lands on characters, not bytes: a message of
    /// multibyte characters is cut between them, and the count dropped is
    /// what makes up the whole.
    #[test]
    fn a_capped_message_is_cut_on_characters() {
        for len in [MAX_MESSAGE_CHARS + 1, 1000, 12_345] {
            let message: String = "é€😀".chars().cycle().take(len).collect();
            let capped = cap_message(&message);
            assert!(capped.chars().count() <= MAX_MESSAGE_CHARS, "{capped}");
            let (head, rest) = capped.split_once(" ... (").expect("the marker");
            let (count, end) = rest
                .split_once(" characters cut) ... ")
                .expect("the marker");
            let cut: usize = count.parse().expect("a count");
            assert_eq!(
                head.chars().count() + cut + end.chars().count(),
                len,
                "{capped}"
            );
            assert!(
                message.starts_with(head) && message.ends_with(end),
                "{capped}"
            );
        }
        let exact: String = "é".repeat(MAX_MESSAGE_CHARS);
        assert_eq!(cap_message(&exact), exact);
    }

    /// Rules 6 and 8 of #2130: no share is probed for an error outside the
    /// allow-list, one with no SQLSTATE (Trellis's own, such as
    /// `GroupLockGap`), or an isolation that left a lone record unjudged.
    #[test]
    fn shares_are_probed_only_for_a_settled_data_failure() {
        assert!(may_probe_shares(Some("22003"), true));
        assert!(!may_probe_shares(Some("22003"), false));
        assert!(!may_probe_shares(Some("53200"), true));
        assert!(!may_probe_shares(Some("XX000"), true));
        assert!(!may_probe_shares(None, true));
    }

    /// Rules 1, 5 and 7 of #2130, over each definition's solo probe.
    #[test]
    fn the_definitions_failing_alone_are_those_failing_with_the_pages_sqlstate() {
        let failed = |sqlstate: &str| ShareProbe::Failed {
            sqlstate: Some(sqlstate.to_string()),
        };
        // One definition fails alone, another applies: pause the first.
        assert_eq!(
            shares_failing_alone("22003", &[(1, failed("22003")), (2, ShareProbe::Clean)]),
            Some(BTreeSet::from([1]))
        );
        // Every one that fails alone.
        assert_eq!(
            shares_failing_alone("23505", &[(1, failed("23505")), (2, failed("23505"))]),
            Some(BTreeSet::from([1, 2]))
        );
        // None fails alone: only a combination does, so it stays a holdup.
        assert_eq!(
            shares_failing_alone("22003", &[(1, ShareProbe::Clean), (2, ShareProbe::Clean)]),
            None
        );
        // A solo failure with another SQLSTATE than the page's.
        assert_eq!(
            shares_failing_alone("22003", &[(1, failed("22003")), (2, failed("23505"))]),
            None
        );
        assert_eq!(
            shares_failing_alone(
                "22003",
                &[
                    (1, ShareProbe::Failed { sqlstate: None }),
                    (2, ShareProbe::Clean)
                ]
            ),
            None
        );
        // A solo probe that went unjudged.
        assert_eq!(
            shares_failing_alone("22003", &[(1, failed("22003")), (2, ShareProbe::Unsettled)]),
            None
        );
    }

    /// [`MAX_CONSECUTIVE_TRANSIENT_PROBES`] transient probes in a row stop
    /// the search, keeping what it already pinned, rather than a lock or
    /// deadlock storm running all [`MAX_ISOLATION_PROBES`].
    #[test]
    fn bisect_stops_after_consecutive_transient_probes() {
        // Every probe transient: it stops after the limit, pinning nothing.
        let found = bisect_with(100_000, MAX_ISOLATION_PROBES, |_| ProbeVerdict::Transient);
        assert_eq!(found.probes, MAX_CONSECUTIVE_TRANSIENT_PROBES);
        assert!(found.transient_storm);
        assert!(!found.exhausted);
        assert!(found.failing.is_empty());

        // A storm that starts once record 0 is pinned keeps it.
        let n = 1024;
        let probes = std::cell::Cell::new(0usize);
        let found = bisect_with(n, MAX_ISOLATION_PROBES, |run| {
            probes.set(probes.get() + 1);
            if probes.get() <= halvings(n) {
                fails_alone(&[0])(run)
            } else {
                ProbeVerdict::Transient
            }
        });
        assert_eq!(failing_indexes(&found), vec![0]);
        assert_eq!(found.probes, halvings(n) + MAX_CONSECUTIVE_TRANSIENT_PROBES);
        assert!(found.transient_storm);

        // One record whose every run hits a transient error (a target row
        // held locked) stops the search too: descending into it probes its
        // runs one after another. The page can't commit while that lasts
        // anyway, so a later drain loses nothing by isolating then.
        let found = bisect_with(n, MAX_ISOLATION_PROBES, |run| {
            if run.contains(&900) {
                ProbeVerdict::Failed(())
            } else if run.contains(&100) {
                ProbeVerdict::Transient
            } else {
                ProbeVerdict::Clean
            }
        });
        assert!(found.transient_storm);
        assert!(found.failing.is_empty());

        // Transients between clean or failing probes are not a storm: the
        // search runs to completion.
        let probes = std::cell::Cell::new(0usize);
        let found = bisect_with(n, MAX_ISOLATION_PROBES, |run| {
            probes.set(probes.get() + 1);
            if probes
                .get()
                .is_multiple_of(MAX_CONSECUTIVE_TRANSIENT_PROBES)
            {
                ProbeVerdict::Transient
            } else {
                fails_alone(&[700])(run)
            }
        });
        assert!(!found.transient_storm);
        assert!(!found.exhausted);
        assert!(found.probes > 2 * halvings(n), "{found:?}");
    }

    /// The probe limit stops the search, keeping what it pinned so far. Depth
    /// first, lowest index first: the lowest failing records are pinned before
    /// the limit, so repeated isolations of the same batch charge the same
    /// keys and drive them to eviction.
    #[test]
    fn bisect_stops_at_the_probe_limit_keeping_what_it_pinned() {
        let found = bisect_with(1000, 64, |_| ProbeVerdict::Failed(()));
        assert_eq!(found.probes, 64);
        assert!(found.exhausted);
        let failing = failing_indexes(&found);
        assert!(!failing.is_empty());
        assert_eq!(failing, (0..failing.len()).collect::<Vec<_>>());

        // Exactly enough probes finishes without being exhausted.
        let needed = bisect_with(1000, MAX_ISOLATION_PROBES, fails_alone(&[123])).probes;
        let found = bisect_with(1000, needed, fails_alone(&[123]));
        assert!(!found.exhausted);
        assert_eq!(failing_indexes(&found), vec![123]);
        let found = bisect_with(1000, needed - 1, fails_alone(&[123]));
        assert!(found.exhausted);
    }

    #[test]
    fn partition_by_threshold_separates_evictions_from_below_threshold_charges() {
        // The below-threshold keys must survive the partition as
        // named `ChargedKey`s with their death count, rather than being dropped
        // (which left the caller unable to tell them from "nothing reproduced").
        let (evict, below) = partition_by_threshold(
            vec![
                (probe("public.gizmos", "1"), 5),
                (probe("public.gizmos", "2"), 1),
                (probe("public.gizmos", "3"), 7),
                (probe("public.widgets", "4"), 4),
            ],
            5,
        );
        let evicted: Vec<&str> = evict.iter().map(|p| p.key.as_str()).collect();
        assert_eq!(evicted, ["1", "3"], "deaths >= threshold evicts");
        assert_eq!(
            evict[0].raw_src_table, "gizmos",
            "evicted probes keep the raw spelling for the retry filter"
        );
        assert_eq!(
            below,
            vec![
                ChargedKey {
                    transform: "t".to_string(),
                    src_table: "public.gizmos".to_string(),
                    key: "2".to_string(),
                    deaths: 1,
                },
                ChargedKey {
                    transform: "t".to_string(),
                    src_table: "public.widgets".to_string(),
                    key: "4".to_string(),
                    deaths: 4,
                },
            ],
            "below-threshold keys are reported under the canonical identity"
        );
    }

    #[test]
    fn describe_charged_keys_names_each_key_and_its_death_count() {
        let charged = vec![ChargedKey {
            transform: "gizmo_view".to_string(),
            src_table: "public.gizmos".to_string(),
            key: "2".to_string(),
            deaths: 1,
        }];
        assert_eq!(
            describe_charged_keys(&charged, 5),
            "gizmo_view: public.gizmos key=2 (1/5 deaths)"
        );
    }

    #[test]
    fn describe_charged_keys_caps_the_list() {
        let charged: Vec<ChargedKey> = (0..8)
            .map(|i| ChargedKey {
                transform: "v".to_string(),
                src_table: "public.t".to_string(),
                key: i.to_string(),
                deaths: 2,
            })
            .collect();
        let described = describe_charged_keys(&charged, 5);
        assert_eq!(
            described,
            "v: public.t key=0 (2/5 deaths), v: public.t key=1 (2/5 deaths), \
             v: public.t key=2 (2/5 deaths), v: public.t key=3 (2/5 deaths), \
             v: public.t key=4 (2/5 deaths), and 3 more"
        );
    }

    #[test]
    fn classify_maps_hop_bound_to_halting() {
        let err = ApplyError::HopBoundExceeded {
            hop_gen: 40,
            tables: vec!["t".to_string()],
        };
        assert_eq!(classify(&err), FailureClass::Halting);
    }

    /// Every key of a group-basis target that can't apply reproduces the
    /// failure, so isolating it would quarantine the whole target a key at
    /// a time.
    #[test]
    fn classify_maps_an_unsupported_group_basis_target_to_halting() {
        let err = ApplyError::GroupBasisUnsupported {
            target: "t".to_string(),
            what: "a test",
        };
        assert_eq!(classify(&err), FailureClass::Halting);
    }

    #[test]
    fn classify_maps_a_truncate_without_an_lsn_to_halting() {
        let err = ApplyError::TruncateWithoutLsn {
            src_table: "public.src".to_string(),
        };
        assert_eq!(classify(&err), FailureClass::Halting);
    }

    #[test]
    fn classify_maps_version_fence_miss() {
        let err = ApplyError::VersionFenceMiss {
            src_table: "orders".to_string(),
        };
        assert_eq!(classify(&err), FailureClass::VersionFenceMiss);
    }

    #[test]
    fn classify_maps_unsupported_primary_key_type_to_halting() {
        // A non-text-stable single-column primary key is exactly
        // as structural as the composite-key and no-key cases above, so it
        // must halt too rather than isolate-and-evict every key touching
        // that source one at a time.
        let err = ApplyError::Ddl(DdlError::UnsupportedPrimaryKeyType {
            source_table: "events".to_string(),
            column: "occurred_at".to_string(),
            pg_type: "timestamp with time zone".to_string(),
        });
        assert_eq!(classify(&err), FailureClass::Halting);
    }

    #[test]
    fn classify_maps_claim_lost_to_isolate() {
        // ClaimLost is not transient, not a fence miss, not halting — it
        // falls to the catch-all `Isolate` bucket, matching doc 05's
        // "everything else" row. (In practice `drain_once` never reaches
        // isolation for `ClaimLost` today since it isn't attributable to a
        // key, but the classifier itself has no special case for it — see
        // `isolate_and_evict`'s "no single key reproduces" fallback for how
        // an unattributable isolate-classified error still surfaces rather
        // than getting blamed on something.)
        assert_eq!(classify(&ApplyError::ClaimLost), FailureClass::Isolate);
    }

    /// A `tokio_postgres::Error` with no SQLSTATE, the shape a dropped
    /// connection takes. `tokio_postgres` has no public constructor for a
    /// connection error, so this takes the one uncoded error its public API
    /// builds without a server: a connection string that doesn't parse.
    /// These tests cover routing (whichever variant wraps the Postgres
    /// error, `classify` must reach it);
    /// [`classify_decides_wrapped_errors_by_their_real_sqlstate`] covers
    /// real coded errors and a real dropped connection against a server.
    fn uncoded_pg_error() -> tokio_postgres::Error {
        let err = "port=not-a-port"
            .parse::<tokio_postgres::Config>()
            .expect_err("an unparseable port is a config error");
        assert!(err.code().is_none(), "a config error carries no SQLSTATE");
        err
    }

    fn pool_timeout() -> crate::error::Error {
        crate::error::Error::Pool(deadpool_postgres::PoolError::Timeout(
            deadpool_postgres::TimeoutType::Wait,
        ))
    }

    #[test]
    fn classify_finds_a_transient_pg_error_whichever_variant_wraps_it() {
        // A dropped connection surfaced through a nested module's error
        // must not be `Isolate`: the drain would probe the whole page for a
        // failure no single record reproduces.
        use crate::defs::backfill::BackfillError;
        use crate::defs::catalog::CatalogError;
        use crate::intake::IntakeError;
        use crate::staging::error::StagingError;
        let wrapped = [
            ("Db", ApplyError::Db(uncoded_pg_error())),
            (
                "Staging(Db)",
                ApplyError::Staging(StagingError::Db(uncoded_pg_error())),
            ),
            (
                "Catalog(Db)",
                ApplyError::Catalog(CatalogError::Db(uncoded_pg_error())),
            ),
            (
                "Catalog(Ddl(Db))",
                ApplyError::Catalog(CatalogError::Ddl(DdlError::Db(uncoded_pg_error()))),
            ),
            ("Ddl(Db)", ApplyError::Ddl(DdlError::Db(uncoded_pg_error()))),
            (
                "Backfill(Db)",
                ApplyError::Backfill(BackfillError::Db(uncoded_pg_error())),
            ),
            (
                "Intake(Db)",
                ApplyError::Intake(IntakeError::Db(uncoded_pg_error())),
            ),
            (
                "Pool(Connect)",
                ApplyError::Pool(crate::error::Error::Connect(uncoded_pg_error())),
            ),
            (
                "Pool(Pool(Backend))",
                ApplyError::Pool(crate::error::Error::Pool(
                    deadpool_postgres::PoolError::Backend(uncoded_pg_error()),
                )),
            ),
        ];
        for (name, err) in wrapped {
            assert_eq!(classify(&err), FailureClass::Transient, "{name}");
        }
    }

    /// An entry lock that lost a key to the tombstone GC is retried
    /// uncharged, bare or wrapped, by the drain (`classify`) and by a
    /// backfill chunk (`is_transient_error`).
    #[test]
    fn a_collected_ledger_entry_is_transient() {
        use crate::defs::backfill::BackfillError;
        let collected = || ApplyError::LedgerEntryCollected {
            target: "public.agg".to_string(),
        };
        let wrapped = ApplyError::Backfill(BackfillError::Propagation(Box::new(collected())));
        assert_eq!(classify(&collected()), FailureClass::Transient);
        assert_eq!(classify(&wrapped), FailureClass::Transient);
        assert!(is_transient_error(&collected()));
        assert!(is_transient_error(&wrapped));
    }

    /// A 1-1 JOIN page whose key moved is transient, charges no key, and has
    /// a retry budget of its own, so `retry_or_surface` can tell it apart.
    #[test]
    fn a_moved_join_key_is_transient_with_a_budget_of_its_own() {
        use crate::defs::backfill::BackfillError;
        let moved = || ApplyError::JoinKeyMoved {
            target: "public.jl".to_string(),
        };
        let wrapped = ApplyError::Backfill(BackfillError::Propagation(Box::new(moved())));
        assert_eq!(classify(&moved()), FailureClass::Transient);
        assert_eq!(classify(&wrapped), FailureClass::Transient);
        assert!(is_transient_error(&moved()) && is_transient_error(&wrapped));
        assert!(is_join_key_moved(&moved()) && is_join_key_moved(&wrapped));
        assert!(!is_join_key_moved(&ApplyError::LedgerEntryCollected {
            target: "public.jl".to_string()
        }));
    }

    #[test]
    fn classify_treats_a_pool_timeout_as_transient_whichever_variant_wraps_it() {
        use crate::defs::catalog::CatalogError;
        use crate::staging::error::StagingError;
        let wrapped = [
            ("Pool", ApplyError::Pool(pool_timeout())),
            (
                "Staging(Config)",
                ApplyError::Staging(StagingError::Config(pool_timeout())),
            ),
            (
                "Catalog(Pool)",
                ApplyError::Catalog(CatalogError::Pool(pool_timeout())),
            ),
            ("Ddl(Pool)", ApplyError::Ddl(DdlError::Pool(pool_timeout()))),
        ];
        for (name, err) in wrapped {
            assert_eq!(classify(&err), FailureClass::Transient, "{name}");
        }
        for timeout in [
            deadpool_postgres::TimeoutType::Create,
            deadpool_postgres::TimeoutType::Recycle,
        ] {
            let err = ApplyError::Pool(crate::error::Error::Pool(
                deadpool_postgres::PoolError::Timeout(timeout),
            ));
            assert_eq!(classify(&err), FailureClass::Transient, "{timeout:?}");
        }
    }

    #[test]
    fn is_transient_sqlstate_matches_doc_05s_set() {
        use tokio_postgres::error::SqlState;
        for code in [
            SqlState::T_R_SERIALIZATION_FAILURE,
            SqlState::T_R_DEADLOCK_DETECTED,
            SqlState::LOCK_NOT_AVAILABLE,
            SqlState::QUERY_CANCELED,
            SqlState::TOO_MANY_CONNECTIONS,
            SqlState::INSUFFICIENT_RESOURCES,
            SqlState::DISK_FULL,
            SqlState::CONFIGURATION_LIMIT_EXCEEDED,
            SqlState::IO_ERROR,
        ] {
            assert!(is_transient_sqlstate(Some(&code)), "{}", code.code());
        }
        assert!(
            is_transient_sqlstate(None),
            "no SQLSTATE: dropped connection"
        );
        for code in [
            SqlState::UNIQUE_VIOLATION,
            SqlState::UNDEFINED_TABLE,
            SqlState::DIVISION_BY_ZERO,
            // One huge row can run the server out of memory on its own.
            SqlState::OUT_OF_MEMORY,
        ] {
            assert!(!is_transient_sqlstate(Some(&code)), "{}", code.code());
        }
    }

    #[test]
    fn classify_keeps_non_transient_pool_failures_as_isolate() {
        // A closed pool means shutdown, and a config error never heals by
        // retrying; neither is a transient failure.
        let closed = ApplyError::Pool(crate::error::Error::Pool(
            deadpool_postgres::PoolError::Closed,
        ));
        assert_eq!(classify(&closed), FailureClass::Isolate);
        let config = ApplyError::Pool(crate::error::Error::Config("bad dsn".to_string()));
        assert_eq!(classify(&config), FailureClass::Isolate);
    }

    /// A lost claim is recognised through any wrapper, the
    /// same innermost-error rule `classify` uses, via either type that nests
    /// an `ApplyError`.
    #[test]
    fn is_claim_lost_sees_through_wrapping_apply_errors() {
        use crate::defs::backfill::BackfillError;
        use crate::intake::IntakeError;
        let backfill =
            |inner: ApplyError| ApplyError::Backfill(BackfillError::Propagation(Box::new(inner)));
        let intake =
            |inner: ApplyError| ApplyError::Intake(IntakeError::Propagation(Box::new(inner)));
        assert!(is_claim_lost(&ApplyError::ClaimLost));
        assert!(is_claim_lost(&backfill(ApplyError::ClaimLost)));
        assert!(is_claim_lost(&intake(ApplyError::ClaimLost)));
        assert!(is_claim_lost(&intake(backfill(ApplyError::ClaimLost))));
        let fence_miss = || ApplyError::VersionFenceMiss {
            src_table: "orders".to_string(),
        };
        assert!(!is_claim_lost(&fence_miss()));
        assert!(!is_claim_lost(&backfill(fence_miss())));
        assert!(!is_claim_lost(&ApplyError::Db(uncoded_pg_error())));
    }

    /// A structural halting diagnosis is `Halting` however deeply
    /// another `ApplyError` wraps it. A backfill's downstream propagation
    /// reports it as `Backfill(Propagation(Box<ApplyError>))`. As `Isolate`,
    /// isolation would charge, and eventually evict, every key on the source
    /// for a failure none of them caused.
    #[test]
    fn classify_decides_a_wrapped_apply_error_by_the_innermost_one() {
        use crate::defs::backfill::BackfillError;
        let wrap =
            |inner: ApplyError| ApplyError::Backfill(BackfillError::Propagation(Box::new(inner)));
        let no_pk = || {
            ApplyError::Ddl(DdlError::NoPrimaryKey {
                source_table: "public.events".to_string(),
            })
        };
        let unsupported_pk = || {
            ApplyError::Ddl(DdlError::UnsupportedPrimaryKeyType {
                source_table: "public.events".to_string(),
                column: "occurred_at".to_string(),
                pg_type: "timestamp with time zone".to_string(),
            })
        };
        let hop_bound = || ApplyError::HopBoundExceeded {
            hop_gen: 40,
            tables: vec!["t".to_string()],
        };
        let cases = [
            (
                "Propagation(NoPrimaryKey)",
                wrap(no_pk()),
                FailureClass::Halting,
            ),
            (
                "Propagation(UnsupportedPrimaryKeyType)",
                wrap(unsupported_pk()),
                FailureClass::Halting,
            ),
            (
                "Propagation(Propagation(NoPrimaryKey))",
                wrap(wrap(no_pk())),
                FailureClass::Halting,
            ),
            (
                "Intake(Propagation(NoPrimaryKey))",
                ApplyError::Intake(crate::intake::IntakeError::Propagation(Box::new(no_pk()))),
                FailureClass::Halting,
            ),
            (
                "Propagation(HopBoundExceeded)",
                wrap(hop_bound()),
                FailureClass::Halting,
            ),
            (
                "Propagation(VersionFenceMiss)",
                wrap(ApplyError::VersionFenceMiss {
                    src_table: "orders".to_string(),
                }),
                FailureClass::VersionFenceMiss,
            ),
            (
                "Propagation(Db)",
                wrap(ApplyError::Db(uncoded_pg_error())),
                FailureClass::Transient,
            ),
            (
                "Propagation(ClaimLost)",
                wrap(ApplyError::ClaimLost),
                FailureClass::Isolate,
            ),
        ];
        for (name, err, class) in cases {
            assert_eq!(classify(&err), class, "{name}");
        }
    }

    /// `53300` (too many connections) is the server refusing a
    /// connection, not anything a record did. It reaches the drain as a pool
    /// checkout's `PoolError::Backend`. This
    /// takes the real error from a real checkout, against a role whose
    /// connection limit is zero (superusers are exempt from connection
    /// limits, so the test role isn't one).
    #[tokio::test]
    async fn classify_treats_too_many_connections_on_a_pool_checkout_as_transient() {
        use tokio_postgres::error::SqlState;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        // Roles are cluster-wide; one per database keeps tests apart.
        let role = format!("no_connections_{}", db.name().replace('-', "_"));
        let raw = connect_raw(&db).await;
        raw.batch_execute(&format!("create role {role} login connection limit 0"))
            .await
            .expect("create a role that may not connect");

        let dsn = db.dsn().replace("user=postgres", &format!("user={role}"));
        assert_ne!(dsn, db.dsn(), "the test dsn names its user");
        let config = crate::config::Config::from_dsn(dsn).expect("valid dsn");
        let pool = Pool::new(&config).expect("build a pool");
        let err = ApplyError::from(pool.get().await.expect_err("the role may not connect"));

        let pg = {
            let mut link: Option<&(dyn std::error::Error + 'static)> = Some(&err);
            loop {
                let err = link.expect("a Postgres error on the chain");
                if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
                    break pg;
                }
                link = err.source();
            }
        };
        assert_eq!(pg.code(), Some(&SqlState::TOO_MANY_CONNECTIONS), "{err:?}");
        assert!(
            matches!(
                &err,
                ApplyError::Pool(crate::error::Error::Pool(
                    deadpool_postgres::PoolError::Backend(_)
                ))
            ),
            "{err:?}"
        );
        assert_eq!(classify(&err), FailureClass::Transient);
    }

    /// A `42501`, row-level security under `row_security = off`
    /// or a plain missing privilege, is halting however it's wrapped: it is
    /// about the role and a table, so isolating it would charge every key.
    #[tokio::test]
    async fn classify_halts_on_a_refused_read_or_write() {
        use crate::defs::catalog::CatalogError;
        use tokio_postgres::error::SqlState;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (admin, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        admin
            .batch_execute(
                "create role refused login; \
                 create table public.policed (id int primary key); \
                 alter table public.policed enable row level security; \
                 grant select on public.policed to refused; \
                 create table public.ungranted (id int primary key);",
            )
            .await
            .expect("a role, a table its policies apply to and one it can't read");
        let dsn = db.dsn().replace("user=postgres", "user=refused");
        let (client, connection) = tokio_postgres::connect(&dsn, tokio_postgres::NoTls)
            .await
            .expect("connect as the refused role");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        client
            .batch_execute(crate::pool::ROW_SECURITY_OFF)
            .await
            .expect("row_security off");
        for sql in [
            "select * from public.policed",
            "select * from public.ungranted",
        ] {
            let refused = || async {
                let err = client.simple_query(sql).await.expect_err(sql);
                assert_eq!(err.code(), Some(&SqlState::INSUFFICIENT_PRIVILEGE), "{sql}");
                err
            };
            for err in [
                ApplyError::Db(refused().await),
                ApplyError::Catalog(CatalogError::Ddl(DdlError::Db(refused().await))),
            ] {
                assert_eq!(classify(&err), FailureClass::Halting, "{sql}: {err}");
            }
        }
    }

    /// The routing tests above only see uncoded errors, so they can't tell
    /// "the first Postgres error decides by its SQLSTATE" from "any Postgres
    /// error is transient". This raises real errors on a real server: a
    /// non-transient SQLSTATE must stay `Isolate` whichever variant wraps
    /// it, and a statement timeout (`57014`) and a dropped connection must be
    /// `Transient`.
    #[tokio::test]
    async fn classify_decides_wrapped_errors_by_their_real_sqlstate() {
        use crate::defs::catalog::CatalogError;
        use crate::staging::error::StagingError;
        use tokio_postgres::error::SqlState;

        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let connect = || async {
            let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
                .await
                .expect("connect");
            tokio::spawn(async move {
                let _ = connection.await;
            });
            client
        };
        let client = connect().await;

        let division = || async {
            let err = client
                .simple_query("select 1 / 0")
                .await
                .expect_err("division by zero");
            assert_eq!(err.code(), Some(&SqlState::DIVISION_BY_ZERO));
            err
        };
        let wrapped_division = [
            ("Db", ApplyError::Db(division().await)),
            (
                "Staging(Db)",
                ApplyError::Staging(StagingError::Db(division().await)),
            ),
            (
                "Catalog(Ddl(Db))",
                ApplyError::Catalog(CatalogError::Ddl(DdlError::Db(division().await))),
            ),
            (
                "Pool(Pool(Backend))",
                ApplyError::Pool(crate::error::Error::Pool(
                    deadpool_postgres::PoolError::Backend(division().await),
                )),
            ),
        ];
        for (name, err) in wrapped_division {
            assert_eq!(classify(&err), FailureClass::Isolate, "{name}");
        }

        let canceled = client
            .batch_execute("set statement_timeout = '10ms'; select pg_sleep(5)")
            .await
            .expect_err("statement timeout");
        assert_eq!(canceled.code(), Some(&SqlState::QUERY_CANCELED));
        let err = ApplyError::Staging(StagingError::Db(canceled));
        assert_eq!(classify(&err), FailureClass::Transient, "statement timeout");

        // A connection the server has gone away from: terminate it from a
        // second session (waiting until the backend has exited), then use it.
        let (doomed, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect the doomed session");
        let connection = tokio::spawn(connection);
        let pid: i32 = doomed
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("backend pid")
            .get(0);
        let terminated: bool = client
            .query_one("select pg_terminate_backend($1, 5000)", &[&pid])
            .await
            .expect("terminate")
            .get(0);
        assert!(terminated, "the doomed backend exits within the timeout");
        // Wait for the client to see the socket close, so the next query
        // can't race the server's own `57P01` goodbye and take it as its
        // response.
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), connection)
            .await
            .expect("the doomed connection ends once its backend exits");
        let dropped = doomed
            .simple_query("select 1")
            .await
            .expect_err("the connection is gone");
        assert!(dropped.code().is_none(), "{dropped:?}");
        let err = ApplyError::Staging(StagingError::Db(dropped));
        assert_eq!(
            classify(&err),
            FailureClass::Transient,
            "dropped connection"
        );

        // The same dropped connection can instead reach the caller as the
        // server's own `FATAL` (`57P01` admin shutdown here, what
        // `pg_terminate_backend` sends), depending on which arrives first.
        // A session terminating itself gets it deterministically, as the
        // query's own error.
        let suicidal = connect().await;
        let goodbye = suicidal
            .simple_query("select pg_terminate_backend(pg_backend_pid())")
            .await
            .expect_err("the session terminates itself");
        assert_eq!(goodbye.code(), Some(&SqlState::ADMIN_SHUTDOWN));
        let err = ApplyError::Staging(StagingError::Db(goodbye));
        assert_eq!(
            classify(&err),
            FailureClass::Transient,
            "57P01 admin shutdown"
        );
    }
    /// A raw connection onto `db` with `search_path` on trellis's schema.
    async fn connect_raw(db: &testkit::TestDatabase) -> tokio_postgres::Client {
        let (raw, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
            .await
            .expect("connect");
        tokio::spawn(async move {
            let _ = connection.await;
        });
        raw.batch_execute(&format!(
            "set search_path to {}, public",
            crate::config::DEFAULT_SCHEMA
        ))
        .await
        .expect("set search_path");
        raw
    }

    /// A same-crate pool plus a raw connection onto `db`, with a live
    /// `order_totals` definition over `public.orders` and a threshold's worth
    /// of committed `poison` rows against that source: every precondition the
    /// whole-transform fuse needs to trip. Returns the pool, the raw client
    /// and the qualified source.
    async fn fuse_ready(db: &testkit::TestDatabase) -> (Pool, tokio_postgres::Client, String) {
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid schema");
        let pool = Pool::new(&config).expect("build a same-crate pool");
        let raw = connect_raw(db).await;
        raw.batch_execute(
            "create table public.orders (id bigint primary key, price numeric, tax numeric)",
        )
        .await
        .expect("seed source table");
        let columns: HashMap<String, crate::defs::ast::ValueType> = ["id", "price", "tax"]
            .iter()
            .map(|name| (name.to_string(), crate::defs::ast::ValueType::Numeric))
            .collect();
        catalog::create_definition(
            &pool,
            "TRANSFORM order_totals FROM public.orders SELECT price + tax AS total",
            &columns,
        )
        .await
        .expect("create definition");
        // The target and the ledger define creates, which a resume needs to
        // exist.
        raw.batch_execute(
            "create table public.order_totals (id bigint primary key, total numeric)",
        )
        .await
        .expect("create the target");
        raw.batch_execute(&crate::defs::ledger::one_to_one_ledger_ddl(
            "public.order_totals__ledger",
        ))
        .await
        .expect("create the ledger");
        let src_table = "public.orders".to_string();
        for i in 0..DEFAULT_TRANSFORM_DEATH_THRESHOLD {
            raw.execute(
                "insert into poison (transform_id, src_table, key, last_error) \
                 select id, $1, $2, 'test' from transform_definitions \
                 where target_table like '%.order_totals'",
                &[&src_table, &format!("k{i}")],
            )
            .await
            .expect("insert poison marker");
        }
        (pool, raw, src_table)
    }

    async fn status_of(raw: &tokio_postgres::Client) -> String {
        raw.query_one(
            "select status from transform_definitions \
             where target_table like '%.order_totals'",
            &[],
        )
        .await
        .expect("read status")
        .get(0)
    }

    /// Runs the fuse's per-definition write for `def` (a candidate from an
    /// earlier, unlocked read) in its own transaction, as the eviction
    /// transaction would, and returns whether it quarantined.
    async fn trip_candidate(pool: &Pool, def: &Definition) -> bool {
        let mut client = pool.get().await.expect("pool connection");
        let txn = client.transaction().await.expect("begin");
        let tripped = quarantine_if_crossed(&txn, def.id, &not_frozen_sql())
            .await
            .expect("fuse write");
        txn.commit().await.expect("commit");
        tripped
    }

    /// The fuse reads its candidates without a lock, then writes.
    /// An operator PAUSE that commits between the two stands; the fuse must
    /// not relabel the freeze as its own. The interleaving is the fuse's two
    /// halves called in order around the pause, not a race.
    #[tokio::test]
    async fn a_pause_between_the_fuse_read_and_write_stays_paused() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, src_table) = fuse_ready(&db).await;

        let candidates = catalog::transforms_for_source(&pool, &src_table)
            .await
            .expect("candidate read");
        assert_eq!(
            candidates.len(),
            1,
            "the live definition is a fuse candidate"
        );

        crate::defs::lifecycle::pause_transform(&pool, "order_totals")
            .await
            .expect("pause");

        assert!(
            !trip_candidate(&pool, &candidates[0]).await,
            "the fuse must not claim a definition an operator froze after its read"
        );
        assert_eq!(status_of(&raw).await, "paused");
    }

    /// The pause committing *while* the fuse's write waits on it:
    /// the pause's transaction holds the definition's row (as
    /// `pause_transform` does between its `for update` read and its commit)
    /// when the fuse's `UPDATE` reaches it. The fuse's write must re-check the
    /// row the pause committed, not the version its statement started from.
    ///
    /// The ordering is observed, not timed: the pause commits only once
    /// Postgres reports the fuse's session blocked by the pause's. That block
    /// is certain (the fuse's snapshot still sees the row `live`, so its
    /// `UPDATE` has to lock it), so the test asserts it rather than falling
    /// back to the first test's ordering; the bound only stops a regression
    /// from hanging the suite.
    #[tokio::test]
    async fn a_pause_committing_while_the_fuse_write_waits_stays_paused() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, src_table) = fuse_ready(&db).await;

        let candidates = catalog::transforms_for_source(&pool, &src_table)
            .await
            .expect("candidate read");
        assert_eq!(
            candidates.len(),
            1,
            "the live definition is a fuse candidate"
        );

        let mut operator = connect_raw(&db).await;
        let pause_pid: i32 = operator
            .query_one("select pg_backend_pid()", &[])
            .await
            .expect("read the pause's backend pid")
            .get(0);
        let pause = crate::fence::begin(&mut operator)
            .await
            .expect("begin pause");
        pause
            .execute(
                "update transform_definitions set status = 'paused' \
                 where target_table like '%.order_totals'",
                &[],
            )
            .await
            .expect("pause, uncommitted");

        let fuse = trip_candidate(&pool, &candidates[0]);
        let commit_pause = async {
            let mut blocked = false;
            for _ in 0..3000 {
                let waiting: i64 = raw
                    .query_one(
                        "select count(*) from pg_stat_activity \
                         where $1 = any(pg_blocking_pids(pid))",
                        &[&pause_pid],
                    )
                    .await
                    .expect("read pg_stat_activity")
                    .get(0);
                if waiting > 0 {
                    blocked = true;
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            assert!(
                blocked,
                "the fuse's write never blocked on the uncommitted pause, so this \
                 test would not exercise the mid-statement re-check"
            );
            pause.commit().await.expect("commit pause");
        };
        let (tripped, ()) = tokio::join!(fuse, commit_pause);

        assert!(
            !tripped,
            "the fuse must not claim a definition paused while its write waited"
        );
        assert_eq!(status_of(&raw).await, "paused");
    }

    /// The wider window: a pause *and* resume both landing between
    /// the fuse's read and its write. The resume deleted the definition's
    /// `poison` rows and handed it back for a fresh build, so the stale
    /// read's verdict no longer applies to it: the write's own count finds
    /// none of the pre-resume rows. (The pin is against a fix that re-checks
    /// the status but trusts a count taken earlier.)
    #[tokio::test]
    async fn a_pause_and_resume_between_the_fuse_read_and_write_is_not_quarantined() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, src_table) = fuse_ready(&db).await;

        let candidates = catalog::transforms_for_source(&pool, &src_table)
            .await
            .expect("candidate read");
        assert_eq!(
            candidates.len(),
            1,
            "the live definition is a fuse candidate"
        );

        crate::defs::lifecycle::pause_transform(&pool, "order_totals")
            .await
            .expect("pause");
        resume_transform(&pool, "order_totals")
            .await
            .expect("resume");

        assert!(
            !trip_candidate(&pool, &candidates[0]).await,
            "the fuse must not quarantine a definition resumed after its read"
        );
        assert_eq!(status_of(&raw).await, "waiting_to_backfill");
    }

    /// A `PAUSE` of a frozen definition waiting to be resumed
    /// withdraws that resume, a request or an upstream cause, rewrites its
    /// `capture_failure` so it no longer says it resumes, and reports
    /// [`PauseOutcome::Withdrawn`], which a plain no-op
    /// ([`PauseOutcome::AlreadyFrozen`]) doesn't.
    #[tokio::test]
    async fn a_pause_of_a_waiting_definition_withdraws_its_resume() {
        use crate::defs::lifecycle::{PauseOutcome, pause_transform};
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, _) = fuse_ready(&db).await;
        let paused = StoredStatus::Paused;
        let pause = || async { pause_transform(&pool, "order_totals").await.expect("pause") };
        let record = || async {
            let row = raw
                .query_one(
                    "select f.error, f.caused_by is not null, \
                            exists (select 1 from resume_requests r \
                                    where r.transform_id = f.transform_id) \
                     from capture_failures f join transform_definitions d \
                       on d.id = f.transform_id \
                     where d.target_table like '%.order_totals'",
                    &[],
                )
                .await
                .expect("read the record");
            (
                row.get::<_, String>(0),
                row.get::<_, bool>(1),
                row.get::<_, bool>(2),
            )
        };

        assert_eq!(pause().await, PauseOutcome::Paused);
        assert_eq!(pause().await, PauseOutcome::AlreadyFrozen(paused));

        // A request (an operator's resume waiting on an upstream).
        raw.batch_execute(
            "insert into resume_requests (transform_id) \
               select id from transform_definitions where target_table like '%.order_totals'; \
             insert into capture_failures (transform_id, source_table, columns, error, kind) \
               select id, 'public.up', '{}', 'resuming: waiting for transform up', 'capture' \
               from transform_definitions where target_table like '%.order_totals'",
        )
        .await
        .expect("a waiting request");
        assert_eq!(pause().await, PauseOutcome::Withdrawn(paused));
        let (error, caused, requested) = record().await;
        assert!(!caused && !requested);
        assert!(
            error.starts_with("paused by the operator, which withdrew its resume"),
            "{error}"
        );
        assert_eq!(pause().await, PauseOutcome::AlreadyFrozen(paused));
        assert_eq!(record().await.0, error);

        // An upstream cause: the reason stands, the sentence saying
        // it resumes on its own is replaced.
        raw.batch_execute(
            "update capture_failures set caused_by = transform_id, \
               error = 'the resume of transform up re-typed x. This definition resumes on its \
                        own once up is live again, bringing its columns to the new types and \
                        rebuilding it. Or drop the definition and define it again'",
        )
        .await
        .expect("a cause");
        assert_eq!(pause().await, PauseOutcome::Withdrawn(paused));
        let (error, caused, requested) = record().await;
        assert!(!caused && !requested);
        assert_eq!(
            error,
            "the resume of transform up re-typed x. It was paused by the operator, so it stays \
             paused: resume it to bring its columns to the new types and rebuild it, or drop \
             the definition and define it again"
        );
        assert_eq!(pause().await, PauseOutcome::AlreadyFrozen(paused));
    }

    /// The positive control for the two tests above: with nothing landing in
    /// the window, the same two halves quarantine.
    #[tokio::test]
    async fn an_undisturbed_fuse_read_and_write_quarantines() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, src_table) = fuse_ready(&db).await;

        let candidates = catalog::transforms_for_source(&pool, &src_table)
            .await
            .expect("candidate read");
        assert_eq!(
            candidates.len(),
            1,
            "the live definition is a fuse candidate"
        );

        assert!(trip_candidate(&pool, &candidates[0]).await);
        assert_eq!(status_of(&raw).await, "quarantined");
    }

    // -----------------------------------------------------------------
    // One held row per key
    // -----------------------------------------------------------------

    /// One park as a one-row-per-segment table would store it.
    #[derive(Debug, Clone, PartialEq)]
    struct ParkedRow {
        seg_seq: i64,
        old_image: Option<String>,
        origin_lsn: Option<PgLsn>,
        src_changed: Option<SystemTime>,
        hop_gen: i32,
    }

    impl ParkedRow {
        fn held(&self) -> HeldKey {
            HeldKey::parked(
                "public.orders",
                self.seg_seq,
                self.old_image.clone(),
                self.origin_lsn,
                self.src_changed,
                self.hop_gen,
            )
        }
    }

    /// `Recompute`'s fields, which `StagedChange` has no `PartialEq` for.
    type RecomputeFields = (
        String,
        String,
        i32,
        Option<SystemTime>,
        Option<String>,
        Option<PgLsn>,
    );

    fn recompute_fields(change: StagedChange) -> RecomputeFields {
        match change {
            StagedChange::Recompute {
                src_table,
                key,
                hop_gen,
                src_changed,
                prior_image,
                origin_lsn,
            } => (
                src_table,
                key,
                hop_gen,
                src_changed,
                prior_image,
                origin_lsn,
            ),
            other => panic!("expected a Recompute, got {other:?}"),
        }
    }

    /// The one-row-per-segment park and release, verbatim in what they computed: each
    /// park inserted a row per segment, `on conflict do nothing` (so a second
    /// park of one segment was dropped), and the release sorted the rows by
    /// `(seg_seq, held_seq)` and folded them into its `Recompute`.
    fn old_release(parks: &[ParkedRow]) -> RecomputeFields {
        let mut held: Vec<(i64, i64, &ParkedRow)> = Vec::new();
        for (held_seq, park) in parks.iter().enumerate() {
            if !held.iter().any(|(seg_seq, _, _)| *seg_seq == park.seg_seq) {
                held.push((park.seg_seq, held_seq as i64, park));
            }
        }
        held.sort_by_key(|(seg_seq, held_seq, _)| (*seg_seq, *held_seq));
        let first = held[0].2;
        let mut origin_lsn = first.origin_lsn;
        let mut src_changed: Option<SystemTime> = None;
        let mut hop_gen = 0;
        let mut source_change = false;
        for (_, _, row) in &held {
            origin_lsn = super::super::fold::earliest_origin(origin_lsn, row.origin_lsn);
            source_change |= row.src_changed.is_some();
            src_changed = super::super::apply::earliest_src_changed(src_changed, row.src_changed);
            hop_gen = hop_gen.max(row.hop_gen);
        }
        recompute_fields(StagedChange::Recompute {
            src_table: "public.orders".to_string(),
            key: "1".to_string(),
            hop_gen: if source_change { 0 } else { hop_gen },
            src_changed,
            prior_image: first.old_image.clone(),
            origin_lsn,
        })
    }

    /// The release's `Recompute` from the one merged row.
    fn new_release(parks: &[ParkedRow]) -> RecomputeFields {
        let merged = parks
            .iter()
            .map(ParkedRow::held)
            .reduce(HeldKey::merge)
            .expect("at least one park");
        recompute_fields(merged.recompute("1"))
    }

    fn at(secs: u64) -> Option<SystemTime> {
        Some(SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(secs))
    }

    fn lsn(position: u64) -> Option<PgLsn> {
        Some(PgLsn::from(position))
    }

    fn page(seg_seq: i64, old_image: Option<&str>, origin_lsn: Option<PgLsn>) -> ParkedRow {
        ParkedRow {
            seg_seq,
            old_image: old_image.map(str::to_string),
            origin_lsn,
            src_changed: at(seg_seq as u64 * 10),
            hop_gen: 0,
        }
    }

    /// A build chunk's parked re-derive (`evict_build_key`).
    fn build_park(origin_lsn: u64) -> ParkedRow {
        ParkedRow {
            seg_seq: BUILD_PARK_SEG_SEQ,
            old_image: None,
            origin_lsn: lsn(origin_lsn),
            src_changed: None,
            hop_gen: 0,
        }
    }

    /// The release stages the same `Recompute` from the one merged row
    /// as the old release folded from a row per segment, case by case, and
    /// whichever order the parks committed in.
    #[test]
    fn a_merged_held_row_releases_the_recompute_the_per_segment_rows_did() {
        let cases: Vec<(&str, Vec<ParkedRow>)> = vec![
            (
                "one park",
                vec![page(3, Some(r#"{"id":"1","v":"a"}"#), lsn(30))],
            ),
            (
                "three segments, earliest pre-image and origin win",
                vec![
                    page(1, Some(r#"{"v":"a"}"#), lsn(10)),
                    page(2, Some(r#"{"v":"b"}"#), lsn(20)),
                    page(3, Some(r#"{"v":"c"}"#), lsn(5)),
                ],
            ),
            (
                "a null origin first stays unknown",
                vec![page(1, None, None), page(2, None, lsn(20))],
            ),
            (
                "a null origin later blanks a known one",
                vec![page(1, None, lsn(10)), page(2, None, None)],
            ),
            (
                "hop changes only keep the deepest hop",
                vec![
                    ParkedRow {
                        src_changed: None,
                        hop_gen: 2,
                        ..page(1, None, lsn(10))
                    },
                    ParkedRow {
                        src_changed: None,
                        hop_gen: 4,
                        ..page(2, None, lsn(20))
                    },
                ],
            ),
            (
                "a source change among hop changes resets the hop",
                vec![
                    ParkedRow {
                        src_changed: None,
                        hop_gen: 3,
                        ..page(1, None, lsn(10))
                    },
                    page(2, None, lsn(20)),
                ],
            ),
            (
                "a build park after a page park keeps the page's pre-image",
                vec![page(4, Some(r#"{"v":"seen"}"#), lsn(40)), build_park(15)],
            ),
            (
                "a build park before a page park keeps the page's pre-image",
                vec![build_park(15), page(4, Some(r#"{"v":"seen"}"#), lsn(40))],
            ),
            ("a build park alone", vec![build_park(15)]),
            (
                "a segment parked twice merges once",
                vec![
                    page(2, Some(r#"{"v":"b"}"#), lsn(20)),
                    page(2, Some(r#"{"v":"b"}"#), lsn(20)),
                    page(1, Some(r#"{"v":"a"}"#), lsn(10)),
                ],
            ),
        ];
        for (name, parks) in cases {
            assert_eq!(
                new_release(&parks),
                old_release(&parks),
                "{name}: the merged row's Recompute differs from the old fold's"
            );
            let mut reversed = parks.clone();
            reversed.reverse();
            assert_eq!(
                new_release(&reversed),
                new_release(&parks),
                "{name}: the merged row depends on the order the parks committed in"
            );
        }
    }

    /// The one-row-per-key held row's equivalence over generated park sequences: segments out of
    /// order and parked more than once, null and known origins, source and
    /// hop changes, and build parks among page parks.
    /// Deterministic: a fixed-seed xorshift, no proptest dependency here.
    #[test]
    fn generated_park_sequences_release_the_old_folds_recompute() {
        let mut state: u64 = 0x2545_f491_4f6c_dd1d;
        let mut next = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let images = [None, Some(r#"{"v":"a"}"#), Some(r#"{"v":"b"}"#)];
        for case in 0..5_000 {
            let segments = 1 + next(6) as usize;
            let mut distinct: Vec<ParkedRow> = Vec::new();
            for _ in 0..segments {
                let seg_seq = if next(8) == 0 {
                    BUILD_PARK_SEG_SEQ
                } else {
                    1 + next(12) as i64
                };
                if distinct.iter().any(|row| row.seg_seq == seg_seq) {
                    continue;
                }
                let row = if seg_seq == BUILD_PARK_SEG_SEQ {
                    build_park(1 + next(100))
                } else {
                    let source = next(2) == 0;
                    ParkedRow {
                        seg_seq,
                        old_image: images[next(images.len() as u64) as usize].map(str::to_string),
                        origin_lsn: if next(5) == 0 {
                            None
                        } else {
                            lsn(1 + next(100))
                        },
                        src_changed: if source { at(1 + next(100)) } else { None },
                        hop_gen: if source { 0 } else { next(4) as i32 },
                    }
                };
                distinct.push(row);
            }
            // The order the parks commit in, with some segments parked twice
            // (an eviction's park, then its page's retry parking the same
            // contribution).
            let mut parks: Vec<ParkedRow> = Vec::new();
            for row in &distinct {
                parks.push(row.clone());
                if next(4) == 0 {
                    parks.push(row.clone());
                }
            }
            for i in (1..parks.len()).rev() {
                parks.swap(i, next(i as u64 + 1) as usize);
            }
            assert_eq!(
                new_release(&parks),
                old_release(&parks),
                "case {case}: parks {parks:?}"
            );
        }
    }

    /// A same-crate pool and a raw connection onto `db`, with a live
    /// `order_totals` definition over `public.orders`. Returns its id too.
    async fn held_ready(db: &testkit::TestDatabase) -> (Pool, tokio_postgres::Client, i64) {
        let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid schema");
        let pool = Pool::new(&config).expect("build a same-crate pool");
        let raw = connect_raw(db).await;
        raw.batch_execute("create table public.orders (id bigint primary key, price numeric)")
            .await
            .expect("seed source table");
        let columns: HashMap<String, crate::defs::ast::ValueType> = ["id", "price"]
            .iter()
            .map(|name| (name.to_string(), crate::defs::ast::ValueType::Numeric))
            .collect();
        catalog::create_definition(
            &pool,
            "TRANSFORM order_totals FROM public.orders SELECT price AS total",
            &columns,
        )
        .await
        .expect("create definition");
        let id: i64 = raw
            .query_one(
                "select id from transform_definitions where target_table like '%.order_totals'",
                &[],
            )
            .await
            .expect("read the definition's id")
            .get(0);
        (pool, raw, id)
    }

    async fn poison_keys(raw: &tokio_postgres::Client, transform_id: i64, keys: &[&str]) {
        for key in keys {
            raw.execute(
                "insert into poison (transform_id, src_table, key, last_error) \
                 values ($1, 'public.orders', $2, 'test')",
                &[&transform_id, key],
            )
            .await
            .expect("insert poison marker");
        }
    }

    /// `row` parked for `key` as a page's folded change, at window `lsn`
    /// `at_lsn`.
    fn parked_change(key: &str, row: &ParkedRow, at_lsn: u64) -> FoldedChange {
        FoldedChange {
            old_image: row.old_image.clone(),
            new_image: Some(format!(r#"{{"id": "{key}"}}"#)),
            src_changed: row.src_changed,
            origin_lsn: row.origin_lsn,
            lsn: lsn(at_lsn),
            hop_gen: row.hop_gen,
            ..folded_key(key)
        }
    }

    async fn park_one(pool: &Pool, transform_id: i64, seg_seq: i64, change: FoldedChange) {
        let mut client = pool.get().await.expect("pool connection");
        let txn = client.transaction().await.expect("begin");
        park_batch_contribution(&txn, pool.floors(), seg_seq, &[(transform_id, change)])
            .await
            .expect("park");
        txn.commit().await.expect("commit the park");
    }

    /// The key's held row, as [`HeldKey`], and how many rows the key has.
    async fn read_held(raw: &tokio_postgres::Client, key: &str) -> (HeldKey, i64) {
        let count: i64 = raw
            .query_one("select count(*) from poison_held where key = $1", &[&key])
            .await
            .expect("count held rows")
            .get(0);
        let row = raw
            .query_one(
                "select src_table, seg_seq, old_image::text, origin_lsn, src_changed, hop_gen \
                 from poison_held where key = $1",
                &[&key],
            )
            .await
            .expect("read the held row");
        let held = HeldKey {
            src_table: row.get(0),
            seg_seq: row.get(1),
            prior_image: row.get(2),
            origin_lsn: row.get(3),
            src_changed: row.get(4),
            hop_gen: row.get(5),
        };
        (held, count)
    }

    /// Parks of one key, page parks and a build chunk's alike, merge
    /// into one `poison_held` row whose fields are [`HeldKey::merge`]'s,
    /// whatever order they commit in; and the release stages the merged
    /// row's `Recompute` and deletes the row.
    #[tokio::test]
    async fn parks_of_one_key_merge_into_one_held_row_that_the_release_stages() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, id) = held_ready(&db).await;

        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut next = |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let images = [None, Some(r#"{"v": "a"}"#), Some(r#"{"v": "b"}"#)];
        for case in 0..24 {
            let key = format!("{}", 100 + case);
            poison_keys(&raw, id, &[&key]).await;
            let mut model: Option<HeldKey> = None;
            let parks = 1 + next(5);
            for _ in 0..parks {
                if next(6) == 0 {
                    let mut client = pool.get().await.expect("pool connection");
                    let txn = client.transaction().await.expect("begin");
                    evict_build_key(&txn, id, "public.orders", &key, "boom", None)
                        .await
                        .expect("build park");
                    txn.commit().await.expect("commit the build park");
                    // Its origin is the WAL position at the park, read back.
                    let origin: Option<PgLsn> = raw
                        .query_one("select origin_lsn from poison_held where key = $1", &[&key])
                        .await
                        .expect("read origin")
                        .get(0);
                    let build =
                        HeldKey::parked("public.orders", BUILD_PARK_SEG_SEQ, None, None, None, 0);
                    // The build park's own origin isn't known up front, so the
                    // model takes the row's: it is the earliest known one, or
                    // unknown, exactly when the merge says so.
                    model = Some(match model.take() {
                        None => HeldKey {
                            origin_lsn: origin,
                            ..build
                        },
                        Some(held) => {
                            let merged = held.clone().merge(build);
                            HeldKey {
                                origin_lsn: origin,
                                ..merged
                            }
                        }
                    });
                    continue;
                }
                let source = next(2) == 0;
                let row = ParkedRow {
                    seg_seq: 1 + next(10) as i64,
                    old_image: images[next(3) as usize].map(str::to_string),
                    origin_lsn: if next(4) == 0 {
                        None
                    } else {
                        lsn(1 + next(1_000))
                    },
                    src_changed: if source { at(1 + next(1_000)) } else { None },
                    hop_gen: if source { 0 } else { next(4) as i32 },
                };
                let at_lsn = 1 + next(1_000);
                park_one(&pool, id, row.seg_seq, parked_change(&key, &row, at_lsn)).await;
                // A key's held row keeps the first park's spelling and
                // seg_seq on a tie, as the park's `on conflict` does.
                let parked = HeldKey::parked(
                    "public.orders",
                    row.seg_seq,
                    row.old_image.clone(),
                    row.origin_lsn,
                    row.src_changed,
                    row.hop_gen,
                );
                model = Some(match model.take() {
                    None => parked,
                    Some(held) => held.merge(parked),
                });
            }
            let model = model.expect("at least one park");

            let (held, count) = read_held(&raw, &key).await;
            assert_eq!(count, 1, "case {case}: one held row per key");
            assert_eq!(
                held, model,
                "case {case}: the SQL merge differs from HeldKey::merge"
            );

            let deleted = release_key(&pool, "order_totals", "public.orders", &key)
                .await
                .expect("release");
            assert_eq!(
                deleted, 1,
                "case {case}: the release deletes the one held row"
            );
            let staged: Vec<RecomputeFields> = raw
                .query(
                    "select src_table, key, hop_gen, src_changed, old_image::text, origin_lsn \
                     from (select * from seg_0 union all select * from seg_1 \
                           union all select * from seg_2 union all select * from seg_3) ring \
                     where key = $1 and op = 'recompute' and new_image is null",
                    &[&key],
                )
                .await
                .expect("read the staged recompute")
                .into_iter()
                .map(|row| {
                    (
                        row.get(0),
                        row.get(1),
                        row.get(2),
                        row.get(3),
                        row.get(4),
                        row.get(5),
                    )
                })
                .collect();
            assert_eq!(
                staged,
                vec![recompute_fields(model.clone().recompute(&key))],
                "case {case}: the release stages the merged row's Recompute"
            );
            assert_eq!(read_count(&raw, &key).await, 0, "case {case}: released");
        }
    }

    async fn read_count(raw: &tokio_postgres::Client, key: &str) -> i64 {
        raw.query_one("select count(*) from poison_held where key = $1", &[&key])
            .await
            .expect("count held rows")
            .get(0)
    }

    /// A page parks its held rows in key order, whatever order its
    /// changes come in, so two pages parking overlapping keys queue on the
    /// first shared row rather than each holding a row the other waits on
    /// (ADR-0002 I5). A third session holds key `a`'s row: the page parking
    /// `[b, a]` waits on it without having touched `b`'s, and a second page
    /// parking `[a, b]` queues behind it, and both park once it lets go.
    #[tokio::test]
    async fn pages_parking_overlapping_keys_in_opposite_orders_lock_them_in_key_order() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, id) = held_ready(&db).await;
        poison_keys(&raw, id, &["a", "b"]).await;
        let row = page(1, None, lsn(10));
        for key in ["a", "b"] {
            park_one(&pool, id, 1, parked_change(key, &row, 10)).await;
        }

        let holder = connect_raw(&db).await;
        holder
            .batch_execute("begin; select 1 from poison_held where key = 'a' for update")
            .await
            .expect("hold a's row");

        let park = |order: [&'static str; 2], seg_seq: i64| {
            let pool = pool.clone();
            let row = page(seg_seq, None, lsn(seg_seq as u64 * 10));
            tokio::spawn(async move {
                let changes: Vec<(i64, FoldedChange)> = order
                    .iter()
                    .map(|key| (id, parked_change(key, &row, seg_seq as u64 * 10)))
                    .collect();
                let mut client = pool.get().await.expect("pool connection");
                let txn = client.transaction().await.expect("begin");
                park_batch_contribution(
                    &txn,
                    &crate::defs::floor::Floors::of_this_binary(),
                    seg_seq,
                    &changes,
                )
                .await?;
                txn.commit().await?;
                Ok::<_, ApplyError>(())
            })
        };
        let waiting_on_a = |n: i64| {
            let sql = "select count(*) from pg_stat_activity \
                       where wait_event_type = 'Lock' and query like 'insert into poison_held%'";
            let raw = &raw;
            async move {
                for _ in 0..600 {
                    let waiting: i64 = raw.query_one(sql, &[]).await.expect("read waits").get(0);
                    if waiting >= n {
                        return;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
                panic!("{n} parks never waited on a's row");
            }
        };

        let first = park(["b", "a"], 2);
        waiting_on_a(1).await;
        holder
            .batch_execute("savepoint s; select 1 from poison_held where key = 'b' for update nowait; release savepoint s")
            .await
            .expect("the page waiting on a's row must not hold b's: it parks a first");
        let second = park(["a", "b"], 3);
        waiting_on_a(2).await;
        holder
            .batch_execute("rollback")
            .await
            .expect("let go of a's row");

        first.await.expect("join").expect("the first page parks");
        second.await.expect("join").expect("the second page parks");
        for key in ["a", "b"] {
            let (held, count) = read_held(&raw, key).await;
            assert_eq!(count, 1, "both pages merged into {key}'s row");
            assert_eq!(held.seg_seq, 1, "the earliest segment's row");
        }
    }

    /// `converge`'s condition 4 holds back on a held key's earliest
    /// origin, which its one merged row keeps however its parks arrive, and
    /// on every token once a park's origin is unknown.
    #[tokio::test]
    async fn a_merged_held_row_holds_back_convergence_from_its_earliest_origin() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (pool, raw, id) = held_ready(&db).await;
        poison_keys(&raw, id, &["1"]).await;
        let converged = |token: u64| {
            let raw = &raw;
            async move {
                super::super::converge::converged_through(raw, PgLsn::from(token))
                    .await
                    .expect("converged_through")
            }
        };
        assert!(converged(1_000).await, "nothing is held yet");

        park_one(
            &pool,
            id,
            2,
            parked_change("1", &page(2, None, lsn(500)), 500),
        )
        .await;
        park_one(
            &pool,
            id,
            1,
            parked_change("1", &page(1, None, lsn(200)), 200),
        )
        .await;
        park_one(
            &pool,
            id,
            3,
            parked_change("1", &page(3, None, lsn(800)), 800),
        )
        .await;
        assert!(
            converged(199).await,
            "a token below the earliest origin isn't held back"
        );
        assert!(
            !converged(200).await,
            "the earliest origin holds back its own token"
        );
        assert!(!converged(1_000).await, "and every later one");

        park_one(&pool, id, 4, parked_change("1", &page(4, None, None), 900)).await;
        assert!(
            !converged(1).await,
            "an unknown origin holds back every token"
        );
        assert_eq!(read_count(&raw, "1").await, 1);
    }

    #[test]
    fn only_a_cancelled_statement_counts_toward_the_retype_limit() {
        use tokio_postgres::error::SqlState;
        assert!(is_timeout_cancel(Some(&SqlState::QUERY_CANCELED)));
        for other in [
            SqlState::LOCK_NOT_AVAILABLE,
            SqlState::T_R_DEADLOCK_DETECTED,
            SqlState::T_R_SERIALIZATION_FAILURE,
            SqlState::ADMIN_SHUTDOWN,
        ] {
            assert!(!is_timeout_cancel(Some(&other)), "{other:?}");
        }
        assert!(!is_timeout_cancel(None), "a lost connection has no code");
    }

    /// A paused `order_totals` with a resume request (`timeout_cancels` 0),
    /// as `request_retype` leaves it, and the failure it records.
    async fn paused_with_request(raw: &tokio_postgres::Client) -> i64 {
        let id: i64 = raw
            .query_one(
                "update transform_definitions set status = 'paused' \
                 where target_table like '%.order_totals' returning id",
                &[],
            )
            .await
            .expect("pause")
            .get(0);
        raw.execute(
            "insert into resume_requests (transform_id) values ($1)",
            &[&id],
        )
        .await
        .expect("request");
        raw.execute(
            "insert into capture_failures (transform_id, source_table, columns, error, kind) \
             values ($1, 'public.orders', '{}', 'resuming: re-typing', 'capture')",
            &[&id],
        )
        .await
        .expect("failure");
        id
    }

    async fn failure_of(raw: &tokio_postgres::Client, id: i64) -> Option<String> {
        raw.query_opt(
            "select error from capture_failures where transform_id = $1",
            &[&id],
        )
        .await
        .expect("read failure")
        .map(|row| row.get(0))
    }

    async fn cancels_of(raw: &tokio_postgres::Client, id: i64) -> Option<i32> {
        raw.query_opt(
            "select timeout_cancels from resume_requests where transform_id = $1",
            &[&id],
        )
        .await
        .expect("read count")
        .map(|row| row.get(0))
    }

    fn retry<'a>(
        retrying: &'a (Vec<String>, String),
        labels: &'a [String],
        timeout_cancel: bool,
    ) -> TransientRetry<'a> {
        TransientRetry {
            target: "order_totals",
            labels,
            retyped: &[],
            retrying,
            error: "canceling statement due to statement timeout",
            timeout_cancel,
        }
    }

    /// Each cancelled statement counts and rewrites the
    /// `resuming:` message with the attempt number; the third ends the
    /// request, naming the timeout and both remedies, the definition still
    /// paused.
    #[tokio::test]
    async fn the_limit_th_cancelled_retype_ends_the_request() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_pool, mut raw, _src) = fuse_ready(&db).await;
        let id = paused_with_request(&raw).await;
        let retrying = (
            vec!["id".to_string()],
            "resuming: re-typing order_totals".to_string(),
        );
        let labels = vec!["public.order_totals.id".to_string()];
        for attempt in 1..RETYPE_TIMEOUT_CANCEL_LIMIT {
            record_transient_retry(
                &mut raw,
                id,
                "public.orders",
                &retry(&retrying, &labels, true),
            )
            .await
            .expect("record");
            assert_eq!(cancels_of(&raw, id).await, Some(attempt));
            let error = failure_of(&raw, id).await.expect("failure");
            assert!(
                error.starts_with("resuming: re-typing order_totals")
                    && error.contains(&format!(
                        "attempt {attempt} of {RETYPE_TIMEOUT_CANCEL_LIMIT}, last error: \
                         canceling statement due to statement timeout"
                    )),
                "{error}"
            );
        }
        record_transient_retry(
            &mut raw,
            id,
            "public.orders",
            &retry(&retrying, &labels, true),
        )
        .await
        .expect("record");
        assert_eq!(cancels_of(&raw, id).await, None, "the request ended");
        let error = failure_of(&raw, id).await.expect("failure");
        assert!(
            error.contains("public.order_totals.id")
                && error.contains("target table order_totals")
                && error.contains("statement_timeout")
                && error.contains("Raise statement_timeout for Trellis's role or database")
                && error.contains("restart Trellis")
                && error.contains("resume the definition again")
                && error.contains("DROP TRANSFORM order_totals and define it again")
                && !error.starts_with("resuming:"),
            "{error}"
        );
        assert_eq!(status_of(&raw).await, "paused");
    }

    /// A transient failure that isn't a cancelled statement is
    /// recorded with its error but never counted, however often it repeats.
    #[tokio::test]
    async fn a_transient_failure_that_is_not_a_cancel_is_recorded_but_never_counted() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_pool, mut raw, _src) = fuse_ready(&db).await;
        let id = paused_with_request(&raw).await;
        let retrying = (vec![], "resuming: re-typing order_totals".to_string());
        let labels = vec!["public.order_totals.id".to_string()];
        for _ in 0..=RETYPE_TIMEOUT_CANCEL_LIMIT {
            let mut lock_timeout = retry(&retrying, &labels, false);
            lock_timeout.error = "canceling statement due to lock timeout";
            record_transient_retry(&mut raw, id, "public.orders", &lock_timeout)
                .await
                .expect("record");
        }
        assert_eq!(cancels_of(&raw, id).await, Some(0));
        let error = failure_of(&raw, id).await.expect("failure");
        assert!(
            error.starts_with("resuming:")
                && error.contains("last error: canceling statement due to lock timeout")
                && !error.contains(" of "),
            "{error}"
        );
    }

    /// A `RESUME` that completes between the re-type's failure
    /// and the record's write has deleted the request and the definition's
    /// `capture_failure`; the record must neither bring the failure back nor
    /// count against a request that is gone. (A drop in between cascades the
    /// request away, which reads the same.)
    #[tokio::test]
    async fn a_resume_completing_before_the_record_leaves_no_stale_failure() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let (_pool, mut raw, _src) = fuse_ready(&db).await;
        let id = paused_with_request(&raw).await;
        // What `complete_resume` does.
        raw.batch_execute(
            "delete from resume_requests; delete from capture_failures; \
             update transform_definitions set status = 'waiting_to_backfill'",
        )
        .await
        .expect("complete the resume");
        let retrying = (vec![], "resuming: re-typing order_totals".to_string());
        let labels = vec!["public.order_totals.id".to_string()];
        // The call that would end the request, were there one.
        raw.execute(
            "insert into resume_requests (transform_id, timeout_cancels) values ($1, $2)",
            &[&id, &(RETYPE_TIMEOUT_CANCEL_LIMIT - 1)],
        )
        .await
        .expect("request");
        raw.execute("delete from resume_requests", &[])
            .await
            .expect("completed again");
        for timeout_cancel in [true, false] {
            record_transient_retry(
                &mut raw,
                id,
                "public.orders",
                &retry(&retrying, &labels, timeout_cancel),
            )
            .await
            .expect("record");
            assert_eq!(failure_of(&raw, id).await, None, "{timeout_cancel}");
            assert_eq!(cancels_of(&raw, id).await, None, "{timeout_cancel}");
        }
        assert_eq!(status_of(&raw).await, "waiting_to_backfill");
    }
}
