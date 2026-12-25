//! Bucket partitioning and multi-worker claims
//! (docs/staging-and-claiming/04-claiming-and-the-fold.md#partitioning-a-batch-across-workers).
//!
//! This module decides how many buckets a batch gets
//! ([`SEG_BUCKETS`]/[`MIN_ROWS_TO_SPLIT`], applied by
//! `super::seal::seal`), tracks live workers as the share
//! denominator ([`register_drainers`]/[`count_live_drainers`]), and lets a
//! worker claim a share of a batch's free buckets ([`claim`]) with the
//! `sealed -> draining` flip committing in the same statement. It does
//! *not* compute deltas, apply them, or complete a batch: a claimed batch
//! sits in `draining` with rows in `seg_claims` until the apply path
//! completes it. Keeping a claim alive is [`super::liveness`].

use std::time::Duration;

use tokio_postgres::types::Type;
use tokio_postgres::{GenericClient, Transaction};

use super::error::StagingError;
use super::fold::BucketFilter;

/// How many buckets a batch that clears [`MIN_ROWS_TO_SPLIT`] is split
/// into. Chosen once, at seal, from configuration and batch size alone,
/// never from the live-worker registry: the partition is immutable and
/// safety-critical, so it must not be sampled from a registry that moves
/// under it.
///
/// Bounded to fit an `int8` bit-mask: completion tracking folds a batch's
/// drained buckets into a single signed `bigint` mask, so every bucket index
/// (`0..SEG_BUCKETS`) must fit one of its 63 usable bits.
pub const SEG_BUCKETS: i64 = 8;

const _: () = assert!(
    SEG_BUCKETS <= 63,
    "SEG_BUCKETS must fit the int8 drained-bucket bit-mask"
);

/// The minimum row count (measured over the fenced window, at seal time) a
/// batch needs to be split into [`SEG_BUCKETS`] buckets; anything smaller
/// seals to a single bucket, unsplit.
pub const MIN_ROWS_TO_SPLIT: i64 = 256;

/// Test-only: the split threshold a harness lowered [`MIN_ROWS_TO_SPLIT`]
/// to ([`set_min_rows_to_split`]); 0 for the constant.
#[cfg(any(test, feature = "test-util"))]
static SPLIT_ROWS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);

/// Lowers the split threshold of every batch sealed in this process from
/// [`MIN_ROWS_TO_SPLIT`] to `rows`, so a test's small batches split across
/// workers; `0` restores it. Test-only: a normal build always uses the
/// constant.
#[cfg(any(test, feature = "test-util"))]
pub fn set_min_rows_to_split(rows: i64) {
    SPLIT_ROWS.store(rows.max(0), std::sync::atomic::Ordering::Relaxed);
}

/// The row count a batch needs to split into [`SEG_BUCKETS`] buckets:
/// [`MIN_ROWS_TO_SPLIT`], or what a test set ([`set_min_rows_to_split`]).
pub(crate) fn min_rows_to_split() -> i64 {
    #[cfg(any(test, feature = "test-util"))]
    match SPLIT_ROWS.load(std::sync::atomic::Ordering::Relaxed) {
        0 => {}
        rows => return rows,
    }
    MIN_ROWS_TO_SPLIT
}

/// The share denominator's default staleness window (see
/// [`count_live_drainers`]): a drainer that hasn't registered within this
/// long doesn't count as live. Distinct from
/// [`super::liveness::reclaim_stale`]'s TTL — that one decides when a
/// *claim* is dead; this one decides when a *drainer* stops counting
/// toward the share denominator claim-time sizing divides by.
pub const DEFAULT_DRAINER_WINDOW: Duration = Duration::from_secs(30);

/// The drainer upsert shared by [`register_drainers`] and the heartbeat
/// daemon (`liveness`), which write overlapping ids concurrently. `order by d`
/// makes both lock rows in one order, so they can't deadlock: the insert
/// pulls rows from the sorted select one at a time and locks each conflicting
/// row as it arrives (Postgres's executor behaviour, not a documented
/// guarantee; `claims::the_drainer_upsert_locks_rows_in_sorted_order` pins it).
/// `distinct`: one statement can't update the same row twice.
pub(super) const DRAINER_REFRESH_SQL: &str = "\
    insert into drainers (drainer_id, last_seen) \
    select distinct d, now() from unnest($1::text[]) as d order by d \
    on conflict (drainer_id) do update set last_seen = excluded.last_seen";

/// Upserts one row per id in the drainer registry, bumping `last_seen` to now
/// — the registration half of the share denominator [`count_live_drainers`]
/// reads. A drainer is one drain thread (its `claimed_by`), and the share
/// denominator counts rows, so each thread keeps a row of its own. A
/// `Client` registers all of its live threads in one statement, on a cadence
/// of its own (`trellis::client`'s `drainer_registration_interval`), rather
/// than each thread on every wake. Empty `ids` issue nothing.
pub async fn register_drainers<S: AsRef<str>>(
    client: &impl GenericClient,
    ids: &[S],
) -> Result<(), StagingError> {
    if ids.is_empty() {
        return Ok(());
    }
    let ids: Vec<&str> = ids.iter().map(AsRef::as_ref).collect();
    client.execute(DRAINER_REFRESH_SQL, &[&ids]).await?;
    Ok(())
}

/// Deletes every drainer row last seen more than `older_than` ago, returning
/// how many it removed. Table hygiene, run by `trellis::client`'s maintenance
/// loop: each `Client` registers drainers under a worker id of its own,
/// so every process start adds rows that nothing else ever
/// deletes. A row this old no longer counts toward [`count_live_drainers`]
/// as long as `older_than` is at least that call's window, and a drainer that
/// comes back re-registers. `skip locked`, so the sweep never waits behind a
/// heartbeat's upsert of a live row.
pub async fn reclaim_stale_drainers(
    client: &impl GenericClient,
    older_than: Duration,
) -> Result<u64, StagingError> {
    let older_than_secs = older_than.as_secs_f64();
    let n = client
        .execute_typed(
            "with dead as ( \
                 select drainer_id from drainers \
                 where last_seen < now() - (interval '1 second' * $1) \
                 for update skip locked \
             ) \
             delete from drainers where drainer_id in (select drainer_id from dead)",
            &[(&older_than_secs, Type::FLOAT8)],
        )
        .await?;
    Ok(n)
}

/// Counts drainers seen within `window` of now — the share denominator
/// [`claim`] divides a batch's free buckets by. Floored at 1 so a claim
/// never divides by zero, e.g. the very first worker, claiming before any
/// other has registered.
pub async fn count_live_drainers(
    client: &impl GenericClient,
    window: Duration,
) -> Result<i64, StagingError> {
    let window_secs = window.as_secs_f64();
    let count: i64 = client
        .query_one(
            "select count(*) from drainers where last_seen > now() - (interval '1 second' * $1)",
            &[&window_secs],
        )
        .await?
        .get(0);
    Ok(count.max(1))
}

/// Locks `seg_seq`'s `segments` row for the rest of the claim's transaction.
/// [`claim`] runs it before [`CLAIM_SQL`], as its own statement. See
/// [`claim`] for why.
const LOCK_SEGMENT_SQL: &str = "select 1 from segments where seg_seq = $1 for no key update";

/// The claim statement: compute `seg_seq`'s free buckets, take this call's share
/// of them, insert them (exclusivity via `ON CONFLICT (seg_seq, bucket) DO
/// NOTHING`), and flip the batch `sealed -> draining` — all in one `WITH`,
/// so the claim rows and the flip commit together: splitting them would open
/// a crash window where claim rows sit on a still-`sealed` batch and the
/// `state = 'draining'` completion guard never matches.
///
/// **Drained buckets stay claimed-out.** The Phase-3 completion deletes a
/// worker's `seg_claims` rows *and* ORs its buckets into `segments.drained_mask`
/// in one commit, but leaves the batch `draining` while peers' buckets are still
/// outstanding. Without the `drained_mask` term in `free`, those just-drained
/// buckets — no longer in `seg_claims` — would look free again and be re-claimed,
/// re-folded and re-applied every loop until the last peer flips the batch to
/// `drained`. So the free set is `all buckets − taken − drained`.
///
/// **The `count(*)` guard.** `flip_guard` is a `FROM`-item: a subquery
/// counting `flipped`'s own output, so it always produces its one row,
/// however many rows `mine` contributes. That forces `flipped`, a
/// data-modifying CTE, to run even when this call's `mine` claims nothing
/// (every free bucket already taken by a concurrent caller): Postgres can
/// plan away an *unreferenced* data-modifying CTE. A guard in the
/// `SELECT`-list instead would not do, since a zero-row `FROM mine` never
/// reaches the projection.
const CLAIM_SQL: &str = "\
    with taken as ( \
        select bucket from seg_claims where seg_seq = $1 \
    ), \
    free as ( \
        select gs as bucket, row_number() over (order by gs) as rn \
        from generate_series(0, (select bucket_count - 1 from segments where seg_seq = $1)) as gs \
        where gs not in (select bucket from taken) \
          and ((select drained_mask from segments where seg_seq = $1) & (1::bigint << gs)) = 0 \
    ), \
    share as ( \
        select ceil(count(*)::float8 / $3::float8)::bigint as n from free \
    ), \
    mine as ( \
        insert into seg_claims (seg_seq, bucket, claimed_by) \
        select $1, free.bucket, $2 \
        from free, share \
        where free.rn <= share.n \
        on conflict (seg_seq, bucket) do nothing \
        returning bucket \
    ), \
    flipped as ( \
        update segments set state = 'draining' \
        where seg_seq = $1 and state = 'sealed' \
        returning seg_seq \
    ) \
    select mine.bucket \
    from (select count(*) as n from flipped) as flip_guard \
    left join mine on true \
    where mine.bucket is not null";

/// Claims this worker's share of `seg_seq`'s free buckets and returns the
/// buckets *this* call won. [`CLAIM_SQL`] documents the statement.
///
/// A claim against an already-`draining` batch still returns its share: the
/// flip's `WHERE state = 'sealed'` matches zero rows, which is not an error.
///
/// **Lock the segment row first, then read.** Under `READ
/// COMMITTED` a statement reads from the snapshot it took when it started. So
/// [`CLAIM_SQL`] alone, racing a peer's claim of the same segment, would
/// compute its free buckets from before the peer's claim committed:
///
/// - It could claim buckets the peer had meanwhile drained and released, and
///   drain them a second time.
/// - Its flip, finding the row already changed, would keep a row lock on it
///   anyway, while its insert waited on the peer's uncommitted completion
///   `delete`. The peer's completion would then wait on that row lock: a
///   deadlock.
///
/// So the claim first takes the segment row's lock in a statement of its own
/// ([`LOCK_SEGMENT_SQL`]). [`CLAIM_SQL`] then starts after every earlier claim
/// and completion of the segment has committed, and its snapshot sees them
/// all. No peer claims or completes the segment until this transaction ends.
/// That is why this takes a [`Transaction`]: in autocommit the lock would end
/// with its own statement.
///
/// **Lock order.** A claim and a drain page's completion both take the
/// segment's `segments` row lock *before* inserting or deleting its
/// `seg_claims` rows: the claim here, the completion in `end_segment_step`
/// (`super::apply`), which locks the row before deleting its claims. A
/// transaction covering several segments takes them in the order the drain
/// was given them (`next_claimable_segments`: ascending `seg_seq`), and the
/// page's completion steps follow its claim's order. So a claim never meets a
/// peer's uncommitted completion `delete` on a segment it holds, and the
/// cycle above can't form. `super::liveness`'s reclaim and heartbeats don't
/// take the row lock, but they skip locked rows or wait on nothing a claim
/// holds.
pub async fn claim(
    txn: &Transaction<'_>,
    seg_seq: i64,
    claimed_by: &str,
    live_workers: i64,
) -> Result<Vec<i16>, StagingError> {
    // Bound as `f64`, not `i64`: `$3` appears only inside a `::float8` cast,
    // so Postgres infers the parameter as `float8` and an `i64` binding
    // would fail (`WrongType`) rather than widen.
    let live_workers = (live_workers.max(1)) as f64;
    txn.execute(LOCK_SEGMENT_SQL, &[&seg_seq]).await?;
    let rows = txn
        .query(CLAIM_SQL, &[&seg_seq, &claimed_by, &live_workers])
        .await?;
    Ok(rows.into_iter().map(|row| row.get(0)).collect())
}

/// The buckets one worker holds on one segment after its claim, with what
/// the drain needs to choose its path. Read by [`held_share`]; every fold
/// filter a drain uses comes from [`HeldShare::filter`].
pub struct HeldShare {
    pub(crate) seg_seq: i64,
    pub(crate) bucket_count: i16,
    pub(crate) buckets: Vec<i16>,
    /// `segments.row_count` over `bucket_count`, times the buckets held: the
    /// share's ring rows if routes spread evenly. Rows, not records, so it
    /// over-counts a share whose keys repeat.
    pub(crate) estimated_rows: i64,
    /// Whether any held bucket has a `drain_cursor` row: an earlier claimant
    /// committed pages of it, so this drain resumes rather than starts.
    pub(crate) has_cursor: bool,
}

/// Reads the buckets `claimed_by` holds on `seg_seq` from `seg_claims`,
/// never recomputed, with the batch's own fixed `bucket_count`. The caller
/// holds the segment row's lock from [`claim`], so a prune can't have
/// deleted the row.
pub async fn held_share(
    client: &impl GenericClient,
    seg_seq: i64,
    claimed_by: &str,
) -> Result<HeldShare, StagingError> {
    let row = client
        .query_one(
            "select s.bucket_count, s.row_count, \
                    array(select bucket from seg_claims \
                          where seg_seq = $1 and claimed_by = $2 order by bucket), \
                    exists (select 1 from drain_cursor c join seg_claims k \
                              on k.seg_seq = c.seg_seq and k.bucket = c.bucket \
                            where c.seg_seq = $1 and k.claimed_by = $2) \
             from segments s where s.seg_seq = $1",
            &[&seg_seq, &claimed_by],
        )
        .await?;
    let bucket_count: i16 = row.get(0);
    let row_count: i64 = row.get(1);
    let buckets: Vec<i16> = row.get(2);
    let has_cursor: bool = row.get(3);
    let estimated_rows = row_count * buckets.len() as i64 / i64::from(bucket_count.max(1));
    Ok(HeldShare {
        seg_seq,
        bucket_count,
        buckets,
        estimated_rows,
        has_cursor,
    })
}

impl HeldShare {
    /// Every bucket this worker holds on the segment, ascending.
    #[cfg(any(test, feature = "internals"))]
    pub fn buckets(&self) -> &[i16] {
        &self.buckets
    }

    /// The fold filter for `buckets`, a subset of [`Self::buckets`] (all of
    /// them, or one cursor group of a resumed paged drain), over the batch's
    /// `bucket_count`.
    pub fn filter(&self, buckets: &[i16]) -> BucketFilter {
        BucketFilter::buckets(
            i64::from(self.bucket_count),
            buckets.iter().map(|&b| i64::from(b)).collect(),
        )
    }
}
