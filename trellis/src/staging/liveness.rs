//! Claim liveness: two of the ways a claim comes back ([`release`] on
//! error, [`reclaim_stale`] on TTL;
//! docs/staging-and-claiming/04-claiming-and-the-fold.md#three-ways-a-claim-comes-back),
//! the loop's own backoff on consecutive fence misses
//! ([`FenceMissBackoff`]), and keeping a claim alive across a drain
//! ([`HeartbeatDaemon`];
//! docs/staging-and-claiming/04-claiming-and-the-fold.md#keeping-a-claim-alive).
//! The third way back, a claim of the instance freeing another version's
//! claims, is `crate::handover::release_other_versions`.
//!
//! No claim-epoch column exists. `seg_claims` row identity *is* the epoch:
//! [`release`] and [`reclaim_stale`] both delete the claim row, so a stale
//! claimant's later completion attempt (scoped `claimed_by = me`) matches
//! zero rows. Deleting is the epoch bump.

use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use tokio::sync::Mutex as AsyncMutex;
use tokio::time::MissedTickBehavior;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, GenericClient};

use super::claim;
use super::error::StagingError;

// ---------------------------------------------------------------------
// Release on error
// ---------------------------------------------------------------------

/// Releases a claim immediately, called by the worker itself on **any**
/// drain error. Nothing was applied: a fold error precedes every write and
/// an apply error rolls back, so the claim covers work that never happened.
/// This makes a fence miss, which every definition change trips on a worker
/// whose loaded schema predates it, instantly re-claimable instead of parked
/// behind the reclaim TTL.
///
/// Scoped `claimed_by = $2`, so a claim already reclaimed by the TTL sweep
/// or taken over by another worker is left untouched: a caller that lost
/// its claim must not delete the *new* claimant's row. Returns the number of
/// rows deleted, so the caller can tell "I released my own claim" from "I no
/// longer held it"; the latter should retry in place rather than re-claim.
pub async fn release(
    client: &impl GenericClient,
    seg_seq: i64,
    claimed_by: &str,
) -> Result<u64, StagingError> {
    let n = client
        .execute(
            "delete from seg_claims where seg_seq = $1 and claimed_by = $2",
            &[&seg_seq, &claimed_by],
        )
        .await?;
    Ok(n)
}

/// [`release`] across every segment in `seg_seqs` in one statement, handing
/// back the `(seg_seq, bucket)` claims it deleted, ordered. The worker loop
/// releases this way after a failed drain so its log line can name the
/// buckets it held.
pub async fn release_segments(
    client: &impl GenericClient,
    seg_seqs: &[i64],
    claimed_by: &str,
) -> Result<Vec<(i64, i16)>, StagingError> {
    let rows = client
        .query(
            "with released as ( \
                 delete from seg_claims \
                 where seg_seq = any($1) and claimed_by = $2 \
                 returning seg_seq, bucket \
             ) \
             select seg_seq, bucket from released order by seg_seq, bucket",
            &[&seg_seqs, &claimed_by],
        )
        .await?;
    Ok(rows.iter().map(|row| (row.get(0), row.get(1))).collect())
}

// ---------------------------------------------------------------------
// Reclaim on TTL
// ---------------------------------------------------------------------

/// Sweeps every claim whose `claimed_at` is older than `ttl`: the backstop
/// for a worker that *died* and could never release. A `WITH ... DELETE` so
/// the row selection and the delete are one statement. The `dead` CTE takes
/// its rows `for update skip locked`, as [`HeartbeatDaemon`]'s refresh does:
/// a row locked by its own claimant's in-flight apply transaction is not a
/// dead claimant, and the sweep must never block behind one. It skips that
/// row this pass; a later pass sweeps it if the worker really died (the
/// lock releases with the crashed connection).
///
/// Deleting a stale claim only frees its buckets: the batch stays
/// `draining` (this never touches `segments`), and the next
/// [`claim`](super::claim::claim) re-picks the freed buckets.
const RECLAIM_STALE_SQL: &str = "\
    with dead as ( \
        select ctid from seg_claims \
        where claimed_at < now() - (interval '1 second' * $1) \
        for update skip locked \
    ) \
    delete from seg_claims where ctid in (select ctid from dead)";

/// The fleet's default reclaim TTL: how long a claim (or
/// a [`super::worker_registry`] row) may go unrefreshed before it's treated
/// as dead. [`crate::client::ClientOptions::default`] uses this for its own
/// `reclaim_ttl` field; [`crate::app::Trellis::has_live_drain_workers`] uses
/// it directly, since [`crate::app::TrellisOptions`] has no knob to override
/// it with. One constant, so the fleet has one notion of liveness.
pub const DEFAULT_RECLAIM_TTL: Duration = Duration::from_secs(30);

/// Runs [`RECLAIM_STALE_SQL`] and returns how many claims it reclaimed.
pub async fn reclaim_stale(
    client: &impl GenericClient,
    ttl: Duration,
) -> Result<u64, StagingError> {
    let ttl_secs = ttl.as_secs_f64();
    let n = client
        .execute_typed(RECLAIM_STALE_SQL, &[(&ttl_secs, Type::FLOAT8)])
        .await?;
    #[cfg(any(test, feature = "test-util"))]
    crate::clock::note_claims_reclaimed(n);
    Ok(n)
}

// ---------------------------------------------------------------------
// Consecutive-fence-miss backoff
// ---------------------------------------------------------------------

/// The first *non-zero* delay in the backoff: the wait after the second
/// consecutive miss. The very first miss waits `0`
/// ([`FenceMissBackoff::next_delay`]'s `None` branch), so read-your-writes
/// stays fast on an isolated miss. Only a run of misses throttles: release
/// removes the TTL's accidental rate-limiter role, so the loop must throttle
/// *itself*.
pub const FENCE_MISS_INITIAL_DELAY: Duration = Duration::from_millis(10);

/// The ceiling [`FenceMissBackoff::next_delay`] never exceeds, so a
/// definition the reload never resolves is re-claimed at a bounded rate
/// instead of hot-looping.
pub const FENCE_MISS_MAX_DELAY: Duration = Duration::from_secs(1);

/// Pure, no-DB backoff state for a drain loop's own fence-miss retries.
/// `0` on the first miss, then doubling from [`FENCE_MISS_INITIAL_DELAY`] up
/// to [`FENCE_MISS_MAX_DELAY`], reset by any clean drain. The drain's retry
/// path (`staging::apply`) keeps one.
#[derive(Debug, Clone)]
pub struct FenceMissBackoff {
    /// The delay `next_delay` will return *after* the one it's about to
    /// return. `None` means "no miss recorded yet" — the very next call
    /// returns zero.
    pending: Option<Duration>,
}

impl Default for FenceMissBackoff {
    fn default() -> Self {
        Self::new()
    }
}

impl FenceMissBackoff {
    pub fn new() -> Self {
        Self { pending: None }
    }

    /// Returns the delay to wait before the next retry, then advances the
    /// sequence (see the type's doc).
    pub fn next_delay(&mut self) -> Duration {
        match self.pending {
            None => {
                self.pending = Some(FENCE_MISS_INITIAL_DELAY);
                Duration::ZERO
            }
            Some(delay) => {
                self.pending = Some((delay * 2).min(FENCE_MISS_MAX_DELAY));
                delay
            }
        }
    }

    /// Called on any clean drain: the next miss (if any) is treated as
    /// isolated again, not a continuation of a prior run of misses.
    #[cfg(any(test, feature = "internals"))]
    pub fn reset(&mut self) {
        self.pending = None;
    }
}

#[cfg(test)]
mod fence_miss_backoff_tests {
    use super::*;

    #[test]
    fn sequence_is_zero_then_doubling_capped_at_one_second() {
        let mut backoff = FenceMissBackoff::new();
        assert_eq!(backoff.next_delay(), Duration::ZERO);
        assert_eq!(backoff.next_delay(), Duration::from_millis(10));
        assert_eq!(backoff.next_delay(), Duration::from_millis(20));
        assert_eq!(backoff.next_delay(), Duration::from_millis(40));
        assert_eq!(backoff.next_delay(), Duration::from_millis(80));
        assert_eq!(backoff.next_delay(), Duration::from_millis(160));
        assert_eq!(backoff.next_delay(), Duration::from_millis(320));
        assert_eq!(backoff.next_delay(), Duration::from_millis(640));
        // 640ms * 2 = 1280ms, capped at 1s.
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));
        assert_eq!(backoff.next_delay(), Duration::from_secs(1));
    }

    #[test]
    fn reset_returns_to_the_isolated_miss_shape() {
        let mut backoff = FenceMissBackoff::new();
        let _ = backoff.next_delay();
        let _ = backoff.next_delay();
        assert_ne!(backoff.next_delay(), Duration::ZERO);

        backoff.reset();
        assert_eq!(backoff.next_delay(), Duration::ZERO);
        assert_eq!(backoff.next_delay(), Duration::from_millis(10));
    }
}

// ---------------------------------------------------------------------
// Out-of-band heartbeat daemon
// ---------------------------------------------------------------------

/// Refreshes `claimed_at` for every registered `(seg_seq, claimed_by)` pair
/// in one statement. `targets` unnests the two parallel arrays bound as
/// `$1`/`$2` into rows, `locked` takes them `for update skip locked` as
/// [`RECLAIM_STALE_SQL`] does (a row an in-flight apply holds is yielded on,
/// not waited for), and the outer `update ... from locked` only touches the
/// rows that lock won.
const DAEMON_REFRESH_SQL: &str = "\
    with targets(seg_seq, claimed_by) as ( \
        select * from unnest($1::bigint[], $2::text[]) \
    ), \
    locked as ( \
        select c.seg_seq, c.bucket \
        from seg_claims c \
        join targets t on t.seg_seq = c.seg_seq and t.claimed_by = c.claimed_by \
        for update skip locked \
    ) \
    update seg_claims c \
    set claimed_at = now() \
    from locked l \
    where c.seg_seq = l.seg_seq and c.bucket = l.bucket";

/// [`HeartbeatDaemon`] tuning. Defaults are a 5 s interval and a minute
/// idle; tests use much shorter windows.
#[derive(Debug, Clone)]
pub struct HeartbeatDaemonConfig {
    /// How often the daemon refreshes every registered claim in one
    /// statement. Must be ≪ the reclaim TTL
    /// (docs/staging-and-claiming/04-claiming-and-the-fold.md#keeping-a-claim-alive).
    pub interval: Duration,
    /// How long the daemon may sit with an empty registry before it closes
    /// its connection. The daemon keeps ticking (so a later `register`
    /// still gets picked up and reopens a connection); only the connection
    /// itself is torn down.
    pub idle_timeout: Duration,
}

impl Default for HeartbeatDaemonConfig {
    fn default() -> Self {
        Self {
            interval: Duration::from_secs(5),
            idle_timeout: Duration::from_secs(60),
        }
    }
}

type Registry = Arc<AsyncMutex<HashSet<(i64, String)>>>;

/// A process-wide daemon, on its own dedicated connection, that keeps every
/// registered claim's `claimed_at` fresh against wall-clock time rather
/// than against how much work any one drain is doing, which is why the bulk
/// shape doesn't livelock the reclaim sweep. On the same tick it keeps each
/// registered claimant's `drainers.last_seen` fresh too
/// (`claim::DRAINER_REFRESH_SQL`), so a worker stays counted as live for as
/// long as a drain holds its claims.
///
/// The background task inspects its registry once per `interval`, on a
/// plain timer tick. A claim registered and deregistered *between* two ticks
/// is never observed, so it never opens a connection. Once the registry has
/// been empty for `idle_timeout`, the daemon drops its connection
/// (observable via [`HeartbeatDaemon::is_connected`]) but keeps ticking, so
/// a claim registered later reopens one.
pub struct HeartbeatDaemon {
    registry: Registry,
    // Read only by `connections_opened`/`is_connected`, which exist for
    // tests. The spawned task keeps its own `Arc` clones.
    #[cfg(any(test, feature = "internals"))]
    connections_opened: Arc<AtomicU64>,
    #[cfg(any(test, feature = "internals"))]
    connected: Arc<AtomicBool>,
    task: tokio::task::JoinHandle<()>,
}

impl HeartbeatDaemon {
    /// Spawns the background task against `dsn`, with `search_path` pinned
    /// to `schema` on the connection it opens, connecting lazily, the first
    /// time a tick observes a non-empty registry.
    pub fn spawn(
        dsn: impl Into<String>,
        schema: impl Into<String>,
        config: HeartbeatDaemonConfig,
    ) -> Self {
        let registry: Registry = Arc::new(AsyncMutex::new(HashSet::new()));
        let connections_opened = Arc::new(AtomicU64::new(0));
        let connected = Arc::new(AtomicBool::new(false));

        let task = tokio::spawn(crate::fence::inherit(run_daemon(
            dsn.into(),
            schema.into(),
            registry.clone(),
            config,
            connections_opened.clone(),
            connected.clone(),
        )));

        Self {
            registry,
            #[cfg(any(test, feature = "internals"))]
            connections_opened,
            #[cfg(any(test, feature = "internals"))]
            connected,
            task,
        }
    }

    /// Registers a claim the daemon is now responsible for refreshing.
    pub async fn register(&self, seg_seq: i64, claimed_by: impl Into<String>) {
        self.registry
            .lock()
            .await
            .insert((seg_seq, claimed_by.into()));
    }

    /// Stops the daemon refreshing a claim, once a drain releases or
    /// completes it.
    pub async fn deregister(&self, seg_seq: i64, claimed_by: &str) {
        self.registry
            .lock()
            .await
            .remove(&(seg_seq, claimed_by.to_string()));
    }

    /// How many times the daemon has opened a connection over its whole
    /// lifetime. Test observability for the lazy-connect claim: it should
    /// stay `0` for a claim that never outlived one full interval.
    #[cfg(any(test, feature = "internals"))]
    pub fn connections_opened(&self) -> u64 {
        self.connections_opened.load(Ordering::Relaxed)
    }

    /// Whether the daemon currently holds an open connection. Test
    /// observability for the idle-exit claim.
    #[cfg(any(test, feature = "internals"))]
    pub fn is_connected(&self) -> bool {
        self.connected.load(Ordering::Relaxed)
    }
}

impl Drop for HeartbeatDaemon {
    fn drop(&mut self) {
        // The registry and its refreshes are only meaningful while
        // something holds this handle; nothing here should outlive it.
        self.task.abort();
    }
}

async fn open_daemon_connection(dsn: &str, schema: &str) -> Result<Client, crate::error::Error> {
    let (client, connection) = crate::pool::connect_dedicated(dsn).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute(&crate::pool::dedicated_session_setup(schema))
        .await?;
    Ok(client)
}

async fn run_daemon(
    dsn: String,
    schema: String,
    registry: Registry,
    config: HeartbeatDaemonConfig,
    connections_opened: Arc<AtomicU64>,
    connected: Arc<AtomicBool>,
) {
    let mut client: Option<Client> = None;
    let mut idle_since: Option<Instant> = None;
    // The engine-clock instant of the last tick the
    // `heartbeat_on_engine_clock` plant below let through.
    #[cfg(any(test, feature = "test-util"))]
    let mut last_tick: Option<Instant> = None;

    let mut ticker = tokio::time::interval(config.interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);

    loop {
        ticker.tick().await;

        let snapshot: Vec<(i64, String)> = {
            let guard = registry.lock().await;
            guard.iter().cloned().collect()
        };

        // Planted bug: ticks paced on the engine clock rather than the
        // ticker's real time, so a clock stepped back skips refreshes until it
        // catches up and a live claim outlives its TTL. See `crate::plant`.
        #[cfg(any(test, feature = "test-util"))]
        {
            use crate::plant::{Plant, armed, fires};
            let early = last_tick.is_some_and(|at| crate::clock::elapsed(at) < config.interval / 2);
            let planted = armed() == Some(Plant::HeartbeatOnEngineClock);
            // Counted where a registered claim misses its refresh; an idle
            // tick the plant skips changes nothing but its pacing.
            if fires(Plant::HeartbeatOnEngineClock, early && !snapshot.is_empty())
                || (planted && early)
            {
                continue;
            }
            last_tick = Some(crate::clock::now());
        }

        if snapshot.is_empty() {
            let since = idle_since.get_or_insert_with(crate::clock::now);
            if client.is_some() && crate::clock::elapsed(*since) >= config.idle_timeout {
                client = None;
                connected.store(false, Ordering::Relaxed);
            }
            continue;
        }
        idle_since = None;

        if client.is_none() {
            match open_daemon_connection(&dsn, &schema).await {
                Ok(c) => {
                    client = Some(c);
                    connections_opened.fetch_add(1, Ordering::Relaxed);
                    connected.store(true, Ordering::Relaxed);
                }
                Err(_) => continue, // best-effort; retry next tick
            }
        }

        if let Some(c) = &client {
            let seg_seqs: Vec<i64> = snapshot.iter().map(|(s, _)| *s).collect();
            let claimed_bys: Vec<String> = snapshot.iter().map(|(_, w)| w.clone()).collect();
            // A *missed* refresh costs one interval of staleness, not
            // correctness: the reclaim TTL is far above the interval. But a
            // *dead* connection (failover, network blip, server-side kill)
            // fails every later refresh while claims stay registered, until
            // the reclaim sweep takes a live claim, and the idle-timeout path
            // never clears it because the registry is non-empty. So any
            // execute error drops the connection; the next tick reopens it.
            // Each refresh is a fenced write of the owner's (`crate::fence`):
            // a process that no longer owns the instance refreshes nothing,
            // and its claims age out to the owner's reclaim.
            let refreshed =
                crate::fence::execute(c, DAEMON_REFRESH_SQL, &[&seg_seqs, &claimed_bys]).await;
            let seen = match refreshed {
                Ok(_) => {
                    crate::fence::execute(c, claim::DRAINER_REFRESH_SQL, &[&claimed_bys]).await
                }
                Err(err) => Err(err),
            };
            if seen.is_err() {
                client = None;
                connected.store(false, Ordering::Relaxed);
            }
        }
    }
}
