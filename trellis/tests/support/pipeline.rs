//! The engine's pipeline stepped by hand: connect, define, a capture or
//! reconcile pass, a seal, and a settle (seal and drain until nothing is
//! pending). Every test that drives the pipeline itself calls these rather
//! than a private copy, so a change to the seal or drain API is one edit
//! here. [`super::drain_driver::Driver`] is built on them.
//!
//! Nothing here waits for convergence. [`settle`] is a bounded number of
//! explicit rounds, and [`seal`] never waits.
//!
//! A family target reaches it as `crate::support::pipeline`; a single-file
//! target declares it at its root, `#[path = "support/pipeline.rs"] mod
//! pipeline;`.

#![allow(dead_code)]

use std::collections::{BTreeMap, HashMap};
use std::time::{Duration, Instant};

use tokio_postgres::Client;
use trellis::capture::reconcile::{self, PassOutcome};
use trellis::config::DEFAULT_SCHEMA;
use trellis::defs::{StoredStatus, TransformStatus, ValueType};
use trellis::integer::IntWidth;
use trellis::staging::{
    ApplyOutcome, apply, collect_tombstones, has_pending, retire_drained_segments, seal as seal_api,
};
use trellis::{Config, Trellis, TrellisOptions};

/// The wake channel [`settle`]'s seals and drains notify. Nothing listens
/// on it: the tests step the pipeline themselves.
pub const WAKE: &str = "interleave_wake";

/// How many seal/drain rounds [`settle`] runs before it gives up.
pub const SETTLE_ROUNDS: usize = 16;

/// The reconcile budget [`capture_pass`] gives one capture pass.
pub const CAPTURE_PASS_BUDGET: Duration = Duration::from_secs(2);

#[allow(unused_imports)]
pub use testkit::{connect_raw, connect_with};

/// A plain connection with only the engine's schema first on the path, the
/// session [`super::drain_driver::Driver`]'s clients have always had.
/// [`connect_raw`] also pins date and `bytea` output.
pub async fn connect(dsn: &str) -> Client {
    connect_with(dsn, &format!("set search_path to {DEFAULT_SCHEMA}, public")).await
}

/// Runs a `DO` block that creates triggers on many tables while workers
/// may be live. `create trigger` takes a lock on each table in `pg_class`
/// order, which can cross a worker transaction's order and deadlock
/// (`40P01`). The block is one atomic, idempotent statement, so a deadlock
/// victim just runs it again.
pub async fn install_triggers(raw: &Client, do_block: &str) {
    for attempt in 0..20u64 {
        match raw.batch_execute(do_block).await {
            Ok(()) => return,
            Err(e)
                if e.code() == Some(&tokio_postgres::error::SqlState::T_R_DEADLOCK_DETECTED)
                    && attempt < 19 =>
            {
                // Growing backoff plus clock jitter, so a victim does not
                // re-enter the same lock order in step with the worker.
                let jitter = u64::from(
                    std::time::SystemTime::now()
                        .duration_since(std::time::UNIX_EPOCH)
                        .map_or(0, |d| d.subsec_nanos())
                        % 50,
                );
                tokio::time::sleep(std::time::Duration::from_millis(
                    50 * (attempt + 1).min(10) + jitter,
                ))
                .await;
            }
            Err(e) => panic!("install triggers: {e}"),
        }
    }
}

/// A `Trellis` handle with default options: one that defines, alters and
/// reads status, and runs no background work of its own here.
pub async fn definer(dsn: &str) -> Trellis {
    Trellis::connect(
        Config::from_dsn(dsn.to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect a definer")
}

/// One whole staging-worker pass: capture, then the start of ready builds.
pub async fn reconcile_pass(raw: &mut Client, pool: &trellis::pool::Pool) {
    trellis::client::reconcile_pass(raw, pool, DEFAULT_SCHEMA)
        .await
        .expect("reconcile pass");
}

/// The capture half of one pass, within [`CAPTURE_PASS_BUDGET`]; panics if
/// any table failed.
pub async fn capture_pass(raw: &mut Client, pool: &trellis::pool::Pool) -> PassOutcome {
    let outcome = capture_pass_within(raw, pool, CAPTURE_PASS_BUDGET).await;
    assert!(outcome.failed.is_empty(), "{:?}", outcome.failed);
    outcome
}

/// The capture half of one pass within `budget`, failures and all.
pub async fn capture_pass_within(
    raw: &mut Client,
    pool: &trellis::pool::Pool,
    budget: Duration,
) -> PassOutcome {
    let desired = trellis::defs::tables_to_capture(pool)
        .await
        .expect("read the tables to capture");
    reconcile::reconcile(raw, DEFAULT_SCHEMA, &desired, Instant::now() + budget)
        .await
        .expect("capture pass")
}

/// Rotates the ring when the next slot is free, as the engine's tick does
/// once the active slot has aged ([`trellis::staging::rotate`] skips the
/// age), then seals and returns the sealed batch. Retires every drained
/// segment it can first, so slots free up as the test drains. A seal needs
/// no free slot and waits on no writer, so this never waits.
pub async fn seal(client: &mut Client) -> i64 {
    retire_drained_segments(client)
        .await
        .expect("retire drained segments");
    trellis::staging::rotate(client).await.expect("rotate");
    seal_api::seal(client, WAKE)
        .await
        .expect("seal")
        .sealed_seg_seq
}

/// Leaves the active segment as an older release's seal left it when it
/// stopped between its two phases: `sealed`, with no fence, and a new
/// active segment after it. Returns the unfenced segment. The next seal
/// completes it.
pub async fn leave_unfenced(client: &Client) -> i64 {
    client
        .query_one(
            "with s as (update segments set state = 'sealed', sealed_at = now() \
                        where seg_seq = (select active_seq from segment_pointer) \
                        returning seg_seq), \
                  n as (insert into segments (seg_seq, ring_slot, state) \
                        select seg_seq + 1, null, 'active' from s) \
             update segment_pointer set active_seq = active_seq + 1 \
             returning active_seq - 1",
            &[],
        )
        .await
        .expect("leave a segment unfenced")
        .get(0)
}

/// Drains `batch` to completion on worker `worker`, in its own task on a
/// pool counted as a background worker's (a drain that holds more than
/// `MAX_BACKGROUND_HELD` connections at once aborts the test). Claims again
/// until the claim wins nothing, and returns the last page's outcome.
pub async fn drain(pool: &trellis::pool::Pool, batch: i64, worker: &str) -> Option<ApplyOutcome> {
    let pool = pool.counting_as_background();
    let worker = worker.to_string();
    tokio::spawn(trellis::pool::count_background_connections_in(async move {
        let mut last = None;
        while let Some(outcome) = apply::drain_once(&pool, batch, &worker, 1, WAKE).await? {
            last = Some(outcome);
        }
        Ok::<_, trellis::staging::ApplyError>(last)
    }))
    .await
    .expect("drain task")
    .unwrap_or_else(|e| panic!("drain batch {batch}: {e:?}"))
}

/// Seals and drains until nothing is pending anywhere in the ring, running
/// every 1-1 `JOIN`'s pending fan-out to its end and collecting the
/// tombstones the drained prefix no longer needs each round. At most
/// [`SETTLE_ROUNDS`] rounds: a bounded deterministic loop, not a wait for
/// convergence.
pub async fn settle(pool: &trellis::pool::Pool, client: &mut Client) {
    for _ in 0..SETTLE_ROUNDS {
        let batch = seal(client).await;
        drain(pool, batch, "settle").await;
        trellis::staging::one_to_one_join_run_pending_fan_outs(pool)
            .await
            .expect("run the pending fan-outs");
        retire_drained_segments(client)
            .await
            .expect("retire drained segments");
        collect_tombstones(client)
            .await
            .expect("collect tombstones");
        if !has_pending(client).await.expect("has_pending") {
            return;
        }
    }
    panic!("pipeline did not reach quiescence within {SETTLE_ROUNDS} seal/drain rounds");
}

/// Starts every registered definition's build, as the staging worker does
/// (registration only records a definition, ADR-0002), and runs each build
/// to completion.
pub async fn start_and_settle_builds(pool: &trellis::pool::Pool) {
    trellis::intake::harness::start_registered_builds(pool)
        .await
        .expect("dispatch registered definitions' builds");
    trellis::staging::build::settle_builds(pool).await;
}

/// `target`'s stored status, read from the catalog by bare target name.
pub async fn status(raw: &Client, target: &str) -> TransformStatus {
    let text: String = raw
        .query_one(
            "select status from transform_definitions where split_part(target_table, '.', 2) = $1",
            &[&target],
        )
        .await
        .expect("read status")
        .get(0);
    StoredStatus::from_persisted(&text)
        .expect("a stored status")
        .into()
}

/// Every definition's stored status, by bare target name.
pub async fn statuses(raw: &Client) -> BTreeMap<String, TransformStatus> {
    raw.query(
        "select split_part(target_table, '.', 2), status from transform_definitions",
        &[],
    )
    .await
    .expect("read statuses")
    .into_iter()
    .map(|row| {
        let status = StoredStatus::from_persisted(row.get(1)).expect("a stored status");
        (row.get(0), status.into())
    })
    .collect()
}

/// Alternates [`reconcile_pass`], builds and [`settle`] until each of
/// `targets` is live: at most 8 rounds, not a wait for convergence.
pub async fn bring_live(raw: &mut Client, pool: &trellis::pool::Pool, targets: &[&str]) {
    for _ in 0..8 {
        bring_live_round(raw, pool).await;
        let all = statuses(raw).await;
        if targets
            .iter()
            .all(|t| all.get(*t) == Some(&TransformStatus::Live))
        {
            return;
        }
    }
    panic!(
        "{targets:?} did not all go live within 8 rounds: {:?}",
        statuses(raw).await
    );
}

/// [`bring_live`] for every definition, within 10 rounds.
pub async fn bring_live_all(raw: &mut Client, pool: &trellis::pool::Pool) {
    for _ in 0..10 {
        bring_live_round(raw, pool).await;
        if statuses(raw)
            .await
            .values()
            .all(|s| *s == TransformStatus::Live)
        {
            return;
        }
    }
    panic!("not every definition went live: {:?}", statuses(raw).await);
}

/// One staging-worker pass, the builds it starts, and a [`settle`].
async fn bring_live_round(raw: &mut Client, pool: &trellis::pool::Pool) {
    reconcile_pass(raw, pool).await;
    trellis::staging::build::settle_builds(pool).await;
    settle(pool, raw).await;
}

/// The `int4` column type.
pub fn int4() -> ValueType {
    ValueType::Integer(IntWidth::Int4)
}

/// Each of `names` as a `numeric` column.
pub fn numeric_columns(names: &[&str]) -> HashMap<String, ValueType> {
    names
        .iter()
        .map(|n| (n.to_string(), ValueType::Numeric))
        .collect()
}

/// Each `(name, type)` pair as a column map.
pub fn columns(pairs: &[(&str, ValueType)]) -> HashMap<String, ValueType> {
    pairs
        .iter()
        .map(|(name, ty)| (name.to_string(), *ty))
        .collect()
}

/// `sql`'s rows, each rendered as a row literal, `(1,25,2)`. `r.*` is always the
/// whole row; a bare `r` is the column, when `sql` returns one of that name.
pub async fn rows(client: &Client, sql: &str) -> Vec<String> {
    client
        .query(&format!("select (r.*)::text from ({sql}) r"), &[])
        .await
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|row| row.get(0))
        .collect()
}
