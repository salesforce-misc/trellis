//! Integration tests for bucket partitioning and multi-worker claims
//! (stage 04's second half), run against a real, ephemeral Postgres
//! instance via the shared harness (`testkit::TestCluster`).
//!
//! See docs/staging-and-claiming/04-claiming-and-the-fold.md,
//! "Partitioning a batch across workers" and "The claim is a cursor", for
//! the design these tests hold the implementation to. Completion
//! (`draining -> drained`) and the real heartbeat/reclaim/pause
//! lease are out of scope — a claimed batch is expected to sit
//! in `draining` with rows in `seg_claims` by the end of every test here.

use crate::support::pipeline;

use std::collections::BTreeMap;
use std::time::Duration;
use testkit::connect_raw;

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::staging::{BucketFilter, SegmentState, claim, fold};

/// Claims in a transaction of its own and commits it. `claim::claim` takes a
/// transaction: it holds the segment row's lock until commit.
async fn claim_committed(
    client: &mut Client,
    seg_seq: i64,
    claimed_by: &str,
    live_workers: i64,
) -> Result<Vec<i16>, trellis::staging::StagingError> {
    let txn = client.transaction().await?;
    let won = claim::claim(&txn, seg_seq, claimed_by, live_workers).await?;
    txn.commit().await?;
    Ok(won)
}

async fn insert_recompute(client: &Client, table: &str, key: &str) {
    client
        .execute(
            &format!(
                "insert into {table} (src_table, key, op, hop_gen) \
                 values ('orders', $1, 'recompute', 0)"
            ),
            &[&key],
        )
        .await
        .expect("insert recompute row");
}

/// Inserts `n` distinct-keyed recompute rows into `table` as one multi-row
/// statement, fast enough for the `MIN_ROWS_TO_SPLIT`-crossing tests below.
async fn insert_many_recompute(client: &Client, table: &str, prefix: &str, n: usize) {
    let mut sql = format!("insert into {table} (src_table, key, op, hop_gen) values ");
    for i in 0..n {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push_str(&format!("('orders', '{prefix}-{i}', 'recompute', 0)"));
    }
    client
        .batch_execute(&sql)
        .await
        .unwrap_or_else(|e| panic!("insert {n} recompute rows into {table} failed: {e}"));
}

async fn segment_state(client: &Client, seg_seq: i64) -> SegmentState {
    let state: String = client
        .query_one("select state from segments where seg_seq = $1", &[&seg_seq])
        .await
        .expect("read segment state")
        .get(0);
    SegmentState::from_sql(&state).unwrap_or_else(|| panic!("unrecognized state {state:?}"))
}

async fn bucket_count_of(client: &Client, seg_seq: i64) -> i16 {
    client
        .query_one(
            "select bucket_count from segments where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("read bucket_count")
        .get(0)
}

/// The route Postgres assigned a key — deterministic (a stored generated
/// column, hashing `src_table || key`), so any one row for the key carries
/// the batch-wide answer.
async fn route_of(client: &Client, key: &str) -> i64 {
    let row = client
        .query_one(
            "select route from (
                 select route, key from seg_0
                 union all select route, key from seg_1
                 union all select route, key from seg_2
                 union all select route, key from seg_3
             ) rows where key = $1 limit 1",
            &[&key],
        )
        .await
        .unwrap_or_else(|e| panic!("route_of({key:?}) failed: {e}"));
    row.get(0)
}

/// The test oracle (doc 04: "Any host-language `bucket_of_route` should be
/// a test oracle written against the SQL"). Not a second production
/// definition — the engine's one bucket definition lives in
/// `fold.rs`'s SQL (`route % bucket_count = ANY(buckets)`); this exists
/// only so "the two agree" is a property these tests check.
fn bucket_of_route(route: i64, bucket_count: i64) -> i64 {
    route % bucket_count
}

#[tokio::test]
async fn partition_is_exact_the_union_of_per_bucket_folds_equals_the_whole_batch() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    let keys: Vec<String> = (0..50).map(|i| format!("k{i}")).collect();
    for key in &keys {
        insert_recompute(&client, "seg_0", key).await;
    }

    let seg_seq = pipeline::seal(&mut client).await;
    let txn = client.transaction().await.expect("begin fold txn");

    for &bucket_count in &[1i64, 3, 8] {
        let mut union_keys: Vec<String> = Vec::new();
        for b in 0..bucket_count {
            let folded = fold::fold(&txn, seg_seq, BucketFilter::buckets(bucket_count, vec![b]))
                .await
                .expect("fold one bucket");
            union_keys.extend(folded.into_iter().map(|f| f.key));
        }
        // Deliberately NOT deduped: a key that folded into two buckets would
        // appear twice here, inflating the length past `keys.len()`; a key in
        // zero buckets would deflate it. Either way this catches the failure —
        // deduping first would silently mask "none in two".
        union_keys.sort();
        assert_eq!(
            union_keys.len(),
            keys.len(),
            "bucket_count={bucket_count}: every key must land in exactly one bucket \
             (none in two, none in zero)"
        );

        let whole = fold::fold(&txn, seg_seq, BucketFilter::all())
            .await
            .expect("fold whole batch");
        let mut whole_keys: Vec<String> = whole.into_iter().map(|f| f.key).collect();
        whole_keys.sort();
        assert_eq!(
            union_keys, whole_keys,
            "bucket_count={bucket_count}: the per-bucket union must equal the whole-batch fold"
        );
    }
}

#[tokio::test]
async fn the_sql_bucket_definition_agrees_with_the_host_oracle() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    let keys: Vec<String> = (0..30).map(|i| format!("route-{i}")).collect();
    for key in &keys {
        insert_recompute(&client, "seg_0", key).await;
    }

    // Read each key's route before sealing changes nothing about it (route
    // is a stored generated column, fixed at insert).
    let mut routes: BTreeMap<String, i64> = BTreeMap::new();
    for key in &keys {
        routes.insert(key.clone(), route_of(&client, key).await);
    }

    let seg_seq = pipeline::seal(&mut client).await;
    let txn = client.transaction().await.expect("begin fold txn");

    for &bucket_count in &[1i64, 4, 8] {
        for b in 0..bucket_count {
            let folded = fold::fold(&txn, seg_seq, BucketFilter::buckets(bucket_count, vec![b]))
                .await
                .expect("fold one bucket");
            let sql_keys: std::collections::BTreeSet<String> =
                folded.into_iter().map(|f| f.key).collect();
            let oracle_keys: std::collections::BTreeSet<String> = keys
                .iter()
                .filter(|k| bucket_of_route(routes[*k], bucket_count) == b)
                .cloned()
                .collect();
            assert_eq!(
                sql_keys, oracle_keys,
                "bucket_count={bucket_count}, bucket={b}: SQL routing and the host oracle disagree"
            );
        }
    }
}

#[tokio::test]
async fn the_flip_cte_actually_runs_even_when_this_calls_share_is_empty() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    insert_recompute(&client, "seg_0", "solo-key").await;
    let seg_seq = pipeline::seal(&mut client).await;
    assert_eq!(bucket_count_of(&client, seg_seq).await, 1);

    // Pre-claim the batch's one bucket directly (bypassing `claim`), so a
    // subsequent `claim()` call's own `mine` CTE returns zero rows — this
    // is exactly the shape that would silently no-op the flip if
    // `flip_guard` were referenced from a lazily-evaluated `SELECT`-list
    // expression instead of a `FROM`-item: a naive `SELECT bucket, (SELECT
    // count(*) FROM flipped) FROM mine` never evaluates that subquery when
    // `mine` is empty, so `flipped` would never run and the state would
    // stay `sealed`.
    client
        .execute(
            "insert into seg_claims (seg_seq, bucket, claimed_by) values ($1, 0, 'other')",
            &[&seg_seq],
        )
        .await
        .expect("pre-claim bucket 0");
    assert_eq!(segment_state(&client, seg_seq).await, SegmentState::Sealed);

    let won = claim_committed(&mut client, seg_seq, "me", 1)
        .await
        .expect("claim");
    assert!(
        won.is_empty(),
        "every bucket was already claimed, so this call must win nothing: {won:?}"
    );
    assert_eq!(
        segment_state(&client, seg_seq).await,
        SegmentState::Draining,
        "the flip must commit even when this call's own claim share is empty"
    );
}

#[tokio::test]
async fn a_second_claim_of_an_already_draining_batch_still_succeeds() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    insert_recompute(&client, "seg_0", "k").await;
    let seg_seq = pipeline::seal(&mut client).await;
    client
        .execute(
            "update segments set bucket_count = 4 where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("widen bucket_count for this test");

    let first = claim_committed(&mut client, seg_seq, "w1", 2)
        .await
        .expect("first claim");
    assert!(!first.is_empty(), "the first claim must win something");
    assert_eq!(
        segment_state(&client, seg_seq).await,
        SegmentState::Draining
    );

    // A second claim against the now-draining batch must not fail just
    // because the flip's own `WHERE state = 'sealed'` no longer matches —
    // the flip is idempotent, scoped to "on the first claim only."
    let second = claim_committed(&mut client, seg_seq, "w2", 2)
        .await
        .expect("second claim against an already-draining batch must succeed");
    assert!(
        first.iter().all(|b| !second.contains(b)),
        "the two workers must not share a bucket: {first:?} vs {second:?}"
    );
}

#[tokio::test]
async fn two_overlapping_workers_get_disjoint_buckets_no_bucket_claimed_twice() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client_a = connect_raw(db.dsn()).await;
    let mut client_b = connect_raw(db.dsn()).await;

    insert_recompute(&client_a, "seg_0", "k").await;
    let seg_seq = pipeline::seal(&mut client_a).await;
    client_a
        .execute(
            "update segments set bucket_count = 8 where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("widen bucket_count for this test");

    // Both workers claim concurrently, each believing it can take half of
    // the (same) free set — the overlapping-shares case doc 04 calls out.
    let (won_a, won_b) = tokio::join!(
        claim_committed(&mut client_a, seg_seq, "worker-a", 2),
        claim_committed(&mut client_b, seg_seq, "worker-b", 2),
    );
    let won_a = won_a.expect("worker a claim");
    let won_b = won_b.expect("worker b claim");

    for b in &won_a {
        assert!(
            !won_b.contains(b),
            "bucket {b} was returned to both workers: {won_a:?} / {won_b:?}"
        );
    }

    let all_buckets: Vec<i16> = client_a
        .query(
            "select bucket from seg_claims where seg_seq = $1 order by bucket",
            &[&seg_seq],
        )
        .await
        .expect("read seg_claims")
        .into_iter()
        .map(|row| row.get(0))
        .collect();
    let mut deduped = all_buckets.clone();
    deduped.dedup();
    assert_eq!(
        all_buckets.len(),
        deduped.len(),
        "no bucket may appear twice in seg_claims: {all_buckets:?}"
    );
    assert!(
        all_buckets.iter().all(|b| (0..8).contains(b)),
        "every claimed bucket must be within 0..bucket_count: {all_buckets:?}"
    );
}

#[tokio::test]
async fn share_sizing_a_lone_worker_takes_everything_n_workers_take_about_a_nth() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    insert_recompute(&client, "seg_0", "solo").await;
    let solo_seg = pipeline::seal(&mut client).await;
    client
        .execute(
            "update segments set bucket_count = 8 where seg_seq = $1",
            &[&solo_seg],
        )
        .await
        .expect("widen bucket_count");

    let solo_share = claim_committed(&mut client, solo_seg, "solo-worker", 1)
        .await
        .expect("solo claim");
    assert_eq!(
        solo_share.len(),
        8,
        "a lone worker (live=1) must claim every free bucket in one call"
    );

    insert_recompute(&client, "seg_1", "quad").await;
    let quad_seg = pipeline::seal(&mut client).await;
    client
        .execute(
            "update segments set bucket_count = 8 where seg_seq = $1",
            &[&quad_seg],
        )
        .await
        .expect("widen bucket_count");

    let quad_share = claim_committed(&mut client, quad_seg, "one-of-four", 4)
        .await
        .expect("one-of-four claim");
    assert_eq!(
        quad_share.len(),
        2,
        "ceil(8 free / 4 live) = 2 buckets for the first of four workers"
    );
}

#[tokio::test]
async fn bucket_count_is_fixed_at_seal_from_row_count_alone_and_never_moves() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    // Below MIN_ROWS_TO_SPLIT (256): seals to a single bucket.
    insert_recompute(&client, "seg_0", "small-batch").await;
    let small_seg = pipeline::seal(&mut client).await;
    assert_eq!(
        bucket_count_of(&client, small_seg).await,
        1,
        "a batch under MIN_ROWS_TO_SPLIT must seal to a single bucket"
    );

    // At/above MIN_ROWS_TO_SPLIT: seals to SEG_BUCKETS.
    insert_many_recompute(
        &client,
        "seg_1",
        "big-batch",
        claim::MIN_ROWS_TO_SPLIT as usize,
    )
    .await;
    let big_seg = pipeline::seal(&mut client).await;
    assert_eq!(
        bucket_count_of(&client, big_seg).await,
        claim::SEG_BUCKETS as i16,
        "a batch at MIN_ROWS_TO_SPLIT must seal to SEG_BUCKETS buckets"
    );

    // Claiming the big batch (repeatedly) must never move its bucket_count.
    let _ = claim_committed(&mut client, big_seg, "w1", 1)
        .await
        .expect("claim big batch");
    assert_eq!(
        bucket_count_of(&client, big_seg).await,
        claim::SEG_BUCKETS as i16,
        "bucket_count must not change across claims"
    );
    let _ = claim_committed(&mut client, big_seg, "w2", 1)
        .await
        .expect("second claim against the same big batch");
    assert_eq!(
        bucket_count_of(&client, big_seg).await,
        claim::SEG_BUCKETS as i16,
        "bucket_count must still not have moved"
    );
}

#[tokio::test]
async fn drainer_registration_is_the_share_denominator_floored_at_one() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let client = connect_raw(db.dsn()).await;

    // No drainer has ever registered: the floor keeps this at 1, not 0.
    let count = claim::count_live_drainers(&client, Duration::from_secs(30))
        .await
        .expect("count live drainers (none registered)");
    assert_eq!(count, 1);

    claim::register_drainers(&client, &["w1"])
        .await
        .expect("register w1");
    claim::register_drainers(&client, &["w2"])
        .await
        .expect("register w2");
    claim::register_drainers(&client, &["w2"])
        .await
        .expect("re-register w2 (upsert, not a duplicate row)");

    let count = claim::count_live_drainers(&client, Duration::from_secs(30))
        .await
        .expect("count live drainers (two registered)");
    assert_eq!(count, 2);

    // A client registers all of its threads in one call: one row per id (a
    // repeated id is one row, as is an id already registered), and no ids
    // is no write.
    claim::register_drainers(&client, &["w2", "w3", "w4", "w3"])
        .await
        .expect("register a batch");
    claim::register_drainers::<&str>(&client, &[])
        .await
        .expect("register nothing");
    let count = claim::count_live_drainers(&client, Duration::from_secs(30))
        .await
        .expect("count live drainers (four registered)");
    assert_eq!(count, 4);
}

/// Every process start registers drainers under a fresh worker
/// id, so the maintenance loop's sweep is all that bounds the table. It
/// removes a row last seen before its horizon and keeps a live one.
#[tokio::test]
async fn the_drainer_sweep_deletes_only_rows_older_than_its_horizon() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let client = connect_raw(db.dsn()).await;

    claim::register_drainers(&client, &["dead"])
        .await
        .expect("register dead");
    claim::register_drainers(&client, &["live"])
        .await
        .expect("register live");
    client
        .execute(
            "update drainers set last_seen = now() - interval '1 hour' \
             where drainer_id = 'dead'",
            &[],
        )
        .await
        .expect("age the dead drainer");

    let swept = claim::reclaim_stale_drainers(&client, Duration::from_secs(30))
        .await
        .expect("sweep drainers");
    assert_eq!(swept, 1);
    let left: Vec<String> = client
        .query("select drainer_id from drainers", &[])
        .await
        .expect("read drainers")
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(left, ["live"]);
}

/// `register_drainers` and the heartbeat daemon upsert overlapping drainer
/// ids concurrently, so both must lock rows in one order (sorted) whatever
/// order the ids arrive in, or two upserts deadlock. A blocker holds the
/// middle row; the upsert, given the ids in reverse, parks on it, and by then
/// it holds exactly the rows that sort before it.
#[tokio::test]
async fn the_drainer_upsert_locks_rows_in_sorted_order() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let seed = connect_raw(db.dsn()).await;
    let ids: Vec<String> = (0..20).map(|i| format!("d{i:02}")).collect();
    claim::register_drainers(&seed, &ids)
        .await
        .expect("seed the drainer rows");

    let mut blocker = connect_raw(db.dsn()).await;
    let blocker_txn = blocker.transaction().await.expect("begin blocker");
    blocker_txn
        .execute(
            "select 1 from drainers where drainer_id = 'd10' for update",
            &[],
        )
        .await
        .expect("lock the middle row");

    let upserter = connect_raw(db.dsn()).await;
    let reversed: Vec<String> = ids.iter().rev().cloned().collect();
    let upsert = tokio::spawn(async move {
        claim::register_drainers(&upserter, &reversed)
            .await
            .expect("upsert behind the blocker");
    });

    // Waiting on a precondition, not on convergence: the upsert is parked
    // on the blocker's row lock.
    testkit::wait_until(
        "the upsert to block on the middle row",
        Duration::from_secs(30),
        || async {
            seed.query_one(
                "select exists (select 1 from pg_stat_activity \
                 where datname = current_database() and wait_event_type = 'Lock')",
                &[],
            )
            .await
            .expect("read pg_stat_activity")
            .get::<_, bool>(0)
        },
    )
    .await;

    let mut probe = connect_raw(db.dsn()).await;
    let probe_txn = probe.transaction().await.expect("begin probe");
    let unlocked: Vec<String> = probe_txn
        .query(
            "select drainer_id from drainers order by drainer_id for update skip locked",
            &[],
        )
        .await
        .expect("read the rows nobody holds")
        .iter()
        .map(|row| row.get(0))
        .collect();
    probe_txn.rollback().await.expect("release the probe");
    assert_eq!(unlocked, ids[11..]);

    blocker_txn.commit().await.expect("release the blocker");
    upsert.await.expect("upsert task");
}

#[tokio::test]
async fn held_share_reads_the_claims_table_rather_than_recomputing() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let mut client = connect_raw(db.dsn()).await;

    insert_recompute(&client, "seg_0", "k").await;
    let seg_seq = pipeline::seal(&mut client).await;
    client
        .execute(
            "update segments set bucket_count = 8 where seg_seq = $1",
            &[&seg_seq],
        )
        .await
        .expect("widen bucket_count");

    let won = claim_committed(&mut client, seg_seq, "me", 2)
        .await
        .expect("claim");
    assert!(!won.is_empty());

    let share = claim::held_share(&client, seg_seq, "me")
        .await
        .expect("held_share");
    let mut won_sorted = won.clone();
    won_sorted.sort_unstable();
    assert_eq!(share.buckets(), won_sorted, "the share is what `claim` won");
    let filter = share.filter(share.buckets());
    // The one key routes to exactly one bucket, which is either in `won`
    // or not; either way the fold must agree with what `seg_claims` says
    // "me" holds. Read before opening the fold transaction below, since
    // `route_of` needs its own immutable borrow of `client`.
    let route = route_of(&client, "k").await;
    let expected_bucket = bucket_of_route(route, 8);

    // The filter must reflect exactly the rows `seg_claims` holds for "me",
    // not e.g. every bucket or a freshly recomputed half.
    let txn = client.transaction().await.expect("begin fold txn");
    let folded = fold::fold(&txn, seg_seq, filter)
        .await
        .expect("fold with owned filter");
    if won.contains(&(expected_bucket as i16)) {
        assert_eq!(
            folded.len(),
            1,
            "the owned filter must include a bucket it holds"
        );
    } else {
        assert_eq!(
            folded.len(),
            0,
            "the owned filter must not include a bucket it does not hold"
        );
    }
}
