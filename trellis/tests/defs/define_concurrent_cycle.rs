//! Concurrent defines that would close a table cycle between them never
//! all commit: each locks its tables' `schema_nodes` rows before its cycle
//! check, so two defines sharing a table run one after the other or
//! deadlock, and a target another definition already reads is refused.
//!
//! The ring tests race freely: whichever way the race goes, at least one
//! define is refused and the stored graph has no cycle. The last test forces
//! the order that needs the node-row locks.

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::{Config, Trellis, TrellisOptions};

async fn raw(dsn: &str) -> Client {
    let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
        .await
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
        .batch_execute(&format!(
            "set search_path to {}, public",
            trellis::config::DEFAULT_SCHEMA
        ))
        .await
        .expect("search_path");
    client
}

async fn handle(db: &testkit::TestDatabase) -> Trellis {
    Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("config"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect")
}

/// Defines `t1 -> t2 -> ... -> tn -> t1` with one concurrent define per
/// edge, each adopting its (empty, existing) target.
async fn define_ring(n: usize) {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let ctl = raw(db.dsn()).await;
    for i in 0..n {
        ctl.batch_execute(&format!(
            "create table public.t{i} (id bigint, v numeric, primary key (id))"
        ))
        .await
        .expect("a ring table");
    }
    let mut defines = Vec::new();
    for i in 0..n {
        let trellis = handle(&db).await;
        let statement = format!(
            "TRANSFORM t{} ADOPT EXISTING TABLE FROM t{i} SELECT v AS v",
            (i + 1) % n
        );
        defines.push(tokio::spawn(async move {
            trellis.apply(&statement).await.map(|_| ())
        }));
    }
    let mut defined = 0;
    for define in defines {
        match define.await.expect("the define's task") {
            Ok(()) => defined += 1,
            Err(err) => eprintln!("refused: {}", err.to_string().lines().next().unwrap_or("")),
        }
    }
    eprintln!("defined {defined} of {n}");
    assert!(defined < n, "every define of the ring committed");
    let edges: i64 = ctl
        .query_one("select count(*) from schema_edges", &[])
        .await
        .expect("count the edges")
        .get(0);
    assert_eq!(edges, defined as i64, "one edge per committed define");
    assert!(edges < n as i64, "the stored graph holds the whole ring");
}

#[tokio::test]
async fn two_concurrent_defines_never_close_a_cycle() {
    define_ring(2).await;
}

#[tokio::test]
async fn three_concurrent_defines_never_close_a_cycle() {
    define_ring(3).await;
}

/// How many of this database's other sessions wait on a lock.
async fn lock_waiters(ctl: &Client) -> i64 {
    ctl.query_one(
        "select count(*) from pg_catalog.pg_stat_activity \
         where datname = current_database() and pid <> pg_backend_pid() \
           and wait_event_type = 'Lock'",
        &[],
    )
    .await
    .expect("count lock waiters")
    .get(0)
}

/// Until `n` sessions wait on a lock. A define blocks on a lock it can't
/// take and nothing else moves it on, so this ends once it gets there.
async fn until_lock_waiters(ctl: &Client, n: i64) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    while lock_waiters(ctl).await < n {
        assert!(
            std::time::Instant::now() < deadline,
            "{n} sessions never waited on a lock"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// The order the race above leaves to chance, forced. A lock on both tables
/// holds `t0 -> t1` at its adoption, past its node upserts, cycle check and
/// reader check. `t1 -> t0` then waits on the `schema_nodes` rows `t0 -> t1`
/// holds, so it checks for a cycle only once `t0 -> t1` has committed, and
/// is refused. Were the node rows not held to commit, `t1 -> t0` would pass
/// every check before `t0 -> t1` commits, wait on the lock too, and both
/// would commit a cycle.
#[tokio::test]
async fn a_define_waits_on_the_node_rows_and_sees_the_cycle() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let ctl = raw(db.dsn()).await;
    ctl.batch_execute(
        "create table public.t0 (id bigint, v numeric, primary key (id)); \
         create table public.t1 (id bigint, v numeric, primary key (id))",
    )
    .await
    .expect("the tables");
    let mut gate = raw(db.dsn()).await;
    let gate = gate.transaction().await.expect("begin");
    gate.batch_execute("lock table public.t0, public.t1 in access exclusive mode")
        .await
        .expect("lock both tables");

    let first = handle(&db).await;
    let first = tokio::spawn(async move {
        first
            .apply("TRANSFORM t1 ADOPT EXISTING TABLE FROM t0 SELECT v AS v")
            .await
    });
    until_lock_waiters(&ctl, 1).await;
    let second = handle(&db).await;
    let second = tokio::spawn(async move {
        second
            .apply("TRANSFORM t0 ADOPT EXISTING TABLE FROM t1 SELECT v AS v")
            .await
    });
    until_lock_waiters(&ctl, 2).await;
    gate.rollback().await.expect("release the tables");

    first
        .await
        .expect("the first define's task")
        .expect("t0 -> t1 is defined");
    let refused = second
        .await
        .expect("the second define's task")
        .expect_err("t1 -> t0 closes a cycle");
    assert!(
        refused.to_string().starts_with("T0047"),
        "refused as a cycle: {refused}"
    );
    let edges: i64 = ctl
        .query_one("select count(*) from schema_edges", &[])
        .await
        .expect("count the edges")
        .get(0);
    assert_eq!(edges, 1);
}
