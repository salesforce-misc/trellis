//! `Trellis::status` of a `JOIN` transform: the hidden tables'
//! sizes and the warning when `P` approaches the fact table. Warnings only:
//! the definition's status is unaffected. (The source indexes a JOIN needs
//! are `source_index.rs`'s.) Nothing here waits for anything: each report is a
//! catalog read, and the sizes are made current by an explicit `ANALYZE`.

use crate::support::pipeline;

use pipeline::connect;
use testkit::TestCluster;
use trellis::config::DEFAULT_SCHEMA;
use trellis::{Config, JoinStatus, Trellis, TrellisOptions};

const BY_REGION: &str = "TRANSFORM by_region FROM orders LEFT JOIN items \
     ON orders.id = items.order_id GROUP BY orders.region \
    WITHOUT SOURCE INDEX SELECT orders.region AS region, COUNT(*) AS n, SUM(items.qty) AS qty";

async fn join_status(trellis: &Trellis) -> JoinStatus {
    trellis
        .status("by_region")
        .await
        .expect("status")
        .expect("the definition exists")
        .join
        .expect("a JOIN reports its join status")
}

#[tokio::test]
async fn status_reports_hidden_tables_and_a_large_p() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.orders (id integer primary key, region text); \
         create table public.items (id integer primary key, order_id integer, qty integer); \
         create index on public.items (order_id)",
    )
    .await
    .expect("create tables");
    let trellis = Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect");
    trellis.apply(BY_REGION).await.expect("define");

    // A fresh definition: four empty hidden tables and no warning.
    let fresh = join_status(&trellis).await;
    let names: Vec<_> = fresh.hidden_tables.iter().map(|t| t.table).collect();
    assert_eq!(names, ["P", "M", "J", "T"]);
    assert!(fresh.hidden_tables.iter().all(|t| t.estimated_rows == 0));
    assert!(fresh.hidden_tables.iter().all(|t| t.bytes > 0));
    assert_eq!(fresh.partials_warning, None);

    // A P about as big as the fact table warns; one that compresses it
    // does not.
    let id: i64 = raw
        .query_one(
            "select id from transform_definitions where target_table = 'public.by_region'",
            &[],
        )
        .await
        .expect("id")
        .get(0);
    raw.batch_execute(&format!(
        "insert into public.orders select g, 'r' || g from generate_series(1, 2000) g; \
         insert into {DEFAULT_SCHEMA}.join_{id}_p (region, id, __n) \
             select 'r' || g, g, 1 from generate_series(1, 400) g; \
         analyze public.orders; analyze {DEFAULT_SCHEMA}.join_{id}_p"
    ))
    .await
    .expect("seed");
    assert_eq!(join_status(&trellis).await.partials_warning, None);
    raw.batch_execute(&format!(
        "insert into {DEFAULT_SCHEMA}.join_{id}_p (region, id, __n) \
             select 'r' || g, g, 1 from generate_series(401, 1500) g; \
         analyze {DEFAULT_SCHEMA}.join_{id}_p"
    ))
    .await
    .expect("grow P");
    let status = join_status(&trellis).await;
    let warning = status.partials_warning.expect("P is 75% of the fact table");
    assert_eq!((warning.partials_rows, warning.fact_rows), (1500, 2000));
    let p = &status.hidden_tables[0];
    assert_eq!((p.table, p.estimated_rows), ("P", 1500));
}

/// With a `WHERE` on the `FROM` table, `P` holds only the rows it keeps,
/// so the warning compares `P` with the planner's estimate of those rows:
/// a `P` that is small against the whole table but as big as the rows it
/// summarises warns.
#[tokio::test]
async fn a_filtered_p_is_compared_with_the_rows_the_where_keeps() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.orders (id integer primary key, region text); \
         create table public.items (id integer primary key, order_id integer, qty integer); \
         create index on public.items (order_id); \
         insert into public.orders select g, 'r' || g from generate_series(1, 4000) g; \
         analyze public.orders",
    )
    .await
    .expect("create tables");
    let trellis = Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect");
    trellis
        .apply(&format!("{BY_REGION} WHERE orders.id <= 2000"))
        .await
        .expect("define");
    let id: i64 = raw
        .query_one(
            "select id from transform_definitions where target_table = 'public.by_region'",
            &[],
        )
        .await
        .expect("id")
        .get(0);
    // 1500 cells: 37.5% of the table, 75% of the rows the `WHERE` keeps.
    raw.batch_execute(&format!(
        "insert into {DEFAULT_SCHEMA}.join_{id}_p (region, id, __n) \
             select 'r' || g, g, 1 from generate_series(1, 1500) g; \
         analyze {DEFAULT_SCHEMA}.join_{id}_p"
    ))
    .await
    .expect("seed P");
    let status = join_status(&trellis).await;
    let warning = status
        .partials_warning
        .expect("P is 75% of the rows the WHERE keeps");
    assert!(
        (1800..=2200).contains(&warning.fact_rows),
        "the planner's estimate of the kept rows: {}",
        warning.fact_rows
    );
}

#[tokio::test]
async fn a_plain_transform_has_no_join_status() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute("create table public.orders (id integer primary key, region text)")
        .await
        .expect("create table");
    let trellis = Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect");
    trellis
        .apply("TRANSFORM plain FROM orders SELECT region AS r")
        .await
        .expect("define");
    let status = trellis
        .status("plain")
        .await
        .expect("status")
        .expect("exists");
    assert_eq!(status.join, None);
}

/// The kept-rows estimate never waits on the `FROM` table's lock: a
/// migration holding it (or queued for it) leaves `status` answering at
/// once, with the table's own estimate.
#[tokio::test]
async fn a_filtered_p_estimate_does_not_wait_on_the_table_lock() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.orders (id integer primary key, region text); \
         create table public.items (id integer primary key, order_id integer, qty integer); \
         create index on public.items (order_id)",
    )
    .await
    .expect("create tables");
    let trellis = Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect");
    trellis
        .apply(&format!("{BY_REGION} WHERE orders.id <= 2000"))
        .await
        .expect("define");
    let migration = connect(db.dsn()).await;
    migration
        .batch_execute("begin; lock table public.orders in access exclusive mode")
        .await
        .expect("lock");
    let status = tokio::time::timeout(std::time::Duration::from_secs(30), join_status(&trellis))
        .await
        .expect("status answers while the table is locked");
    assert!(status.partials_warning.is_none());
    migration.batch_execute("rollback").await.expect("unlock");
}

/// A hidden table dropped while `status` waits to size it (the definition is
/// being dropped or redefined) is left out: `status` answers.
#[tokio::test]
async fn a_hidden_table_dropped_while_it_is_sized_is_left_out() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(
        "create table public.orders (id integer primary key, region text); \
         create table public.items (id integer primary key, order_id integer, qty integer); \
         create index on public.items (order_id)",
    )
    .await
    .expect("create tables");
    let trellis = Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect");
    trellis.apply(BY_REGION).await.expect("define");
    let id: i64 = raw
        .query_one(
            "select id from transform_definitions where target_table = 'public.by_region'",
            &[],
        )
        .await
        .expect("id")
        .get(0);
    let dropping = connect(db.dsn()).await;
    let pid: i32 = dropping
        .query_one("select pg_backend_pid()", &[])
        .await
        .expect("pid")
        .get(0);
    // `T` is sized last, so nothing reads it after its size.
    dropping
        .batch_execute(&format!(
            "begin; drop table {DEFAULT_SCHEMA}.join_{id}_t cascade"
        ))
        .await
        .expect("drop");
    let status = tokio::spawn(async move { join_status(&trellis).await });
    // Bounded wait for `status` to queue behind the drop's lock.
    let mut blocked = false;
    for _ in 0..600 {
        blocked = raw
            .query_one(
                "select exists (select 1 from pg_stat_activity \
                                where $1 = any(pg_blocking_pids(pid)))",
                &[&pid],
            )
            .await
            .expect("blocked")
            .get(0);
        if blocked {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(blocked, "status waits for the drop");
    dropping.batch_execute("commit").await.expect("commit");
    let status = status.await.expect("status doesn't panic");
    let names: Vec<_> = status.hidden_tables.iter().map(|t| t.table).collect();
    assert_eq!(names, ["P", "M", "J"]);
}
