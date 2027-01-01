//! A `live` transform's promise covers every form of DML (ADR-0002, "What
//! `live` promises"): against a running engine, a token taken after the
//! commit and awaited is the whole wait.
//!
//! Left out: a `MERGE` on a partitioned table, which Postgres bugs break
//! (`docs/known-correctness-gaps.md#a-merge-that-moves-a-row-to-another-partition`,
//! `docs/known-correctness-gaps.md#a-merge-that-inserts-a-row-then-updates-others`).

use std::time::Duration;

use testkit::TestCluster;
use tokio_postgres::Client;
use trellis::{Config, Trellis, TrellisOptions};

use crate::support::pipeline::{connect, rows};
use crate::support::wait_live::wait_for_live;

const SCHEMA: &str = "\
    create table public.owners (id int primary key); \
    create table public.a (id int primary key, \
      owner int references public.owners on delete cascade, k int, v int); \
    create index on public.a (k); \
    create table public.b (k int primary key, w int); \
    create table public.p (r int, id int, v int, primary key (r, id)) partition by list (r); \
    create table public.p1 partition of public.p for values in (1); \
    create table public.p2 partition of public.p for values in (2); \
    insert into public.owners values (1), (2), (3), (4); \
    insert into public.a select i, 1 + i % 4, i % 5, i from generate_series(1, 40) i; \
    insert into public.b select i, i * 10 from generate_series(0, 3) i; \
    insert into public.p select 1 + i % 2, i, i from generate_series(1, 20) i";

/// Each target, its definition, its columns, and the query it must equal.
const TRANSFORMS: [(&str, &str, &str, &str); 5] = [
    (
        "one_to_one",
        "TRANSFORM one_to_one FROM a SELECT k AS k, v AS v",
        "id, k, v",
        "select id, k, v from public.a",
    ),
    (
        "totals",
        "TRANSFORM totals FROM a GROUP BY k SELECT COUNT(*) AS n, SUM(v) AS s",
        "k, n, s",
        "select k, count(*), sum(v) from public.a group by k",
    ),
    (
        "joined",
        "TRANSFORM joined FROM a LEFT JOIN b ON a.k = b.k SELECT a.v AS v, b.w AS w",
        "id, v, w",
        "select a.id, a.v, b.w from public.a left join public.b on a.k = b.k",
    ),
    (
        "joined_totals",
        "TRANSFORM joined_totals FROM a INNER JOIN b ON a.k = b.k GROUP BY a.k \
         SELECT a.k AS k, SUM(a.v) AS s, SUM(b.w) AS w",
        "k, s, w",
        "select a.k, sum(a.v), sum(b.w) from public.a join public.b on a.k = b.k group by a.k",
    ),
    (
        "partitioned_totals",
        "TRANSFORM partitioned_totals FROM p GROUP BY r SELECT COUNT(*) AS n, SUM(v) AS s",
        "r, n, s",
        "select r, count(*), sum(v) from public.p group by r",
    ),
];

/// One statement per form. `{a_rows}` and `{p1_rows}` are CSV files.
const STATEMENTS: [&str; 23] = [
    "insert into public.a select i, 1 + i % 4, i % 5, i from generate_series(41, 50) i",
    "insert into public.b values (4, 40), (5, 50)",
    "insert into public.a select i, 1, 5, i from generate_series(46, 55) i \
     on conflict (id) do update set k = excluded.k, v = a.v + 1",
    "insert into public.a select i, 2, 5, i from generate_series(51, 60) i \
     on conflict do nothing",
    "update public.a set v = v + 1 where id % 2 = 0",
    "update public.b set w = w + 1",
    "update public.a set k = (k + 1) % 6 where id % 3 = 0",
    "update public.a set id = id + 1000 where id % 10 = 0",
    "update public.a set v = b.w from public.b where a.k = b.k and a.id % 4 = 1",
    "delete from public.a where id % 11 = 0",
    "delete from public.b where k = 5",
    // Deletes its rows of `a` by the cascade.
    "delete from public.owners where id = 1",
    "with moved as (delete from public.a where id < 10 returning *) \
     insert into public.a select id + 2000, owner, k, v from moved",
    "merge into public.a using generate_series(20, 70) as s(i) on a.id = s.i \
     when matched and i % 3 = 0 then delete \
     when matched then update set k = (k + 1) % 5, v = v + 7 \
     when not matched then insert values (i, 2, i % 5, i)",
    "copy public.a from '{a_rows}' (format csv)",
    // A partitioned source, through the parent and straight to a partition.
    "insert into public.p select 1 + i % 2, i, i from generate_series(21, 30) i",
    "update public.p set v = v + 1 where id % 2 = 0",
    // Moves each row to the other partition.
    "update public.p set r = 3 - r where id % 5 = 0",
    "delete from public.p where id % 9 = 0",
    "insert into public.p1 select 1, i, i from generate_series(31, 40) i",
    "update public.p2 set v = v + 5",
    "delete from public.p1 where id % 8 = 0",
    "copy public.p1 from '{p1_rows}' (format csv)",
];

async fn sorted(raw: &Client, sql: &str) -> Vec<String> {
    let mut rows = rows(raw, sql).await;
    rows.sort_unstable();
    rows
}

#[tokio::test]
async fn a_token_awaited_after_any_dml_commit_covers_it() {
    let cluster = TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let raw = connect(db.dsn()).await;
    raw.batch_execute(SCHEMA).await.expect("create the sources");

    let trellis = Trellis::connect(
        Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions {
            staging: true,
            drain_threads: 2,
            ..Default::default()
        },
    )
    .await
    .expect("start the engine");
    for (_, definition, _, _) in TRANSFORMS {
        trellis.apply(definition).await.expect(definition);
    }
    for (target, _, _, _) in TRANSFORMS {
        wait_for_live(&trellis, target).await;
    }

    // In the cluster's own directory, which is removed with it.
    let csv = |name: &str, rows: &str| {
        let path = cluster.data_dir().join(name);
        std::fs::write(&path, rows).expect("write a CSV file");
        path.to_str().expect("a UTF-8 path").to_string()
    };
    let a_rows = csv("a_rows.csv", "3001,2,1,7\n3002,3,2,8\n3003,4,9,9\n");
    let p1_rows = csv("p1_rows.csv", "1,3001,7\n1,3002,8\n");

    for statement in STATEMENTS {
        let statement = statement
            .replace("{a_rows}", &a_rows)
            .replace("{p1_rows}", &p1_rows);
        let changed = raw
            .execute(&statement, &[])
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e:?}"));
        assert!(changed > 0, "{statement}: changed no row");

        let token = trellis.watermark_token().await.expect("watermark token");
        trellis
            .await_converged(token, Duration::from_secs(30))
            .await
            .unwrap_or_else(|e| panic!("{statement}: {e}"));

        for (target, _, columns, query) in TRANSFORMS {
            assert_eq!(
                sorted(&raw, &format!("select {columns} from public.{target}")).await,
                sorted(&raw, query).await,
                "{target} after {statement}"
            );
        }
    }
    trellis.shutdown().await.expect("shut down");
}
