//! The plans of a `JOIN` build's statements over every cell or group,
//! read by `EXPLAIN` in the build's own transaction after
//! [`build`] ran, so its working tables hold the build's rows and
//! statistics: `P`'s insert sorted by cell, the compare by hash joins, and
//! `J.__matches` updated in key order.

use std::collections::HashMap;

use super::*;
use crate::integer::IntWidth;
use crate::pool::Pool;

async fn explain(txn: &Transaction<'_>, sql: &str) -> String {
    (txn.query(&format!("explain (costs off) {sql}"), &[]).await)
        .expect("explain")
        .iter()
        .map(|row| row.get::<_, String>(0))
        .collect::<Vec<_>>()
        .join("\n")
}

/// The part of `plan` from the first line holding `from` to the next
/// holding `to` (or the end).
fn section<'a>(plan: &'a str, from: &str, to: &str) -> &'a str {
    let start = plan
        .find(from)
        .unwrap_or_else(|| panic!("no {from}:\n{plan}"));
    let rest = &plan[start..];
    rest.find(to).map_or(rest, |end| &rest[..end])
}

#[tokio::test]
async fn a_join_builds_statements_over_every_cell_keep_their_plans() {
    let cluster = testkit::TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid dsn");
    let pool = Pool::new(&config).expect("pool");
    let mut client = pool.get().await.expect("client");
    // Enough posts that `J` is too big to scan for a few keys, as at scale.
    client
        .batch_execute(
            "create table public.posts (id bigint primary key, author integer, words integer); \
             insert into public.posts select g, g % 3000, g % 50 from generate_series(1, 150000) g; \
             create table public.post_tags (post bigint, tag text, primary key (post, tag)); \
             insert into public.post_tags select p, 'tag' || ((p * 7 + s) % 20) \
                 from generate_series(1, 30000) p, generate_series(1, 2) s; \
             analyze public.posts, public.post_tags",
        )
        .await
        .expect("seed");
    let columns = HashMap::from([
        ("post".to_string(), ValueType::Integer(IntWidth::Int8)),
        ("tag".to_string(), ValueType::Text),
    ]);
    let definition = crate::defs::install_definition(
        &pool,
        "TRANSFORM totals FROM post_tags JOIN posts ON posts.id = post_tags.post \
         GROUP BY post_tags.tag, posts.author SELECT COUNT(*) AS n, SUM(posts.words) AS w",
        &columns,
        "public",
    )
    .await
    .expect("define");
    let txn = crate::fence::begin(&mut client).await.expect("begin");
    build(&txn, pool.schema(), &definition, &BuildWork::Single)
        .await
        .expect("build");
    let mut plan = plan_for(&*txn, pool.schema(), &definition)
        .await
        .expect("plan");
    for side in [&mut plan.from, &mut plan.joined] {
        side.recompute = true;
        side.node = Some(side.plan.source_row().to_string());
    }
    let id = definition.id;
    txn.batch_execute(group_basis::BULK_PLAN_SETTINGS)
        .await
        .expect("settings");

    // `P`'s new cells are inserted in cell order, and only the cells `P`
    // held are matched against the update's rows (#1934).
    let side = &plan.from;
    let [_, write] = (side.plan).join_build_sql(&side.grouped, &side.matched, &side.deltas);
    txn.batch_execute(group_basis::CELL_WRITE_SETTINGS)
        .await
        .expect("settings");
    let cells = explain(&txn, &write).await;
    txn.batch_execute(group_basis::CELL_WRITE_RESET)
        .await
        .expect("reset");
    txn.batch_execute(group_basis::BULK_PLAN_SETTINGS)
        .await
        .expect("settings");
    let insert = section(
        &cells,
        &format!("Insert on {}", HiddenTable::FromPartials.name(id)),
        "CTE d",
    );
    let anti = section(insert, "Anti Join", "CTE Scan on up");
    assert!(anti.contains("Filter: (__hc IS NOT NULL)"), "{cells}");
    assert!(
        insert.contains(r#"Sort Key: "*SELECT* 1".post, "*SELECT* 1".tag"#),
        "{cells}"
    );

    // `J.__matches` is updated in key order, each key through `J`'s index.
    let product = explain(&txn, &plan.product_sql()).await;
    let matched = section(
        &product,
        &format!("Update on {}", HiddenTable::Matches.name(id)),
        "\n  CTE ",
    );
    for node in ["Nested Loop", "Sort Key: __dm.id", "Index Scan using"] {
        assert!(matched.contains(node), "{node}:\n{product}");
    }

    // The compare reads `T` and the target by hash joins, not a lookup per
    // group.
    let compare = explain(&txn, &plan.t.compare_held_sql(None, true)).await;
    let cur = section(&compare, "CTE cur", "CTE written");
    assert_eq!(cur.matches("Hash Cond: ((ARRAY[").count(), 2, "{compare}");
    for node in ["Nested Loop", "Index Scan", "Index Only Scan"] {
        assert!(!cur.contains(node), "{node}:\n{compare}");
    }

    txn.rollback().await.expect("rollback");
}

/// A rebuild in place updates every cell `P` holds, in the order `P` stores
/// them (ADR-0028, W2): each update's position in a trigger's log, against
/// the cell's position in `P` by `ctid` before the rebuild (#1934).
#[tokio::test]
async fn a_join_rebuild_in_place_updates_held_cells_in_stored_order() {
    let cluster = testkit::TestCluster::start();
    let db = cluster.create_isolated_database().await;
    let config = crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid dsn");
    let pool = Pool::new(&config).expect("pool");
    let mut client = pool.get().await.expect("client");
    client
        .batch_execute(
            "create table public.posts (id bigint primary key, author integer, words integer); \
             insert into public.posts select g, g % 300, g % 50 from generate_series(1, 5000) g; \
             create table public.post_tags (post bigint, tag text, primary key (post, tag)); \
             insert into public.post_tags select p, 'tag' || ((p * 7 + s) % 20) \
                 from generate_series(1, 5000) p, generate_series(1, 2) s; \
             analyze public.posts, public.post_tags",
        )
        .await
        .expect("seed");
    let columns = HashMap::from([
        ("post".to_string(), ValueType::Integer(IntWidth::Int8)),
        ("tag".to_string(), ValueType::Text),
    ]);
    let definition = crate::defs::install_definition(
        &pool,
        "TRANSFORM totals FROM post_tags JOIN posts ON posts.id = post_tags.post \
         GROUP BY post_tags.tag, posts.author SELECT COUNT(*) AS n, SUM(posts.words) AS w",
        &columns,
        "public",
    )
    .await
    .expect("define");
    let txn = crate::fence::begin(&mut client).await.expect("begin");
    build(&txn, pool.schema(), &definition, &BuildWork::Single)
        .await
        .expect("build");
    txn.commit().await.expect("commit");

    let p = HiddenTable::FromPartials.qualified(pool.schema(), definition.id);
    client
        .batch_execute(&format!(
            "create table public.p_log (seq bigserial, post bigint, tag text); \
             create function public.p_log() returns trigger language plpgsql as \
                 $$ begin insert into public.p_log (post, tag) values (new.post, new.tag); \
                 return new; end $$; \
             create trigger p_log before update on {p} \
                 for each row execute function public.p_log()"
        ))
        .await
        .expect("log updates");
    let stored: Vec<(i64, String)> = (client
        .query(&format!("select post, tag from {p} order by ctid"), &[]))
    .await
    .expect("stored order")
    .iter()
    .map(|row| (row.get(0), row.get(1)))
    .collect();
    assert_eq!(stored.len(), 10000);

    // A hash join past `work_mem` hands rows over batch by batch.
    client
        .batch_execute("set work_mem = '64kB'")
        .await
        .expect("work_mem");
    let txn = crate::fence::begin(&mut client).await.expect("begin");
    build(&txn, pool.schema(), &definition, &BuildWork::Single)
        .await
        .expect("rebuild");
    // The write may be a merge join on `ctid`, as here, or a nested loop
    // over the match with a TID scan inside, which keeps the match's stored
    // order: so the match is stored in `ctid` order.
    let plan = plan_for(&*txn, pool.schema(), &definition)
        .await
        .expect("plan");
    let in_order: bool = (txn.query_one(
        &format!(
            "select array_agg(__hc order by ctid) = array_agg(__hc order by __hc) from {}",
            plan.from.matched
        ),
        &[],
    ))
    .await
    .expect("match order")
    .get(0);
    assert!(in_order, "the match is not stored in ctid order");
    txn.commit().await.expect("commit");
    let updated: Vec<(i64, String)> = (client
        .query("select post, tag from public.p_log order by seq", &[]))
    .await
    .expect("update order")
    .iter()
    .map(|row| (row.get(0), row.get(1)))
    .collect();
    assert_eq!(updated.len(), stored.len());
    let first_out_of_order = (updated.iter().zip(&stored)).position(|(u, s)| u != s);
    assert_eq!(
        first_out_of_order, None,
        "updated in another order than stored"
    );
}
