//! ADR-0017 P5: a leaf or middle `TRUNCATE` queues that
//! node's correction, and a root `TRUNCATE` clears the target once.
//!
//! Each test builds a partitioned `public.items` and an aggregate over it,
//! kept live by the hand-driven pipeline (`support/drain_driver.rs`),
//! truncates part of the tree, drains the ring (whose seal queues the
//! correction) and runs the correction engine. The oracle is a from-scratch
//! `GROUP BY` over the source. Nothing waits for convergence: the
//! pass, the drain and the engine are called by hand.

use crate::support::drain_driver;

use std::time::{Duration, Instant};

use drain_driver::Driver;
use trellis::capture::partitions::{self, PendingCorrection};
use trellis::config::DEFAULT_SCHEMA;
use trellis::defs::ValueType;
use trellis::staging::partition_correction::{self, Options, Outcome};

const SOURCE: &str = "public.items";
const DEFINITION: &str = "TRANSFORM agg FROM public.items GROUP BY g WITHOUT SOURCE INDEX SELECT SUM(v) AS total, COUNT(*) AS n";

/// `items` range-partitioned on `g`: leaves `items_p0`..`items_p3` hold the
/// groups 0-3, 4-7, 8-11 and 12-15. 160 rows, ten per group, `v` the id.
const FLAT: &str = "create table public.items (id integer not null, g integer not null, \
         v integer not null, primary key (g, id)) partition by range (g); \
     create table public.items_p0 partition of public.items for values from (0) to (4); \
     create table public.items_p1 partition of public.items for values from (4) to (8); \
     create table public.items_p2 partition of public.items for values from (8) to (12); \
     create table public.items_p3 partition of public.items for values from (12) to (16); \
     insert into public.items select i, i % 16, i from generate_series(1, 160) i;";

/// The same rows under a middle: `items_m` holds the groups 0-7 in two list
/// leaves, `items_p2` and `items_p3` the rest.
const NESTED: &str = "create table public.items (id integer not null, g integer not null, \
         v integer not null, primary key (g, id)) partition by range (g); \
     create table public.items_m partition of public.items for values from (0) to (8) \
         partition by list (g); \
     create table public.items_m0 partition of public.items_m for values in (0, 1, 2, 3); \
     create table public.items_m1 partition of public.items_m for values in (4, 5, 6, 7); \
     create table public.items_p2 partition of public.items for values from (8) to (12); \
     create table public.items_p3 partition of public.items for values from (12) to (16); \
     insert into public.items select i, i % 16, i from generate_series(1, 160) i;";

struct Fx {
    d: Driver,
}

impl Fx {
    async fn start(ddl: &str) -> Fx {
        let (schema, seed) = drain_driver::split_seed(ddl);
        let d = Driver::start(
            &schema,
            &[
                ("id", ValueType::Integer(trellis::integer::IntWidth::Int4)),
                ("g", ValueType::Integer(trellis::integer::IntWidth::Int4)),
                ("v", ValueType::Integer(trellis::integer::IntWidth::Int4)),
            ],
            &[DEFINITION],
            &[SOURCE],
        )
        .await;
        let mut fx = Fx { d };
        // The first sight of the source records its tree and queues nothing.
        fx.pass().await;
        assert!(fx.queue().await.is_empty());
        fx.exec(&seed).await;
        fx.d.settle().await;
        assert_eq!(fx.wrong_groups().await, Vec::<i32>::new());
        fx
    }

    /// The capture half of one staging-worker pass.
    async fn pass(&mut self) {
        let desired = trellis::defs::tables_to_capture(self.d.pool())
            .await
            .expect("tables to capture");
        let outcome = trellis::capture::reconcile::reconcile(
            &mut self.d.ctl,
            DEFAULT_SCHEMA,
            &desired,
            Instant::now() + Duration::from_secs(5),
        )
        .await
        .expect("pass");
        assert!(outcome.failed.is_empty(), "{:?}", outcome.failed);
    }

    async fn queue(&self) -> Vec<PendingCorrection> {
        partitions::pending_corrections(&self.d.ctl, SOURCE)
            .await
            .expect("the queue")
    }

    /// The queue as `(kind, node, cause)`.
    async fn queued(&self) -> Vec<(String, String, String)> {
        self.queue()
            .await
            .into_iter()
            .map(|c| (c.kind, c.node_name, c.cause))
            .collect()
    }

    /// The groups whose target row differs from a `GROUP BY` over the
    /// source.
    async fn wrong_groups(&self) -> Vec<i32> {
        self.d
            .ctl
            .query(
                "with want as (select g, sum(v) as total, count(*) as n \
                               from public.items group by g), \
                      have as (select g, total, n from public.agg) \
                 select coalesce(w.g, h.g::integer) \
                 from want w full join have h on h.g = w.g \
                 where w.total is distinct from h.total or w.n is distinct from h.n \
                 order by 1",
                &[],
            )
            .await
            .expect("oracle")
            .iter()
            .map(|r| r.get(0))
            .collect()
    }

    /// The target's row count.
    async fn target_rows(&self) -> i64 {
        self.d
            .ctl
            .query_one("select count(*) from public.agg", &[])
            .await
            .expect("target rows")
            .get(0)
    }

    async fn run(&self, options: &Options) -> Outcome {
        partition_correction::run_pending(self.d.pool(), options)
            .await
            .expect("run the pending corrections")
    }

    /// Runs the queued corrections to their end and drains the ring.
    async fn correct(&mut self) -> Outcome {
        let outcome = self.run(&Options::default()).await;
        self.d.settle().await;
        outcome
    }

    async fn exec(&self, sql: &str) {
        self.d
            .ctl
            .batch_execute(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn truncated(node: &str) -> (String, String, String) {
    (
        "truncated".to_string(),
        node.to_string(),
        "truncated".to_string(),
    )
}

fn range(from: i32, to: i32) -> Vec<i32> {
    (from..to).collect()
}

#[tokio::test]
async fn a_leaf_truncate_corrects_only_the_leafs_groups() {
    let mut fx = Fx::start(FLAT).await;
    // Rows written into the leaf after the truncate, in its transaction,
    // count.
    fx.exec(
        "begin; truncate public.items_p1; \
         insert into public.items values (1000, 5, 7), (1001, 6, 9); commit",
    )
    .await;
    fx.d.settle().await;
    assert_eq!(fx.queued().await, [truncated("public.items_p1")]);
    // No floor and no barrier: every other leaf's groups are exactly right,
    // and only the truncated leaf's are still counted.
    assert_eq!(fx.wrong_groups().await, range(4, 8));
    assert_eq!(fx.target_rows().await, 16);

    let outcome = fx.correct().await;
    assert_eq!(outcome.completed, 1);
    assert!(fx.queue().await.is_empty());
    assert_eq!(fx.wrong_groups().await, Vec::<i32>::new());
    // The emptied groups are gone; the two written after the truncate stay.
    assert_eq!(fx.target_rows().await, 14);
}

#[tokio::test]
async fn a_middle_truncate_corrects_the_middle_through_its_own_text() {
    let mut fx = Fx::start(NESTED).await;
    fx.exec("truncate public.items_m").await;
    fx.d.settle().await;
    // One correction, the middle's: its leaves' triggers fired under it and
    // staged nothing.
    assert_eq!(fx.queued().await, [truncated("public.items_m")]);
    assert_eq!(fx.wrong_groups().await, range(0, 8));

    fx.correct().await;
    assert!(fx.queue().await.is_empty());
    assert_eq!(fx.wrong_groups().await, Vec::<i32>::new());
    assert_eq!(fx.target_rows().await, 8);
}

#[tokio::test]
async fn a_root_truncate_clears_the_target_once_and_queues_nothing() {
    let mut fx = Fx::start(NESTED).await;
    fx.exec("truncate public.items").await;
    fx.d.settle().await;
    assert!(fx.queue().await.is_empty());
    assert_eq!(fx.wrong_groups().await, Vec::<i32>::new());
    assert_eq!(fx.target_rows().await, 0);
}

#[tokio::test]
async fn a_truncate_naming_several_nodes_queues_one_correction_per_node() {
    let mut fx = Fx::start(NESTED).await;
    fx.exec("truncate public.items_m0, public.items_p3").await;
    // `CASCADE` empties a leaf that references the table named.
    fx.exec(
        "create table public.parent (id integer primary key); \
         insert into public.parent select generate_series(0, 15); \
         alter table public.items_p2 add foreign key (g) references public.parent (id); \
         truncate public.parent cascade",
    )
    .await;
    fx.d.settle().await;
    let mut queued = fx.queued().await;
    queued.sort();
    assert_eq!(
        queued,
        [
            truncated("public.items_m0"),
            truncated("public.items_p2"),
            truncated("public.items_p3"),
        ]
    );
    let mut wrong = range(0, 4);
    wrong.extend(8..16);
    assert_eq!(fx.wrong_groups().await, wrong);

    let outcome = fx.correct().await;
    assert_eq!(outcome.completed, 3);
    assert_eq!(fx.wrong_groups().await, Vec::<i32>::new());
    assert_eq!(fx.target_rows().await, 4);
}

/// A column of a `NOT NULL` domain the definition doesn't read is in no ring
/// image: the correction's read of the ring's images as group columns never
/// fills it, so a leaf truncate is corrected as on any table (#2333).
#[tokio::test]
async fn a_leaf_truncate_is_corrected_beside_an_unread_not_null_domain_column() {
    let ddl = FLAT.replacen(
        "create table public.items (id integer not null, g integer not null, \
         v integer not null,",
        "create domain public.nn as integer not null; \
         create table public.items (id integer not null, g integer not null, \
         v integer not null, z public.nn default 0,",
        1,
    );
    assert_ne!(ddl, FLAT);
    let mut fx = Fx::start(&ddl).await;
    fx.exec("truncate public.items_p1").await;
    fx.d.settle().await;
    assert_eq!(fx.queued().await, [truncated("public.items_p1")]);
    assert_eq!(fx.wrong_groups().await, range(4, 8));
    let outcome = fx.correct().await;
    assert_eq!(outcome.completed, 1);
    assert_eq!(fx.wrong_groups().await, Vec::<i32>::new());
    assert_eq!(fx.target_rows().await, 12);
}

/// A leaf whose name holds a `.`, created or attached after capture is
/// installed, can't be captured: the pass pauses the readers naming it
/// (T0145) instead of failing the table every pass, `RESUME` refuses until
/// it is renamed, and after the rename the resume rebuilds the target.
#[tokio::test]
async fn a_leaf_whose_name_holds_a_dot_pauses_its_readers_until_it_is_renamed() {
    let leaf_triggers = "select count(*) from pg_catalog.pg_trigger t \
         join pg_catalog.pg_class c on c.oid = t.tgrelid \
         where not t.tgisinternal and c.relname in ('items.p4', 'items_p4')";
    let cases = [
        (
            "create",
            "create table public.\"items.p4\" partition of public.items \
             for values from (16) to (20); \
             insert into public.items values (1001, 16, 7)",
        ),
        (
            "attach",
            "create table public.\"items.p4\" (id integer not null, g integer not null, \
                 v integer not null, primary key (g, id)); \
             insert into public.\"items.p4\" values (1001, 16, 7); \
             alter table public.items attach partition public.\"items.p4\" \
                 for values from (16) to (20)",
        ),
    ];
    for (case, ddl) in cases {
        let mut fx = Fx::start(FLAT).await;
        fx.exec(ddl).await;
        fx.pass().await;
        assert_eq!(
            fx.d.rows("select status from transform_definitions").await,
            ["(paused)"],
            "{case}"
        );
        let failures = fx.d.rows("select error from capture_failures").await;
        assert!(
            failures.len() == 1
                && failures[0].contains("public.items.p4")
                && failures[0].contains("rename the partition"),
            "{case}: {failures:?}"
        );
        let triggers: i64 =
            fx.d.ctl
                .query_one(leaf_triggers, &[])
                .await
                .expect("triggers")
                .get(0);
        assert_eq!(triggers, 0, "{case}: the pass installs nothing on the leaf");
        // The pause holds on every later pass.
        fx.pass().await;
        let refused = trellis::staging::quarantine::resume_transform(fx.d.pool(), "agg").await;
        assert!(
            refused.is_err(),
            "{case}: resume refuses while the name holds a dot"
        );
        let columns = ["id", "g", "v"]
            .map(|c| {
                (
                    c.to_string(),
                    ValueType::Integer(trellis::integer::IntWidth::Int4),
                )
            })
            .into_iter()
            .collect();
        let refused = trellis::defs::install_definition(
            fx.d.pool(),
            "TRANSFORM agg2 FROM public.items GROUP BY g WITHOUT SOURCE INDEX \
             SELECT COUNT(*) AS n",
            &columns,
            "public",
        )
        .await
        .expect_err("define refuses the tree");
        assert!(
            refused.to_string().starts_with("T0145")
                && refused.to_string().contains("public.items.p4"),
            "{case}: {refused}"
        );

        fx.exec("alter table public.\"items.p4\" rename to items_p4")
            .await;
        trellis::staging::quarantine::resume_transform(fx.d.pool(), "agg")
            .await
            .expect("resume");
        fx.pass().await;
        let triggers: i64 =
            fx.d.ctl
                .query_one(leaf_triggers, &[])
                .await
                .expect("triggers")
                .get(0);
        assert_eq!(triggers, 5, "{case}");
        let id: i64 =
            fx.d.ctl
                .query_one("select id from transform_definitions", &[])
                .await
                .expect("id")
                .get(0);
        fx.d.settle().await;
        let pool = fx.d.pool().clone();
        trellis::staging::build::start_ready_builds(&mut fx.d.ctl, &pool, &[id])
            .await
            .expect("start the resumed build");
        trellis::staging::build::settle_builds(fx.d.pool()).await;
        fx.d.settle().await;
        assert_eq!(
            fx.wrong_groups().await,
            Vec::<i32>::new(),
            "{case}: rebuilt"
        );
        fx.exec("insert into public.items_p4 values (1002, 17, 9)")
            .await;
        fx.d.settle().await;
        assert_eq!(
            fx.wrong_groups().await,
            Vec::<i32>::new(),
            "{case}: captured"
        );
    }
}

/// A tree of [`SINGLE_TRANSACTION_TABLES`] or more nodes uninstalls node by
/// node: once a leaf whose name holds a `.` pauses the readers, that
/// uninstall skips the leaf, which carries no trigger, and finishes.
///
/// [`SINGLE_TRANSACTION_TABLES`]: trellis::capture::install::SINGLE_TRANSACTION_TABLES
#[tokio::test]
async fn a_large_tree_uninstalls_past_a_leaf_whose_name_holds_a_dot() {
    let leaves = trellis::capture::install::SINGLE_TRANSACTION_TABLES;
    let mut ddl = String::from(
        "create table public.items (id integer not null, g integer not null, \
         v integer not null, primary key (g, id)) partition by range (g); ",
    );
    for i in 0..leaves {
        ddl.push_str(&format!(
            "create table public.items_q{i} partition of public.items \
             for values from ({i}) to ({}); ",
            i + 1
        ));
    }
    ddl.push_str("insert into public.items select i, i % 16, i from generate_series(1, 160) i;");
    let mut fx = Fx::start(&ddl).await;
    fx.exec(&format!(
        "create table public.\"items.p4\" partition of public.items \
         for values from ({leaves}) to ({})",
        leaves + 10
    ))
    .await;
    fx.pass().await;
    assert_eq!(
        fx.d.rows("select status from transform_definitions").await,
        ["(paused)"]
    );
    // The pass that finds every reader paused uninstalls the whole tree.
    fx.pass().await;
    let triggers: i64 =
        fx.d.ctl
            .query_one(
                "select count(*) from pg_catalog.pg_trigger t \
                 join pg_catalog.pg_class c on c.oid = t.tgrelid \
                 where not t.tgisinternal and c.relname like 'items%'",
                &[],
            )
            .await
            .expect("triggers")
            .get(0);
    assert_eq!(triggers, 0);
}
