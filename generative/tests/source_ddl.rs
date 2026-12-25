//! Source DDL in the op stream (#2184, `docs/generative-test-suite.md` §7,
//! bucket 3), judged by "never silently wrong"
//! (`generative::run::judge`): after each drawn change every definition is
//! exact, or paused with a reason and exact after its `RESUME`, or wrong
//! only as a register entry the shape names, which `self_check` reports and
//! the entry's repair fixes.
//!
//! The pins below each own a database on one cluster per test; the property
//! shares a cluster per thread like the other properties.

use generative::backend::{CaseDatabase, ManualBackend};
use generative::gaps::Gap;
use generative::generate::source_ddl::{
    calls_collation_refusing_function, source_ddl_plan_for, with_numeric_passthrough,
    with_text_comparison,
};
use generative::generate::{
    AggregateColumn, AggregateFn, DefShape, Mutate, TableSpec, build_program_multi_with_shapes,
    partition_table,
};
use generative::model::{
    Collation, IndexChange, PartitionStrategy, Program, RetypeShape, Server, SourceDdl,
    SourceDdlEvent, SourceDdlPlan, SqlType, reads,
};
use generative::run::judge::Verdict;
use generative::run::{
    RunError, SourceDdlRun, run_convergence_with_source_ddl,
    run_convergence_with_source_ddl_allowing,
};
use proptest::prelude::*;
use proptest::strategy::ValueTree;
use proptest::test_runner::{
    Config as ProptestConfig, FileFailurePersistence, TestCaseError, TestRunner,
};
use testkit::TestCluster;
use trellis::Config;
use trellis::dev::defs::ast::{Expr, KeySpace, Operator, TransformDef};
use trellis::dev::pool::Pool;

struct Harness {
    runtime: tokio::runtime::Runtime,
    cluster: TestCluster,
}

thread_local! {
    static HARNESS: Harness = Harness {
        runtime: tokio::runtime::Runtime::new().expect("build tokio runtime"),
        cluster: TestCluster::start().long_lived(),
    };
}

fn proptest_config() -> ProptestConfig {
    let cases = std::env::var("PROPTEST_CASES")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(12);
    ProptestConfig {
        cases,
        max_shrink_time: generative::shrink::max_shrink_time_ms(),
        failure_persistence: Some(Box::new(FileFailurePersistence::SourceParallel(
            "proptest-regressions",
        ))),
        ..ProptestConfig::default()
    }
}

/// Runs `program` with `plan` against a fresh database on `cluster`, as the
/// deployment roles.
async fn run(
    cluster: &TestCluster,
    program: &Program,
    plan: &SourceDdlPlan,
) -> Result<SourceDdlRun, String> {
    let db = CaseDatabase::provision(cluster).await;
    // As many drain workers as the plan has lanes, so the lanes' changes
    // are claimed by several at once.
    let mut backend = ManualBackend::connect_as_with_options(db.roles(), plan.lanes.max(1), None)
        .await
        .expect("connect manual backend");
    let pool = Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("config")).expect("pool");
    match run_convergence_with_source_ddl(&mut backend, &pool, program, plan).await {
        Ok(run) => Ok(run),
        Err(RunError::NeverSilentlyWrong {
            op_index,
            target,
            problem,
            detail,
        }) => Err(format!(
            "after op {op_index}, {target}: {problem}\nplan: {plan:?}\n{detail}"
        )),
        Err(other) => Err(format!("run error with plan {plan:?}: {other:?}")),
    }
}

/// A program from [`source_ddl_program`]: a plain one, one whose first
/// definition's source is read through a `KEY (…)`, a partitioned source
/// with its maintenance, or one with a definition comparing the `text`
/// column.
fn program_with_source_ddl_plan() -> impl Strategy<Value = (Program, SourceDdlPlan)> {
    generative::generate::source_ddl::source_ddl_program().prop_flat_map(|program| {
        let plan = source_ddl_plan_for(&program);
        (Just(program), plan)
    })
}

/// The most ops a `JOIN` program keeps for this tier: every op is judged,
/// so the `JOIN` tiers' streams of hundreds are cut to their first ones.
const MAX_JOIN_OPS: usize = 16;

/// A `JOIN` tier's program as this tier runs it: its first
/// [`MAX_JOIN_OPS`] ops (a prefix of a stream is one: each op's outcome
/// depends only on those before it), every definition installed up front.
/// Its concurrent plan is the `JOIN` tier's, not this one's: the source-DDL
/// plan draws its own lanes.
fn for_source_ddl(mut program: Program) -> Program {
    program.ops.truncate(MAX_JOIN_OPS);
    program.def_install_after_op = vec![0; program.defs.len()];
    program.restart_after_ops.clear();
    program.scale_out_after_ops.clear();
    program
}

/// A `JOIN`, 1-1 `JOIN`, star or chained `JOIN` program from those tiers' strategies
/// ([`for_source_ddl`]), with a source-DDL plan over the tables it reads,
/// joined ones included.
fn join_program_with_source_ddl_plan() -> impl Strategy<Value = (Program, SourceDdlPlan)> {
    use generative::generate::join::join_case_strategy;
    use generative::generate::join_chained::chained_case_strategy;
    use generative::generate::join_one_to_one::{one_to_one_case_strategy, star_case_strategy};
    prop_oneof![
        join_case_strategy().prop_map(|case| case.program),
        one_to_one_case_strategy().prop_map(|case| case.program),
        star_case_strategy().prop_map(|star| star.case.program),
        chained_case_strategy().prop_map(|case| case.program),
    ]
    .prop_map(for_source_ddl)
    .prop_flat_map(|program| {
        let plan = source_ddl_plan_for(&program);
        (Just(program), plan)
    })
}

proptest! {
    #![proptest_config(proptest_config())]

    /// `property_source_ddl_is_never_silently_wrong` over the `JOIN`
    /// key spaces: a `JOIN`, a 1-1 `JOIN` and a star, the change on their
    /// `FROM` or a joined table.
    #[test]
    #[ignore = "deep-lane property: run with `cargo test -p generative -- --ignored`"]
    fn property_join_source_ddl_is_never_silently_wrong((program, plan) in join_program_with_source_ddl_plan()) {
        HARNESS.with(|h| {
            h.runtime
                .block_on(run(&h.cluster, &program, &plan))
                .map(|_| ())
                .map_err(TestCaseError::fail)
        })?;
    }

    /// Source DDL anywhere in a generated program never leaves a definition
    /// silently wrong outside a listed gap.
    #[test]
    #[ignore = "deep-lane property: run with `cargo test -p generative -- --ignored`"]
    fn property_source_ddl_is_never_silently_wrong((program, plan) in program_with_source_ddl_plan()) {
        HARNESS.with(|h| {
            h.runtime
                .block_on(run(&h.cluster, &program, &plan))
                .map(|_| ())
                .map_err(TestCaseError::fail)
        })?;
    }
}

/// No database: every drawn plan stays inside its program, its events don't
/// overlap, and across enough draws every action shows up, with and
/// without a pass inside, and with ops in flight, some from several lanes.
#[test]
fn drawn_plans_stay_in_bounds_and_cover_every_action() {
    let mut runner = TestRunner::deterministic();
    let strategy = program_with_source_ddl_plan();
    let mut seen = std::collections::BTreeSet::new();
    let mut windows = false;
    let mut from_lanes = false;
    let mut partitioned_column_changes = 0;
    for _ in 0..3000 {
        let (program, plan) = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        let mut end = None;
        for event in &plan.events {
            assert!(event.last_op() < program.ops.len(), "{event:?}");
            assert!(
                program.defs.iter().any(|d| reads(d, &event.table)),
                "{event:?} is on a table no definition reads"
            );
            assert!(end.is_none_or(|end| event.op > end), "{plan:?}");
            end = Some(event.last_op());
            windows |= event.window > 0;
            from_lanes |= plan.lanes > 1 && event.window > 1 && event.action.issues_from_lanes();
            if let SourceDdl::Retype {
                using: true,
                shape: RetypeShape::Key,
                ..
            } = &event.action
            {
                assert_eq!(
                    event.op + 1,
                    program.ops.len(),
                    "a key rewrite before the last op: {event:?}"
                );
            }
            if event.action.terminal() {
                assert_eq!(
                    (event.op + 1, event.window),
                    (program.ops.len(), 0),
                    "a column change later ops can't write through, before the last op: {event:?}"
                );
            }
            if let SourceDdl::Collate {
                collation: Collation::CaseInsensitive,
                ..
            } = &event.action
            {
                let table = program.tables.iter().find(|t| t.name == event.table);
                assert!(
                    !calls_collation_refusing_function(&program, table.expect("a drawn table")),
                    "a case-insensitive collation under STRPOS or REGEXP_COUNT: {event:?}"
                );
            }
            if let SourceDdl::KeyIndex {
                change: IndexChange::Drop,
                ..
            } = &event.action
            {
                assert!(
                    program.ops[event.op + 1..=event.last_op()]
                        .iter()
                        .all(|o| o.table() != event.table
                            || *o.expect() != generative::model::OpOutcome::Fails),
                    "a write the key's index refuses inside its drop: {event:?}"
                );
            }
            let window = &program.ops[event.op + 1..=event.last_op()];
            if event.partitioned(&program) {
                assert!(
                    window
                        .iter()
                        .all(|o| !matches!(o, generative::model::Op::Partition { .. })),
                    "partition maintenance inside a partitioned table's window: {event:?}"
                );
                if event.action.changes_columns() {
                    assert!(
                        !program.ops[event.op + 1..].iter().any(|o| matches!(
                            o,
                            generative::model::Op::Partition {
                                action: generative::model::PartitionAction::Attach { .. },
                                ..
                            }
                        )),
                        "a column change on a partitioned table before an attach: {event:?}"
                    );
                    partitioned_column_changes += 1;
                }
            }
            if let SourceDdl::FlipNotNull {
                column, key: true, ..
            } = &event.action
            {
                let keyed = program.tables.iter().find(|t| t.name == event.table);
                assert!(
                    keyed
                        .and_then(|t| t.source_key.as_ref())
                        .is_some_and(|key| key.columns.contains(column)),
                    "{event:?} flips a column that isn't a key column"
                );
            }
            if let SourceDdl::ShadowVirtualColumn { column } = &event.action {
                assert!(
                    window.iter().all(|o| o.table() != event.table
                        || matches!(o, generative::model::Op::Update { changes, .. }
                            if changes.iter().all(|(c, _)| c != column))),
                    "a virtual column's window writes the table other than by an update that leaves it alone: {event:?}"
                );
            }
            seen.insert((event.action.kind(), event.pass_inside));
        }
    }
    assert!(
        partitioned_column_changes > 0,
        "no column or attribute change drawn on a partitioned table"
    );
    for kind in [
        "vacuum_full",
        "cluster",
        "reindex",
        "reindex_concurrently",
        "rewrite_column",
        "rewrite_beside_default",
        "disable_capture_triggers",
        "retype_widen",
        "retype_widen_using",
        "retype_narrow",
        "retype_narrow_using",
        "retype_outgrow",
        "retype_outgrow_using",
        "retype_key",
        "retype_key_using",
        "rename_column",
        "drop_column",
        "drop_and_add_column",
        "add_column",
        "swap_column_names",
        "shadow_column",
        "shadow_virtual_column",
        "generated_column",
        "flip_not_null",
        "flip_key_not_null",
        "set_default",
        "set_default_beside_vacuum",
        "collate_c",
        "collate_nondeterministic",
        "rename_table",
        "move_schema",
        "rename_table_away",
        "recreate_table",
        "drop_key_index",
        "replace_key_index",
        "rebuild_key_index_concurrently",
    ] {
        for pass in [false, true] {
            assert!(
                seen.contains(&(kind, pass)),
                "{kind} pass_inside={pass}: {seen:?}"
            );
        }
    }
    assert!(windows, "no event drew ops in flight");
    assert!(
        from_lanes,
        "no event's window was issued from several lanes"
    );
}

/// No database (#2285): a key's index dropped never has an `ON CONFLICT
/// (<key>)` upsert in its window, which has no arbiter index to infer
/// (42P10): the window ends before the table's first.
#[test]
fn a_dropped_key_index_window_ends_before_an_upsert_on_its_key() {
    use generative::model::{Op, OpOutcome};
    let mut program = one_row_grouped_program();
    program.ops = program
        .ops
        .into_iter()
        .map(|op| match op {
            Op::Insert { .. } | Op::Update { .. } => Op::Upsert {
                op: Box::new(op),
                update: true,
                expect: OpOutcome::Succeeds,
            },
            op => op,
        })
        .collect();
    assert!(
        program.ops.iter().any(|o| matches!(o, Op::Upsert { .. })),
        "the program draws no upserts"
    );
    let mut runner = TestRunner::deterministic();
    let strategy = source_ddl_plan_for(&program);
    let mut drops = 0;
    for _ in 0..2000 {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        for event in &plan.events {
            let SourceDdl::KeyIndex {
                change: IndexChange::Drop,
                ..
            } = &event.action
            else {
                continue;
            };
            drops += 1;
            assert!(
                program.ops[event.op + 1..=event.last_op()]
                    .iter()
                    .all(|o| o.table() != event.table || !matches!(o, Op::Upsert { .. })),
                "an ON CONFLICT upsert inside a key index's drop: {event:?}"
            );
        }
    }
    assert!(drops > 0, "no plan dropped a key's index");
}

/// The column a column or attribute change takes.
fn column_of(action: &SourceDdl) -> Option<&str> {
    match action {
        SourceDdl::Retype { column, .. }
        | SourceDdl::RenameColumn { column }
        | SourceDdl::DropColumn { column }
        | SourceDdl::DropAndAddColumn { column }
        | SourceDdl::SwapColumnNames { column, .. }
        | SourceDdl::ShadowColumn { column }
        | SourceDdl::GeneratedColumn { column }
        | SourceDdl::FlipNotNull { column, .. }
        | SourceDdl::SetDefault { column, .. } => Some(column),
        _ => None,
    }
}

/// Whether one of `readers` names `table`'s `column` in an `ON` term or
/// its `GROUP BY`.
fn on_or_group_column(readers: &[&TransformDef], table: &str, column: &str) -> bool {
    readers.iter().any(|d| match &d.key_space {
        KeySpace::Join(spec) | KeySpace::JoinOneToOne(spec) => spec
            .joins
            .iter()
            .flat_map(|j| j.on.iter().flat_map(|on| [&on.lhs, &on.rhs]))
            .chain(&spec.group_by)
            .any(|c| c.table == table && c.column == column),
        _ => false,
    })
}

/// No database: the `JOIN` key spaces' plans fire on joined tables as well
/// as `FROM` tables, in each key space, from several lanes with ops in
/// flight, and a 1-1 `JOIN`'s joined key's index is dropped; and a joined
/// table draws every column and attribute change, on `ON` and `GROUP BY`
/// columns too.
#[test]
fn drawn_join_plans_reach_joined_tables_from_several_lanes() {
    let mut runner = TestRunner::deterministic();
    let strategy = join_program_with_source_ddl_plan();
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..4000 {
        let (program, plan) = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        assert!(program.ops.len() <= MAX_JOIN_OPS);
        for event in &plan.events {
            assert!(event.last_op() < program.ops.len(), "{event:?}");
            let readers: Vec<_> = program
                .defs
                .iter()
                .filter(|d| reads(d, &event.table))
                .collect();
            assert!(
                !readers.is_empty(),
                "{event:?} on a table no definition reads"
            );
            if let SourceDdl::RewriteColumn { column }
            | SourceDdl::RewriteBesideDefault { column }
            | SourceDdl::Retype {
                column,
                using: true,
                ..
            } = &event.action
                && let Some(table) = program.tables.iter().find(|t| t.name == event.table)
            {
                assert!(
                    !table.unique_cols.contains(column)
                        && !table.unique_sets.iter().any(|set| set.contains(column)),
                    "a value-changing rewrite of a unique column: {event:?}"
                );
            }
            let kind = event.action.kind();
            let space = match &readers[0].key_space {
                KeySpace::Join(_) => "join",
                KeySpace::JoinOneToOne(spec) if spec.joins.len() > 1 => "star",
                KeySpace::JoinOneToOne(_) => "one_to_one_join",
                _ => "other",
            };
            let joined = readers.iter().all(|d| d.source != event.table);
            seen.insert((space, joined));
            seen.insert((kind, joined));
            if let Some(column) = column_of(&event.action) {
                seen.insert(("column_drawn", joined));
                if on_or_group_column(&readers, &event.table, column) {
                    seen.insert(("on_or_group_by_column", true));
                }
            }
            if plan.lanes > 1 && event.window > 1 && event.action.issues_from_lanes() {
                seen.insert(("lanes", true));
            }
            if let SourceDdl::KeyIndex {
                columns,
                change: IndexChange::Drop,
            } = &event.action
                && joined
                && columns.iter().all(|c| c != "id")
            {
                seen.insert(("joined_key_drop", true));
            }
        }
    }
    for want in [
        ("join", false),
        ("join", true),
        ("one_to_one_join", false),
        ("one_to_one_join", true),
        ("star", false),
        ("star", true),
        ("lanes", true),
        ("joined_key_drop", true),
        ("column_drawn", true),
        ("column_drawn", false),
        ("on_or_group_by_column", true),
    ] {
        assert!(seen.contains(&want), "never drew {want:?}: {seen:?}");
    }
    // A widening takes a `numeric` column, which few programs have: either
    // form counts.
    assert!(
        seen.contains(&("retype_widen", true)) || seen.contains(&("retype_widen_using", true)),
        "a widening never drew on a joined table: {seen:?}"
    );
    for kind in [
        "retype_narrow",
        "retype_outgrow",
        "rename_column",
        "drop_column",
        "drop_and_add_column",
        "add_column",
        "swap_column_names",
        "shadow_column",
        "generated_column",
        "flip_not_null",
        "set_default",
        "set_default_beside_vacuum",
    ] {
        assert!(
            seen.contains(&(kind, true)),
            "{kind} never drew on a joined table: {seen:?}"
        );
    }
}

/// No database: a collation change is the register's gap only for a
/// definition that reads the column without keying by it. A plain
/// aggregate's `GROUP BY` column is a key column, as a `JOIN`'s is: a pass
/// checks its collation and pauses the aggregate.
#[test]
fn a_collation_change_reaches_only_a_reader_that_does_not_key_by_the_column() {
    let event = SourceDdlEvent {
        op: 0,
        table: "s".to_string(),
        action: SourceDdl::Collate {
            column: "g".to_string(),
            collation: Collation::CaseInsensitive,
        },
        window: 1,
        pass_inside: false,
    };
    let def = |text: &str| trellis::dev::defs::parse(text).expect("parses");
    for (text, reaches) in [
        (
            "TRANSFORM t FROM s GROUP BY g SELECT g AS g, COUNT(*) AS n",
            false,
        ),
        (
            "TRANSFORM t FROM s GROUP BY h SELECT h AS h, MAX(g) AS m",
            true,
        ),
        (
            "TRANSFORM t FROM s GROUP BY h SELECT h AS h, COUNT(*) AS n",
            false,
        ),
        (
            "TRANSFORM t FROM other GROUP BY g SELECT g AS g, COUNT(*) AS n",
            false,
        ),
    ] {
        assert_eq!(
            event.reaches(&def(text), Gap::NondeterministicCollation),
            reaches,
            "{text}"
        );
    }
}

/// One source table with a 1-1 and an aggregate transform over it:
///
/// - ops 0-2 seed pks 1-3 (grains 0, 0, 1)
/// - op 3 updates pk 1
/// - op 4 deletes pk 2
/// - op 5 updates pk 3
fn one_to_one_and_aggregate_program() -> Program {
    let program = build_program_multi_with_shapes(
        &[TableSpec {
            seed_values: vec![
                (Some(10), Some(1)),
                (Some(20), Some(2)),
                (Some(30), Some(3)),
            ],
            text_values: vec![None, None, None],
            bool_values: vec![None, None, None],
            uuid_values: vec![None, None, None],
            grain_values: vec![
                Some("0".to_string()),
                Some("0".to_string()),
                Some("1".to_string()),
            ],
            mutates: vec![
                Mutate::Update {
                    pk: 1,
                    c1: Some(100),
                    c2: Some(5),
                },
                Mutate::Delete { pk: 2 },
                Mutate::Update {
                    pk: 3,
                    c1: Some(7),
                    c2: None,
                },
            ],
        }],
        &[
            (0, DefShape::OneToOne),
            (
                0,
                DefShape::Aggregate {
                    functions: vec![AggregateFn::Sum(AggregateColumn::C1), AggregateFn::Count],
                },
            ),
        ],
    );
    assert_eq!(program.ops.len(), 6);
    program
}

/// The table's last column, the aggregate's `GROUP BY` column: no column
/// after it is read, so a rewrite of it moves no other read column's row.
fn grain(program: &Program) -> String {
    let table = &program.tables[0];
    let grain = table.columns.last().expect("a column").name.clone();
    assert!(
        matches!(&program.defs[1].key_space, KeySpace::Aggregate { group_by } if group_by.as_slice() == std::slice::from_ref(&grain))
    );
    grain
}

/// Whether `cluster`'s server versions attributes ([`Server`]).
async fn server_versions_attributes(cluster: &TestCluster) -> bool {
    let db = CaseDatabase::provision(cluster).await;
    let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
        .await
        .expect("connect the probe");
    tokio::spawn(connection);
    Server::probe(&client)
        .await
        .expect("probe the server")
        .versions_attributes
}

/// Both kinds of server, for a shape the register lists on either.
const SERVERS: [Server; 2] = [
    Server {
        versions_attributes: false,
        sets_expressions: true,
        virtual_generated: true,
    },
    Server {
        versions_attributes: true,
        sets_expressions: true,
        virtual_generated: true,
    },
];

/// `c1`, the column both definitions read.
fn c1(program: &Program) -> String {
    program.tables[0].columns[1].name.clone()
}

fn event(
    program: &Program,
    op: usize,
    action: SourceDdl,
    window: usize,
    pass_inside: bool,
) -> SourceDdlEvent {
    SourceDdlEvent {
        op,
        table: program.tables[0].name.clone(),
        action,
        window,
        pass_inside,
    }
}

/// The verdicts at the check right after `event`, one per definition.
fn verdicts_after(run: &SourceDdlRun, event: &SourceDdlEvent) -> Vec<Verdict> {
    run.checks
        .iter()
        .find(|(fired, _)| fired.as_ref() == Some(event))
        .unwrap_or_else(|| panic!("no check after {event:?}"))
        .1
        .iter()
        .map(|judged| judged.verdict.clone())
        .collect()
}

async fn run_one(program: &Program, event: SourceDdlEvent) -> Vec<Verdict> {
    let cluster = TestCluster::start();
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![event.clone()],
    };
    let run = run(&cluster, program, &plan)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    verdicts_after(&run, &event)
}

/// Every verdict is a pause by the pass's capture check, exact after its
/// `RESUME`.
fn assert_paused_by_the_capture_check(verdicts: Vec<Verdict>) {
    for verdict in verdicts {
        assert!(
            matches!(
                &verdict,
                Verdict::ResumedExact { reason }
                    if reason.contains("capture of public.") && reason.contains("was changed outside Trellis")
            ),
            "{verdict:?}"
        );
    }
}

/// #2184's decision 4: capture triggers disabled and enabled again by name,
/// with a delete and an update in between and no reconcile pass until
/// after, pause both readers with a reason; their `RESUME` makes them
/// exact.
#[tokio::test(flavor = "multi_thread")]
async fn capture_disabled_and_restored_inside_one_interval_pauses_its_readers() {
    let program = one_to_one_and_aggregate_program();
    let event = event(&program, 3, SourceDdl::DisableCaptureTriggers, 2, false);
    assert_paused_by_the_capture_check(run_one(&program, event).await);
}

/// The same with a pass while the triggers are disabled.
#[tokio::test(flavor = "multi_thread")]
async fn capture_disabled_across_a_pass_pauses_its_readers() {
    let program = one_to_one_and_aggregate_program();
    let event = event(&program, 3, SourceDdl::DisableCaptureTriggers, 2, true);
    assert_paused_by_the_capture_check(run_one(&program, event).await);
}

/// `VACUUM FULL`, `CLUSTER` and `REINDEX` (plain and `CONCURRENTLY`) with
/// changes in flight leave every definition exact: they move file nodes and
/// rebuild indexes, and change no value.
#[tokio::test(flavor = "multi_thread")]
async fn table_maintenance_with_changes_in_flight_keeps_every_definition_exact() {
    let program = one_to_one_and_aggregate_program();
    let cluster = TestCluster::start();
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![
            event(&program, 0, SourceDdl::VacuumFull, 1, false),
            event(&program, 2, SourceDdl::Cluster, 0, false),
            event(
                &program,
                3,
                SourceDdl::Reindex {
                    concurrently: false,
                },
                0,
                false,
            ),
            event(
                &program,
                4,
                SourceDdl::Reindex { concurrently: true },
                1,
                true,
            ),
        ],
    };
    let run = run(&cluster, &program, &plan)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for event in &plan.events {
        for verdict in verdicts_after(&run, event) {
            assert_eq!(verdict, Verdict::Exact, "{event:?}");
        }
    }
}

/// A same-type `USING` rewrite of the read column, with a delete in flight,
/// is re-read by the pass: no pause, every definition exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_same_type_rewrite_of_a_read_column_is_reread() {
    let program = one_to_one_and_aggregate_program();
    let column = c1(&program);
    let event = event(&program, 3, SourceDdl::RewriteColumn { column }, 1, false);
    for verdict in run_one(&program, event).await {
        assert_eq!(verdict, Verdict::Exact);
    }
}

/// The register's `alter-type-rewrite` shape: a `SET DEFAULT` and a
/// same-type rewrite of the table's last read column (the aggregate's
/// `GROUP BY` column) inside one reconcile interval. The pass reads it as
/// routine work, so the aggregate keeps the old groups; `self_check`
/// reports them and `request_backfill` repairs them. The 1-1 doesn't read
/// the column.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_of_the_last_read_column_beside_a_default_is_the_listed_gap() {
    let program = one_to_one_and_aggregate_program();
    let column = grain(&program);
    let event = event(
        &program,
        3,
        SourceDdl::RewriteBesideDefault { column },
        1,
        false,
    );
    for server in SERVERS {
        assert_eq!(
            event.listed_gaps(&program, server),
            vec![Gap::AlterTypeRewrite]
        );
    }
    assert_eq!(
        run_one(&program, event).await,
        [Verdict::Exact, Verdict::ListedGap(Gap::AlterTypeRewrite)]
    );
}

/// The same shape on `c1`, which read columns follow. A server that
/// versions attributes moves their rows too, so the pass sees a same-type
/// rewrite on them and re-reads the table: every definition exact. An older
/// server leaves the listed gap.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_beside_a_default_is_reread_through_a_later_read_column_where_attributes_are_versioned()
 {
    let program = one_to_one_and_aggregate_program();
    let cluster = TestCluster::start();
    let expected = if server_versions_attributes(&cluster).await {
        Verdict::Exact
    } else {
        Verdict::ListedGap(Gap::AlterTypeRewrite)
    };
    let column = c1(&program);
    let event = event(
        &program,
        3,
        SourceDdl::RewriteBesideDefault { column },
        1,
        false,
    );
    assert_eq!(event.listed_gaps(&program, SERVERS[1]), Vec::new());
    assert_eq!(
        event.listed_gaps(&program, SERVERS[0]),
        vec![Gap::AlterTypeRewrite]
    );
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![event.clone()],
    };
    let run = run(&cluster, &program, &plan)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    for verdict in verdicts_after(&run, &event) {
        assert_eq!(verdict, expected);
    }
}

/// The same with a pass between the `SET DEFAULT` and the rewrite: the next
/// pass sees the rewrite alone and re-reads the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_after_a_default_across_a_pass_is_reread() {
    let program = one_to_one_and_aggregate_program();
    let column = c1(&program);
    let event = event(
        &program,
        3,
        SourceDdl::RewriteBesideDefault { column },
        1,
        true,
    );
    for server in SERVERS {
        assert!(event.listed_gaps(&program, server).is_empty());
    }
    for verdict in run_one(&program, event).await {
        assert_eq!(verdict, Verdict::Exact);
    }
}

/// The control beside the listed-gap pin: the same shape judged as if the
/// register had no entry for it fails the run as silently wrong, so the
/// judge tells a listed gap from a missing one.
#[tokio::test(flavor = "multi_thread")]
async fn the_same_shape_without_its_register_entry_fails_as_silently_wrong() {
    let program = one_to_one_and_aggregate_program();
    let column = grain(&program);
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![event(
            &program,
            3,
            SourceDdl::RewriteBesideDefault { column },
            1,
            false,
        )],
    };
    let cluster = TestCluster::start();
    let db = CaseDatabase::provision(&cluster).await;
    let mut backend = ManualBackend::connect_as(db.roles())
        .await
        .expect("connect manual backend");
    let pool = Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("config")).expect("pool");
    match run_convergence_with_source_ddl_allowing(&mut backend, &pool, &program, &plan, |_, _| {
        Vec::new()
    })
    .await
    {
        Err(RunError::NeverSilentlyWrong {
            op_index, problem, ..
        }) => {
            assert_eq!(op_index, 4);
            assert!(problem.starts_with("silently wrong"), "{problem}");
        }
        other => panic!("expected NeverSilentlyWrong, got {other:?}"),
    }
}

/// The register's `alter-type-rewrite` entry, for a key column: on a
/// server that doesn't version attributes, a 1-1 target's rows under the
/// old keys stay after the next write to each row, which lands under its
/// new key. That write repairs nothing for a key column. A server that
/// versions attributes moves the rows of the read columns after the key,
/// so the pass re-reads the table and only the new keys remain.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_column_rewrite_beside_a_default_leaves_the_old_keys_unless_attributes_are_versioned()
{
    use generative::backend::Backend;
    use generative::run::judge::PassStepper;

    let program = one_to_one_and_aggregate_program();
    let table = format!("public.{}", program.tables[0].name);
    let pk = format!("\"{}\"", program.tables[0].pk_col);
    let c1 = format!("\"{}\"", c1(&program));
    let cluster = TestCluster::start();
    let versioned = server_versions_attributes(&cluster).await;
    let db = CaseDatabase::provision(&cluster).await;
    let mut backend = ManualBackend::connect_as(db.roles())
        .await
        .expect("connect manual backend");
    backend.set_reconcile_interval(std::time::Duration::from_secs(3600));
    backend.install(&program).await.expect("install");
    let passes = PassStepper::connect(&backend).await.expect("pass session");
    for op in &program.ops {
        backend.apply(op).await.expect("apply");
    }
    passes.settle(&mut backend).await.expect("settle");

    // Inside one reconcile interval: a metadata change, the key rewrite,
    // and a write to every row through a column the 1-1 reads.
    for sql in [
        format!("ALTER TABLE {table} ALTER COLUMN {pk} SET DEFAULT 0"),
        format!("ALTER TABLE {table} ALTER COLUMN {pk} TYPE bigint USING {pk} + 10"),
        format!("UPDATE {table} SET {c1} = coalesce({c1}, 0) + 1"),
    ] {
        backend.execute_admin(&sql).await.expect(&sql);
    }
    passes.settle(&mut backend).await.expect("settle");

    let one_to_one = &program.defs[0].target;
    let states = backend
        .definition_states(&program.defs)
        .await
        .expect("definition states");
    assert_eq!(states[0].status, "live", "the 1-1 reports healthy");
    let snapshot = backend.snapshot().await.expect("snapshot");
    let keys: Vec<&String> = snapshot[one_to_one].keys().collect();
    // pk 2 was deleted; pks 1 and 3 are now 11 and 13.
    if versioned {
        assert_eq!(keys, ["11", "13"].iter().collect::<Vec<_>>(), "re-read");
    } else {
        assert_eq!(
            keys,
            ["1", "11", "13", "3"].iter().collect::<Vec<_>>(),
            "the old keys stay beside the new ones"
        );
    }
}

/// Found by the first sweep: one row in its group, then a same-type
/// rewrite of the aggregate's `GROUP BY` column with the insert's change in
/// flight.
fn one_row_grouped_program() -> Program {
    build_program_multi_with_shapes(
        &[TableSpec {
            seed_values: vec![(Some(79), None)],
            text_values: vec![None],
            bool_values: vec![None],
            uuid_values: vec![None],
            grain_values: vec![Some("0".to_string())],
            mutates: vec![
                Mutate::Delete { pk: 2 },
                Mutate::Update {
                    pk: 1,
                    c1: None,
                    c2: None,
                },
            ],
        }],
        &[(
            0,
            DefShape::Aggregate {
                functions: vec![
                    AggregateFn::Sum(AggregateColumn::C2),
                    AggregateFn::Count,
                    AggregateFn::CountColumn(AggregateColumn::C2),
                    AggregateFn::Avg(AggregateColumn::C2),
                ],
            },
        )],
    )
}

/// The `GROUP BY` column rewritten on `program`'s only table after op `op`,
/// with the next op in flight; every definition must stay exact.
async fn rewrite_group_by_column(program: &Program, op: usize, pass_inside: bool) {
    let grain = program.tables[0].columns[6].name.clone();
    let event = event(
        program,
        op,
        SourceDdl::RewriteColumn { column: grain },
        1,
        pass_inside,
    );
    for verdict in run_one(program, event).await {
        assert_eq!(verdict, Verdict::Exact, "op={op} pass_inside={pass_inside}");
    }
}

/// The same with the insert's change still in flight (#2219): the
/// rebuild reads every ring image, so no old group stays beside the new one.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_of_a_group_by_column_with_a_change_in_flight_is_reread() {
    let program = one_row_grouped_program();
    rewrite_group_by_column(&program, 0, false).await;
    rewrite_group_by_column(&program, 0, true).await;
}

/// The control beside #2219: the same rewrite once the insert has been
/// applied is re-read exactly.
#[tokio::test(flavor = "multi_thread")]
async fn a_rewrite_of_a_group_by_column_after_its_changes_settle_is_reread() {
    rewrite_group_by_column(&one_row_grouped_program(), 1, false).await;
}

// ---------------------------------------------------------------------
// `ALTER COLUMN TYPE` (#2184 slice 3). On `one_to_one_and_aggregate_program`
// the 1-1 reads `c1` in its calculated field `total` (`c1 + c2`) and the
// aggregate reads `c1` in `SUM(c1)` and groups by the grain column.
// ---------------------------------------------------------------------

fn retype(column: &str, to: SqlType, using: bool, shape: RetypeShape) -> SourceDdl {
    SourceDdl::Retype {
        column: column.to_string(),
        to,
        using,
        shape,
    }
}

const NUMERIC_16_2: SqlType = SqlType::Numeric {
    precision: 16,
    scale: 2,
};

/// The verdicts after each of `plan`'s events, in order.
async fn run_plan(program: &Program, plan: SourceDdlPlan) -> Vec<Vec<Verdict>> {
    let cluster = TestCluster::start();
    let run = run(&cluster, program, &plan)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    plan.events
        .iter()
        .map(|event| verdicts_after(&run, event))
        .collect()
}

fn is_resumed(verdict: &Verdict) -> bool {
    matches!(verdict, Verdict::ResumedExact { .. })
}

/// A pure widening of a modifier (`numeric(14,2)` to `numeric(16,2)`, and to
/// a bare `numeric`) changes only the catalog: no copy has a modifier, so
/// nothing pauses or re-reads, and every definition stays exact with
/// changes in flight.
#[tokio::test(flavor = "multi_thread")]
async fn a_pure_widening_of_a_read_column_keeps_every_definition_exact() {
    let program = one_to_one_and_aggregate_program();
    let c1 = c1(&program);
    let grain = grain(&program);
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![
            event(
                &program,
                1,
                retype(&c1, NUMERIC_16_2, false, RetypeShape::Widen),
                1,
                false,
            ),
            event(
                &program,
                3,
                retype(&grain, SqlType::NumericFree, false, RetypeShape::Widen),
                1,
                true,
            ),
        ],
    };
    for verdicts in run_plan(&program, plan).await {
        assert_eq!(verdicts, [Verdict::Exact, Verdict::Exact]);
    }
}

/// The register's "widening that changes values" (`alter-type-rewrite`):
/// `USING` changes every value of the `GROUP BY` column, the table's last
/// read column, and the pass sees only a widening no copy outgrows, so the
/// aggregate keeps its old groups. `self_check` reports them and
/// `request_backfill` repairs them. The 1-1 doesn't read the column.
#[tokio::test(flavor = "multi_thread")]
async fn a_widening_that_changes_values_is_the_listed_gap() {
    let program = one_to_one_and_aggregate_program();
    let grain = grain(&program);
    for (to, pass_inside) in [(NUMERIC_16_2, false), (SqlType::NumericFree, true)] {
        let event = event(
            &program,
            3,
            retype(&grain, to, true, RetypeShape::Widen),
            1,
            pass_inside,
        );
        for server in SERVERS {
            assert_eq!(
                event.listed_gaps(&program, server),
                vec![Gap::AlterTypeRewrite]
            );
        }
        assert_eq!(
            run_one(&program, event).await,
            [Verdict::Exact, Verdict::ListedGap(Gap::AlterTypeRewrite)],
            "{to:?}"
        );
    }
}

/// A narrower `numeric` scale, with `USING`, of a column read as a field is
/// a changed column both readers are still valid over: the pass re-reads
/// the table. The same of a `GROUP BY` column changes values, not only their
/// text (ADR-0020), so the aggregate pauses, and its `RESUME` ends with
/// every group equal by value.
#[tokio::test(flavor = "multi_thread")]
async fn a_narrower_scale_is_reread() {
    let program = one_to_one_and_aggregate_program();
    let narrower = SqlType::Numeric {
        precision: 14,
        scale: 1,
    };
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![
            event(
                &program,
                1,
                retype(&c1(&program), narrower, true, RetypeShape::Narrow),
                1,
                false,
            ),
            event(
                &program,
                3,
                retype(&grain(&program), narrower, false, RetypeShape::Narrow),
                1,
                true,
            ),
        ],
    };
    let verdicts = run_plan(&program, plan).await;
    assert_eq!(verdicts[0], [Verdict::Exact, Verdict::Exact]);
    assert_eq!(verdicts[1][0], Verdict::Exact);
    assert!(is_resumed(&verdicts[1][1]), "{verdicts:?}");
}

/// A narrower `numeric` scale without `USING`, of both columns `total` adds,
/// changes no value (every drawn value is whole), only text: `11.00` becomes
/// `11.0`. The 1-1 is a copy, so the re-read rewrites `total` to the new text
/// (ADR-0020); a stale `11.00` would be equal by value only.
#[tokio::test(flavor = "multi_thread")]
async fn a_narrower_scale_that_only_re_renders_rewrites_the_one_to_one_text() {
    let program = one_to_one_and_aggregate_program();
    let narrower = SqlType::Numeric {
        precision: 14,
        scale: 1,
    };
    let narrow = |op, column: String| {
        event(
            &program,
            op,
            retype(&column, narrower, false, RetypeShape::Narrow),
            1,
            false,
        )
    };
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![narrow(1, c1(&program)), narrow(3, c2(&program))],
    };
    for verdicts in run_plan(&program, plan).await {
        assert_eq!(verdicts, [Verdict::Exact, Verdict::Exact]);
    }
}

/// A 1-1 that passes `c1` through ([`with_numeric_passthrough`]) re-renders
/// when `c1` alone narrows: `total = c1 + c2` keeps `c2`'s scale, so only the
/// passthrough shows the new text (#2376).
#[tokio::test(flavor = "multi_thread")]
async fn narrowing_one_column_re_renders_its_one_to_one_passthrough() {
    let program = with_numeric_passthrough(one_to_one_and_aggregate_program());
    let narrower = SqlType::Numeric {
        precision: 14,
        scale: 1,
    };
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![event(
            &program,
            1,
            retype(&c1(&program), narrower, false, RetypeShape::Narrow),
            1,
            false,
        )],
    };
    for verdicts in run_plan(&program, plan).await {
        assert_eq!(verdicts, [Verdict::Exact, Verdict::Exact]);
    }
}

/// `numeric` to `integer` changes the type both definitions evaluate `c1`
/// as, so both pause, and `RESUME` re-types and rebuilds them. Then `integer`
/// to `bigint` (and, in the second case, with `USING`) outgrows the
/// `bigint` sum the `RESUME` made: it pauses again. The 1-1's `total`
/// holds no copy of the column, so the widening with `USING` is the
/// register's listed gap there, unless the server versions attributes: then
/// the rewrite moves the rows of the read columns after `c1`, and the pass
/// after the pause re-reads the 1-1.
#[tokio::test(flavor = "multi_thread")]
async fn a_widening_that_outgrows_a_copy_pauses_its_readers() {
    let program = one_to_one_and_aggregate_program();
    let c1 = c1(&program);
    let versioned = server_versions_attributes(&TestCluster::start()).await;
    for using in [false, true] {
        let plan = SourceDdlPlan {
            lanes: 1,
            lead: 0,
            race_pass: false,
            events: vec![
                event(
                    &program,
                    1,
                    retype(&c1, SqlType::Int4, using, RetypeShape::Narrow),
                    1,
                    false,
                ),
                event(
                    &program,
                    3,
                    retype(&c1, SqlType::Int8, using, RetypeShape::Outgrow),
                    1,
                    using,
                ),
            ],
        };
        let verdicts = run_plan(&program, plan).await;
        assert!(
            verdicts[0].iter().all(is_resumed),
            "using={using}: {verdicts:?}"
        );
        let one_to_one = if using && !versioned {
            Verdict::ListedGap(Gap::AlterTypeRewrite)
        } else {
            Verdict::Exact
        };
        assert_eq!(verdicts[1][0], one_to_one, "using={using}");
        assert!(is_resumed(&verdicts[1][1]), "using={using}: {verdicts:?}");
    }
}

/// The primary key narrowed from `bigint` to `integer` with changes in
/// flight: every stored key renders the same and every copy still holds
/// the column, so no definition pauses, and the pass re-reads the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_narrowing_every_copy_holds_keeps_every_definition_exact() {
    let program = one_to_one_and_aggregate_program();
    let pk = program.tables[0].pk_col.clone();
    for pass_inside in [false, true] {
        let event = event(
            &program,
            2,
            retype(&pk, SqlType::Int4, false, RetypeShape::Key),
            2,
            pass_inside,
        );
        assert_eq!(
            run_one(&program, event).await,
            [Verdict::Exact, Verdict::Exact],
            "pass_inside={pass_inside}"
        );
    }
}

/// The primary key made a `numeric`, which define refuses as a source key:
/// both readers pause, and their `RESUME` refuses with its code.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_retyped_to_a_refused_type_pauses_and_its_resume_refuses() {
    let program = one_to_one_and_aggregate_program();
    let pk = program.tables[0].pk_col.clone();
    let event = event(
        &program,
        2,
        retype(&pk, SqlType::NumericFree, false, RetypeShape::Key),
        1,
        false,
    );
    let verdicts = run_one(&program, event).await;
    for verdict in &verdicts {
        assert!(
            matches!(verdict, Verdict::ResumeRefused { code, .. } if code == "T0121"),
            "{verdicts:?}"
        );
    }
}

/// A same-type `USING` rewrite of the primary key at the program's last op:
/// every key changes. The pass sees the rewrite, so the 1-1 is rebuilt
/// under the new keys and no row stays under an old one.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_rewrite_at_the_last_op_is_reread() {
    let program = one_to_one_and_aggregate_program();
    let pk = program.tables[0].pk_col.clone();
    for pass_inside in [false, true] {
        let event = event(
            &program,
            5,
            retype(&pk, SqlType::Int8, true, RetypeShape::Key),
            0,
            pass_inside,
        );
        assert_eq!(
            run_one(&program, event).await,
            [Verdict::Exact, Verdict::Exact],
            "pass_inside={pass_inside}"
        );
    }
}

/// The same rewrite narrowing the key to `integer` (#2254): the pass
/// re-reads the table, so the 1-1 keeps no row under an old key.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_narrowing_rewrite_at_the_last_op_is_reread() {
    let program = one_to_one_and_aggregate_program();
    let pk = program.tables[0].pk_col.clone();
    let event = event(
        &program,
        5,
        retype(&pk, SqlType::Int4, true, RetypeShape::Key),
        0,
        false,
    );
    assert_eq!(
        run_one(&program, event).await,
        [Verdict::Exact, Verdict::Exact]
    );
}

/// The same of a `GROUP BY` key (#2254): `bigint` to `integer` with `USING`
/// is re-read, so the aggregate keeps no old group.
#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_key_narrowing_rewrite_is_reread() {
    let program = one_to_one_and_aggregate_program();
    let grain = grain(&program);
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![
            event(
                &program,
                1,
                retype(&grain, SqlType::Int8, false, RetypeShape::Narrow),
                0,
                false,
            ),
            event(
                &program,
                3,
                retype(&grain, SqlType::Int4, true, RetypeShape::Narrow),
                1,
                false,
            ),
        ],
    };
    let verdicts = run_plan(&program, plan).await;
    assert_eq!(
        verdicts[1],
        [Verdict::Exact, Verdict::Exact],
        "{verdicts:?}"
    );
}

/// A `JOIN`'s `GROUP BY` key outgrown from `integer` to `numeric(16,2)`
/// (#2494), on either side of the join: the reader pauses, and after its
/// `RESUME` a group row keeps the key text `3` beside a fresh `GROUP BY`'s
/// `3.00`, an equal value (ADR-0020), so the oracle finds it exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_join_group_key_outgrown_to_numeric_resumes_exact_by_value() {
    use generative::generate::join::{
        JoinDefSpec, JoinField, JoinGroups, JoinKey, JoinOpDraw, JoinOpKind, KeyShape,
        build_join_program,
    };
    let insert = |joined: bool, group: u8, value: i8| JoinOpDraw {
        joined,
        kind: JoinOpKind::Insert,
        pick: 0,
        key: 2,
        t: 1,
        group: Some(group),
        value: Some(value),
        columns: 0,
    };
    for (groups, table, column) in [
        (JoinGroups::From, "ja", "ga"),
        (JoinGroups::Both, "jb", "gb"),
    ] {
        let program = build_join_program(
            &[JoinDefSpec {
                left: false,
                key: JoinKey::Single,
                groups,
                fields: vec![JoinField::AvgX, JoinField::SumY],
            }],
            KeyShape::Spread,
            &[
                insert(true, 3, -4),
                insert(false, 3, 40),
                insert(false, 1, 7),
                insert(true, 0, 5),
            ],
            &[],
        );
        let event = SourceDdlEvent {
            op: 2,
            table: table.to_string(),
            action: retype(column, NUMERIC_16_2, false, RetypeShape::Outgrow),
            window: 1,
            pass_inside: true,
        };
        let verdicts = run_one(&program, event).await;
        assert!(
            verdicts.iter().all(is_resumed),
            "{table}.{column}: {verdicts:?}"
        );
    }
}

// ---------------------------------------------------------------------
// Columns renamed, dropped and added (#2184 slice 4), on
// `one_to_one_and_aggregate_program`: the 1-1 reads `c1` and `c2` in
// `total` (`c1 + c2`), the aggregate `c1` in `SUM(c1)`.
// ---------------------------------------------------------------------

/// `c2`, the other numeric column, read only by the 1-1's `total`.
fn c2(program: &Program) -> String {
    program.tables[0].columns[2].name.clone()
}

/// A read column renamed away or dropped after the last op, with its
/// change in flight: both readers pause, and their `RESUME` refuses with a
/// code while the column is missing.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_column_renamed_or_dropped_pauses_and_its_resume_refuses() {
    let program = one_to_one_and_aggregate_program();
    let c1 = c1(&program);
    for action in [
        SourceDdl::RenameColumn { column: c1.clone() },
        SourceDdl::DropColumn { column: c1.clone() },
    ] {
        for pass_inside in [false, true] {
            let event = event(&program, 5, action.clone(), 0, pass_inside);
            let verdicts = run_one(&program, event).await;
            for verdict in &verdicts {
                assert!(
                    matches!(verdict, Verdict::ResumeRefused { code, .. } if code == "T0044"),
                    "{action:?} pass_inside={pass_inside}: {verdicts:?}"
                );
            }
        }
    }
}

/// A read column dropped and added again under its name and type, with
/// changes in flight: every row holds `NULL` under a new `attnum`, and the
/// pass re-reads the table.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_column_dropped_and_added_again_is_reread() {
    let program = one_to_one_and_aggregate_program();
    for pass_inside in [false, true] {
        let event = event(
            &program,
            2,
            SourceDdl::DropAndAddColumn {
                column: c1(&program),
            },
            2,
            pass_inside,
        );
        assert_eq!(
            run_one(&program, event).await,
            [Verdict::Exact, Verdict::Exact],
            "pass_inside={pass_inside}"
        );
    }
}

/// #2284: dropping and re-adding the `GROUP BY` column drops the source
/// index `self_check` pages by, so the swap's strict check refuses (T0134);
/// the judge creates the index the refusal names, as an operator does, and
/// checks again. A pass between the drop and the add pauses the reader, and
/// its `RESUME` refuses for the same missing index (#2312).
#[tokio::test(flavor = "multi_thread")]
async fn a_group_by_column_dropped_and_added_again_before_a_swap_is_self_checked() {
    let program = one_row_grouped_program();
    assert!(program.ops.len() > 1, "two events need two ops");
    let (c1, c2, grain) = (
        c1(&program),
        c2(&program),
        program.tables[0].columns[6].name.clone(),
    );
    let drop_and_add = event(
        &program,
        0,
        SourceDdl::DropAndAddColumn { column: grain },
        0,
        false,
    );
    let swap = event(
        &program,
        1,
        SourceDdl::SwapColumnNames {
            column: c1,
            other: c2,
        },
        0,
        false,
    );
    let plan = SourceDdlPlan {
        lanes: 1,
        lead: 0,
        race_pass: false,
        events: vec![drop_and_add, swap.clone()],
    };
    let cluster = TestCluster::start();
    let run = run(&cluster, &program, &plan)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let verdicts = verdicts_after(&run, &swap);
    assert!(
        matches!(
            verdicts[..],
            [Verdict::Exact | Verdict::ListedGap(Gap::ColumnNameSwap)]
        ) || matches!(&verdicts[..], [Verdict::ResumeRefused { code, .. }] if code == "T0134"),
        "{verdicts:?}"
    );
}

/// #2284's limit: a source index missing that none of the run's changes
/// dropped (here, by hand) is one define should have built, so `self_check`'s
/// refusal (T0134) fails the judgement; the same refusal with the index's
/// column among the run's dropped ones is answered by creating it.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_index_no_change_dropped_fails_the_judgement() {
    use generative::backend::Backend;
    use generative::run::judge::{PassStepper, judge};
    let program = one_row_grouped_program();
    let (table, grain) = (
        program.tables[0].name.clone(),
        program.tables[0].columns[6].name.clone(),
    );
    let cluster = TestCluster::start();
    let db = CaseDatabase::provision(&cluster).await;
    let mut backend = ManualBackend::connect_as_with_options(db.roles(), 1, None)
        .await
        .expect("connect manual backend");
    let pool = Pool::new(&Config::from_dsn(db.dsn().to_string()).expect("config")).expect("pool");
    backend.install(&program).await.expect("install");
    let passes = PassStepper::connect(&backend).await.expect("passes");
    passes.step().await.expect("first pass");
    let client = pool.get().await.expect("client");
    let index: String = client
        .query_one(
            "select i.indexrelid::regclass::text from pg_index i \
             join pg_attribute a on a.attrelid = i.indrelid and a.attnum = i.indkey[0] \
             where i.indrelid = $1::text::regclass and not i.indisunique and a.attname = $2",
            &[&format!("public.{table}"), &grain],
        )
        .await
        .expect("define's GROUP BY index")
        .get(0);
    client
        .batch_execute(&format!("drop index {index}"))
        .await
        .expect("drop the index");
    let swap = |_: &trellis::dev::defs::ast::TransformDef| vec![Gap::ColumnNameSwap];
    let changed = table.clone();
    let refused = judge(
        &mut backend,
        &passes,
        &pool,
        &program,
        &program.defs,
        0,
        &[],
        Some(&changed),
        swap,
    )
    .await;
    assert!(
        matches!(&refused, Err(RunError::Snapshot(e)) if e.contains("SourceIndexMissing")),
        "{refused:?}"
    );
    let judged = judge(
        &mut backend,
        &passes,
        &pool,
        &program,
        &program.defs,
        0,
        &[(table, grain)],
        Some(&changed),
        swap,
    )
    .await
    .expect("the index is created and checked");
    assert!(
        judged.iter().all(|j| j.verdict == Verdict::Exact),
        "{judged:?}"
    );
}

/// An unread column added with a volatile default rewrites the table and
/// changes nothing a definition reads.
#[tokio::test(flavor = "multi_thread")]
async fn an_unread_column_added_keeps_every_definition_exact() {
    let program = one_to_one_and_aggregate_program();
    let event = event(
        &program,
        2,
        SourceDdl::AddColumn {
            column: "added_2".to_string(),
        },
        2,
        false,
    );
    assert_eq!(
        run_one(&program, event).await,
        [Verdict::Exact, Verdict::Exact]
    );
}

/// [`one_to_one_and_aggregate_program`] with the 1-1's `total` as `c1 - c2`,
/// which a swap of the two changes, so a swap shows in both readers.
fn swap_reading_program() -> Program {
    let mut program = one_to_one_and_aggregate_program();
    let total = &mut program.defs[0].fields[0];
    assert_eq!(total.name, "total");
    let Expr::BinaryOp { op, .. } = &mut total.expr else {
        panic!("total is c1 + c2: {:?}", total.expr);
    };
    *op = Operator::Subtract;
    program
}

/// The register's `column-name-swap`: `c1`'s name taken by `c2` (a swap) or
/// by a column added under it, an update in between, and the names given
/// back with no pass in between. Capture images the column that has the
/// name, so the 1-1's `c1 - c2` and the aggregate's `SUM(c1)` take the other
/// column's value, and after the names are back the pass sees only `xmin`
/// moved. `self_check` reports it and `request_backfill` repairs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_columns_name_taken_and_given_back_inside_one_interval_is_the_listed_gap() {
    let program = swap_reading_program();
    let (c1, c2) = (c1(&program), c2(&program));
    let gap = Verdict::ListedGap(Gap::ColumnNameSwap);
    for action in [
        SourceDdl::SwapColumnNames {
            column: c1.clone(),
            other: c2.clone(),
        },
        SourceDdl::ShadowColumn { column: c1.clone() },
    ] {
        let event = event(&program, 2, action.clone(), 1, false);
        assert_eq!(
            event.listed_gaps(&program, Server::default()),
            vec![Gap::ColumnNameSwap]
        );
        assert_eq!(
            run_one(&program, event).await,
            [gap.clone(), gap.clone()],
            "{action:?}"
        );
    }
}

/// The same with a pass while the other column has the name: that pass
/// re-reads the table, and so does the one after the names are back, so
/// every definition ends exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_columns_name_taken_across_a_pass_is_reread() {
    let program = swap_reading_program();
    let (c1, c2) = (c1(&program), c2(&program));
    for action in [
        SourceDdl::SwapColumnNames {
            column: c1.clone(),
            other: c2.clone(),
        },
        SourceDdl::ShadowColumn { column: c1.clone() },
    ] {
        let event = event(&program, 2, action.clone(), 1, true);
        assert!(event.listed_gaps(&program, Server::default()).is_empty());
        assert_eq!(
            run_one(&program, event).await,
            [Verdict::Exact, Verdict::Exact],
            "{action:?}"
        );
    }
}

/// A read column made a stored generated column after the last op, and
/// (PostgreSQL 17 and later) its expression replaced: the pass re-reads the
/// table for each, inside one interval or with a pass between.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_column_made_generated_and_its_expression_replaced_is_reread() {
    let program = one_to_one_and_aggregate_program();
    for pass_inside in [false, true] {
        let event = event(
            &program,
            5,
            SourceDdl::GeneratedColumn {
                column: c1(&program),
            },
            0,
            pass_inside,
        );
        assert_eq!(
            run_one(&program, event).await,
            [Verdict::Exact, Verdict::Exact],
            "pass_inside={pass_inside}"
        );
    }
}

/// `c1`'s `NOT NULL` set with changes in flight and dropped again at the
/// close, and a default set (beside a `VACUUM FULL` or not) and dropped:
/// each moves only the column's catalog row, so every reader stays exact,
/// inside one interval or across a pass.
#[tokio::test(flavor = "multi_thread")]
async fn not_null_and_default_changes_keep_every_definition_exact() {
    let program = one_to_one_and_aggregate_program();
    let c1 = c1(&program);
    for action in [
        SourceDdl::FlipNotNull {
            column: c1.clone(),
            key: false,
        },
        SourceDdl::SetDefault {
            column: c1.clone(),
            rewrite: false,
        },
        SourceDdl::SetDefault {
            column: c1.clone(),
            rewrite: true,
        },
    ] {
        for pass_inside in [false, true] {
            let event = event(&program, 2, action.clone(), 3, pass_inside);
            assert!(event.listed_gaps(&program, Server::default()).is_empty());
            assert_eq!(
                run_one(&program, event).await,
                [Verdict::Exact, Verdict::Exact],
                "{action:?} pass_inside={pass_inside}"
            );
        }
    }
}

/// [`one_to_one_and_aggregate_program`] with text values a collation
/// decides (`'OPEN' = 'open'` under a case-insensitive collation, `'B'`
/// sorting before `'b'` under `"C"` and not under the database's ICU
/// `en-US`), and the 1-1 also computing `text = 'open'`. Define refuses an
/// ordering comparison over `text` (T0081). The updates at ops 3 and 5
/// recompute rows `1` (`'B'`) and `3` (`'OPEN'`).
fn collation_reading_program() -> Program {
    let mut program = one_to_one_and_aggregate_program();
    let text = text_column(&program);
    for (op, value) in program.ops.iter_mut().take(3).zip(["B", "a", "OPEN"]) {
        let generative::model::Op::Insert { row, .. } = op else {
            panic!("ops 0-2 seed: {op:?}");
        };
        let cell = row
            .iter_mut()
            .find(|(c, _)| *c == text)
            .expect("a seed writes the text column");
        cell.1 = Some(value.to_string());
    }
    let compare = |op: Operator, literal: &str| Expr::BinaryOp {
        op,
        lhs: Box::new(Expr::Column(text.clone())),
        rhs: Box::new(Expr::StringLiteral(literal.to_string())),
    };
    program.defs[0]
        .fields
        .push(trellis::dev::defs::ast::FieldDef {
            name: "is_open".to_string(),
            expr: compare(Operator::Equal, "open"),
        });
    program
}

/// The table's `text` column.
fn text_column(program: &Program) -> String {
    program.tables[0]
        .columns
        .iter()
        .find(|c| c.value_type == trellis::dev::defs::ast::ValueType::Text)
        .expect("every table has a text column")
        .name
        .clone()
}

/// The register's `nondeterministic-collation`: the text column made
/// case-insensitive with the updates in flight, and given its collation back
/// at the close. The 1-1 computed row `3`'s `text = 'open'` under the new
/// collation, and the pass doesn't see the change, with or without a pass
/// between. `self_check` reports it, and with the collation back,
/// `request_backfill` repairs it. The aggregate doesn't read the column.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_column_made_case_insensitive_is_the_listed_gap() {
    let program = collation_reading_program();
    for pass_inside in [false, true] {
        let event = event(
            &program,
            2,
            SourceDdl::Collate {
                column: text_column(&program),
                collation: Collation::CaseInsensitive,
            },
            3,
            pass_inside,
        );
        assert_eq!(
            event.listed_gaps(&program, Server::default()),
            vec![Gap::NondeterministicCollation]
        );
        assert_eq!(
            run_one(&program, event).await,
            [
                Verdict::ListedGap(Gap::NondeterministicCollation),
                Verdict::Exact
            ],
            "pass_inside={pass_inside}"
        );
    }
}

/// The text column given the deterministic `"C"` with the updates in
/// flight, and its collation back at the close: a deterministic
/// collation's `=` is byte equality, and define refuses the rest of what a
/// collation decides, so every reader stays exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_read_column_given_another_deterministic_collation_stays_exact() {
    let program = collation_reading_program();
    for pass_inside in [false, true] {
        let event = event(
            &program,
            2,
            SourceDdl::Collate {
                column: text_column(&program),
                collation: Collation::C,
            },
            3,
            pass_inside,
        );
        assert!(event.listed_gaps(&program, Server::default()).is_empty());
        assert_eq!(
            run_one(&program, event).await,
            [Verdict::Exact, Verdict::Exact],
            "pass_inside={pass_inside}"
        );
    }
}

/// [`one_to_one_and_aggregate_program`] read through `KEY (k0)`, `k0`
/// nullable (a `NULLS NOT DISTINCT` index) or not (a plain one). The seeds
/// write `chr(1)`, `'a' || chr(1) || chr(1)` and `''`, the keys the
/// encoding turns on, and op 3's update moves row `1` to a doubled
/// `chr(1)`; no op writes a `NULL` key.
fn keyed_program(nullable: bool) -> Program {
    let s = |v: &str| Some(v.to_string());
    generative::generate::source_key::key_source(
        one_to_one_and_aggregate_program(),
        &generative::generate::source_key::KeyDraw {
            shape: generative::generate::source_key::KeyShape {
                nullable: vec![nullable],
                primary_key: true,
            },
            inserts: vec![vec![s("\u{1}")], vec![s("a\u{1}\u{1}")], vec![s("")]],
            moves: vec![Some(vec![s("\u{1}\u{1}")]), None],
        },
    )
}

/// The `NOT NULL` of a `KEY (…)` column flipped with key changes in flight,
/// and flipped back at the close, with them still staged: the key's
/// encoding is recorded with it, so the flip changes nothing
/// (`docs/staging-and-claiming/capture-drift.md`, #2147). On a
/// `NULLS NOT DISTINCT` index the set and the drop both keep every reader
/// exact, inside one interval or across a pass. On a plain index the drop
/// leaves the key unbacked: inside one interval nothing sees it, and a pass
/// that does pauses the readers, which resume exact once it is back.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_columns_not_null_flipped_with_changes_in_flight_is_never_silently_wrong() {
    for nullable in [true, false] {
        let program = keyed_program(nullable);
        for pass_inside in [false, true] {
            let event = event(
                &program,
                2,
                SourceDdl::FlipNotNull {
                    column: "k0".to_string(),
                    key: true,
                },
                3,
                pass_inside,
            );
            assert!(event.listed_gaps(&program, Server::default()).is_empty());
            let verdicts = run_one(&program, event).await;
            for verdict in &verdicts {
                let expected = if !nullable && pass_inside {
                    matches!(verdict, Verdict::ResumedExact { reason } if reason.starts_with("capture:"))
                } else {
                    *verdict == Verdict::Exact
                };
                assert!(
                    expected,
                    "nullable={nullable} pass_inside={pass_inside}: {verdicts:?}"
                );
            }
        }
    }
}

/// A table a definition reads through `REGEXP_COUNT` (or `STRPOS`) only
/// draws the `"C"` collation: under a case-insensitive one Postgres refuses
/// the call for every changed row, whose key is held (`docs/transforms.md`,
/// "Per row"), and the drain before the close would never converge.
#[test]
fn a_table_read_through_a_collation_refusing_function_draws_only_c() {
    let mut program = one_to_one_and_aggregate_program();
    let text = text_column(&program);
    program.defs[0]
        .fields
        .push(trellis::dev::defs::ast::FieldDef {
            name: "hits".to_string(),
            expr: Expr::FunctionCall {
                name: "REGEXP_COUNT".to_string(),
                args: vec![Expr::Column(text), Expr::StringLiteral("a".to_string())],
            },
        });
    assert!(calls_collation_refusing_function(
        &program,
        &program.tables[0]
    ));
    let mut runner = TestRunner::deterministic();
    let strategy = source_ddl_plan_for(&program);
    let mut collations = std::collections::BTreeSet::new();
    for _ in 0..2000 {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        for event in plan.events {
            if let SourceDdl::Collate { collation, .. } = event.action {
                collations.insert(format!("{collation:?}"));
            }
        }
    }
    assert_eq!(
        collations,
        std::collections::BTreeSet::from(["C".to_string()])
    );
}

/// A `UNIQUE` text column can hold values that differ only by case, which a
/// case-insensitive collation would collide (23505), so it draws only `C`.
#[test]
fn a_unique_text_column_draws_only_c() {
    let mut program = one_to_one_and_aggregate_program();
    let text = text_column(&program);
    program.tables[0].unique_cols.push(text);
    let mut runner = TestRunner::deterministic();
    let strategy = source_ddl_plan_for(&program);
    let mut collations = std::collections::BTreeSet::new();
    for _ in 0..2000 {
        let plan = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        for event in plan.events {
            if let SourceDdl::Collate { collation, .. } = event.action {
                collations.insert(format!("{collation:?}"));
            }
        }
    }
    assert_eq!(
        collations,
        std::collections::BTreeSet::from(["C".to_string()])
    );
}

/// One source table, `LIST`-partitioned by its grain (one leaf per value),
/// with a `SUM`/`COUNT` aggregate grouped by it, and the same ops as
/// [`one_to_one_and_aggregate_program`].
fn partitioned_aggregate_program() -> Program {
    let mut program = build_program_multi_with_shapes(
        &[TableSpec {
            seed_values: vec![
                (Some(10), Some(1)),
                (Some(20), Some(2)),
                (Some(30), Some(3)),
            ],
            text_values: vec![None, None, None],
            bool_values: vec![None, None, None],
            uuid_values: vec![None, None, None],
            grain_values: vec![
                Some("0".to_string()),
                Some("0".to_string()),
                Some("1".to_string()),
            ],
            mutates: vec![
                Mutate::Update {
                    pk: 1,
                    c1: Some(100),
                    c2: Some(5),
                },
                Mutate::Delete { pk: 2 },
                Mutate::Update {
                    pk: 3,
                    c1: Some(7),
                    c2: None,
                },
            ],
        }],
        &[(
            0,
            DefShape::Aggregate {
                functions: vec![AggregateFn::Sum(AggregateColumn::C1), AggregateFn::Count],
            },
        )],
    );
    assert_eq!(program.ops.len(), 6);
    program = partition_table(
        program,
        0,
        PartitionStrategy::List {
            values: 2,
            default: false,
        },
    );
    program
}

/// The verdicts after `action` on `program`'s first table: fired after op
/// 3 with ops 4 and 5 (a delete and an update) in its window, or after the
/// last op with none for a change later ops couldn't write through.
async fn run_table_action(program: &Program, action: SourceDdl, pass_inside: bool) -> Vec<Verdict> {
    let (op, window) = if action.terminal() { (5, 0) } else { (3, 2) };
    run_one(program, event(program, op, action, window, pass_inside)).await
}

/// Every verdict is a pause for the table gone from its name, exact after
/// its `RESUME`.
fn assert_paused_for_the_missing_table(verdicts: Vec<Verdict>) {
    for verdict in verdicts {
        assert!(
            matches!(
                &verdict,
                Verdict::ResumedExact { reason }
                    if reason.contains("the table public.t0 no longer exists at that name")
            ),
            "{verdict:?}"
        );
    }
}

/// A plain source renamed away and back, or moved to another schema and
/// back, inside one interval: the drain while it is away purges its staged
/// changes and pauses its readers with the gone-table reason, and their
/// `RESUME` once it is back makes them exact (#2270).
#[tokio::test(flavor = "multi_thread")]
async fn a_plain_source_renamed_or_moved_and_back_inside_one_interval_pauses_its_readers() {
    let program = one_to_one_and_aggregate_program();
    for action in [SourceDdl::RenameTable, SourceDdl::MoveSchema] {
        let event = event(&program, 3, action.clone(), 2, false);
        assert!(event.listed_gaps(&program, Server::default()).is_empty());
        assert_paused_for_the_missing_table(run_one(&program, event).await);
    }
}

/// The register's `source-rename-roundtrip`: a partitioned source renamed
/// away and back, or moved to another schema and back, inside one interval
/// loses writes, since its capture stages nothing while its name doesn't
/// resolve to the root. `self_check` reports it and `PAUSE`/`RESUME`
/// repairs it.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_source_renamed_or_moved_and_back_inside_one_interval_is_the_listed_gap() {
    let program = partitioned_aggregate_program();
    for action in [SourceDdl::RenameTable, SourceDdl::MoveSchema] {
        let event = event(&program, 3, action.clone(), 2, false);
        assert_eq!(
            event.listed_gaps(&program, Server::default()),
            vec![Gap::SourceRenameRoundtrip]
        );
        let verdicts = run_one(&program, event).await;
        assert_eq!(
            verdicts,
            vec![Verdict::ListedGap(Gap::SourceRenameRoundtrip); program.defs.len()],
            "{action:?}"
        );
    }
}

/// The same with a pass while the source is away: the pass finds the table
/// gone from its name and pauses its readers, and their `RESUME` after it
/// is back makes them exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_renamed_or_moved_across_a_pass_pauses_its_readers() {
    for program in [
        one_to_one_and_aggregate_program(),
        partitioned_aggregate_program(),
    ] {
        for action in [SourceDdl::RenameTable, SourceDdl::MoveSchema] {
            assert_paused_for_the_missing_table(run_table_action(&program, action, true).await);
        }
    }
}

/// A source dropped and created again with its rows, as a table swap does,
/// pauses its readers pass or no pass: the new table carries no capture
/// trigger, and the window's writes reach it uncaptured. `RESUME` makes
/// them exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_source_dropped_and_created_again_pauses_its_readers() {
    let program = one_to_one_and_aggregate_program();
    for pass_inside in [false, true] {
        for verdict in run_table_action(&program, SourceDdl::RecreateTable, pass_inside).await {
            assert!(
                matches!(
                    &verdict,
                    Verdict::ResumedExact { reason }
                        if reason.contains("Trellis's capture of public.t0 was changed outside Trellis")
                            && reason.contains("is gone")
                ),
                "pass_inside={pass_inside}: {verdict:?}"
            );
        }
    }
}

/// A source renamed away for good pauses its readers, and their `RESUME`
/// refuses while it is missing (T0126).
#[tokio::test(flavor = "multi_thread")]
async fn a_source_renamed_away_for_good_pauses_and_its_resume_refuses() {
    for program in [
        one_to_one_and_aggregate_program(),
        partitioned_aggregate_program(),
    ] {
        for pass_inside in [false, true] {
            let verdicts =
                run_table_action(&program, SourceDdl::RenameTableAway, pass_inside).await;
            assert!(!verdicts.is_empty());
            for verdict in verdicts {
                assert!(
                    matches!(&verdict, Verdict::ResumeRefused { code, .. } if code == "T0126"),
                    "pass_inside={pass_inside}: {verdict:?}"
                );
            }
        }
    }
}

/// Every change to a key's index on `table`, fired after op 2 with ops 3
/// to 5 in its window, inside one interval and across a pass: each verdict
/// with the change and the pass, and each definition's pause reason just
/// after the in-window pass (none without one), before the close restores
/// the index.
type KeyIndexRun = (IndexChange, bool, Vec<Verdict>, Vec<Option<String>>);

async fn key_index_verdicts(program: &Program, table: &str, columns: &[&str]) -> Vec<KeyIndexRun> {
    let mut all = Vec::new();
    for change in [
        IndexChange::Drop,
        IndexChange::Replace,
        IndexChange::RebuildConcurrently,
    ] {
        for pass_inside in [false, true] {
            let event = SourceDdlEvent {
                op: 2,
                table: table.to_string(),
                action: SourceDdl::KeyIndex {
                    columns: columns.iter().map(|c| c.to_string()).collect(),
                    change,
                },
                window: 3,
                pass_inside,
            };
            assert!(event.listed_gaps(program, Server::default()).is_empty());
            let cluster = TestCluster::start();
            let plan = SourceDdlPlan {
                lanes: 1,
                lead: 0,
                race_pass: false,
                events: vec![event.clone()],
            };
            let run = run(&cluster, program, &plan)
                .await
                .unwrap_or_else(|e| panic!("{e}"));
            let at_pass = run
                .pass_states
                .iter()
                .filter(|(fired, _)| fired == &event)
                .flat_map(|(_, states)| states.iter().map(|s| s.reason.clone()))
                .collect();
            all.push((change, pass_inside, verdicts_after(&run, &event), at_pass));
        }
    }
    all
}

/// A `KEY (…)`'s index (plain, or `NULLS NOT DISTINCT` over a nullable
/// key), with key changes in flight: the pass checks it by shape, so
/// replaced in one transaction, or rebuilt `CONCURRENTLY` with the window
/// running over both, every reader stays exact. Dropped and created again,
/// with the window's changes drained while it is gone: a pass in between
/// pauses every reader, and inside one interval the drained change halts
/// them (T0118, `docs/transforms.md` "Key"). `RESUME` once it is back
/// makes them exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_key_index_dropped_pauses_its_readers_and_replaced_keeps_them_exact() {
    for nullable in [true, false] {
        let program = keyed_program(nullable);
        let table = program.tables[0].name.clone();
        for (change, pass_inside, verdicts, at_pass) in
            key_index_verdicts(&program, &table, &["k0"]).await
        {
            assert_eq!(verdicts.len(), program.defs.len());
            if change == IndexChange::Drop && pass_inside {
                assert_eq!(at_pass.len(), program.defs.len());
                for reason in &at_pass {
                    assert!(
                        reason
                            .as_deref()
                            .is_some_and(|r| r.contains("no valid unique index backs KEY (k0)")),
                        "nullable={nullable}: {at_pass:?}"
                    );
                }
            }
            for verdict in &verdicts {
                let expected = match (change, pass_inside) {
                    (IndexChange::Drop, false) => {
                        matches!(verdict, Verdict::ResumedExact { reason } if reason.contains("T0118"))
                    }
                    (IndexChange::Drop, true) => {
                        matches!(verdict, Verdict::ResumedExact { reason } if reason.starts_with("capture:"))
                    }
                    _ => *verdict == Verdict::Exact,
                };
                assert!(
                    expected,
                    "nullable={nullable} {change:?} pass_inside={pass_inside}: {verdicts:?}"
                );
            }
        }
    }
}

/// The same on a plain table's primary key: replaced or rebuilt
/// `CONCURRENTLY` (swapped in by `ADD PRIMARY KEY USING INDEX`) on the same
/// column keeps every reader exact. Dropped, with the window's changes
/// drained before it is back, the drained change halts its readers
/// (T0118), pass or no pass: a pass doesn't pause a table with no primary
/// key (`docs/transforms.md` "Key"). `RESUME` once it is back makes them
/// exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_primary_key_dropped_pauses_its_readers_and_replaced_keeps_them_exact() {
    let program = one_to_one_and_aggregate_program();
    let pk = program.tables[0].pk_col.clone();
    let table = program.tables[0].name.clone();
    for (change, pass_inside, verdicts, at_pass) in
        key_index_verdicts(&program, &table, &[&pk]).await
    {
        assert_eq!(verdicts.len(), program.defs.len());
        // The pass pauses nothing: the halt is the drained change's.
        assert!(
            at_pass.iter().all(Option::is_none),
            "{change:?}: {at_pass:?}"
        );
        for verdict in &verdicts {
            let expected = if change == IndexChange::Drop {
                matches!(verdict, Verdict::ResumedExact { reason } if reason.contains("T0118"))
            } else {
                *verdict == Verdict::Exact
            };
            assert!(
                expected,
                "{change:?} pass_inside={pass_inside}: {verdicts:?}"
            );
        }
    }
}

/// A `LEFT` 1-1 `JOIN` of `ja` to `jb` on `ja.k = jb.u`, `jb.u` unique,
/// over ten writes to both tables: `jb`'s key within its `ON` columns is
/// that unique constraint.
fn one_to_one_join_program() -> Program {
    use generative::generate::join::{JoinOpKind, KeyShape};
    use generative::generate::join_one_to_one::{
        OnShape, OneToOneField, OneToOneOpDraw, OneToOneSpec, build_one_to_one_program,
    };
    let spec = OneToOneSpec {
        left: true,
        on: OnShape::KeyUnique,
        fields: vec![OneToOneField::BId, OneToOneField::CoalesceXy],
        more: Vec::new(),
    };
    let draws: Vec<OneToOneOpDraw> = (0..10u8)
        .map(|i| OneToOneOpDraw {
            position: u8::from(i % 2 == 1),
            kind: match i {
                0..=3 | 6 => JoinOpKind::Insert,
                4 | 7 | 9 => JoinOpKind::Update,
                _ => JoinOpKind::Delete,
            },
            pick: usize::from(i),
            key: i % 3,
            id: i,
            t: i,
            half_null: false,
            value: Some(i as i8),
            columns: if i == 7 { 1 } else { 8 },
            own_keys: [0; 3],
            on_key: false,
            key_scope: None,
        })
        .collect();
    build_one_to_one_program(&[spec], KeyShape::Spread, &draws, &[])
}

/// A 1-1 `JOIN`'s `b` key (#2184 slice 7), with writes to both tables in
/// flight: dropped and created again, it pauses the `JOIN` only where a
/// pass sees it gone (`docs/transforms.md` "Key"), and `RESUME` once it is
/// back makes it exact; replaced or rebuilt `CONCURRENTLY` it stays exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_key_dropped_pauses_the_join_only_where_a_pass_sees_it() {
    let program = one_to_one_join_program();
    for (change, pass_inside, verdicts, _) in key_index_verdicts(&program, "jb", &["u"]).await {
        assert_eq!(verdicts.len(), 1);
        let expected = if change == IndexChange::Drop && pass_inside {
            matches!(
                &verdicts[0],
                Verdict::ResumedExact { reason } if reason.contains("the unique key on the ON columns of public.jb")
            )
        } else {
            verdicts[0] == Verdict::Exact
        };
        assert!(
            expected,
            "{change:?} pass_inside={pass_inside}: {verdicts:?}\n{:#?}",
            program.ops
        );
    }
}

/// The `JOIN` key spaces the slice-8 pins run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum JoinSpace {
    Join,
    OneToOneJoin,
    Star,
}

const JOIN_SPACES: [JoinSpace; 3] = [JoinSpace::Join, JoinSpace::OneToOneJoin, JoinSpace::Star];

/// The first deterministic draw of `space`'s tier ([`for_source_ddl`])
/// whose ops 2 to 5 write both `ja` and `jb`, `jb` at least twice, none
/// of them failing, and whose every definition reads `jb`: an event on
/// `jb` after op 1 with a window of 4 has changes in flight on both sides,
/// for every definition. Not after op 0: the run installs every definition
/// up front without waiting for its build, and only the check after op 0
/// settles them, so an event there can fire before a build has read `jb`
/// and find nothing to disrupt.
fn drawn_join_program(space: JoinSpace, want: impl Fn(&Program) -> bool) -> Program {
    use generative::generate::join::join_case_strategy;
    use generative::generate::join_one_to_one::{one_to_one_case_strategy, star_case_strategy};
    let strategy = match space {
        JoinSpace::Join => join_case_strategy().prop_map(|c| c.program).boxed(),
        JoinSpace::OneToOneJoin => one_to_one_case_strategy().prop_map(|c| c.program).boxed(),
        JoinSpace::Star => star_case_strategy()
            .prop_filter("a star joins three tables or more", |s| s.tables > 2)
            .prop_map(|s| s.case.program)
            .boxed(),
    };
    let mut runner = TestRunner::deterministic();
    for _ in 0..2000 {
        let program = for_source_ddl(
            strategy
                .new_tree(&mut runner)
                .expect("strategy must produce a value")
                .current(),
        );
        if program.ops.len() < 7 {
            continue;
        }
        let window = &program.ops[2..=5];
        let on = |table: &str| window.iter().filter(|o| o.table() == table).count();
        if on("ja") >= 1
            && on("jb") >= 2
            && window
                .iter()
                .all(|o| *o.expect() != generative::model::OpOutcome::Fails)
            && program.defs.iter().all(|d| reads(d, "jb"))
            && want(&program)
        {
            return program;
        }
    }
    panic!("no {space:?} draw fits the pins");
}

/// The first deterministic draw of the chained tier ([`for_source_ddl`]) of
/// `kind` (`"aggregate"` or `"1-1"`, the readers' key space) with at least
/// `ops` ops.
fn drawn_chained_program(kind: &str, ops: usize) -> Program {
    use generative::generate::join_chained::chained_case_strategy;
    let mut runner = TestRunner::deterministic();
    let strategy = chained_case_strategy();
    for _ in 0..2000 {
        let program = for_source_ddl(
            strategy
                .new_tree(&mut runner)
                .expect("strategy must produce a value")
                .current()
                .program,
        );
        let reader = match &program.defs[1].key_space {
            KeySpace::Join(_) => "aggregate",
            _ => "1-1",
        };
        if reader == kind && program.ops.len() >= ops {
            return program;
        }
    }
    panic!("no chained {kind} draw fits the pin");
}

/// Runs `action` on `jb` of `program` after op 1, ops 2 to 5 in its
/// window issued from three lanes, and returns each definition's verdict
/// at the check after it.
async fn run_on_jb(
    cluster: &TestCluster,
    program: &Program,
    action: SourceDdl,
    pass_inside: bool,
) -> Vec<(String, Verdict)> {
    run_join_event(cluster, program, "jb", action, 1, 4, pass_inside).await
}

/// Runs `action` on `table` of `program` after op `op`, the next `window`
/// ops issued from three lanes, and returns each definition's verdict at
/// the check after it.
async fn run_join_event(
    cluster: &TestCluster,
    program: &Program,
    table: &str,
    action: SourceDdl,
    op: usize,
    window: usize,
    pass_inside: bool,
) -> Vec<(String, Verdict)> {
    let event = SourceDdlEvent {
        op,
        table: table.to_string(),
        action,
        window,
        pass_inside,
    };
    let plan = SourceDdlPlan {
        lanes: 3,
        lead: 0,
        race_pass: false,
        events: vec![event.clone()],
    };
    let run = run(cluster, program, &plan)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    run.checks
        .iter()
        .find(|(fired, _)| fired.as_ref() == Some(&event))
        .unwrap_or_else(|| panic!("no check after {event:?}"))
        .1
        .iter()
        .map(|judged| (judged.target.clone(), judged.verdict.clone()))
        .collect()
}

/// Which of `jb`'s columns a `JOIN` reads, and how.
#[derive(Debug, Default)]
struct JbColumns {
    /// A join column (`ON`), by `def`.
    on: Vec<(usize, String)>,
    /// A `GROUP BY` column.
    group_by: Vec<(usize, String)>,
    /// Any column of `jb` the definition reads.
    read: Vec<(usize, String)>,
}

fn jb_columns(program: &Program) -> JbColumns {
    let mut out = JbColumns::default();
    for (i, def) in program.defs.iter().enumerate() {
        let (KeySpace::Join(spec) | KeySpace::JoinOneToOne(spec)) = &def.key_space else {
            continue;
        };
        for on in spec.joins.iter().flat_map(|j| &j.on) {
            for c in [&on.lhs, &on.rhs].into_iter().filter(|c| c.table == "jb") {
                out.on.push((i, c.column.clone()));
                out.read.push((i, c.column.clone()));
            }
        }
        for c in spec.group_by.iter().filter(|c| c.table == "jb") {
            out.group_by.push((i, c.column.clone()));
            out.read.push((i, c.column.clone()));
        }
        let exprs = def
            .fields
            .iter()
            .map(|f| &f.expr)
            .chain(def.predicate.filter());
        for expr in exprs {
            expr.walk(&mut |e| {
                if let Expr::SourceColumn { table, column, .. } = e
                    && table == "jb"
                {
                    out.read.push((i, column.clone()));
                }
            });
        }
    }
    out
}

/// The definitions of `program` that read `jb`'s `column`.
fn readers_of(columns: &JbColumns, column: &str) -> Vec<usize> {
    let mut out: Vec<usize> = columns
        .read
        .iter()
        .filter(|(_, c)| c == column)
        .map(|(i, _)| *i)
        .collect();
    out.dedup();
    out
}

/// An `integer` column of `jb` the first of `columns` names, with the
/// definitions that read it.
fn integer_column(
    program: &Program,
    columns: &[(usize, String)],
    all: &JbColumns,
) -> Option<(String, Vec<usize>)> {
    let jb = program.tables.iter().find(|t| t.name == "jb")?;
    let (_, column) = columns.iter().find(|(_, c)| {
        matches!(
            jb.column_type(c),
            Some(trellis::dev::defs::ValueType::Integer(_))
        )
    })?;
    Some((column.clone(), readers_of(all, column)))
}

/// A join column of `jb` re-typed to `bigint`: its `ON` pair no longer has
/// one type, so a pass pauses every `JOIN` joining on it, pass or no pass
/// (the drain's capture check meets it too), and their `RESUME` refuses
/// (T0061) until it is changed back
/// (`docs/staging-and-claiming/capture-drift.md`). A reader of the table
/// that doesn't join on it stays exact or is rebuilt.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_on_column_retyped_pauses_its_join_and_its_resume_refuses() {
    let cluster = TestCluster::start();
    let mut pinned = 0;
    for space in [JoinSpace::Join, JoinSpace::OneToOneJoin] {
        let program = drawn_join_program(space, |_| true);
        let columns = jb_columns(&program);
        let (column, readers) = integer_column(&program, &columns.on, &columns)
            .expect("a joined table's integer join column");
        // Pass or no pass run at once: each is a database of its own, and
        // run in turn the pin took the half minute the load-sensitive
        // pins' timeout allows.
        let action = || retype(&column, SqlType::Int8, false, RetypeShape::Outgrow);
        let (without, with) = tokio::join!(
            run_on_jb(&cluster, &program, action(), false),
            run_on_jb(&cluster, &program, action(), true)
        );
        for (pass_inside, verdicts) in [(false, without), (true, with)] {
            for (i, (target, verdict)) in verdicts.into_iter().enumerate() {
                let on_it = columns.on.contains(&(i, column.clone()));
                if on_it {
                    pinned += 1;
                    assert!(
                        matches!(&verdict, Verdict::ResumeRefused { code, reason }
                            if code == "T0061" && reason.contains("don't match")),
                        "{space:?} pass_inside={pass_inside} {target}: {verdict:?}"
                    );
                } else {
                    assert!(
                        !matches!(verdict, Verdict::ListedGap(_)),
                        "{space:?} {target} reads {readers:?}: {verdict:?}"
                    );
                }
            }
        }
    }
    assert!(pinned > 0);
}

/// A joined table's column renamed away or dropped for good (the last op):
/// every definition that reads it is paused, and its `RESUME` refuses
/// (T0054), whether the column is an `ON` column or only a field; a
/// definition that doesn't read it stays exact. The oracle can't recompute
/// the paused ones, and the judge decides without it.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_read_column_renamed_or_dropped_pauses_its_readers_and_their_resume_refuses()
 {
    let cluster = TestCluster::start();
    for space in JOIN_SPACES {
        let program = drawn_join_program(space, |_| true);
        let columns = jb_columns(&program);
        let last = program.ops.len() - 1;
        let column = columns.read[0].1.clone();
        let readers = readers_of(&columns, &column);
        for action in [
            SourceDdl::RenameColumn {
                column: column.clone(),
            },
            SourceDdl::DropColumn {
                column: column.clone(),
            },
        ] {
            for pass_inside in [false, true] {
                let verdicts = run_join_event(
                    &cluster,
                    &program,
                    "jb",
                    action.clone(),
                    last,
                    0,
                    pass_inside,
                )
                .await;
                for (i, (target, verdict)) in verdicts.into_iter().enumerate() {
                    if readers.contains(&i) {
                        assert!(
                            matches!(&verdict, Verdict::ResumeRefused { code, .. } if code == "T0054"),
                            "{space:?} {action:?} pass_inside={pass_inside} {target}: {verdict:?}"
                        );
                    } else {
                        assert_eq!(
                            verdict,
                            Verdict::Exact,
                            "{space:?} {action:?} pass_inside={pass_inside} {target}"
                        );
                    }
                }
            }
        }
    }
}

/// `jb`'s `GROUP BY` column made `bigint`: a `JOIN`'s target and hidden
/// tables copy it as an `integer`, so its readers pause and their `RESUME`
/// re-types the copies and rebuilds them.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_group_by_column_outgrown_is_resumed_exact() {
    let cluster = TestCluster::start();
    let program = drawn_join_program(JoinSpace::Join, |p| {
        let columns = jb_columns(p);
        integer_column(p, &columns.group_by, &columns).is_some()
    });
    let columns = jb_columns(&program);
    let (column, readers) = integer_column(&program, &columns.group_by, &columns).unwrap();
    for pass_inside in [false, true] {
        let action = retype(&column, SqlType::Int8, false, RetypeShape::Outgrow);
        let verdicts = run_on_jb(&cluster, &program, action, pass_inside).await;
        let mut paused = false;
        for (i, (target, verdict)) in verdicts.into_iter().enumerate() {
            match verdict {
                Verdict::Exact => {}
                Verdict::ResumedExact { .. } if readers.contains(&i) => paused = true,
                other => panic!("pass_inside={pass_inside} {target}: {other:?}"),
            }
        }
        assert!(
            paused,
            "no reader of jb.{column} was paused, pass_inside={pass_inside}"
        );
    }
}

/// The register's `column-name-swap` on a joined table: a column a `JOIN`
/// reads (an `ON` column too) shadowed by an added one and given back with
/// no pass between is the listed gap for the definitions that read it
/// (`SourceDdlEvent::reaches`) and nothing for those that don't; with a
/// pass while the other column has the name, every definition is re-read.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_read_column_name_taken_inside_one_interval_is_the_listed_gap_for_its_readers()
 {
    let cluster = TestCluster::start();
    let mut gaps = 0;
    for space in [JoinSpace::Join, JoinSpace::OneToOneJoin] {
        let program = drawn_join_program(space, |_| true);
        let columns = jb_columns(&program);
        let (column, readers) = integer_column(&program, &columns.on, &columns)
            .expect("a joined table's integer join column");
        let action = SourceDdl::ShadowColumn {
            column: column.clone(),
        };
        let event = SourceDdlEvent {
            op: 1,
            table: "jb".to_string(),
            action: action.clone(),
            window: 4,
            pass_inside: false,
        };
        for (i, def) in program.defs.iter().enumerate() {
            assert_eq!(
                event.reaches(def, Gap::ColumnNameSwap),
                readers.contains(&i),
                "{space:?} {}",
                def.target
            );
        }
        for pass_inside in [false, true] {
            let verdicts = run_on_jb(&cluster, &program, action.clone(), pass_inside).await;
            for (i, (target, verdict)) in verdicts.into_iter().enumerate() {
                if !pass_inside
                    && readers.contains(&i)
                    && verdict == Verdict::ListedGap(Gap::ColumnNameSwap)
                {
                    gaps += 1;
                } else {
                    assert_eq!(
                        verdict,
                        Verdict::Exact,
                        "{space:?} pass_inside={pass_inside} {target} reads {readers:?}"
                    );
                }
            }
        }
    }
    assert!(gaps > 0, "no JOIN was left wrong by the name swap");
}

/// A joined table's join column dropped and added again, made `NOT NULL`
/// or given a default (beside a rewrite), or made a stored generated
/// column after the last op, keeps every `JOIN` exact: a pass re-reads the
/// table for the first, and the others change no value capture reads.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_join_column_attribute_changes_keep_every_join_exact() {
    let cluster = TestCluster::start();
    for space in [JoinSpace::Join, JoinSpace::OneToOneJoin] {
        let program = drawn_join_program(space, |_| true);
        let columns = jb_columns(&program);
        let (column, _) = integer_column(&program, &columns.on, &columns)
            .expect("a joined table's integer join column");
        let last = program.ops.len() - 1;
        for (action, op, window) in [
            (
                SourceDdl::DropAndAddColumn {
                    column: column.clone(),
                },
                1,
                4,
            ),
            (
                SourceDdl::FlipNotNull {
                    column: column.clone(),
                    key: false,
                },
                1,
                4,
            ),
            (
                SourceDdl::SetDefault {
                    column: column.clone(),
                    rewrite: true,
                },
                1,
                4,
            ),
            (
                SourceDdl::GeneratedColumn {
                    column: column.clone(),
                },
                last,
                0,
            ),
        ] {
            for pass_inside in [false, true] {
                for (target, verdict) in run_join_event(
                    &cluster,
                    &program,
                    "jb",
                    action.clone(),
                    op,
                    window,
                    pass_inside,
                )
                .await
                {
                    assert_eq!(
                        verdict,
                        Verdict::Exact,
                        "{space:?} {action:?} pass_inside={pass_inside} {target}"
                    );
                }
            }
        }
    }
}

/// A star's join column `jb.s` (`text`) given a nondeterministic collation:
/// a key column's collation is checked on every pass, which pauses its
/// readers (and `RESUME` rebuilds them); inside one interval the change is
/// back before a pass looks. Never the register's collation gap, which is
/// for a column read only as a field or a filter.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_join_column_made_nondeterministic_pauses_its_readers_across_a_pass() {
    let cluster = TestCluster::start();
    let program = drawn_join_program(JoinSpace::Star, |p| {
        let columns = jb_columns(p);
        columns.on.iter().any(|(_, c)| c == "s")
    });
    let columns = jb_columns(&program);
    let action = SourceDdl::Collate {
        column: "s".to_string(),
        collation: Collation::CaseInsensitive,
    };
    let event = SourceDdlEvent {
        op: 1,
        table: "jb".to_string(),
        action: action.clone(),
        window: 4,
        pass_inside: true,
    };
    for (i, def) in program.defs.iter().enumerate() {
        assert!(
            !event.reaches(def, Gap::NondeterministicCollation)
                || !columns.on.contains(&(i, "s".to_string())),
            "{}",
            def.target
        );
    }
    let mut paused = false;
    for pass_inside in [false, true] {
        for (i, (target, verdict)) in run_on_jb(&cluster, &program, action.clone(), pass_inside)
            .await
            .into_iter()
            .enumerate()
        {
            match &verdict {
                Verdict::Exact => {}
                Verdict::ResumedExact { reason }
                    if pass_inside
                        && columns.on.contains(&(i, "s".to_string()))
                        && reason.contains("nondeterministic collation") =>
                {
                    paused = true;
                }
                other => panic!("pass_inside={pass_inside} {target}: {other:?}"),
            }
        }
    }
    assert!(paused, "no JOIN on jb.s paused");
}

/// #2184 decision 4 over the `JOIN` key spaces (slice 8): `jb`'s capture
/// triggers disabled and enabled again by name, with changes in flight on
/// both sides from three lanes, pause every `JOIN`, 1-1 `JOIN` and star
/// reading it, pass or no pass; their `RESUME` makes them exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_capture_disabled_from_several_lanes_pauses_its_joins() {
    let cluster = TestCluster::start();
    for space in JOIN_SPACES {
        let program = drawn_join_program(space, |_| true);
        for pass_inside in [false, true] {
            let verdicts = run_on_jb(
                &cluster,
                &program,
                SourceDdl::DisableCaptureTriggers,
                pass_inside,
            )
            .await;
            assert!(!verdicts.is_empty());
            for (target, verdict) in verdicts {
                assert!(
                    matches!(
                        &verdict,
                        Verdict::ResumedExact { reason }
                            if reason.contains("capture of public.jb")
                                && reason.contains("was changed outside Trellis")
                    ),
                    "{space:?} pass_inside={pass_inside} {target}: {verdict:?}"
                );
            }
        }
    }
}

/// The lanes issue the ops just before an event too, so changes from
/// several transactions are in flight when it opens (no judged check
/// between them), and the in-window pass races the lanes issuing the
/// window. `jb`'s capture triggers disabled, over the `JOIN` key spaces:
/// every reader pauses and resumes exact whichever way the pass and the
/// window's ops interleave, and the run records the lead and the race.
#[tokio::test(flavor = "multi_thread")]
async fn a_pass_racing_the_lanes_after_a_lead_from_the_lanes_keeps_the_verdicts() {
    let cluster = TestCluster::start();
    for space in JOIN_SPACES {
        let program = drawn_join_program(space, |_| true);
        let event = SourceDdlEvent {
            op: 3,
            table: "jb".to_string(),
            action: SourceDdl::DisableCaptureTriggers,
            window: 2,
            pass_inside: true,
        };
        let plan = SourceDdlPlan {
            lanes: 3,
            lead: 4,
            race_pass: true,
            events: vec![event.clone()],
        };
        assert_eq!(plan.lead_of(0), 4);
        let ran = run(&cluster, &program, &plan)
            .await
            .unwrap_or_else(|e| panic!("{space:?}: {e}"));
        assert_eq!(
            ran.leads,
            vec![(event.clone(), vec![0, 1, 2, 3])],
            "{space:?}"
        );
        assert_eq!(ran.raced_passes, vec![event.clone()], "{space:?}");
        // The ops that led the event were issued with no check between
        // them: the first check is after the event's window.
        assert_eq!(ran.checks.len(), 1 + (program.ops.len() - 6), "{space:?}");
        let (fired, judged) = &ran.checks[0];
        assert_eq!(fired.as_ref(), Some(&event), "{space:?}");
        assert!(!judged.is_empty());
        for j in judged {
            assert!(
                matches!(&j.verdict, Verdict::ResumedExact { reason }
                    if reason.contains("capture of public.jb")),
                "{space:?} {}: {:?}",
                j.target,
                j.verdict
            );
        }
    }
}

/// No database: a plan's lead is cut to the ops after the previous event's
/// window, is `0` with one op or fewer than two lanes, and drawn plans
/// reach a lead and a racing pass only with several lanes.
#[test]
fn a_plans_lead_stops_at_the_previous_events_window_and_is_drawn_with_lanes() {
    let event = |op: usize, window: usize| SourceDdlEvent {
        op,
        table: "t".to_string(),
        action: SourceDdl::VacuumFull,
        window,
        pass_inside: true,
    };
    let plan = |lanes: usize, lead: usize| SourceDdlPlan {
        lanes,
        lead,
        race_pass: false,
        events: vec![event(1, 2), event(7, 0), event(8, 0)],
    };
    // Op 1 has ops 0 and 1 before it; op 7 has 4 to 7 after the first
    // window (ops 2 and 3); op 8 only itself.
    let p = plan(3, 4);
    assert_eq!((p.lead_of(0), p.lead_of(1), p.lead_of(2)), (2, 4, 0));
    let p = plan(3, 3);
    assert_eq!(p.lead_of(1), 3);
    assert_eq!(plan(1, 4).lead_of(1), 0);
    assert_eq!(plan(3, 1).lead_of(1), 0);

    let mut runner = TestRunner::deterministic();
    let strategy = program_with_source_ddl_plan();
    let (mut led, mut raced) = (false, false);
    for _ in 0..3000 {
        let (_, plan) = strategy
            .new_tree(&mut runner)
            .expect("strategy must produce a value")
            .current();
        assert!(
            plan.lanes > 1 || (plan.lead == 0 && !plan.race_pass),
            "{plan:?}"
        );
        led |= (0..plan.events.len()).any(|i| plan.lead_of(i) > 1);
        raced |= plan.race_pass
            && plan
                .events
                .iter()
                .any(|e| e.pass_inside && e.window > 1 && e.action.issues_from_lanes());
    }
    assert!(led, "no event drew ops that lead it from several lanes");
    assert!(raced, "no event's in-window pass raced its lanes");
}

/// Table maintenance and the key's index rebuilt on a joined table, with
/// changes in flight on both sides from three lanes, keep every `JOIN`, 1-1
/// `JOIN` and star exact (`docs/staging-and-claiming/capture-drift.md`:
/// none of them changes a value or a key).
#[tokio::test(flavor = "multi_thread")]
async fn joined_table_maintenance_from_several_lanes_keeps_every_join_exact() {
    let cluster = TestCluster::start();
    let id = || vec!["id".to_string()];
    for space in JOIN_SPACES {
        let program = drawn_join_program(space, |_| true);
        for (action, pass_inside) in [
            (SourceDdl::VacuumFull, false),
            (SourceDdl::Cluster, true),
            (SourceDdl::Reindex { concurrently: true }, false),
            (
                SourceDdl::KeyIndex {
                    columns: id(),
                    change: IndexChange::Replace,
                },
                true,
            ),
            (
                SourceDdl::KeyIndex {
                    columns: id(),
                    change: IndexChange::RebuildConcurrently,
                },
                false,
            ),
        ] {
            for (target, verdict) in
                run_on_jb(&cluster, &program, action.clone(), pass_inside).await
            {
                assert_eq!(
                    verdict,
                    Verdict::Exact,
                    "{space:?} {action:?} pass_inside={pass_inside} {target}"
                );
            }
        }
    }
}

/// A joined table renamed away and back, with changes in flight from three
/// lanes: inside one interval, a drain while it is away purges its staged
/// changes and pauses every `JOIN` reading it (#2270); across a pass, the
/// pass pauses them. Either way they resume exact, and a reader no purge
/// reached stays exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_table_renamed_and_back_pauses_its_joins_or_leaves_them_exact() {
    let cluster = TestCluster::start();
    let mut purged = false;
    for space in JOIN_SPACES {
        let program = drawn_join_program(space, |_| true);
        for pass_inside in [false, true] {
            for (target, verdict) in
                run_on_jb(&cluster, &program, SourceDdl::RenameTable, pass_inside).await
            {
                let paused = matches!(&verdict, Verdict::ResumedExact { reason }
                    if reason.contains("no longer exists at that name"));
                purged |= paused && !pass_inside;
                let expected = paused || (!pass_inside && verdict == Verdict::Exact);
                assert!(
                    expected,
                    "{space:?} pass_inside={pass_inside} {target}: {verdict:?}"
                );
            }
        }
    }
    assert!(purged, "no drain purged jb's changes while it was away");
}

/// The register's `alter-type-rewrite` on a `JOIN`'s joined table: a
/// same-type rewrite of `jb.y`, its last column and an aggregate's
/// argument, beside a `SET DEFAULT` inside one interval, with changes in
/// flight from three lanes, leaves the `JOIN` wrong, which `self_check`
/// reports and `request_backfill` repairs ("an aggregate or `JOIN` target
/// stays wrong until it's rebuilt"); across a pass it is re-read.
#[tokio::test(flavor = "multi_thread")]
async fn a_joined_tables_rewrite_beside_a_default_is_the_listed_gap_for_a_join() {
    let cluster = TestCluster::start();
    let program = drawn_join_program(JoinSpace::Join, |program| {
        program
            .tables
            .iter()
            .find(|t| t.name == "jb")
            .and_then(|t| t.column_type("y"))
            == Some(trellis::dev::defs::ValueType::Numeric)
    });
    for pass_inside in [false, true] {
        let action = SourceDdl::RewriteBesideDefault {
            column: "y".to_string(),
        };
        let verdicts = run_on_jb(&cluster, &program, action, pass_inside).await;
        let gap = Verdict::ListedGap(Gap::AlterTypeRewrite);
        for (target, verdict) in &verdicts {
            let expected = *verdict == Verdict::Exact || (!pass_inside && *verdict == gap);
            assert!(expected, "pass_inside={pass_inside} {target}: {verdict:?}");
        }
        assert!(
            pass_inside || verdicts.iter().any(|(_, v)| *v == gap),
            "no JOIN reading jb.y was left wrong: {verdicts:?}"
        );
    }
}

/// A column narrowed to `integer` beside a definition that doesn't read it
/// (#2313): the images captured before the retype hold the old text
/// (`24.00`), and that definition reads only its own columns of them, so it
/// stays exact while the reader of the column pauses.
#[tokio::test(flavor = "multi_thread")]
async fn a_column_narrowed_beside_a_definition_that_does_not_read_it_converges() {
    let program = build_program_multi_with_shapes(
        &[TableSpec {
            seed_values: vec![
                (Some(1), Some(24)),
                (Some(1), Some(22)),
                (Some(1), Some(95)),
            ],
            text_values: vec![None; 3],
            bool_values: vec![None; 3],
            uuid_values: vec![None; 3],
            grain_values: vec![
                Some("0".to_string()),
                Some("1".to_string()),
                Some("0".to_string()),
            ],
            mutates: vec![],
        }],
        &[
            (
                0,
                DefShape::Aggregate {
                    functions: vec![AggregateFn::Sum(AggregateColumn::C1), AggregateFn::Count],
                },
            ),
            (
                0,
                DefShape::Aggregate {
                    functions: vec![AggregateFn::Sum(AggregateColumn::C2), AggregateFn::Count],
                },
            ),
        ],
    );
    let c2 = program.tables[0].columns[2].name.clone();
    let event = event(
        &program,
        0,
        retype(&c2, SqlType::Int4, false, RetypeShape::Narrow),
        1,
        false,
    );
    for verdict in run_one(&program, event).await {
        assert!(
            is_resumed(&verdict) || verdict == Verdict::Exact,
            "{verdict:?}"
        );
    }
}

/// Whether `cluster`'s server has virtual generated columns ([`Server`]).
async fn server_has_virtual_columns(cluster: &TestCluster) -> bool {
    let db = CaseDatabase::provision(cluster).await;
    let (client, connection) = tokio_postgres::connect(db.dsn(), tokio_postgres::NoTls)
        .await
        .expect("connect the probe");
    tokio::spawn(connection);
    Server::probe(&client)
        .await
        .expect("probe the server")
        .virtual_generated
}

/// [`swap_reading_program`] whose op 3 updates only `c2`, so a virtual
/// column named `c1` takes no write.
fn virtual_shadow_program() -> Program {
    let mut program = swap_reading_program();
    let c1 = c1(&program);
    let generative::model::Op::Update { changes, .. } = &mut program.ops[3] else {
        panic!("op 3 updates");
    };
    changes.retain(|(c, _)| *c != c1);
    program
}

/// The register's `column-name-swap`, its virtual shape (PostgreSQL 18): a
/// virtual generated column renamed onto `c1`, an update in between that
/// leaves it alone, and the names given back with no pass in between. The
/// update stages `c1` as `NULL`, so the 1-1 keeps a wrong value (the aggregate, whose read columns the
/// update leaves alone, stays exact), and
/// after the close the pass sees only `xmin` moved. A pass while the
/// virtual column has the name pauses the readers instead, and their
/// `RESUME` makes them exact. Without virtual columns the same event adds a
/// plain column.
#[tokio::test(flavor = "multi_thread")]
async fn a_virtual_column_renamed_onto_a_read_column_is_the_listed_gap_or_a_pause() {
    let program = virtual_shadow_program();
    let virtual_columns = server_has_virtual_columns(&TestCluster::start()).await;
    let action = SourceDdl::ShadowVirtualColumn {
        column: c1(&program),
    };
    let gap = event(&program, 2, action.clone(), 1, false);
    assert_eq!(
        gap.listed_gaps(&program, Server::default()),
        vec![Gap::ColumnNameSwap]
    );
    let verdicts = run_one(&program, gap).await;
    let across = event(&program, 2, action, 1, true);
    assert!(across.listed_gaps(&program, Server::default()).is_empty());
    let paused = run_one(&program, across).await;
    if virtual_columns {
        assert_eq!(
            verdicts,
            [Verdict::ListedGap(Gap::ColumnNameSwap), Verdict::Exact]
        );
        assert!(
            paused.iter().all(
                |v| matches!(v, Verdict::ResumedExact { reason } if reason.contains("virtual"))
            ),
            "{paused:?}"
        );
    } else {
        // A plain column in its place: the verdicts of
        // `ShadowColumn`, which the judge decides.
        assert_eq!(verdicts.len() + paused.len(), 4);
    }
}

/// Slice 4b: column and attribute changes on a partitioned source behave as
/// on a plain one. A read column renamed or dropped pauses its reader and
/// the `RESUME` refuses (T0044); its name taken and given back inside one
/// interval is the listed gap, across a pass it is re-read; a `NOT NULL`
/// flip and a default keep it exact.
#[tokio::test(flavor = "multi_thread")]
async fn column_and_attribute_changes_on_a_partitioned_source_behave_as_on_a_plain_one() {
    let program = partitioned_aggregate_program();
    let c1 = c1(&program);
    for action in [
        SourceDdl::RenameColumn { column: c1.clone() },
        SourceDdl::DropColumn { column: c1.clone() },
    ] {
        for pass_inside in [false, true] {
            let verdicts = run_table_action(&program, action.clone(), pass_inside).await;
            assert!(!verdicts.is_empty());
            for verdict in &verdicts {
                assert!(
                    matches!(verdict, Verdict::ResumeRefused { code, .. } if code == "T0044"),
                    "{action:?} pass_inside={pass_inside}: {verdicts:?}"
                );
            }
        }
    }
    let shadow = SourceDdl::ShadowColumn { column: c1.clone() };
    let fired = event(&program, 3, shadow.clone(), 2, false);
    assert_eq!(
        fired.listed_gaps(&program, Server::default()),
        vec![Gap::ColumnNameSwap]
    );
    for verdict in run_one(&program, fired).await {
        assert!(
            matches!(
                verdict,
                Verdict::ListedGap(Gap::ColumnNameSwap) | Verdict::Exact
            ),
            "{verdict:?}"
        );
    }
    for action in [
        shadow,
        SourceDdl::FlipNotNull {
            column: c1.clone(),
            key: false,
        },
        SourceDdl::SetDefault {
            column: c1.clone(),
            rewrite: true,
        },
        SourceDdl::DropAndAddColumn { column: c1.clone() },
        SourceDdl::AddColumn {
            column: "added".to_string(),
        },
    ] {
        let event = event(&program, 3, action.clone(), 2, true);
        for verdict in run_one(&program, event).await {
            assert_eq!(verdict, Verdict::Exact, "{action:?}");
        }
    }
}

/// The same on a table read through a `KEY (…)`: its readers key by `k0`,
/// not the primary key, and a column change leaves that alone.
#[tokio::test(flavor = "multi_thread")]
async fn column_and_attribute_changes_on_a_keyed_source_behave_as_on_a_plain_one() {
    for nullable in [true, false] {
        let program = keyed_program(nullable);
        let c1 = c1(&program);
        for pass_inside in [false, true] {
            let verdicts = run_table_action(
                &program,
                SourceDdl::DropColumn { column: c1.clone() },
                pass_inside,
            )
            .await;
            for verdict in &verdicts {
                assert!(
                    matches!(verdict, Verdict::ResumeRefused { code, .. } if code == "T0044"),
                    "nullable={nullable} pass_inside={pass_inside}: {verdicts:?}"
                );
            }
            for action in [
                SourceDdl::SetDefault {
                    column: c1.clone(),
                    rewrite: true,
                },
                SourceDdl::DropAndAddColumn { column: c1.clone() },
                SourceDdl::ShadowColumn { column: c1.clone() },
            ] {
                let event = event(&program, 2, action.clone(), 3, pass_inside);
                for verdict in run_one(&program, event).await {
                    assert!(
                        matches!(
                            verdict,
                            Verdict::Exact | Verdict::ListedGap(Gap::ColumnNameSwap)
                        ),
                        "nullable={nullable} {action:?} pass_inside={pass_inside}: {verdict:?}"
                    );
                }
            }
        }
    }
}

/// [`one_to_one_and_aggregate_program`] after [`with_text_comparison`]: the
/// 1-1 also computes `text = 'open'`, the aggregate groups by the `text`
/// column, and the seeds write `open`, `B` and `OPEN`.
fn text_comparing_program() -> Program {
    let mut program = one_to_one_and_aggregate_program();
    let text = text_column(&program);
    for op in program.ops.iter_mut().take(3) {
        let generative::model::Op::Insert { row, .. } = op else {
            panic!("ops 0-2 seed: {op:?}");
        };
        row.iter_mut().find(|(c, _)| *c == text).expect("text").1 = Some("x".to_string());
    }
    with_text_comparison(program)
}

/// No database: [`with_text_comparison`] gives the 1-1 a `text = 'open'`
/// field, groups the aggregate by the column, and writes the values a
/// collation decides.
#[test]
fn a_text_comparing_program_reads_the_text_column_as_a_field_and_a_key() {
    let program = text_comparing_program();
    let text = text_column(&program);
    assert!(program.defs[0].fields.iter().any(|f| f.name == "is_open"));
    assert!(
        matches!(&program.defs[1].key_space, KeySpace::Aggregate { group_by } if group_by.as_slice() == std::slice::from_ref(&text))
    );
    let seeded: Vec<_> = program
        .ops
        .iter()
        .take(3)
        .map(|op| match op {
            generative::model::Op::Insert { row, .. } => row
                .iter()
                .find(|(c, _)| *c == text)
                .and_then(|(_, v)| v.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(
        seeded,
        [
            Some("open".to_string()),
            Some("B".to_string()),
            Some("OPEN".to_string())
        ]
    );
}

/// The text column given a case-insensitive collation under a 1-1 that
/// compares it and an aggregate that groups by it: the 1-1 is the register's
/// `nondeterministic-collation`, and the aggregate, whose key column's
/// collation every pass checks, is paused by a pass inside the window and
/// resumes exact; with none it stays exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_text_grouped_aggregate_pauses_where_a_comparing_1_1_is_the_listed_gap() {
    let program = text_comparing_program();
    for pass_inside in [false, true] {
        let event = event(
            &program,
            2,
            SourceDdl::Collate {
                column: text_column(&program),
                collation: Collation::CaseInsensitive,
            },
            3,
            pass_inside,
        );
        assert_eq!(
            event.listed_gaps(&program, Server::default()),
            vec![Gap::NondeterministicCollation]
        );
        assert!(event.reaches(&program.defs[0], Gap::NondeterministicCollation));
        assert!(!event.reaches(&program.defs[1], Gap::NondeterministicCollation));
        let verdicts = run_one(&program, event).await;
        assert_eq!(
            verdicts[0],
            Verdict::ListedGap(Gap::NondeterministicCollation),
            "pass_inside={pass_inside}"
        );
        // Only a pass inside the window sees the key column's collation.
        assert!(
            is_resumed(&verdicts[1]) == pass_inside
                && (pass_inside || verdicts[1] == Verdict::Exact),
            "pass_inside={pass_inside}: {verdicts:?}"
        );
    }
}

/// A collation change on a partitioned source with a leaf truncated inside
/// its window and no pass there: the drain before the close settles with
/// passes, since a plain quiesce waits for a pass to take up the leaf's
/// truncate. The aggregate doesn't read the `text` column and stays exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_collation_change_around_a_leaf_truncate_settles_before_its_close() {
    use generative::generate::partition::{
        MaintenanceKind, PartitionDraw, add_partition_maintenance,
    };
    let program = add_partition_maintenance(
        partitioned_aggregate_program(),
        0,
        &[PartitionDraw::Maintenance {
            at: 3,
            pick: 0,
            kind: MaintenanceKind::TruncateLeaf,
        }],
    );
    assert!(
        matches!(program.ops[3], generative::model::Op::Leaf { .. }),
        "{:?}",
        program.ops[3]
    );
    let event = event(
        &program,
        2,
        SourceDdl::Collate {
            column: text_column(&program),
            collation: Collation::CaseInsensitive,
        },
        program.ops.len() - 3,
        false,
    );
    assert!(event.partitioned(&program));
    for verdict in run_one(&program, event).await {
        assert_eq!(verdict, Verdict::Exact);
    }
}

/// A chained `JOIN` reads another definition's target, so a source renamed
/// and back pauses the upstream (by the pass, or by the drain's purge) and
/// leaves its readers `catching_up`: reporting that their upstream isn't
/// live is no silent wrong, and once the upstream's `RESUME` rebuilds it
/// they follow it exact. Renamed away for good, the upstream's `RESUME`
/// refuses (T0126) and the readers stay `catching_up`.
#[tokio::test(flavor = "multi_thread")]
async fn a_chained_readers_upstream_paused_leaves_it_catching_up_until_the_upstream_resumes() {
    let cluster = TestCluster::start();
    let mut followed = false;
    for kind in ["aggregate", "1-1"] {
        let program = drawn_chained_program(kind, 6);
        let last = program.ops.len() - 1;
        let renamed = |pass_inside| {
            run_join_event(
                &cluster,
                &program,
                "ja",
                SourceDdl::RenameTable,
                1,
                0,
                pass_inside,
            )
        };
        // At once: each run is a database of its own.
        let (inside_one_interval, across_a_pass, away) = tokio::join!(
            renamed(false),
            renamed(true),
            run_join_event(
                &cluster,
                &program,
                "ja",
                SourceDdl::RenameTableAway,
                last,
                0,
                false
            )
        );
        for verdicts in [inside_one_interval, across_a_pass] {
            for (target, verdict) in &verdicts {
                match verdict {
                    Verdict::Exact => {}
                    Verdict::ResumedExact { reason } if target == "ua" => {
                        assert!(reason.contains("no longer exists at that name"), "{reason}");
                    }
                    Verdict::ResumedExact { reason } => {
                        assert!(reason.contains("upstream"), "{kind} {target}: {reason}");
                        followed = true;
                    }
                    other => panic!("{kind} {target}: {other:?}"),
                }
            }
        }
        for (target, verdict) in &away {
            assert!(
                matches!(verdict, Verdict::ResumeRefused { code, .. } if code == "T0126"),
                "{kind} {target}: {verdict:?}"
            );
        }
    }
    assert!(followed, "no reader followed its upstream's RESUME");
}

/// A chained 1-1 `JOIN` `j0` on `ja.k = ub.id AND ja.t = ub.t1`, where `ub`
/// computes `t1 = jb.t + 0` (#2518).
fn chained_join_on_a_computed_key() -> Program {
    use generative::generate::join::{JoinBuildDraws, JoinOpKind, KeyShape};
    use generative::generate::join_chained::{ChainSpec, Computed, Form, one_to_one_chained_case};
    use generative::generate::join_one_to_one::{
        OnShape, OneToOneField, OneToOneOpDraw, OneToOneSpec,
    };
    let specs = [OneToOneSpec {
        left: false,
        on: OnShape::PkPlusT,
        fields: vec![OneToOneField::BW, OneToOneField::AS, OneToOneField::SumXy],
        more: Vec::new(),
    }];
    let chain = ChainSpec {
        joined: true,
        computed: Computed {
            key: true,
            form: Form::Plus(0),
        },
        actions: Vec::new(),
    };
    let draws: Vec<OneToOneOpDraw> = (0..8u8)
        .map(|i| OneToOneOpDraw {
            position: i % 2,
            kind: if i < 4 {
                JoinOpKind::Insert
            } else {
                JoinOpKind::Update
            },
            pick: usize::from(i),
            key: i / 2,
            id: i / 2,
            t: 0,
            half_null: false,
            value: Some(i as i8),
            columns: 8,
            own_keys: [0; 3],
            on_key: false,
            key_scope: None,
        })
        .collect();
    let builds = JoinBuildDraws {
        installs: vec![0],
        actions: Vec::new(),
        settle_after_install: false,
    };
    for_source_ddl(
        one_to_one_chained_case(
            &specs,
            &chain,
            KeyShape::Spread,
            &draws,
            &builds,
            8,
            1,
            1,
            50,
        )
        .program,
    )
}

/// [`chained_join_on_a_computed_key`] with `jb.t` outgrown to `numeric` (#2518): `ub`
/// pauses and its reader reports `catching_up`. `ub`'s `RESUME` re-types
/// `ub.t1` to `numeric`, a join key define refuses, so the engine pauses
/// the reader (T0062) rather than join on it, and the reader's own `RESUME`
/// refuses with that code.
#[tokio::test(flavor = "multi_thread")]
async fn a_chained_readers_join_key_outgrown_by_its_upstreams_resume_pauses_it() {
    let program = chained_join_on_a_computed_key();
    let verdicts = run_join_event(
        &TestCluster::start(),
        &program,
        "jb",
        retype("t", NUMERIC_16_2, true, RetypeShape::Outgrow),
        1,
        2,
        false,
    )
    .await;
    let mut readers = 0;
    for (target, verdict) in &verdicts {
        if target == "ub" {
            assert!(is_resumed(verdict), "{target}: {verdict:?}");
        } else {
            readers += 1;
            assert!(
                matches!(verdict, Verdict::ResumeRefused { code, reason }
                    if code == "T0062" && reason.contains("upstream")),
                "{target}: {verdict:?}"
            );
        }
    }
    assert_eq!(readers, 1, "{verdicts:?}");
}

/// [`chained_join_on_a_computed_key`] with `ja.t` outgrown to `numeric`,
/// which pauses `j0` (T0062), then `jb` renamed, which pauses `ub` too
/// (#2548). At the check after the rename `ub`'s `RESUME` rebuilds it, and
/// `j0`'s, judged next, waits for `ub` to go live (ADR-0014) before it
/// re-validates, so it is accepted and refused afterwards, leaving `j0`
/// paused with the refusal's code: a refused `RESUME` like a direct one.
#[tokio::test(flavor = "multi_thread")]
async fn a_resume_queued_behind_its_upstreams_rebuild_and_refused_after_it_is_refused() {
    let program = chained_join_on_a_computed_key();
    let retype = SourceDdlEvent {
        op: 1,
        table: "ja".to_string(),
        action: retype("t", NUMERIC_16_2, true, RetypeShape::Outgrow),
        window: 0,
        pass_inside: true,
    };
    let rename = SourceDdlEvent {
        op: 2,
        table: "jb".to_string(),
        action: SourceDdl::RenameTable,
        window: 2,
        pass_inside: true,
    };
    let plan = SourceDdlPlan {
        lanes: 4,
        lead: 0,
        race_pass: false,
        events: vec![retype, rename.clone()],
    };
    let run = run(&TestCluster::start(), &program, &plan)
        .await
        .unwrap_or_else(|e| panic!("{e}"));
    let (_, judged) = run
        .checks
        .iter()
        .find(|(fired, _)| fired.as_ref() == Some(&rename))
        .expect("a check after the rename");
    let j0 = judged
        .iter()
        .find(|judged| judged.target == "j0")
        .expect("j0 is judged");
    assert!(
        matches!(&j0.verdict, Verdict::ResumeRefused { code, .. } if code == "T0062"),
        "{judged:?}"
    );
}

/// A partitioned source renamed away for good right after one of its leaves
/// is dropped, with no pass between (#2549): the pass that follows sees the
/// root gone and pauses its reader before it records the drop, and never
/// records the tree again short of a resume. The quiesce doesn't wait for
/// that tree; the reader is paused and its `RESUME` refuses.
#[tokio::test(flavor = "multi_thread")]
async fn a_partitioned_source_renamed_away_after_unrecorded_maintenance_settles_paused() {
    use generative::generate::partition::{
        MaintenanceKind, PartitionDraw, add_partition_maintenance,
    };
    let spec = TableSpec {
        seed_values: vec![(Some(10), Some(1)), (Some(20), Some(2))],
        text_values: vec![None, None],
        bool_values: vec![None, None],
        uuid_values: vec![None, None],
        grain_values: vec![Some("0".to_string()), Some("1".to_string())],
        mutates: Vec::new(),
    };
    let aggregate = DefShape::Aggregate {
        functions: vec![AggregateFn::Sum(AggregateColumn::C1), AggregateFn::Count],
    };
    let program = build_program_multi_with_shapes(&[spec], &[(0, aggregate)]);
    let program = partition_table(
        program,
        0,
        PartitionStrategy::List {
            values: 2,
            default: false,
        },
    );
    let at = program.ops.len();
    let program = add_partition_maintenance(
        program,
        0,
        &[PartitionDraw::Maintenance {
            at,
            pick: 0,
            kind: MaintenanceKind::Drop,
        }],
    );
    let dropped = program.ops.len() - 1;
    let event = SourceDdlEvent {
        op: dropped,
        table: program.tables[0].name.clone(),
        action: SourceDdl::RenameTableAway,
        window: 0,
        pass_inside: true,
    };
    assert!(event.partitioned(&program));
    for verdict in run_one(&program, event).await {
        assert!(
            matches!(verdict, Verdict::ResumeRefused { .. }),
            "{verdict:?}"
        );
    }
}

/// A collation change on a plain table, fired right after a leaf of
/// another, partitioned source is dropped with no pass between (#2416):
/// the drain before the close runs no pass, so it leaves the dropped leaf
/// to the check after the close rather than wait for a pass to record it.
/// Neither aggregate reads the `text` column, so both stay exact.
#[tokio::test(flavor = "multi_thread")]
async fn a_collation_change_after_another_sources_partition_maintenance_drains_without_a_pass() {
    use generative::generate::partition::{
        MaintenanceKind, PartitionDraw, add_partition_maintenance,
    };
    let spec = || TableSpec {
        seed_values: vec![(Some(10), Some(1)), (Some(20), Some(2))],
        text_values: vec![None, None],
        bool_values: vec![None, None],
        uuid_values: vec![None, None],
        grain_values: vec![Some("0".to_string()), Some("1".to_string())],
        mutates: vec![Mutate::Update {
            pk: 1,
            c1: Some(100),
            c2: Some(5),
        }],
    };
    let aggregate = || DefShape::Aggregate {
        functions: vec![AggregateFn::Sum(AggregateColumn::C1), AggregateFn::Count],
    };
    let program =
        build_program_multi_with_shapes(&[spec(), spec()], &[(0, aggregate()), (1, aggregate())]);
    let program = partition_table(
        program,
        0,
        PartitionStrategy::List {
            values: 2,
            default: false,
        },
    );
    let at = program.ops.len();
    let program = add_partition_maintenance(
        program,
        0,
        &[PartitionDraw::Maintenance {
            at,
            pick: 0,
            kind: MaintenanceKind::Drop,
        }],
    );
    let dropped = program.ops.len() - 1;
    assert!(
        matches!(
            &program.ops[dropped],
            generative::model::Op::Partition {
                action: generative::model::PartitionAction::Drop { .. },
                ..
            }
        ),
        "{:?}",
        program.ops[dropped]
    );
    let plain = &program.tables[1];
    assert!(plain.partitioning.is_none());
    let column = plain
        .columns
        .iter()
        .find(|c| c.value_type == trellis::dev::defs::ast::ValueType::Text)
        .expect("every table has a text column")
        .name
        .clone();
    let event = SourceDdlEvent {
        op: dropped,
        table: plain.name.clone(),
        action: SourceDdl::Collate {
            column,
            collation: Collation::CaseInsensitive,
        },
        window: 0,
        pass_inside: false,
    };
    assert!(!event.partitioned(&program));
    for verdict in run_one(&program, event).await {
        assert_eq!(verdict, Verdict::Exact);
    }
}
