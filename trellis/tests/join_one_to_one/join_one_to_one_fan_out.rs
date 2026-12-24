//! A 1-1 `JOIN`'s chunked fan-out (ADR-0021, #1405): a `b` change whose `a`
//! rows pass one chunk leaves its key to chunks under a durable pending
//! marker (`join1_fan_out`), each one transaction under the key's `J` lock.
//!
//! The chunk is shrunk to two rows, on each test's own database
//! (`Driver::set_fan_out_chunk_rows`), over a key of seven `a` rows, and the
//! pages and chunks are driven by hand
//! (`support/drain_driver.rs`): a chunk frozen at a [`PausePoint`] while a page
//! queues behind it (asserted with `pg_blocking_pids`) or while its session
//! is ended. Nothing sleeps or polls for convergence. Each scenario runs on
//! both join kinds, one transform at a time, so the one chunk a step runs is
//! that transform's.
//!
//! - a page past one chunk commits, leaves a marker, and the chunks finish
//!   it, advancing the cursor; a watermark token waits for the last chunk;
//! - a page recomputes the keys that fit the chunk itself, and drops the
//!   marker of a key it recomputes whole;
//! - a chunk whose session ends mid-way changes nothing, and the next one
//!   carries on from the cursor the last commit left;
//! - an `a` writer on a pending key queues behind one chunk, not the whole
//!   fan-out, and `a` changes moving rows onto and off the key stay exact;
//! - a second `b` change on the key resets the cursor, also when its page
//!   queues behind a chunk;
//! - a `TRUNCATE` of either side and a `RESUME` drop the markers, and the
//!   rebuild is exact; a paused transform's markers wait;
//! - a row a chunk fails on is held in quarantine with the marker's origin;
//! - `self_check` doesn't vouch for a target with a pending fan-out, and
//!   waits for it;
//! - the generative suite's hidden-state snapshot reads the marker, with the
//!   key's rows exact up to its cursor and stale past it;
//! - a `b` change fans out only when it changes what `M` holds (a column a
//!   field or the `WHERE` reads, the join key, the row's presence) or the
//!   key holds a second live entry; any other change leaves no marker.

use crate::support::drain_driver;

use drain_driver::{Driver, int4};
use trellis::defs::ValueType;
use trellis::staging::OneToOneJoinFanOutStep;
use trellis::staging::interleave::PausePoint;
use trellis::{Config, Trellis, TrellisOptions};

const DDL: &str = "create table public.a (id integer primary key, k integer, x integer, \
                       y text); \
                   create table public.b (id integer primary key, k integer, w integer, \
                       tag text, note text); \
                   create unique index on public.b (k); \
                   create index on public.a (k)";

/// Seven `a` rows on key 10 (ids 1..7, more than three chunks), one on key 20
/// and one on no key; a `b` row on each key.
const A_ROWS: &str = "(1, 10, 1, 'one'), (2, 10, 2, 'two'), (3, 10, 3, 'three'), \
                      (4, 10, 4, 'four'), (5, 10, 5, 'five'), (6, 10, 6, 'six'), \
                      (7, 10, 7, 'seven'), (8, 20, 8, 'eight'), (9, null, 9, 'nine')";
const B_ROWS: &str = "(1, 10, 100, 'ten'), (2, 20, 200, 'twenty')";

/// The chunk these tests run with.
const CHUNK: usize = 2;

#[derive(Debug, Clone, Copy, PartialEq)]
enum Kind {
    Left,
    Inner,
}

const KINDS: [Kind; 2] = [Kind::Left, Kind::Inner];

impl Kind {
    fn name(self) -> &'static str {
        match self {
            Kind::Left => "jl",
            Kind::Inner => "ji",
        }
    }

    fn target(self) -> String {
        format!("public.{}", self.name())
    }

    fn word(self) -> &'static str {
        match self {
            Kind::Left => "LEFT",
            Kind::Inner => "INNER",
        }
    }
}

/// `kind` over `a_rows` and `b_rows`, built and live, `a` and `b` captured.
async fn start_with(kind: Kind, a_rows: &str, b_rows: &str) -> Driver {
    start_beside(kind, a_rows, b_rows, &[]).await
}

/// [`start_with`] with the `extra` definitions installed beside `kind`.
async fn start_beside(kind: Kind, a_rows: &str, b_rows: &str, extra: &[&str]) -> Driver {
    let definition = format!(
        "TRANSFORM {} FROM public.a {} JOIN public.b ON a.k = b.k \
         SELECT a.x + COALESCE(b.w, 0) AS total, b.tag AS tag, a.y AS y",
        kind.name(),
        kind.word()
    );
    let mut definitions = vec![definition.as_str()];
    definitions.extend_from_slice(extra);
    let d = Driver::start(
        &format!(
            "{DDL}; insert into public.a values {a_rows}; insert into public.b values {b_rows}"
        ),
        &[
            ("id", int4()),
            ("k", int4()),
            ("x", int4()),
            ("y", ValueType::Text),
            ("note", ValueType::Text),
        ],
        &definitions,
        &["public.a", "public.b"],
    )
    .await;
    d.set_fan_out_chunk_rows(CHUNK);
    d
}

async fn start(kind: Kind) -> Driver {
    start_with(kind, A_ROWS, B_ROWS).await
}

async fn write(d: &Driver, sql: &str) {
    d.user().await.batch_execute(sql).await.expect(sql);
}

/// Writes `sql` and drains it as one sealed batch, running no chunk.
async fn step(d: &mut Driver, sql: &str) {
    write(d, sql).await;
    let batch = d.seal().await;
    d.drain(batch, "step").await;
}

/// `kind`'s markers, as `(join key, gen, cursor)`.
async fn markers(d: &Driver, kind: Kind) -> Vec<String> {
    d.rows(&format!(
        "select p.join_key, p.gen, p.cursor from join1_fan_out p \
         join transform_definitions d on d.id = p.transform_id \
         where d.target_table = '{}' order by p.join_key",
        kind.target()
    ))
    .await
}

/// `kind`'s target rows on key 10, as `(id, total, tag)`.
async fn key_rows(d: &Driver, kind: Kind) -> Vec<String> {
    d.rows(&format!(
        "select t.id, t.total, t.tag from {} t join public.a a using (id) \
         where a.k = 10 order by t.id",
        kind.target()
    ))
    .await
}

/// `(id, total, tag)` for ids `ids` at `w` and `tag` on key 10.
fn joined(ids: std::ops::RangeInclusive<i32>, w: i32, tag: &str) -> Vec<String> {
    ids.map(|id| format!("({id},{},{tag})", id + w)).collect()
}

/// Runs one chunk step and asserts it ran a chunk.
async fn one_chunk(d: &Driver) {
    let step = trellis::staging::one_to_one_join_fan_out_step(d.pool())
        .await
        .expect("a chunk");
    assert_eq!(step, OneToOneJoinFanOutStep::Chunk);
}

/// Settles everything (pages, chunks, builds) and asserts `kind`'s target
/// equals the live join and no marker is left.
async fn assert_exact(d: &mut Driver, kind: Kind, after: &str) {
    trellis::staging::build::settle_builds_with(d.pool(), 3).await;
    d.settle().await;
    let actual = d
        .rows(&format!(
            "select id, total, tag, y from {} order by id",
            kind.target()
        ))
        .await;
    let expected = d
        .rows(&format!(
            "select a.id, a.x + coalesce(b.w, 0), b.tag, a.y from public.a a {} join public.b b \
             on a.k = b.k order by a.id",
            kind.word()
        ))
        .await;
    assert_eq!(
        actual, expected,
        "{kind:?} target (left) differs from the live join (right) after {after}"
    );
    let diverging = trellis::staging::one_to_one_join_diverging_keys(d.pool(), &kind.target())
        .await
        .expect("self_check");
    assert!(
        diverging.is_empty(),
        "{kind:?} after {after}: {diverging:?}"
    );
    assert!(
        markers(d, kind).await.is_empty(),
        "{kind:?}: no marker after {after}"
    );
}

/// The current WAL insert position: a watermark token for every commit so far.
async fn token(d: &Driver) -> tokio_postgres::types::PgLsn {
    d.ctl
        .query_one("select pg_current_wal_insert_lsn()", &[])
        .await
        .expect("the WAL position")
        .get(0)
}

/// Also checks the test-only wait past held keys agrees: these cases hold no
/// key, and a pending fan-out (condition 5) gates that wait too.
async fn converged(d: &Driver, token: tokio_postgres::types::PgLsn) -> bool {
    let converged = trellis::staging::converge::converged_through(&d.ctl, token)
        .await
        .expect("converged_through");
    let except_held = trellis::staging::converge::converged_through_except_held(&d.ctl, token)
        .await
        .expect("converged_through_except_held");
    assert_eq!(
        converged, except_held,
        "with no held key, the wait past held keys agrees with converged_through"
    );
    converged
}

/// Ends a frozen chunk's session and waits until it has exited, so its
/// transaction has rolled back and released its locks.
/// A backend that has already exited is not one `pg_terminate_backend` can
/// signal, and it returns false at once (#1898); one gone from
/// `pg_stat_activity` has rolled back, so that counts as exited.
async fn end_session(d: &Driver, pid: i32) {
    let ended: bool = d
        .ctl
        .query_one(
            "select pg_terminate_backend($1, 60000) \
             or not exists (select 1 from pg_stat_activity where pid = $1)",
            &[&pid],
        )
        .await
        .expect("end the chunk's session")
        .get(0);
    assert!(ended, "the chunk's session {pid} exited");
}

/// Starts one chunk step in its own task, frozen at `point` for `kind`.
async fn frozen_chunk(
    d: &Driver,
    kind: Kind,
    point: PausePoint,
) -> drain_driver::Running<OneToOneJoinFanOutStep> {
    let target = kind.target();
    d.run_frozen(&[(point, target.as_str())], |pool| async move {
        trellis::staging::one_to_one_join_fan_out_step(&pool).await
    })
    .await
}

/// A `b` change on a key with more `a` rows than one chunk: its page commits
/// `M` and a marker at the key's start and writes none of the key's rows,
/// a token past it doesn't converge, and each chunk recomputes the next two
/// rows in key order and advances the cursor, until the last deletes the
/// marker and the token converges.
#[tokio::test]
async fn a_b_change_past_one_chunk_commits_its_page_and_finishes_in_chunks() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(
            &mut d,
            "update public.b set w = 900, tag = 'new' where id = 1",
        )
        .await;
        let after_b = token(&d).await;
        assert_eq!(markers(&d, kind).await, ["({10},1,)"], "{kind:?}");
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 100, "ten"),
            "{kind:?}: the page wrote none of the key's rows"
        );
        assert!(
            !converged(&d, after_b).await,
            "{kind:?}: a token past the b change waits for its fan-out"
        );
        one_chunk(&d).await;
        assert_eq!(markers(&d, kind).await, ["({10},1,2)"], "{kind:?}");
        let mut rows = joined(1..=2, 900, "new");
        rows.extend(joined(3..=7, 100, "ten"));
        assert_eq!(key_rows(&d, kind).await, rows, "{kind:?}");
        one_chunk(&d).await;
        one_chunk(&d).await;
        assert_eq!(markers(&d, kind).await, ["({10},1,6)"], "{kind:?}");
        assert!(!converged(&d, after_b).await, "{kind:?}");
        one_chunk(&d).await;
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: the last chunk"
        );
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 900, "new"),
            "{kind:?}"
        );
        assert!(
            converged(&d, after_b).await,
            "{kind:?}: the token converges with the last chunk"
        );
        assert_eq!(
            trellis::staging::one_to_one_join_fan_out_step(d.pool())
                .await
                .expect("a step"),
            OneToOneJoinFanOutStep::Idle
        );
        assert_exact(&mut d, kind, "the fan-out").await;
    }
}

/// A page whose `b` changes reach keys of one row each recomputes them
/// itself while they fit the chunk, and leaves the rest to markers; a page
/// that recomputes a pending key whole drops its marker.
#[tokio::test]
async fn a_page_recomputes_the_keys_that_fit_one_chunk_itself() {
    for kind in KINDS {
        let mut d = start(kind).await;
        // Key 20 (one row) fits; key 10 (seven) doesn't.
        step(
            &mut d,
            "update public.b set w = w + 1 where id in (1, 2); \
             insert into public.b values (3, 30, 300, 'thirty')",
        )
        .await;
        assert_eq!(markers(&d, kind).await, ["({10},1,)"], "{kind:?}");
        assert_eq!(
            d.rows(&format!(
                "select id, total from {} where id = 8",
                kind.target()
            ))
            .await,
            ["(8,209)"],
            "{kind:?}: the page wrote the key that fits"
        );
        // Five of key 10's rows leave it: two are left, which fit, so the
        // next `b` change on it is recomputed by its page, which drops the
        // marker.
        step(
            &mut d,
            "update public.a set k = 20 where id >= 3 and id <= 7",
        )
        .await;
        step(&mut d, "update public.b set w = 500 where id = 1").await;
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: the page recomputed key 10 whole"
        );
        assert_exact(&mut d, kind, "the keys that fit").await;
    }
}

/// A chunk whose session ends after its writes, before its commit, changes
/// nothing: the marker's cursor is where it was and the key's rows as they
/// were. The next chunk recomputes those rows again, from the cursor.
#[tokio::test]
async fn a_chunk_killed_mid_way_changes_nothing_and_the_next_resumes_from_its_cursor() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        one_chunk(&d).await;
        assert_eq!(markers(&d, kind).await, ["({10},1,2)"], "{kind:?}");
        let mut chunk = frozen_chunk(&d, kind, PausePoint::BeforeJoin1FanOutCommit).await;
        let reached = chunk.reached(PausePoint::BeforeJoin1FanOutCommit).await;
        chunk.kill().await;
        end_session(&d, reached.backend_pid).await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,2)"],
            "{kind:?}: the killed chunk's cursor never committed"
        );
        let mut rows = joined(1..=2, 900, "ten");
        rows.extend(joined(3..=7, 100, "ten"));
        assert_eq!(key_rows(&d, kind).await, rows, "{kind:?}: nor did its rows");
        one_chunk(&d).await;
        assert_eq!(markers(&d, kind).await, ["({10},1,4)"], "{kind:?}");
        assert_exact(&mut d, kind, "the resumed fan-out").await;
    }
}

/// An `a` change on a key whose fan-out is pending waits for the one chunk
/// that holds the key's `J` row, and applies before the next: its page
/// queues behind the frozen chunk, and commits once the chunk does with the
/// marker still pending. A page that fanned out in one transaction would
/// leave no marker, and the writer would wait for every row. The chunk is
/// frozen once it holds the key's `J` row and marker, before it writes a
/// target row, so the writer queues on `J`, not on a row the chunk wrote.
#[tokio::test]
async fn an_a_writer_on_a_pending_key_waits_for_one_chunk_at_most() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,)"],
            "{kind:?}: the page leaves the key to its chunks"
        );
        let mut chunk = frozen_chunk(&d, kind, PausePoint::AfterJoin1FanOutLock).await;
        let reached = chunk.reached(PausePoint::AfterJoin1FanOutLock).await;
        // Row 5, after the chunk's two, and row 1, in it.
        write(&d, "update public.a set x = x + 1000 where id in (1, 5)").await;
        let batch = d.seal().await;
        let page = d.drain_frozen(batch, "writer", &[]).await;
        d.wait_blocked_behind(reached.backend_pid).await;
        d.release(&mut chunk, PausePoint::AfterJoin1FanOutLock)
            .await;
        assert_eq!(chunk.finish().await, OneToOneJoinFanOutStep::Chunk);
        page.finish().await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,2)"],
            "{kind:?}: the writer applied with the fan-out still pending"
        );
        assert_eq!(
            d.rows(&format!(
                "select id, total from {} where id in (1, 5) order by id",
                kind.target()
            ))
            .await,
            ["(1,1901)", "(5,1905)"],
            "{kind:?}: the writer's rows join the new b row"
        );
        assert_exact(&mut d, kind, "the writer and the fan-out").await;
    }
}

/// `a` changes on a key whose fan-out is half done: rows moving onto it
/// behind and ahead of the cursor, off it, deleted and inserted. Each page
/// writes its own rows from `M` as it is, and the chunks the rest.
#[tokio::test]
async fn a_changes_on_a_half_done_key_are_exact() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        one_chunk(&d).await;
        assert_eq!(markers(&d, kind).await, ["({10},1,2)"], "{kind:?}");
        step(
            &mut d,
            "update public.a set k = 20 where id in (2, 4); \
             update public.a set k = 10 where id in (8, 9); \
             delete from public.a where id = 6; \
             insert into public.a values (0, 10, 0, 'zero'), (10, 10, 10, 'ten')",
        )
        .await;
        assert_exact(&mut d, kind, "a changes on the half-done key").await;
    }
}

/// A second `b` change on a key with a pending fan-out sets its cursor back
/// to the key's start and keeps the earliest origin and source-change time
/// (the age `status` reports): the rows behind the cursor joined the first
/// change, and every row must join the second.
#[tokio::test]
async fn a_second_b_change_on_a_pending_key_resets_its_cursor() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        let after_first = token(&d).await;
        let origin = d
            .rows("select origin_lsn, src_changed from join1_fan_out where src_changed is not null")
            .await;
        assert_eq!(origin.len(), 1, "{kind:?}: the marker knows its time");
        one_chunk(&d).await;
        one_chunk(&d).await;
        assert_eq!(markers(&d, kind).await, ["({10},1,4)"], "{kind:?}");
        step(&mut d, "update public.b set w = 555 where id = 1").await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},2,)"],
            "{kind:?}: the second change reset the cursor"
        );
        assert_eq!(
            d.rows("select origin_lsn, src_changed from join1_fan_out")
                .await,
            origin,
            "{kind:?}: the marker keeps the first change's origin"
        );
        assert!(!converged(&d, after_first).await, "{kind:?}");
        assert_exact(&mut d, kind, "two b changes").await;
        assert!(converged(&d, after_first).await, "{kind:?}");
    }
}

/// The second `b` change's page queues behind a chunk that holds the key's
/// `J` row, then resets the cursor that chunk advanced.
#[tokio::test]
async fn a_b_page_queued_behind_a_chunk_resets_the_cursor_it_advanced() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        let mut chunk = frozen_chunk(&d, kind, PausePoint::BeforeJoin1FanOutCommit).await;
        let reached = chunk.reached(PausePoint::BeforeJoin1FanOutCommit).await;
        write(&d, "update public.b set w = 555 where id = 1").await;
        let batch = d.seal().await;
        let page = d.drain_frozen(batch, "second b", &[]).await;
        d.wait_blocked_behind(reached.backend_pid).await;
        d.release(&mut chunk, PausePoint::BeforeJoin1FanOutCommit)
            .await;
        assert_eq!(chunk.finish().await, OneToOneJoinFanOutStep::Chunk);
        page.finish().await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},2,)"],
            "{kind:?}: the queued page reset the cursor the chunk advanced"
        );
        assert_exact(&mut d, kind, "a b page behind a chunk").await;
    }
}

/// A `TRUNCATE` of `b` drops the pending fan-outs and starts the rebuild,
/// which recomputes every row; one of `a` drops them and empties the target.
#[tokio::test]
async fn a_truncate_of_either_side_drops_the_pending_fan_outs() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        one_chunk(&d).await;
        step(&mut d, "truncate public.b").await;
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: the truncate of b dropped the marker"
        );
        assert_exact(&mut d, kind, "a truncate of b").await;
        step(&mut d, "insert into public.b values (1, 10, 700, 'again')").await;
        assert_exact(&mut d, kind, "b refilled").await;

        step(&mut d, "update public.b set w = 800 where id = 1").await;
        assert_eq!(markers(&d, kind).await, ["({10},1,)"], "{kind:?}");
        step(&mut d, "truncate public.a").await;
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: the truncate of a dropped the marker"
        );
        assert_exact(&mut d, kind, "a truncate of a").await;
    }
}

async fn trellis(d: &Driver) -> Trellis {
    Trellis::connect(
        Config::from_dsn(d.db.dsn().to_string()).expect("valid dsn"),
        TrellisOptions::default(),
    )
    .await
    .expect("connect a Trellis")
}

/// A paused transform's pending fan-out waits: no chunk runs it. Its
/// `RESUME` drops the marker with `R`, `M` and `J`, and the build that
/// follows recomputes every row.
#[tokio::test]
async fn a_resume_drops_the_pending_fan_outs_and_rebuilds() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        let trellis = trellis(&d).await;
        trellis
            .apply(&format!("PAUSE TRANSFORM {}", kind.name()))
            .await
            .expect("pause");
        assert_eq!(
            trellis::staging::one_to_one_join_fan_out_step(d.pool())
                .await
                .expect("a step"),
            OneToOneJoinFanOutStep::Idle,
            "{kind:?}: a paused transform's marker waits"
        );
        assert_eq!(markers(&d, kind).await, ["({10},1,)"], "{kind:?}");
        trellis
            .apply(&format!("RESUME TRANSFORM {}", kind.name()))
            .await
            .expect("resume");
        trellis::intake::harness::start_registered_builds(d.pool())
            .await
            .expect("start the resumed build");
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: the resume dropped the marker"
        );
        assert_exact(&mut d, kind, "the resume").await;
    }
}

/// A field that fails on a row of a chunk holds that row in quarantine,
/// parked with the marker's origin, and the chunk writes the rest and
/// advances: the row's target row stays as it was.
#[tokio::test]
async fn a_row_a_chunk_fails_on_is_held_with_the_markers_origin() {
    for kind in KINDS {
        // Row 3's `x + w` overflows `integer` once `w` is 1000.
        let a_rows = A_ROWS.replace("(3, 10, 3, 'three')", "(3, 10, 2147483000, 'three')");
        let mut d = start_with(kind, &a_rows, B_ROWS).await;
        step(&mut d, "update public.b set w = 1000 where id = 1").await;
        let origin = d.rows("select origin_lsn from join1_fan_out").await;
        assert_eq!(origin.len(), 1, "{kind:?}");
        d.run_fan_outs().await;
        assert!(markers(&d, kind).await.is_empty(), "{kind:?}");
        assert_eq!(
            d.rows("select key, origin_lsn from poison_held order by key")
                .await,
            [format!(
                "(3,{})",
                origin[0].trim_start_matches('(').trim_end_matches(')')
            )],
            "{kind:?}: the held row parks with the marker's origin"
        );
        let mut rows = joined(1..=2, 1000, "ten");
        rows.push("(3,2147483100,ten)".to_string());
        rows.extend(joined(4..=7, 1000, "ten"));
        assert_eq!(
            key_rows(&d, kind).await,
            rows,
            "{kind:?}: every row but the held one joins the new b row"
        );
    }
}

/// A pending fan-out whose `b` change is applied, as one is when it lands
/// after a `self_check`'s wait: the rows past the cursor still join the old
/// `b` row, which no ring row stands for, so the comparison can't vouch for
/// the target and each divergence is re-checked after a fresh wait rather
/// than reported. Once the last chunk commits, it vouches again.
#[tokio::test]
async fn self_check_does_not_vouch_for_a_target_with_a_pending_fan_out() {
    use trellis::staging::self_check::{SelfCheckScope, compare_page};
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        one_chunk(&d).await;
        let compare = |d: &Driver| {
            let pool = d.pool().clone();
            let target = kind.target();
            async move {
                compare_page(
                    &pool,
                    &target,
                    SelfCheckScope {
                        after: None,
                        limit: 1000,
                    },
                )
                .await
                .expect("a comparison")
            }
        };
        let pending = compare(&d).await;
        assert!(
            !pending.divergences.is_empty(),
            "{kind:?}: rows 3 to 7 still join the old b row"
        );
        assert!(
            pending.uncertain_all,
            "{kind:?}: a pending fan-out leaves every divergence to a re-check"
        );
        d.run_fan_outs().await;
        let done = compare(&d).await;
        assert!(done.divergences.is_empty(), "{kind:?}: {done:?}");
        assert!(
            !done.uncertain_all,
            "{kind:?}: with no marker left the comparison vouches for the target"
        );
    }
}

/// `self_check` waits for a pending fan-out like any other unapplied
/// change: with its chunks not run, the target hasn't caught up, which is no
/// divergence; once they run, it converges.
#[tokio::test]
async fn self_check_reads_a_pending_fan_out_as_not_caught_up() {
    use trellis::staging::self_check::{SelfCheckOutcome, SelfCheckScope, check_page};
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "update public.b set w = 900 where id = 1").await;
        let page = |d: &Driver| {
            let pool = d.pool().clone();
            let target = kind.target();
            async move {
                check_page(
                    &pool,
                    &target,
                    SelfCheckScope {
                        after: None,
                        limit: 1000,
                    },
                    trellis::staging::self_check::SelfCheckMode::Standard,
                    std::time::Duration::from_millis(300),
                )
                .await
                .expect("a page")
                .outcome
            }
        };
        assert_eq!(page(&d).await, SelfCheckOutcome::NotCaughtUp, "{kind:?}");
        d.run_fan_outs().await;
        assert_eq!(page(&d).await, SelfCheckOutcome::Converged, "{kind:?}");
    }
}

/// The generative suite's in-run hidden-state snapshot (#1709,
/// `one_to_one_join_snapshot`) under a pending fan-out: it reads the marker
/// and its cursor, and the rows of the key at or before the cursor are their
/// `R` entry joined to the newest live `M` entry, while those after it (every
/// row, while the cursor is at the start) still hold the old `b` row. That
/// is exactly the rows the invariant's marker exemption leaves out, and no
/// others; the other keys' rows are exact throughout.
#[tokio::test]
async fn the_hidden_snapshot_under_a_pending_fan_out_is_exact_up_to_its_cursor() {
    use trellis::staging::one_to_one_join_snapshot::hidden_snapshot;
    for kind in KINDS {
        let mut d = start(kind).await;
        step(
            &mut d,
            "update public.b set w = 900, tag = 'new' where id = 1",
        )
        .await;
        for (chunks, cursor) in [None, Some("2"), Some("4"), Some("6")]
            .into_iter()
            .enumerate()
        {
            let s = hidden_snapshot(d.pool(), &kind.target())
                .await
                .expect("a snapshot")
                .expect("no lock is held, so the read isn't skipped");
            assert_eq!(s.status, "live", "{kind:?}");
            assert!(!s.building, "{kind:?}");
            assert_eq!(s.markers.len(), 1, "{kind:?} after {chunks} chunks");
            assert_eq!(s.markers[0].join_key, ["10"], "{kind:?}");
            assert_eq!(
                s.markers[0].cursor.as_deref(),
                cursor,
                "{kind:?} after {chunks} chunks"
            );
            let on_key: std::collections::BTreeSet<&str> = s
                .from_entries
                .iter()
                .filter(|e| !e.tombstone && e.join_key == [Some("10".to_string())])
                .map(|e| e.key.as_str())
                .collect();
            assert_eq!(on_key.len(), 7, "{kind:?}");
            for joined in &s.joined_rows {
                let row = s.rows.iter().find(|r| r.key == joined.key);
                if !s.left && joined.joined.is_none() {
                    assert_eq!(row, None, "{kind:?}: row {} has no b row", joined.key);
                    continue;
                }
                let row =
                    row.unwrap_or_else(|| panic!("{kind:?}: a target row for {}", joined.key));
                let exempt = on_key.contains(joined.key.as_str())
                    && cursor.is_none_or(|c| joined.key.as_str() > c);
                assert_eq!(
                    row.values != joined.values,
                    exempt,
                    "{kind:?} after {chunks} chunks, row {}: the target holds {:?}, R and M \
                     give {:?}",
                    joined.key,
                    row.values,
                    joined.values
                );
            }
            one_chunk(&d).await;
        }
        let s = hidden_snapshot(d.pool(), &kind.target())
            .await
            .expect("a snapshot")
            .expect("not skipped");
        assert!(s.markers.is_empty(), "{kind:?}: the last chunk");
        for joined in &s.joined_rows {
            let row = s.rows.iter().find(|r| r.key == joined.key);
            let want = (s.left || joined.joined.is_some()).then_some(&joined.values);
            assert_eq!(row.map(|r| &r.values), want, "{kind:?}");
        }
        assert_exact(&mut d, kind, "the fan-out").await;
    }
}

/// `kind`'s `M` entry of `b` row `id`, as `(applied position, join key,
/// tombstone)`.
async fn m_entry(d: &Driver, kind: Kind, id: i32) -> Vec<String> {
    let m: String = d
        .ctl
        .query_one(
            "select 'join1_' || id || '_m' from transform_definitions where target_table = $1",
            &[&kind.target()],
        )
        .await
        .expect("the definition")
        .get(0);
    d.rows(&format!(
        "select __applied_lsn::text, k, __tombstone from {m} where __from_key = '{id}'"
    ))
    .await
}

/// [`start`] with a plain 1-1 target that reads `b.note`, which the JOIN
/// doesn't: capture images a column only some transform reads, so without
/// it an update of `note` alone stages nothing.
async fn start_imaging_note(kind: Kind) -> Driver {
    start_beside(
        kind,
        A_ROWS,
        B_ROWS,
        &["TRANSFORM b_notes FROM public.b SELECT note AS note"],
    )
    .await
}

/// Runs chunks until none is left.
async fn all_chunks(d: &Driver) {
    while trellis::staging::one_to_one_join_fan_out_step(d.pool())
        .await
        .expect("a step")
        == OneToOneJoinFanOutStep::Chunk
    {}
}

/// A `b` change to a column no field reads (`note`) applies to `M` (its
/// applied position advances, so I2 orders the next change against it) but
/// leaves no marker and the key's rows as they were, and a token past it
/// converges at once. A change to a column a field reads still fans out,
/// and so does a change of the join key alone, on its old key and its new.
#[tokio::test]
async fn a_b_change_fans_out_only_when_it_changes_a_column_the_transform_reads() {
    for kind in KINDS {
        let mut d = start_imaging_note(kind).await;
        // The first page after the build Re-derives, leaving no applied
        // position: the second is an Apply.
        step(&mut d, "update public.b set note = 'first' where id = 1").await;
        let before = m_entry(&d, kind, 1).await;
        step(&mut d, "update public.b set note = 'unread' where id = 1").await;
        let after_unread = token(&d).await;
        let after = m_entry(&d, kind, 1).await;
        assert_ne!(
            before, after,
            "{kind:?}: the entry's applied position moved"
        );
        assert!(
            after[0].ends_with(",10,f)"),
            "{kind:?}: on key 10, live: {after:?}"
        );
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: an unread column fans out nothing"
        );
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 100, "ten"),
            "{kind:?}"
        );
        assert!(converged(&d, after_unread).await, "{kind:?}");

        step(&mut d, "update public.b set tag = 'read' where id = 1").await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,)"],
            "{kind:?}: a read column fans out"
        );
        all_chunks(&d).await;
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 100, "read"),
            "{kind:?}"
        );

        // The key alone: key 10's seven rows lose their `b` row, past one
        // chunk, and key 30 has none.
        step(&mut d, "update public.b set k = 30 where id = 1").await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,)"],
            "{kind:?}: a join key change fans out on its old key"
        );
        assert_exact(&mut d, kind, "a join key change").await;
        // And back onto key 10, where it fans out on its new key.
        step(&mut d, "update public.b set k = 10 where id = 1").await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,)"],
            "{kind:?}: a join key change fans out on its new key"
        );
        assert_exact(&mut d, kind, "a join key change back").await;
    }
}

/// A `b` row's delete and insert change what `M` holds, whatever columns
/// they carry: both fan out.
#[tokio::test]
async fn a_b_row_that_appears_or_vanishes_fans_out() {
    for kind in KINDS {
        let mut d = start(kind).await;
        step(&mut d, "delete from public.b where id = 1").await;
        assert_eq!(markers(&d, kind).await, ["({10},1,)"], "{kind:?}");
        assert_exact(&mut d, kind, "the delete").await;
        step(&mut d, "insert into public.b values (1, 10, 100, 'ten')").await;
        assert_eq!(markers(&d, kind).await, ["({10},1,)"], "{kind:?}");
        assert_exact(&mut d, kind, "the insert").await;
    }
}

/// A change to what `M` holds of a row that nothing else changes: its
/// applied position alone, while a second live entry shares its key (a
/// hand-off applied out of order). Which entry is newest decides the key's
/// rows, so it fans out. `b` row 1 leaves key 10 (batch 1), row 3 takes it
/// (batch 2) and leaves (batch 3), and row 1 comes back with only an unread
/// column changed (batch 4). Draining 2 then 4 leaves row 1's entry holding
/// what it held before, with row 3's live on key 10 too and older.
#[tokio::test]
async fn an_unread_change_fans_out_while_its_key_holds_a_second_live_entry() {
    for kind in KINDS {
        let mut d = start_imaging_note(kind).await;
        write(&d, "update public.b set k = 11 where id = 1").await;
        let b1 = d.seal().await;
        write(&d, "insert into public.b values (3, 10, 300, 'thirty')").await;
        let b2 = d.seal().await;
        write(&d, "update public.b set k = 12 where id = 3").await;
        let b3 = d.seal().await;
        write(&d, "update public.b set k = 10, note = 'back' where id = 1").await;
        let b4 = d.seal().await;

        d.drain(b2, "row 3 takes key 10").await;
        all_chunks(&d).await;
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 300, "thirty"),
            "{kind:?}: row 3's entry is the newest on key 10"
        );
        d.drain(b4, "row 1 comes back").await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,)"],
            "{kind:?}: row 1's entry is now the newest on key 10"
        );
        all_chunks(&d).await;
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 100, "ten"),
            "{kind:?}"
        );
        d.drain(b1, "row 1's refused move").await;
        d.drain(b3, "row 3 leaves").await;
        assert_exact(&mut d, kind, "the hand-off").await;
    }
}

/// How many of `kind`'s `R` entries on key `k` no transaction holds locked.
async fn r_unlocked_on(d: &Driver, kind: Kind, k: i32) -> i64 {
    let id: i64 = d
        .ctl
        .query_one(
            "select id from transform_definitions where target_table = $1",
            &[&kind.target()],
        )
        .await
        .expect("the definition")
        .get(0);
    d.ctl
        .query_one(
            &format!(
                "select count(*) from (select 1 from join1_{id}_r where k = $1 \
                 for update skip locked) s"
            ),
            &[&k],
        )
        .await
        .expect("probe R's locks")
        .get(0)
}

/// A page's fan-out budget and `R` locks go to the keys whose changes can
/// move a recompute. With a chunk of seven, key 10 (seven rows) would use
/// the whole budget and push key 20 (one row) to a marker. Its change is to
/// a column no field reads (old and new image agree on what `M` holds), so
/// it is left out before the lock: key 20 is recomputed in the page, and key
/// 10's `R` entries are never locked.
#[tokio::test]
async fn a_change_no_field_reads_leaves_the_budget_and_r_locks_to_keys_that_fan_out() {
    for kind in KINDS {
        let mut d = start_imaging_note(kind).await;
        d.set_fan_out_chunk_rows(7);
        // The first page after the build Re-derives: the next is an Apply.
        step(
            &mut d,
            "update public.b set note = 'first' where id in (1, 2)",
        )
        .await;
        write(
            &d,
            "update public.b set note = 'unread' where id = 1; \
             update public.b set w = 201 where id = 2",
        )
        .await;
        let batch = d.seal().await;
        let target = kind.target();
        let mut page = d
            .drain_frozen(
                batch,
                "page",
                &[(PausePoint::BeforeJoin1Recompute, &target)],
            )
            .await;
        page.reached(PausePoint::BeforeJoin1Recompute).await;
        assert_eq!(
            r_unlocked_on(&d, kind, 10).await,
            7,
            "{kind:?}: the page leaves key 10's R entries unlocked"
        );
        assert_eq!(
            r_unlocked_on(&d, kind, 20).await,
            0,
            "{kind:?}: the page holds key 20's R entry"
        );
        d.release(&mut page, PausePoint::BeforeJoin1Recompute).await;
        page.finish().await;
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: key 20 fit the budget"
        );
        assert_eq!(
            d.rows(&format!("select id, total from {target} where id = 8"))
                .await,
            ["(8,209)"],
            "{kind:?}: the page recomputed key 20"
        );
        assert_exact(&mut d, kind, "the unread and read changes").await;
    }
}

/// A change to a column no field reads, drained ahead of an earlier change
/// to a read column, moves the key's recompute: `M` still holds the old tag.
/// Its post-image differs from what `M` holds, so the key stays a budget
/// candidate and the page recomputes it itself, with no marker.
#[tokio::test]
async fn an_unread_change_ahead_of_an_earlier_read_change_is_recomputed_in_the_page() {
    for kind in KINDS {
        let mut d = start_imaging_note(kind).await;
        d.set_fan_out_chunk_rows(100);
        step(&mut d, "update public.b set note = 'first' where id = 1").await;
        write(&d, "update public.b set tag = 'read' where id = 1").await;
        let b1 = d.seal().await;
        write(&d, "update public.b set note = 'unread' where id = 1").await;
        let b2 = d.seal().await;
        d.drain(b2, "the unread change first").await;
        assert!(
            markers(&d, kind).await.is_empty(),
            "{kind:?}: key 10 fit the budget"
        );
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 100, "read"),
            "{kind:?}: the page recomputed key 10"
        );
        d.drain(b1, "the earlier read change").await;
        assert_exact(&mut d, kind, "the out-of-order pair").await;
    }
}

/// A key left out of the budget because its change's post-image is what `M`
/// held, unlocked, still fans out when `M` changed before the page's `J`
/// lock: through a marker, though the key would fit the budget.
#[tokio::test]
async fn a_key_left_out_of_the_budget_that_moves_after_the_lock_fans_out_through_a_marker() {
    for kind in KINDS {
        let mut d = start(kind).await;
        d.set_fan_out_chunk_rows(100);
        step(&mut d, "update public.b set tag = 'y' where id = 1").await;
        write(&d, "update public.b set tag = 'z' where id = 1").await;
        let b1 = d.seal().await;
        write(&d, "update public.b set tag = 'y' where id = 1").await;
        let b2 = d.seal().await;
        let target = kind.target();
        // `M` holds tag `y`, the later change's post-image: key 10 is left
        // out of its page's budget.
        let mut late = d
            .drain_frozen(b2, "late", &[(PausePoint::BeforeJoin1Lock, &target)])
            .await;
        late.reached(PausePoint::BeforeJoin1Lock).await;
        d.drain(b1, "the earlier change, in between").await;
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 100, "z"),
            "{kind:?}: the earlier change recomputed key 10 in its page"
        );
        d.release(&mut late, PausePoint::BeforeJoin1Lock).await;
        late.finish().await;
        assert_eq!(
            markers(&d, kind).await,
            ["({10},1,)"],
            "{kind:?}: M moved from z back to y, so key 10 fans out, through a marker"
        );
        all_chunks(&d).await;
        assert_eq!(
            key_rows(&d, kind).await,
            joined(1..=7, 100, "y"),
            "{kind:?}"
        );
        assert_exact(&mut d, kind, "the change left out of the budget").await;
    }
}

/// A column only the `WHERE` reads is a column the transform reads: a change
/// to it fans out, moving the key's rows out of the target and back. A
/// column only another transform reads (`w`, imaged for `b_ws`) fans out
/// nothing.
#[tokio::test]
async fn a_column_only_the_where_reads_fans_out() {
    for kind in KINDS {
        let target = format!("public.{}w", kind.name());
        let mut d = Driver::start(
            &format!(
                "{DDL}; insert into public.a values {A_ROWS}; insert into public.b values {B_ROWS}"
            ),
            &[
                ("id", int4()),
                ("k", int4()),
                ("w", int4()),
                ("y", ValueType::Text),
                ("note", ValueType::Text),
            ],
            &[
                &format!(
                    "TRANSFORM {}w FROM public.a {} JOIN public.b ON a.k = b.k \
                     SELECT a.y AS y WHERE b.note IS DISTINCT FROM 'hide'",
                    kind.name(),
                    kind.word()
                ),
                "TRANSFORM b_ws FROM public.b SELECT w AS w",
            ],
            &["public.a", "public.b"],
        )
        .await;
        d.set_fan_out_chunk_rows(CHUNK);
        let markers = async |d: &Driver| {
            d.rows(
                "select p.join_key from join1_fan_out p \
                 join transform_definitions d on d.id = p.transform_id \
                 where d.target_table <> 'public.b_ws'",
            )
            .await
        };
        let on_key =
            format!("select count(*) from {target} t join public.a a using (id) where a.k = 10");
        let exact = async |d: &mut Driver, after: &str| {
            all_chunks(d).await;
            d.settle().await;
            let actual = d
                .rows(&format!("select id, y from {target} order by id"))
                .await;
            let expected = d
                .rows(&format!(
                    "select a.id, a.y from public.a a {} join public.b b on a.k = b.k \
                     where b.note is distinct from 'hide' order by a.id",
                    kind.word()
                ))
                .await;
            assert_eq!(actual, expected, "{kind:?} after {after}");
        };
        assert_eq!(d.rows(&on_key).await, ["(7)"], "{kind:?}");

        step(&mut d, "update public.b set note = 'hide' where id = 1").await;
        assert_eq!(
            markers(&d).await,
            ["({10})"],
            "{kind:?}: the WHERE reads note"
        );
        exact(&mut d, "hiding key 10").await;
        assert_eq!(d.rows(&on_key).await, ["(0)"], "{kind:?}");

        step(&mut d, "update public.b set w = 5 where id = 1").await;
        assert!(
            markers(&d).await.is_empty(),
            "{kind:?}: no field nor the WHERE reads w"
        );
        exact(&mut d, "an unread column").await;

        step(&mut d, "update public.b set note = null where id = 1").await;
        assert_eq!(markers(&d).await, ["({10})"], "{kind:?}");
        exact(&mut d, "showing key 10").await;
        assert_eq!(d.rows(&on_key).await, ["(7)"], "{kind:?}");
    }
}

/// The latency observations of `transform` in `metric`: its `_count`.
fn latency_count(metric: &str, transform: &str) -> u64 {
    let rendered = trellis::metrics::Metrics::new().render_prometheus();
    rendered
        .lines()
        .find(|line| {
            line.starts_with(&format!("{metric}_count{{"))
                && line.contains(&format!("transform=\"{transform}\""))
        })
        .and_then(|line| line.rsplit(' ').next()?.parse().ok())
        .unwrap_or(0)
}

/// A chunk records its latency once per target row it rewrites, in the
/// per-transform and (the target being terminal) end-to-end series, as a page
/// records one per folded change. The name is this test's own: the registry
/// is process-wide.
#[tokio::test]
async fn a_chunk_records_a_latency_per_row_it_rewrites() {
    let mut d = Driver::start(
        &format!(
            "{DDL}; insert into public.a values {A_ROWS}; insert into public.b values {B_ROWS}"
        ),
        &[
            ("id", int4()),
            ("k", int4()),
            ("x", int4()),
            ("y", ValueType::Text),
        ],
        &[
            "TRANSFORM fan_out_latency FROM public.a LEFT JOIN public.b ON a.k = b.k \
           SELECT a.x + COALESCE(b.w, 0) AS total, b.tag AS tag, a.y AS y",
        ],
        &["public.a", "public.b"],
    )
    .await;
    d.set_fan_out_chunk_rows(CHUNK);
    let (transform, end_to_end) = (
        "trellis_transform_latency_seconds",
        "trellis_end_to_end_latency_seconds",
    );
    step(&mut d, "update public.b set w = 900 where id = 1").await;
    let before = (
        latency_count(transform, "fan_out_latency"),
        latency_count(end_to_end, "fan_out_latency"),
    );
    assert!(before.0 >= 1, "the page observed its change");
    one_chunk(&d).await;
    assert_eq!(
        (
            latency_count(transform, "fan_out_latency"),
            latency_count(end_to_end, "fan_out_latency"),
        ),
        (before.0 + CHUNK as u64, before.1 + CHUNK as u64),
        "one observation per rewritten row"
    );
}
