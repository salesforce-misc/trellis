//! Convergence and the read-your-writes predicate (stage 07,
//! docs/staging-and-claiming/07-convergence-and-await.md): the await poll
//! ([`AwaitPlan`], [`check_once`], [`await_converged`]), the cheap gate, the
//! (never polled) observability count and the capture gate's pending read,
//! all over the one pending definition in [`super::page`].
//!
//! **Condition 4, the quarantine/poison band**
//! (docs/staging-and-claiming/07-convergence-and-await.md#what-the-await-waits-for)
//! reads `poison_held` — not `poison` (the marker; a poisoned key with
//! nothing parked yet has nothing pending) and not `key_deaths` (a counter
//! with no origin position). A parked row keeps the `origin_lsn`/`lsn` of the
//! batch that excluded it (see `quarantine::park_batch_contribution`), so it
//! gates the predicate like an un-drained ring row until
//! [`quarantine::release_key`] replays it onto the active batch.
//!
//! **No per-batch summary band:** `segments` carries no
//! `min_origin_lsn`/`max_lsn`; each batch statement asks the batch's rows; see
//! docs/staging-and-claiming/07-convergence-and-await.md#the-trap-no-per-batch-summary-band.

use std::time::{Duration, Instant};

use tokio_postgres::error::SqlState;
use tokio_postgres::types::PgLsn;
use tokio_postgres::{Client, GenericClient, SimpleQueryMessage, SimpleQueryRow};

use super::append::{RING_SIZE, ring_table_name};
use super::error::StagingError;
use super::page::{PendingFence, pending_prefix_sql, ring_pending_range_sql, ring_row_pending_sql};

/// Builds one fragment per ring slot (`seg_0..seg_3`) via `f(ring_slot,
/// table_name)`, then joins them with `sep`: the one unroll of `RING_SIZE`
/// every "every ring table" predicate shares.
pub(crate) fn per_ring_table(sep: &str, f: impl Fn(i16, &str) -> String) -> String {
    (0..RING_SIZE)
        .map(|slot| {
            let table = ring_table_name(slot).expect("0..RING_SIZE is always a valid ring slot");
            f(slot, table)
        })
        .collect::<Vec<_>>()
        .join(sep)
}

/// `converged_through(token)`: true iff every un-reflected effect of a
/// commit at or below `token` is already reflected
/// (docs/staging-and-claiming/07-convergence-and-await.md#the-predicate). One
/// check of [`await_converged`]'s poll, with no deadline: a registry read,
/// one statement per undrained batch, then the tail and conditions 4 and 5
/// ([`AwaitPlan`]).
///
/// Runs each statement as its own Read Committed transaction, so `client`
/// must not be inside one.
#[cfg(any(test, feature = "test-util", feature = "internals"))]
pub async fn converged_through(
    client: &impl GenericClient,
    token: PgLsn,
) -> Result<bool, StagingError> {
    check_once(client, token, HeldScope::All, None).await
}

/// [`converged_through`] without condition 4: a key any definition holds in
/// quarantine, with its parked changes, doesn't gate the token. The ring's
/// pending rows and every 1-1 `JOIN`'s pending fan-out (condition 5) still
/// do, so a key whose change is still failing, and not yet held, keeps the
/// token open until the key fuse holds it.
///
/// Test-only, for a harness that models held keys and so must settle
/// "converged except the held keys" rather than wait for a release that never
/// comes (the generative suite's held-key tier). Not an engine wait: the
/// engine never reports convergence across a parked key.
#[cfg(any(test, feature = "test-util", feature = "internals"))]
pub async fn converged_through_except_held(
    client: &impl GenericClient,
    token: PgLsn,
) -> Result<bool, StagingError> {
    check_once(client, token, HeldScope::Ignored, None).await
}

/// [`await_converged`] without condition 4, as [`converged_through_except_held`]
/// checks. Test-only, like it.
#[cfg(any(test, feature = "test-util", feature = "internals"))]
pub async fn await_converged_except_held(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
) -> Result<(), StagingError> {
    poll_converged(client, token, timeout, HeldScope::Ignored).await
}

/// Which held keys gate a convergence check's condition 4 (and which pending
/// fan-outs gate condition 5).
#[derive(Debug, Clone, Copy)]
enum HeldScope {
    /// Every definition's held keys and fan-outs.
    All,
    /// One definition's held keys and fan-outs ([`await_converged_for`]).
    Of(i64),
    /// No held key; every definition's fan-outs. Test-only
    /// ([`converged_through_except_held`]).
    #[cfg_attr(
        not(any(test, feature = "test-util", feature = "internals")),
        allow(dead_code)
    )]
    Ignored,
}

/// The registry read that opens a check (rule R of
/// docs/staging-and-claiming/07-convergence-and-await.md#the-predicate), one
/// statement: the drained prefix `P`, and every registry row from `P` up,
/// oldest first, with its tag, state and fence, and the newest row below
/// it (from the primary key, so a missing predecessor is told from
/// genesis). With no row at all, one row of NULLs.
fn await_registry_sql() -> String {
    format!(
        "select d.p, s.seg_seq, s.ring_slot, s.state, s.fence_snapshot::text, \
                (select b.seg_seq from segments b where b.seg_seq < s.seg_seq \
                 order by b.seg_seq desc limit 1) \
         from ({prefix}) d (p, highest_drained) \
         left join segments s on s.seg_seq >= d.p \
         order by s.seg_seq",
        prefix = super::retire::DRAINED_PREFIX_SQL,
    )
}

/// One registry row as [`await_registry_sql`] reads it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RegistryRow {
    seg_seq: i64,
    tag: Option<i16>,
    drained: bool,
    fence: Option<String>,
    below: Option<i64>,
}

/// One check's statements, built from one registry read's literals: one per
/// undrained fenced batch above `P`, oldest first, each true when the batch
/// holds a row that gates the token; then `last`, true when the tail and
/// conditions 4 and 5 hold nothing that gates it. A check stops at the first
/// batch that gates; `last` runs only after every batch statement.
#[derive(Debug, Clone, PartialEq, Eq)]
struct AwaitPlan {
    batches: Vec<(i64, String)>,
    last: String,
}

/// A ring row, condition-4 row or fan-out marker gates the token when its
/// origin is unknown (`NULL`, conservatively old) or at or below it.
/// `origin_lsn = '0/0'` gates through the `<=`.
fn gates(token: &str) -> String {
    format!("(origin_lsn is null or origin_lsn <= {token})")
}

impl AwaitPlan {
    /// The statements for registry read `rows` (`p` the drained prefix),
    /// with the token spelled `token` and conditions 4 and 5 scoped by
    /// `held`.
    ///
    /// Fails loud as the window does (`MissingFence`): a listed batch whose
    /// predecessor row is gone while an older row is live, or whose
    /// predecessor has no fence.
    fn new(
        p: Option<i64>,
        rows: &[RegistryRow],
        token: &str,
        held: HeldScope,
    ) -> Result<AwaitPlan, StagingError> {
        let at = |seg_seq: i64| rows.iter().find(|r| r.seg_seq == seg_seq);
        let p = p.unwrap_or(0);
        let mut batches = Vec::new();
        for k in rows
            .iter()
            .filter(|r| r.seg_seq > p && !r.drained && r.fence.is_some())
        {
            let fence = k.fence.as_deref().expect("listed batches are fenced");
            let pred = match (at(k.seg_seq - 1), k.below) {
                (Some(pred), _) => {
                    Some(pred.fence.as_deref().ok_or(StagingError::MissingFence {
                        seg_seq: k.seg_seq,
                        missing: pred.seg_seq,
                    })?)
                }
                (None, None) => None,
                (None, Some(_)) => {
                    return Err(StagingError::MissingFence {
                        seg_seq: k.seg_seq,
                        missing: k.seg_seq - 1,
                    });
                }
            };
            let next = at(k.seg_seq + 1).and_then(|n| n.tag);
            let window = super::seal::literal_window_sql(k.tag, fence, pred, next, "origin_lsn");
            batches.push((
                k.seg_seq,
                format!(
                    "select exists (select 1 from ({window}) w where {gates})",
                    gates = gates(token),
                ),
            ));
        }
        Ok(AwaitPlan {
            batches,
            last: last_statement(rows, token, held),
        })
    }
}
/// The check's last statement: no row of the tail, the rows the newest
/// fence `S_N` doesn't show, gates the token, and neither does a condition-4
/// or condition-5 row. One statement, so a handoff between the tail and
/// `poison_held` or `join1_fan_out` (a park, a release, a fan-out chunk) is
/// seen on one side or the other. A slot a tagged batch after `N` owns is in
/// the tail whole: `S_N` can show its rows, which that batch still has to
/// apply. With no fence yet, every slot is.
fn last_statement(rows: &[RegistryRow], token: &str, held: HeldScope) -> String {
    let newest = rows.iter().rev().find(|r| r.fence.is_some());
    let whole: Vec<i16> = rows
        .iter()
        .filter(|r| newest.is_none_or(|n| r.seg_seq > n.seg_seq))
        .filter_map(|r| r.tag)
        .collect();
    // The rows `S_N` doesn't show are one `union all` arm per test
    // ([`FenceXids::unseen_arms`]), not an `or` in one `where`: each test
    // alone is a plain index scan the `exists` can stop on at the first gating
    // row, where an `or` plans a `BitmapOr` that collects every unseen row
    // first. Duplicates across arms don't matter under `exists`.
    let tail = per_ring_table(" union all ", |slot, table| match newest {
        Some(n) if !whole.contains(&slot) => {
            super::seal::FenceXids::of(n.fence.as_deref().expect("fenced"))
                .unseen_arms("row_txid")
                .iter()
                .map(|pred| format!("select origin_lsn from {table} where {pred}"))
                .collect::<Vec<_>>()
                .join(" union all ")
        }
        _ => format!("select origin_lsn from {table}"),
    });
    let held_by = match held {
        HeldScope::Of(transform_id) => format!("transform_id = {transform_id} and "),
        HeldScope::All | HeldScope::Ignored => String::new(),
    };
    // Condition 4: a parked row gates until its release replays it.
    let condition4 = match held {
        HeldScope::Ignored => "select 1 where false".to_string(),
        HeldScope::All | HeldScope::Of(_) => {
            format!("select 1 from poison_held where {held_by}{}", gates(token))
        }
    };
    // Condition 5: a 1-1 `JOIN`'s pending fan-out, whose marker carries the
    // earliest origin of the `b` changes its remaining rows don't reflect
    // yet (`super::join_one_to_one::fan_out`), gates like a parked row.
    let condition5 = format!(
        "select 1 from join1_fan_out where {held_by}{}",
        gates(token)
    );
    // Planted bug: the check without the tail. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    let tail = if crate::plant::fires(crate::plant::Plant::PendingWithoutTail, true) {
        "select null::pg_lsn as origin_lsn where false".to_string()
    } else {
        tail
    };
    format!(
        "select not exists (select 1 from ({tail}) t where {gates}) \
             and not exists ({condition4}) \
             and not exists ({condition5})",
        gates = gates(token),
    )
}

/// Reads the registry and builds the check's statements ([`AwaitPlan`]).
async fn read_plan(
    client: &impl GenericClient,
    token: &str,
    held: HeldScope,
    wait: Option<&Deadline>,
) -> Result<AwaitPlan, StagingError> {
    let rows = run_statement(client, wait, &await_registry_sql(), false).await?;
    let mut p = None;
    let mut registry = Vec::new();
    for row in &rows {
        let int = |i: usize| {
            row.get(i)
                .map(|v: &str| v.parse::<i64>().expect("an integer"))
        };
        p = int(0);
        let Some(seg_seq) = int(1) else { continue };
        registry.push(RegistryRow {
            seg_seq,
            tag: int(2).map(|t| i16::try_from(t).expect("a ring slot")),
            drained: row.get(3) == Some("drained"),
            fence: row.get(4).map(str::to_string),
            below: int(5),
        });
    }
    // Planted bug: the batches judged from the highest drained one, not
    // `P`. See `crate::plant`.
    #[cfg(any(test, feature = "test-util"))]
    {
        let highest = registry
            .iter()
            .filter(|r| r.drained)
            .map(|r| r.seg_seq)
            .max();
        if crate::plant::fires(crate::plant::Plant::ConvHighest, highest > p.or(Some(0))) {
            p = highest;
        }
    }
    AwaitPlan::new(p, &registry, token, held)
}

/// One check: the registry read, then each batch statement oldest first,
/// stopping at the first batch that gates, then the last statement. Each a
/// separate Read Committed statement with its plan pinned (`enable_seqscan`
/// off, so each window and the tail read their slots by `row_txid`), under
/// `wait`'s budget when given. Never one snapshot across them: `TRUNCATE` is
/// not MVCC-safe, so a snapshot older than a retire would read the retired
/// slot empty.
async fn check_once(
    client: &impl GenericClient,
    token: PgLsn,
    held: HeldScope,
    wait: Option<&Deadline>,
) -> Result<bool, StagingError> {
    let plan = read_plan(client, &token_literal(token), held, wait).await?;
    run_plan(client, &plan, wait, &mut async |_| ()).await
}

/// `token` as a `pg_lsn` literal. `PgLsn`'s `Display` is Postgres's own
/// `X/Y` hex form: nothing to escape.
fn token_literal(token: PgLsn) -> String {
    format!("'{token}'::pg_lsn")
}

/// Where [`run_plan`] is about to run a statement: batch `seg_seq`'s, or the
/// last one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    Batch(i64),
    Last,
}

/// [`check_once`]'s statements after the registry read, in order, with
/// `before` awaited ahead of each (a test's interleaved event; nothing in
/// production).
async fn run_plan(
    client: &impl GenericClient,
    plan: &AwaitPlan,
    wait: Option<&Deadline>,
    before: &mut impl AsyncFnMut(Step),
) -> Result<bool, StagingError> {
    for (seg_seq, statement) in &plan.batches {
        before(Step::Batch(*seg_seq)).await;
        // Anything but a `false` reads as "gates": fails closed, never early.
        if !is(&run_statement(client, wait, statement, true).await?, "f") {
            return Ok(false);
        }
    }
    before(Step::Last).await;
    Ok(is(
        &run_statement(client, wait, &plan.last, true).await?,
        "t",
    ))
}

/// Whether `rows` is one row whose first column reads `value`.
fn is(rows: &[SimpleQueryRow], value: &str) -> bool {
    rows.len() == 1 && rows[0].get(0) == Some(value)
}

/// "Is anything pending at all?" — the cheap gate
/// (docs/staging-and-claiming/07-convergence-and-await.md#ask-for-the-sign-not-the-number):
/// `exists(...)` over every slot's pending rows
/// ([`super::page::ring_row_pending_sql`]), short-circuiting on the first.
/// No token.
#[cfg(any(test, feature = "test-util"))]
pub async fn has_pending(client: &impl GenericClient) -> Result<bool, StagingError> {
    // A parked `poison_held` row is pending too (excluded from the active
    // batch until release replays it). So is a 1-1 `JOIN`'s pending fan-out.
    let fence = PendingFence::read(client).await?;
    let prefix = pending_prefix_sql();
    let sql = format!(
        "with pfx as materialized ({prefix}) \
         select exists ({rows} union all select 1 from poison_held \
         union all select 1 from join1_fan_out)",
        rows = pending_rows_sql("1", "", &fence),
    );
    let row = client.query_one(&sql, &[]).await?;
    Ok(row.get(0))
}

/// The plan [`converged_through`]'s last statement gets for `token`, as
/// `EXPLAIN (COSTS OFF)` text, planned as the check plans it (`enable_seqscan`
/// off).
#[cfg(any(test, feature = "internals"))]
pub async fn last_statement_plan(
    client: &impl GenericClient,
    token: PgLsn,
) -> Result<String, StagingError> {
    let plan = read_plan(client, &token_literal(token), HeldScope::All, None).await?;
    let rows = run_statement(
        client,
        None,
        &format!("explain (costs off) {}", plan.last),
        true,
    )
    .await?;
    Ok(rows
        .iter()
        .filter_map(|r| r.get(0))
        .collect::<Vec<_>>()
        .join("\n"))
}

/// "How much is pending?" — observability only. **Never poll this**: it
/// counts every pending ring row, linear in their number. Every polled
/// consumer wants [`has_pending`] or [`converged_through`]'s sign, not this
/// number.
#[cfg(any(test, feature = "internals"))]
pub async fn pending_count(client: &impl GenericClient) -> Result<i64, StagingError> {
    let fence = PendingFence::read(client).await?;
    let prefix = pending_prefix_sql();
    let sql = format!(
        "with pfx as materialized ({prefix}) \
         select (select count(*) from ({rows}) p) \
              + (select count(*) from poison_held) \
              + (select count(*) from join1_fan_out)",
        rows = pending_rows_sql("1", "", &fence),
    );
    let row = client.query_one(&sql, &[]).await?;
    Ok(row.get(0))
}

/// Every ring row's physical identity (`tableoid:ctid`), whether it is
/// pending ([`super::page::ring_row_pending_sql`]), and whether the pending
/// range ([`super::page::ring_pending_range_sql`]) keeps it: the predicate
/// row by row, for tests that compare it against another reading of the
/// ring.
#[cfg(any(test, feature = "internals"))]
pub async fn ring_rows_pending(
    client: &impl GenericClient,
) -> Result<Vec<(String, bool, bool)>, StagingError> {
    let fence = PendingFence::read(client).await?;
    let arms = per_ring_table(" union all ", |slot, table| {
        format!(
            "select r.tableoid::text || ':' || r.ctid::text, {pending}, {range} \
             from {table} r cross join pfx",
            pending = ring_row_pending_sql(slot, None),
            range = ring_pending_range_sql(slot, None, &fence),
        )
    });
    let prefix = pending_prefix_sql();
    let sql = format!("with pfx as materialized ({prefix}) {arms}");
    Ok(client
        .query(&sql, &[])
        .await?
        .into_iter()
        .map(|row| (row.get(0), row.get(1), row.get(2)))
        .collect())
}

/// Every slot's pending ring rows `r` ([`super::page::ring_row_pending_sql`],
/// over `pfx`), as `select {columns}`, `filter` (` and …`, or nothing)
/// restricting them: one `union all` arm per slot, each reading only the
/// rows `S_P` doesn't show ([`super::page::ring_pending_range_sql`]).
fn pending_rows_sql(columns: &str, filter: &str, fence: &PendingFence) -> String {
    per_ring_table(" union all ", |slot, table| {
        format!(
            "select {columns} from {table} r cross join pfx \
             where {range}{filter} and {pending}",
            range = ring_pending_range_sql(slot, None, fence),
            pending = ring_row_pending_sql(slot, None),
        )
    })
}

/// Whether `table` has a pending change
/// ([`super::page::ring_row_pending_sql`]) at or below `gate` that a build
/// must not start ahead of. The capture gate a trigger install or widen
/// records (`capture::gate`) holds a definition's build while this is true.
/// A row of unknown origin (`NULL`) counts as old.
///
/// Two kinds of row count:
///
/// - one with an image, which the replaced capture function may have staged
///   without a column the definition reads;
/// - a `truncate`: its page clears every applying target with its basis, and
///   so a build that already read what follows the truncate. Changes staged
///   since are then applied again, but a row capture never staged is lost.
///
/// `recompute`, `node_truncate` and `schema_changed` rows carry no image and
/// clear nothing.
///
/// A row held in `poison_held` doesn't count. Its release stages an
/// image-less `Recompute` (`quarantine::release_key`), so its images never
/// reach a reader, and it is held for the definitions whose key it is, never
/// for one whose build starts: a new definition holds no key, and a resume
/// deletes the resumed definition's held keys. A gate that waited on
/// one would hold a definition on another definition's quarantine.
///
/// Reads each slot's rows `S_P` doesn't show, then filters for `table`'s:
/// no index serves `src_table`. It runs once per reconcile pass, and only for
/// a gated table.
pub async fn table_changes_pending_through(
    client: &impl GenericClient,
    table: &str,
    gate: PgLsn,
) -> Result<bool, StagingError> {
    pending_through(
        client,
        table,
        gate,
        " and r.op not in ('recompute', 'schema_changed', 'node_truncate')",
    )
    .await
}

/// [`table_changes_pending_through`], counting every row of `table`, an
/// image-less one included: a `recompute` names its key as text, which an
/// enum relabel can leave naming a label that no longer exists, so
/// a relabel's resume waits for those too.
pub(crate) async fn table_rows_pending_through(
    client: &impl GenericClient,
    table: &str,
    gate: PgLsn,
) -> Result<bool, StagingError> {
    pending_through(client, table, gate, "").await
}

/// The statement behind [`table_changes_pending_through`] and
/// [`table_rows_pending_through`]: `ops` (` and …`, or nothing) restricts
/// which of `table`'s own rows count.
async fn pending_through(
    client: &impl GenericClient,
    table: &str,
    gate: PgLsn,
    ops: &str,
) -> Result<bool, StagingError> {
    let fence = PendingFence::read(client).await?;
    let rows = pending_rows_sql(
        "1",
        &format!(" and r.src_table = $1{ops} and (r.origin_lsn is null or r.origin_lsn <= $2)"),
        &fence,
    );
    let prefix = pending_prefix_sql();
    let sql = format!("with pfx as materialized ({prefix}) select exists ({rows})");
    let row = client.query_one(&sql, &[&table, &gate]).await?;
    Ok(row.get(0))
}

/// Takes a watermark token: `pg_current_wal_insert_lsn()` on the caller's
/// own connection. The caller must run this *after* its mutation has
/// committed — taken any earlier, it would bound the write from below
/// instead of above, and [`await_converged`] could return before the write
/// is actually reflected
/// (docs/staging-and-claiming/07-convergence-and-await.md#watermark-tokens).
///
/// The *insert* position, not `pg_current_wal_lsn()`'s *write* position:
/// a writer with `synchronous_commit = off` gets its commit
/// back before its WAL is written, so the write position can still be below
/// the `origin_lsn` its capture trigger stamped (itself an insert position),
/// and a token taken from it would let the wait return before that change is
/// applied. Every WAL record of a transaction, its commit record included,
/// is inserted before the commit returns, whatever `synchronous_commit` says.
pub async fn watermark_token(client: &impl GenericClient) -> Result<PgLsn, StagingError> {
    let row = client
        .query_one("select pg_current_wal_insert_lsn()", &[])
        .await?;
    Ok(row.get(0))
}

/// Polls [`converged_through`] until it reports `true` or `timeout` is
/// exhausted. Backoff starts at 5ms and doubles to a 250ms ceiling
/// (monotonic — never resets within one call).
///
/// `timeout` bounds the whole call, including a statement that blocks (on a
/// lock, say) rather than returning: each statement of a poll runs under a
/// server-side `statement_timeout` of the remaining budget, but never less
/// than [`MIN_POLL_BUDGET`]; see [`run_statement`]. So a call always makes
/// at least one real check, even with a zero or spent `timeout`, and a
/// blocked statement overruns the deadline by at most that floor.
///
/// The engine's own workers do the actual draining; this only waits for
/// them. On timeout, returns [`StagingError::ConvergenceTimeout`].
///
/// Takes a plain [`Client`], not a transaction: each statement is its own
/// implicit transaction, and the settings it makes must not outlive it.
///
/// Cluster-wide: a key any definition holds in quarantine keeps blocking a
/// token at or above its band (condition 4), as does any 1-1 `JOIN`'s
/// pending fan-out (condition 5). [`await_converged_for`] waits on one
/// definition's held keys and pending fan-outs only.
pub async fn await_converged(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
) -> Result<(), StagingError> {
    poll_converged(client, token, timeout, HeldScope::All).await
}

/// [`await_converged`], with condition 4 counting only the keys the
/// definition `transform_id` holds in quarantine, and condition 5 only its
/// pending fan-outs. Whole-key poison is
/// per transform, so a key another definition holds is applied by this one
/// as usual and gives it nothing to wait for. Its own held keys still
/// block, as they block every cluster-wide wait. The ring's pending rows
/// count in full, as for [`await_converged`]. The
/// self-check auditor waits with it on the definition it audits.
pub async fn await_converged_for(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
    transform_id: i64,
) -> Result<(), StagingError> {
    poll_converged(client, token, timeout, HeldScope::Of(transform_id)).await
}

/// [`await_converged`]'s poll loop, with conditions 4 and 5 scoped by `held`
/// ([`check_once`]).
async fn poll_converged(
    client: &Client,
    token: PgLsn,
    timeout: Duration,
    held: HeldScope,
) -> Result<(), StagingError> {
    const INITIAL_BACKOFF: Duration = Duration::from_millis(5);
    const MAX_BACKOFF: Duration = Duration::from_millis(250);

    let started = crate::clock::now();
    let wait = Deadline {
        token,
        started,
        timeout,
    };
    let mut backoff = INITIAL_BACKOFF;
    loop {
        if check_once(client, token, held, Some(&wait)).await? {
            return Ok(());
        }
        let waited = crate::clock::elapsed(started);
        if waited >= timeout {
            return Err(wait.expired());
        }
        tokio::time::sleep(backoff.min(timeout - waited)).await;
        backoff = (backoff * 2).min(MAX_BACKOFF);
    }
}

/// One [`await_converged`] call's deadline, and the error it expires into.
struct Deadline {
    token: PgLsn,
    started: Instant,
    timeout: Duration,
}

impl Deadline {
    fn remaining(&self) -> Duration {
        self.timeout
            .saturating_sub(crate::clock::elapsed(self.started))
    }

    fn passed(&self) -> bool {
        crate::clock::elapsed(self.started) >= self.timeout
    }

    fn expired(&self) -> StagingError {
        StagingError::ConvergenceTimeout {
            token: self.token,
            waited: crate::clock::elapsed(self.started),
        }
    }
}

/// The least server time any one poll gets, however little of the budget is
/// left. A zero `timeout` still means "check once", and the poll the backoff
/// times to land on the deadline is a real check. Callers lean on that:
/// generative's `quiesce` passes
/// what's left of its own budget, possibly nothing. A healthy poll takes a
/// few milliseconds; the floor leaves room for that and for a brief lock
/// wait (a segment retire's `TRUNCATE`, say), and bounds how far a poll
/// blocked for longer can run past the deadline.
const MIN_POLL_BUDGET: Duration = Duration::from_millis(250);

/// How far past the server's own `statement_timeout` [`run_statement`]
/// waits for the server to report it before giving up client-side. Only a
/// connection that has stopped delivering anything at all (a network stall)
/// ever reaches it.
const SERVER_REPORT_GRACE: Duration = Duration::from_secs(1);

/// Runs `statement` (one SQL statement, no parameters) under `wait`'s
/// remaining budget, or [`MIN_POLL_BUDGET`] if that's longer, returning its
/// rows; with `pin`, with `enable_seqscan` off for it. With no `wait`, it
/// runs without a budget.
///
/// The budget is enforced by the server, not by dropping the future: the
/// statement runs in the same simple-protocol message as a
/// `set_config('statement_timeout', …, true)` (`SET LOCAL`), which makes the
/// two one implicit transaction. Postgres starts a fresh statement timer
/// per statement of such a message, so the timer covers the whole of
/// `statement`, lock waits included, and the setting ends with the message.
/// When it fires the server has already abandoned the query and rolled the
/// implicit transaction back: the connection is idle and clean, so a pooled
/// one goes back to the pool as-is. Dropping a `tokio-postgres` future
/// instead would leave the query running server-side, and cancelling it
/// with a cancel token races the connection's next query.
///
/// A session `statement_timeout` shorter than the budget is kept, not
/// raised. A `57014` (`query_canceled`) that arrives once the deadline has
/// passed is the budget firing and becomes
/// [`StagingError::ConvergenceTimeout`]; the server's timer ran at least the
/// (rounded-up, floored) budget, which is at least the remaining budget, from
/// after it was computed, so it can't arrive earlier. One that arrives before
/// the deadline is someone else's (the session's own shorter
/// `statement_timeout`, a `pg_cancel_backend`) and stays a
/// [`StagingError::Db`], like any other failure. The poll sets no
/// `lock_timeout`, so a `55P03` is always the session's own.
///
/// [`SERVER_REPORT_GRACE`] past its budget, the poll gives up client-side
/// too, as a backstop for a connection that has stopped responding. That
/// abandoned request is still bounded server-side by the budget.
async fn run_statement(
    client: &impl GenericClient,
    wait: Option<&Deadline>,
    statement: &str,
    pin: bool,
) -> Result<Vec<SimpleQueryRow>, StagingError> {
    let mut prelude = Vec::new();
    let budget = wait.map(|wait| wait.remaining().max(MIN_POLL_BUDGET));
    if let Some(budget) = budget {
        // Round up so the server can't fire before the deadline (and the
        // floor keeps it off 0, which would disable the timeout). The GUC's
        // ceiling is `i32::MAX` ms.
        let budget_ms = budget.as_nanos().div_ceil(1_000_000).min(i32::MAX as u128);
        prelude.push(crate::locks::cap_timeout_sql(
            "statement_timeout",
            budget_ms,
            true,
        ));
    }
    if pin {
        prelude.push("select set_config('enable_seqscan', 'off', true)".to_string());
    }
    let skip = prelude.len();
    prelude.push(statement.to_string());
    let message = prelude.join("; ");
    let sent = client.simple_query(&message);
    let messages = match (wait, budget) {
        (Some(wait), Some(budget)) => {
            match tokio::time::timeout(budget.saturating_add(SERVER_REPORT_GRACE), sent).await {
                Ok(Ok(messages)) => messages,
                Ok(Err(err)) if err.code() == Some(&SqlState::QUERY_CANCELED) && wait.passed() => {
                    return Err(wait.expired());
                }
                Ok(Err(err)) => return Err(err.into()),
                Err(_) => return Err(wait.expired()),
            }
        }
        _ => sent.await?,
    };
    // The prelude's `set_config` rows come first; the statement's follow.
    Ok(messages
        .into_iter()
        .filter_map(|message| match message {
            SimpleQueryMessage::Row(row) => Some(row),
            _ => None,
        })
        .skip(skip)
        .collect())
}

// --- Boundary marker: the loose observability view lives on the other side ---
//
// A "list every pending row" helper belongs *below this line*: it is a read
// view, not a fenced one, and must never be wired into [`converged_through`]
// or any other fenced/strict read above
// (docs/staging-and-claiming/07-convergence-and-await.md#no-loose-view-feeds-the-predicate).

#[cfg(test)]
mod tests {
    //! The await check over hand-built registries: literal fences and
    //! `row_txid`s, as the predicate only compares them. An interleaved event
    //! runs on a second session through [`run_plan`]'s `before` hook, between
    //! two of the check's statements, so each case is deterministic. A
    //! transaction held open on another session stands for a writer, chunk
    //! or retire in flight across a statement. The `(mN)` cases are #2193's
    //! rule-27 mid-loop races.
    use super::*;
    use crate::config::DEFAULT_SCHEMA;

    /// The token every case asks about; origins are spelled against it.
    const TOKEN: &str = "0/100";
    const BELOW: Option<&str> = Some("0/50");
    const ABOVE: Option<&str> = Some("0/200");

    /// A registry row: `(seg_seq, tag, state, fence)`.
    type Batch = (i64, Option<i16>, &'static str, Option<&'static str>);

    /// A ring row: `(slot, key, row_txid, origin_lsn)`.
    type Row = (i16, &'static str, u64, Option<&'static str>);

    /// A session on `db` as every case's: the engine's schema on the path,
    /// and `replica` to skip the foreign keys, so a parked row or fan-out
    /// marker needs no definition. No case waits on a lock: one that does
    /// (a statement reading a slot an open retire holds) fails, never hangs.
    async fn session(db: &testkit::TestDatabase) -> tokio_postgres::Client {
        testkit::connect_with(
            db.dsn(),
            &format!(
                "set search_path to {DEFAULT_SCHEMA}, public; \
                 set session_replication_role = replica; \
                 set lock_timeout = '5s'"
            ),
        )
        .await
    }

    async fn hand_built(
        batches: &[Batch],
        rows: &[Row],
    ) -> (
        testkit::TestCluster,
        testkit::TestDatabase,
        tokio_postgres::Client,
    ) {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let client = session(&db).await;
        client
            .batch_execute(
                "alter table segments alter column ring_slot drop not null; \
                 delete from segments",
            )
            .await
            .expect("empty the registry");
        for &(seg_seq, tag, state, fence) in batches {
            client
                .execute(
                    "insert into segments (seg_seq, ring_slot, state, fence_snapshot) \
                     values ($1, $2, $3, $4::text::pg_snapshot)",
                    &[&seg_seq, &tag, &state, &fence],
                )
                .await
                .expect("insert a registry row");
        }
        for row in rows {
            insert(&client, *row).await;
        }
        (cluster, db, client)
    }

    async fn insert(client: &tokio_postgres::Client, (slot, key, txid, origin): Row) {
        client
            .execute(
                &format!(
                    "insert into seg_{slot} (src_table, key, op, hop_gen, row_txid, origin_lsn) \
                     values ('orders', $1, 'recompute', 0, $2::text::xid8, $3::text::pg_lsn)"
                ),
                &[&key, &txid.to_string(), &origin],
            )
            .await
            .expect("insert a ring row");
    }

    fn token() -> PgLsn {
        TOKEN.parse().expect("a pg_lsn")
    }

    /// One check under `held`, with each event committed by another
    /// session just before its step. On the checking session an event would
    /// join any transaction the check's statements shared, and hide one
    /// snapshot across them.
    async fn check_with_events(
        client: &tokio_postgres::Client,
        db: &testkit::TestDatabase,
        held: HeldScope,
        events: &[(Step, &str)],
    ) -> Result<bool, StagingError> {
        let other = session(db).await;
        let plan = read_plan(client, &token_literal(token()), held, None).await?;
        run_plan(client, &plan, None, &mut async |step| {
            for (at, event) in events {
                if step == *at {
                    other.batch_execute(event).await.expect("the event");
                }
            }
        })
        .await
    }

    /// [`check_with_events`] with one event, every definition's held keys.
    async fn check_with(
        client: &tokio_postgres::Client,
        db: &testkit::TestDatabase,
        at: Step,
        event: &str,
    ) -> bool {
        check_with_events(client, db, HeldScope::All, &[(at, event)])
            .await
            .expect("a check")
    }

    /// Asserts the check under `held` doesn't converge over `batches` and
    /// `rows`, with `setup` run first and `events` interleaved, and that the
    /// same case converges with every origin above the token: what gates is
    /// the rows the events move, never the interleaving itself.
    async fn gated_by_moved_rows(
        batches: &[Batch],
        rows: &[Row],
        setup: &str,
        held: HeldScope,
        events: &[(Step, &str)],
    ) {
        for above in [false, true] {
            let lift = |sql: &str| match above {
                true => sql.replace("'0/50'", "'0/200'"),
                false => sql.to_string(),
            };
            let rows: Vec<Row> = rows
                .iter()
                .map(|&(slot, key, txid, origin)| {
                    (slot, key, txid, if above { ABOVE } else { origin })
                })
                .collect();
            let (_cluster, db, client) = hand_built(batches, &rows).await;
            if !setup.is_empty() {
                client.batch_execute(&lift(setup)).await.expect("the setup");
            }
            let events: Vec<(Step, String)> =
                events.iter().map(|(at, sql)| (*at, lift(sql))).collect();
            let events: Vec<(Step, &str)> =
                events.iter().map(|(at, sql)| (*at, sql.as_str())).collect();
            let converged = check_with_events(&client, &db, held, &events)
                .await
                .expect("a check");
            assert_eq!(converged, above, "origins above the token: {above}");
        }
    }

    async fn check(client: &tokio_postgres::Client) -> bool {
        check_once(client, token(), HeldScope::All, None)
            .await
            .expect("a check")
    }

    /// Batch 1 (slot 0, fenced at txid 20, 12 in progress) drained, so
    /// `P = 1`; batch 2 (slot 1) active.
    const DRAINED_THEN_ACTIVE: &[Batch] = &[
        (1, Some(0), "drained", Some("10:20:12")),
        (2, Some(1), "active", None),
    ];

    /// Batch 1 (slot 0, fenced at 20) sealed and undrained; batch 2 (slot 1)
    /// active.
    const SEALED_THEN_ACTIVE: &[Batch] = &[
        (1, Some(0), "sealed", Some("20:20:")),
        (2, Some(1), "active", None),
    ];

    #[tokio::test]
    async fn an_empty_ring_converges_at_genesis_and_with_no_registry_row() {
        let (_cluster, _db, client) = hand_built(&[(1, Some(0), "active", None)], &[]).await;
        assert!(check(&client).await, "genesis");
        client
            .batch_execute("delete from segments")
            .await
            .expect("empty the registry");
        assert!(check(&client).await, "no registry row");
    }

    #[tokio::test]
    async fn an_undrained_batchs_row_gates_by_origin_and_a_null_origin_always_gates() {
        for (origin, want) in [(BELOW, false), (None, false), (ABOVE, true)] {
            let (_cluster, _db, client) =
                hand_built(SEALED_THEN_ACTIVE, &[(0, "a", 15, origin)]).await;
            assert_eq!(check(&client).await, want, "origin {origin:?}");
        }
    }

    #[tokio::test]
    async fn a_tail_row_gates_by_origin_and_a_null_origin_always_gates() {
        for (origin, want) in [(BELOW, false), (None, false), (ABOVE, true)] {
            let (_cluster, _db, client) =
                hand_built(SEALED_THEN_ACTIVE, &[(1, "a", 25, origin)]).await;
            assert_eq!(check(&client).await, want, "origin {origin:?}");
        }
    }

    #[tokio::test]
    async fn a_row_below_the_drained_prefix_has_applied() {
        let (_cluster, _db, client) = hand_built(DRAINED_THEN_ACTIVE, &[(0, "a", 15, BELOW)]).await;
        assert!(check(&client).await);
    }

    #[tokio::test]
    async fn a_row_in_progress_at_the_newest_fence_is_in_the_tail() {
        // Txid 12 was in flight at batch 1's fence: batch 1 never applied it,
        // though it sits in batch 1's slot below the fence's `xmax`.
        let (_cluster, _db, client) = hand_built(DRAINED_THEN_ACTIVE, &[(0, "a", 12, BELOW)]).await;
        assert!(!check(&client).await);
    }

    #[tokio::test]
    async fn a_row_at_the_newest_fences_xmax_is_in_the_tail() {
        // Txid 20 is `xmax` of batch 1's fence, the first id it doesn't show:
        // a late row in batch 1's own slot that only the tail reads.
        let (_cluster, _db, client) = hand_built(SEALED_THEN_ACTIVE, &[(0, "a", 20, BELOW)]).await;
        assert!(!check(&client).await);
    }

    #[tokio::test]
    async fn a_tagged_batchs_own_slot_is_read_below_its_predecessors_fence() {
        // Txid 15 is visible in batch 1's fence, but it sits in slot 1, which
        // sealed, undrained batch 2 owns: a phase-gap row of batch 2, which
        // only its window's tagged term reads (rule 15).
        let (_cluster, _db, client) = hand_built(
            &[
                (1, Some(0), "drained", Some("20:20:")),
                (2, Some(1), "sealed", Some("30:30:")),
                (3, Some(2), "active", None),
            ],
            &[(1, "a", 15, BELOW)],
        )
        .await;
        assert!(!check(&client).await);
    }

    #[tokio::test]
    async fn a_tagged_successors_slot_is_in_the_tail_whole() {
        // Txid 15 is visible in batch 1's fence, but it sits in slot 1, which
        // active batch 2 owns: a phase-gap row batch 2 still has to apply.
        let (_cluster, _db, client) = hand_built(DRAINED_THEN_ACTIVE, &[(1, "a", 15, BELOW)]).await;
        assert!(!check(&client).await);
    }

    #[tokio::test]
    async fn a_row_applied_by_a_batch_drained_above_an_undrained_one_does_not_gate() {
        // Batch 3 drained before batch 2: its row (txid 35) is applied, and
        // only the newest fence's tail and batch 2's window are asked.
        let (_cluster, _db, client) = hand_built(
            &[
                (1, Some(0), "drained", Some("20:20:")),
                (2, Some(1), "sealed", Some("30:30:")),
                (3, Some(2), "drained", Some("40:40:")),
                (4, Some(3), "active", None),
            ],
            &[(2, "a", 35, BELOW)],
        )
        .await;
        assert!(check(&client).await);
    }

    #[tokio::test]
    async fn an_undrained_batch_below_a_drained_one_gates() {
        // Batch 3 drained before batch 2, whose row (txid 25) is still to
        // apply: the check reads batch 2 from `P = 1`, not from batch 3.
        let (_cluster, _db, client) = hand_built(
            &[
                (1, Some(0), "drained", Some("20:20:")),
                (2, Some(1), "sealed", Some("30:30:")),
                (3, Some(2), "drained", Some("40:40:")),
                (4, Some(3), "active", None),
            ],
            &[(1, "a", 25, BELOW)],
        )
        .await;
        assert!(!check(&client).await);
    }

    #[tokio::test]
    async fn a_parked_row_or_fan_out_marker_gates_by_origin() {
        for (origin, want) in [(BELOW, false), (None, false), (ABOVE, true)] {
            let (_cluster, _db, client) = hand_built(DRAINED_THEN_ACTIVE, &[]).await;
            client
                .execute(
                    "insert into poison_held (transform_id, src_table, key, seg_seq, origin_lsn) \
                     values (7, 'orders', 'a', 1, $1::text::pg_lsn)",
                    &[&origin],
                )
                .await
                .expect("park a row");
            assert_eq!(check(&client).await, want, "parked, origin {origin:?}");
            assert!(
                check_once(&client, token(), HeldScope::Ignored, None)
                    .await
                    .expect("a check"),
                "a held key is ignored"
            );
            assert!(
                check_once(&client, token(), HeldScope::Of(8), None)
                    .await
                    .expect("a check"),
                "another definition's held key"
            );
            client
                .batch_execute("delete from poison_held")
                .await
                .expect("release the park");
            client
                .execute(
                    "insert into join1_fan_out (transform_id, join_key, seg_seq, origin_lsn) \
                     values (7, '{a}', 1, $1::text::pg_lsn)",
                    &[&origin],
                )
                .await
                .expect("a fan-out marker");
            assert_eq!(check(&client).await, want, "fan-out, origin {origin:?}");
        }
    }

    #[tokio::test]
    async fn a_missing_predecessor_fails_loud() {
        let (_cluster, _db, client) = hand_built(
            &[
                (1, Some(0), "drained", Some("10:20:")),
                (2, Some(1), "drained", Some("20:30:")),
                (4, Some(3), "sealed", Some("40:40:")),
                (5, Some(0), "active", None),
            ],
            &[],
        )
        .await;
        // `P = 3`: row 3 is gone, so the newest drained row is 2 and the
        // window of batch 4 has no `S_3` to start from.
        let err = check_once(&client, token(), HeldScope::All, None)
            .await
            .expect_err("no predecessor");
        assert!(
            matches!(
                err,
                StagingError::MissingFence {
                    seg_seq: 4,
                    missing: 3
                }
            ),
            "{err:?}"
        );
    }

    #[tokio::test]
    async fn a_batch_drained_and_retired_before_its_statement_has_applied_its_rows() {
        let (_cluster, db, client) = hand_built(SEALED_THEN_ACTIVE, &[(0, "a", 15, BELOW)]).await;
        let drained = "update segments set state = 'drained' where seg_seq = 1; \
                       truncate seg_0";
        assert!(check_with(&client, &db, Step::Batch(1), drained).await);
    }

    #[tokio::test]
    async fn a_park_by_a_drain_that_retires_before_the_batch_statement_is_seen() {
        // Batch 1's drain parks the row's key and the slot retires, all
        // between the registry read and batch 1's statement: the last
        // statement, run after every batch's, sees the parked row.
        let parked = "update segments set state = 'drained' where seg_seq = 1; \
                      insert into poison_held (transform_id, src_table, key, seg_seq, origin_lsn) \
                      values (7, 'orders', 'a', 1, '0/50'); \
                      truncate seg_0";
        gated_by_moved_rows(
            SEALED_THEN_ACTIVE,
            &[(0, "a", 15, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Batch(1), parked)],
        )
        .await;
    }

    #[tokio::test]
    async fn a_release_onto_the_active_batch_before_the_last_statement_is_seen() {
        let released = "delete from poison_held; \
                        insert into seg_1 (src_table, key, op, hop_gen, row_txid, origin_lsn) \
                        values ('orders', 'a', 'recompute', 0, '25', '0/50')";
        gated_by_moved_rows(
            DRAINED_THEN_ACTIVE,
            &[],
            &park("a", 1),
            HeldScope::All,
            &[(Step::Last, released)],
        )
        .await;
    }

    #[tokio::test]
    async fn a_seal_after_the_registry_read_leaves_the_tail_row_seen() {
        // Batch 2 seals and batch 3 opens after the registry read: the check
        // still reads slot 1 as the tail of batch 1's fence.
        gated_by_moved_rows(
            SEALED_THEN_ACTIVE,
            &[(1, "a", 25, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Batch(1), &seal(2, "30:30:", 2))],
        )
        .await;
    }

    #[tokio::test]
    async fn a_gating_batch_stops_the_check_before_later_statements() {
        let (_cluster, _db, client) = hand_built(
            &[
                (1, Some(0), "sealed", Some("20:20:")),
                (2, Some(1), "sealed", Some("30:30:")),
                (3, Some(2), "active", None),
            ],
            &[(0, "a", 15, BELOW)],
        )
        .await;
        let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
            .await
            .expect("a plan");
        assert_eq!(
            plan.batches.iter().map(|b| b.0).collect::<Vec<_>>(),
            [1, 2],
            "undrained fenced batches above P, oldest first"
        );
        let mut steps = Vec::new();
        let converged = run_plan(&client, &plan, None, &mut async |step| steps.push(step))
            .await
            .expect("a check");
        assert!(!converged);
        assert_eq!(steps, [Step::Batch(1)]);
    }

    /// SQL that stages ring row `key` into `slot` under `row_txid` `txid`,
    /// with an origin below the token: a hop (`hop_gen` 1) or a release's
    /// replay, as a drain or release writes it.
    fn stage(slot: i16, key: &str, txid: u64) -> String {
        format!(
            "insert into seg_{slot} (src_table, key, op, hop_gen, row_txid, origin_lsn) \
             values ('orders', '{key}', 'recompute', 1, '{txid}', '0/50');"
        )
    }

    /// SQL that seals batch `seg_seq` at `fence` and opens the next one in
    /// `next_slot`.
    fn seal(seg_seq: i64, fence: &str, next_slot: i16) -> String {
        format!(
            "update segments set state = 'sealed', fence_snapshot = '{fence}' \
             where seg_seq = {seg_seq}; \
             insert into segments (seg_seq, ring_slot, state) \
             values ({next}, {next_slot}, 'active');",
            next = seg_seq + 1
        )
    }

    /// SQL that marks batch `seg_seq` drained.
    fn drain(seg_seq: i64) -> String {
        format!("update segments set state = 'drained' where seg_seq = {seg_seq};")
    }

    /// SQL that retires drained batch `seg_seq` from `slot`, as
    /// `retire::retire_one` does: its registry row goes and its slot is
    /// truncated.
    fn retire(seg_seq: i64, slot: i16) -> String {
        format!("delete from segments where seg_seq = {seg_seq}; truncate seg_{slot};")
    }

    /// SQL that parks `key` under batch `seg_seq`.
    fn park(key: &str, seg_seq: i64) -> String {
        format!(
            "insert into poison_held (transform_id, src_table, key, seg_seq, origin_lsn) \
             values (7, 'orders', '{key}', {seg_seq}, '0/50');"
        )
    }

    /// Batch 1 (slot 0) drained; batches 2 and 3 (slots 1 and 2) sealed and
    /// undrained; batch 4 (slot 3) active. The ring is full.
    const TWO_LISTED: &[Batch] = &[
        (1, Some(0), "drained", Some("10:10:")),
        (2, Some(1), "sealed", Some("20:20:")),
        (3, Some(2), "sealed", Some("30:30:")),
        (4, Some(3), "active", None),
    ];

    #[tokio::test]
    async fn a_hop_by_a_drain_whose_slot_retires_before_its_statement_is_in_the_tail() {
        // Between the registry read and batch 1's statement: batch 2 seals,
        // batch 1's drain hops the row into slot 2 (txid 35), batch 2 drains
        // and batch 1 retires. The hop is past `S_1`, R's newest fence.
        let hopped = [
            seal(2, "30:30:", 2),
            drain(1),
            stage(2, "a", 35),
            drain(2),
            retire(1, 0),
        ]
        .concat();
        gated_by_moved_rows(
            SEALED_THEN_ACTIVE,
            &[(0, "a", 15, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Batch(1), &hopped)],
        )
        .await;
    }

    #[tokio::test]
    async fn a_fan_out_whose_slot_retires_then_its_chunk_are_seen() {
        // Batch 1's drain leaves the row as a fan-out marker and its slot
        // retires before batch 1's statement; the fan-out's chunk stages it
        // into the active slot before the last statement.
        let fanned = [
            seal(2, "30:30:", 2),
            drain(1),
            "insert into join1_fan_out (transform_id, join_key, seg_seq, origin_lsn) \
             values (7, '{a}', 1, '0/50');"
                .to_string(),
            drain(2),
            retire(1, 0),
        ]
        .concat();
        let chunk = ["delete from join1_fan_out;".to_string(), stage(2, "a", 36)].concat();
        let cases = [
            (HeldScope::All, vec![(Step::Batch(1), fanned.as_str())]),
            (
                HeldScope::All,
                vec![
                    (Step::Batch(1), fanned.as_str()),
                    (Step::Last, chunk.as_str()),
                ],
            ),
            // Held keys ignored, the marker still gates (condition 5).
            (HeldScope::Ignored, vec![(Step::Batch(1), fanned.as_str())]),
        ];
        for (held, events) in cases {
            gated_by_moved_rows(
                SEALED_THEN_ACTIVE,
                &[(0, "a", 15, BELOW)],
                "",
                held,
                &events,
            )
            .await;
        }
    }

    #[tokio::test]
    async fn a_fan_out_chunk_in_flight_at_the_last_statement_is_seen_on_one_side() {
        // The chunk moves the marker's key into the ring in one transaction:
        // the last statement, one snapshot over both, sees the marker while
        // the chunk is open and the ring row once it commits. Once batch 2
        // applies that row and drains, nothing gates.
        let (_cluster, db, client) = hand_built(DRAINED_THEN_ACTIVE, &[]).await;
        client
            .batch_execute(
                "insert into join1_fan_out (transform_id, join_key, seg_seq, origin_lsn) \
                 values (7, '{a}', 1, '0/50')",
            )
            .await
            .expect("a fan-out marker");
        let chunk = session(&db).await;
        chunk
            .batch_execute(&format!(
                "begin; delete from join1_fan_out; {}",
                stage(1, "a", 25)
            ))
            .await
            .expect("the chunk, open");
        assert!(!check(&client).await, "the chunk open");
        chunk.batch_execute("commit").await.expect("the chunk");
        assert!(!check(&client).await, "the chunk committed");
        client
            .batch_execute(&[seal(2, "30:30:", 2), drain(2)].concat())
            .await
            .expect("batch 2 drains");
        assert!(check(&client).await, "the ring row applied");
    }

    #[tokio::test]
    async fn a_transaction_in_the_newest_fences_xip_committing_mid_check_is_seen() {
        // Txid 22 is in flight at `S_1`; its row in batch 1's slot commits
        // between the registry read and batch 1's statement. Batch 1 never
        // applies it: only the tail's `xip(S_N)` arm reads it.
        for (origin, want) in [("'0/50'", false), ("'0/200'", true)] {
            let (_cluster, db, client) = hand_built(
                &[
                    (1, Some(0), "sealed", Some("20:25:22")),
                    (2, Some(1), "active", None),
                ],
                &[],
            )
            .await;
            let writer = session(&db).await;
            writer
                .batch_execute(&format!(
                    "begin; {}",
                    stage(0, "a", 22).replace("'0/50'", origin)
                ))
                .await
                .expect("the writer, open");
            let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
                .await
                .expect("a plan");
            let converged = run_plan(&client, &plan, None, &mut async |step| {
                if step == Step::Batch(1) {
                    writer.batch_execute("commit").await.expect("the commit");
                }
            })
            .await
            .expect("a check");
            assert_eq!(converged, want, "origin {origin}");
        }
    }

    #[tokio::test]
    async fn a_transaction_in_the_predecessors_xip_committing_mid_check_is_seen() {
        // Txid 12 is in flight at `S_1` and shown by `S_2`: batch 2 applies
        // its row in slot 0, through its window's `xip(S_1)` arm. It commits
        // between the registry read and batch 2's statement.
        for (origin, want) in [("'0/50'", false), ("'0/200'", true)] {
            let (_cluster, db, client) = hand_built(
                &[
                    (1, Some(0), "drained", Some("10:20:12")),
                    (2, Some(1), "sealed", Some("30:30:")),
                    (3, Some(2), "active", None),
                ],
                &[],
            )
            .await;
            let writer = session(&db).await;
            writer
                .batch_execute(&format!(
                    "begin; {}",
                    stage(0, "a", 12).replace("'0/50'", origin)
                ))
                .await
                .expect("the writer, open");
            let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
                .await
                .expect("a plan");
            let converged = run_plan(&client, &plan, None, &mut async |step| {
                if step == Step::Batch(2) {
                    writer.batch_execute("commit").await.expect("the commit");
                }
            })
            .await
            .expect("a check");
            assert_eq!(converged, want, "origin {origin}");
        }
    }

    #[tokio::test]
    async fn a_retire_in_flight_at_the_registry_read_is_seen_on_one_side() {
        // Batch 1's retire is open (its registry row deleted, slot 0
        // truncated under its lock) while the registry is read, and commits
        // before the first statement that reads slot 0. Batch 3's row gates
        // by its origin either way.
        let batches: &[Batch] = &[
            (1, Some(0), "drained", Some("10:10:")),
            (2, Some(1), "drained", Some("20:20:")),
            (3, Some(2), "sealed", Some("30:30:")),
            (4, Some(3), "active", None),
        ];
        for (origin, want) in [(BELOW, false), (ABOVE, true)] {
            let (_cluster, db, client) = hand_built(batches, &[(2, "a", 25, origin)]).await;
            let retiring = session(&db).await;
            retiring
                .batch_execute(&format!("begin; {}", retire(1, 0)))
                .await
                .expect("the retire, open");
            let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
                .await
                .expect("a plan");
            assert_eq!(plan.batches.iter().map(|b| b.0).collect::<Vec<_>>(), [3]);
            let converged = run_plan(&client, &plan, None, &mut async |step| {
                if step == Step::Batch(3) {
                    retiring.batch_execute("commit").await.expect("the retire");
                }
            })
            .await
            .expect("a check");
            assert_eq!(
                converged, want,
                "retire committed after the registry read, {origin:?}"
            );
            assert_eq!(
                check(&client).await,
                want,
                "retire committed before it, {origin:?}"
            );
        }
    }

    #[tokio::test]
    async fn a_release_between_two_batch_statements_is_in_the_tail() {
        // Batches 2 and 3 hold nothing; key `a` is parked. Its release
        // replays it into the active slot between their statements.
        let released = ["delete from poison_held;".to_string(), stage(3, "a", 45)].concat();
        gated_by_moved_rows(
            TWO_LISTED,
            &[],
            &park("a", 1),
            HeldScope::All,
            &[(Step::Batch(3), &released)],
        )
        .await;
    }

    #[tokio::test]
    async fn a_batch_drained_mid_check_leaves_a_later_undrained_batch_gating() {
        // Batch 2 holds nothing that gates and drains before its statement;
        // batch 3's row gates.
        let (_cluster, db, client) =
            hand_built(TWO_LISTED, &[(1, "a", 15, ABOVE), (2, "b", 25, BELOW)]).await;
        assert!(!check_with(&client, &db, Step::Batch(2), &drain(2)).await);
        // `P` is now 2: batch 3 alone is listed, and its row still gates.
        let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
            .await
            .expect("a plan");
        assert_eq!(plan.batches.iter().map(|b| b.0).collect::<Vec<_>>(), [3]);
        assert!(!check(&client).await);
        client.batch_execute(&drain(3)).await.expect("drain 3");
        assert!(check(&client).await);
    }

    /// (m2) A batch's window is read and holds nothing that gates; then it
    /// and the gating batch after it drain, that batch's row parks, and both
    /// slots retire, all before the gating batch's statement.
    #[tokio::test]
    async fn m2_a_window_read_then_drained_with_a_park_is_seen() {
        let drained = [
            drain(2),
            retire(1, 0),
            drain(3),
            park("y", 3),
            seal(4, "40:40:", 0),
            drain(4),
            retire(2, 1),
            retire(3, 2),
        ]
        .concat();
        gated_by_moved_rows(
            TWO_LISTED,
            &[(1, "z", 15, ABOVE), (2, "y", 25, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Batch(3), &drained)],
        )
        .await;
    }

    /// (m3) A seal, a drain and a retire, each between different statements.
    /// Txid 22 was in flight at `S_2`: its row in slot 1 is the tail of R's
    /// newest fence. Batch 3 then seals with a fence that shows it, and
    /// batch 1 retires: a tail that re-read the newest fence would miss it.
    #[tokio::test]
    async fn m3_a_seal_drain_and_retire_across_statements_leave_the_tail_row_seen() {
        let sealed = seal(3, "30:30:", 3);
        let drained = [drain(2), retire(1, 0)].concat();
        gated_by_moved_rows(
            &[
                (1, Some(0), "drained", Some("10:10:")),
                (2, Some(1), "sealed", Some("20:25:22")),
                (3, Some(2), "active", None),
            ],
            &[(1, "a", 22, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Batch(2), &sealed), (Step::Last, &drained)],
        )
        .await;
    }

    /// (m4) After the first batch statement every listed batch drains (the
    /// row hops twice, last into slot 0) and the registry is pruned below
    /// the newest drained batch, with the slots. Later statements use R's
    /// literals, never the registry's rows: none fails on a row that's gone.
    #[tokio::test]
    async fn m4_a_prune_mid_loop_leaves_the_hopped_row_gating() {
        let pruned = [
            drain(2),
            retire(1, 0),
            drain(3),
            stage(3, "a", 35),
            retire(2, 1),
            seal(4, "40:40:", 0),
            drain(4),
            stage(0, "a", 45),
            retire(3, 2),
        ]
        .concat();
        gated_by_moved_rows(
            TWO_LISTED,
            &[(2, "a", 25, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Batch(3), &pruned)],
        )
        .await;
    }

    /// (m5) A listed batch's row parks and its slot retires between two batch
    /// statements; the release replays it into the active slot before the
    /// last statement.
    #[tokio::test]
    async fn m5_a_park_between_batch_statements_and_a_release_before_the_last_are_seen() {
        let parked = [
            drain(2),
            retire(1, 0),
            drain(3),
            park("a", 3),
            seal(4, "40:40:", 0),
            drain(4),
            retire(2, 1),
            retire(3, 2),
        ]
        .concat();
        let released = ["delete from poison_held;".to_string(), stage(0, "a", 45)].concat();
        gated_by_moved_rows(
            TWO_LISTED,
            &[(2, "a", 25, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Batch(3), &parked), (Step::Last, &released)],
        )
        .await;
    }

    #[tokio::test]
    async fn a_tail_row_parked_with_its_slot_truncated_before_the_last_statement_is_seen() {
        // The active slot's row is fenced by batch 2, parked by its drain,
        // and its slot retires, all before the last statement.
        let parked = [
            seal(2, "20:20:", 2),
            drain(2),
            park("a", 2),
            seal(3, "30:30:", 3),
            drain(3),
            retire(1, 0),
            retire(2, 1),
        ]
        .concat();
        gated_by_moved_rows(
            &[
                (1, Some(0), "drained", Some("10:10:")),
                (2, Some(1), "active", None),
            ],
            &[(1, "a", 15, BELOW)],
            "",
            HeldScope::All,
            &[(Step::Last, &parked)],
        )
        .await;
    }

    #[tokio::test]
    async fn the_first_batch_after_a_restore_has_no_lower_bound() {
        // A restore leaves one active row numbered past the dump's; the first
        // batch sealed after it has no row below.
        for (origin, want) in [(BELOW, false), (ABOVE, true)] {
            let (_cluster, _db, client) = hand_built(
                &[
                    (7, Some(0), "sealed", Some("20:20:")),
                    (8, Some(1), "active", None),
                ],
                &[(0, "a", 15, origin)],
            )
            .await;
            assert_eq!(check(&client).await, want, "origin {origin:?}");
        }
    }

    /// The tail and conditions 4 and 5 are one statement, so one snapshot:
    /// split, a park or release committed between the halves is seen on
    /// neither side. No interleaving through [`run_plan`]'s hook can land
    /// between them, so the shape is pinned here: a prepared statement
    /// takes one command only.
    #[tokio::test]
    async fn the_last_statement_is_one_statement_over_the_tail_and_conditions_4_and_5() {
        let (_cluster, _db, client) = hand_built(SEALED_THEN_ACTIVE, &[]).await;
        let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
            .await
            .expect("a plan");
        client
            .prepare(&plan.last)
            .await
            .unwrap_or_else(|e| panic!("one statement: {e}\n{}", plan.last));
        for read in (0..RING_SIZE)
            .map(|slot| format!("from seg_{slot} "))
            .chain(["from poison_held ".into(), "from join1_fan_out ".into()])
        {
            assert!(plan.last.contains(&read), "{read}\n{}", plan.last);
        }
    }

    /// Every statement of a check reads its slots by `row_txid`, never by a
    /// scan of a slot that holds a drained batch's rows: slot 0 keeps 50,000
    /// rows of the 998 drained batches below `P` that share it.
    #[tokio::test]
    async fn the_checks_statements_read_a_slot_below_the_prefix_by_index() {
        let (_cluster, _db, client) = hand_built(&[], &[]).await;
        client
            .batch_execute(
                "insert into segments (seg_seq, ring_slot, state, fence_snapshot) \
                 select g, 0::int2, 'drained', \
                        format('%s:%s:', g * 10, g * 10)::pg_snapshot \
                 from generate_series(1, 998) g; \
                 insert into segments (seg_seq, ring_slot, state, fence_snapshot) \
                 values (999, 2, 'sealed', '9990:9995:9991'), \
                        (1000, 3, 'sealed', '10000:10000:'); \
                 insert into segments (seg_seq, ring_slot, state) values (1001, 1, 'active'); \
                 insert into seg_0 (src_table, key, op, hop_gen, row_txid, origin_lsn) \
                 select 'orders', g::text, 'recompute', 0, (g % 9000)::text::xid8, '0/50' \
                 from generate_series(1, 50000) g; \
                 analyze segments",
            )
            .await
            .expect("a large ring");
        for slot in 0..RING_SIZE {
            client
                .batch_execute(&format!(
                    "create index if not exists seg_{slot}_row_txid_idx on seg_{slot} (row_txid)"
                ))
                .await
                .expect("the row_txid index");
        }
        let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
            .await
            .expect("a plan");
        assert_eq!(
            plan.batches.iter().map(|b| b.0).collect::<Vec<_>>(),
            [999, 1000]
        );
        assert!(
            plan.batches.iter().all(|b| b.1.contains("from seg_0 ")),
            "both batches read slot 0"
        );
        let statements = plan
            .batches
            .iter()
            .map(|b| b.1.clone())
            .chain([plan.last.clone()]);
        for statement in statements {
            let explain = run_statement(&client, None, &format!("explain {statement}"), true)
                .await
                .expect("explain");
            let text: Vec<&str> = explain.iter().filter_map(|r| r.get(0)).collect();
            let text = text.join("\n");
            assert!(!text.contains("Seq Scan on seg_0"), "{statement}\n{text}");
            assert!(
                !statement.contains("from seg_0 ") || text.contains("seg_0_row_txid_idx"),
                "{statement}\n{text}"
            );
        }
    }

    /// Every batch read of a multi-million-row slot stays an index scan
    /// (#2200): the await check's statements, a batch's window, the
    /// pending read, the idle rule's probe, the gauges' unfenced arm,
    /// retire's applied-rows check and a build chunk's backlog bound each
    /// reach slot 0, which holds 3,000,000 rows of drained batches, through
    /// its `row_txid` index. No statistics on the slot, as on a real ring.
    /// Asserts the plans' shape, never their timing.
    #[tokio::test]
    async fn every_batch_read_of_a_multi_million_row_slot_is_an_index_scan() {
        use crate::staging::page::{
            PendingFence, pending_prefix_sql, ring_pending_range_sql, ring_row_pending_sql,
        };
        let (_cluster, _db, mut client) = hand_built(&[], &[]).await;
        client
            .batch_execute(
                "insert into segments (seg_seq, ring_slot, state, fence_snapshot) \
                 select g, 0::int2, 'drained', \
                        format('%s:%s:', g * 10, g * 10)::pg_snapshot \
                 from generate_series(1, 998) g; \
                 insert into segments (seg_seq, ring_slot, state, fence_snapshot) \
                 values (999, 2, 'sealed', '9990:9995:9991'), \
                        (1000, 3, 'sealed', '10000:10000:'); \
                 insert into segments (seg_seq, ring_slot, state) values (1001, 1, 'active'); \
                 insert into seg_0 (src_table, key, op, hop_gen, row_txid, origin_lsn) \
                 select 'orders', g::text, 'recompute', 0, (g % 9000)::text::xid8, '0/50' \
                 from generate_series(1, 3000000) g; \
                 create index seg_0_row_txid_idx on seg_0 (row_txid); \
                 analyze segments",
            )
            .await
            .expect("a slot of 3,000,000 rows");
        let by_index = |what: &str, plan: &str| {
            assert!(
                plan.contains("seg_0_row_txid_idx") && !plan.contains("Seq Scan on seg_0"),
                "{what} reads slot 0 through its row_txid index:\n{plan}"
            );
        };
        let explain = async |client: &tokio_postgres::Client, sql: &str| {
            client
                .query(&format!("explain (costs off) {sql}"), &[])
                .await
                .unwrap_or_else(|e| panic!("explain: {e}\n{sql}"))
                .iter()
                .map(|row| row.get::<_, String>(0))
                .collect::<Vec<_>>()
                .join("\n")
        };

        let plan = read_plan(&client, &token_literal(token()), HeldScope::All, None)
            .await
            .expect("a plan");
        for statement in plan
            .batches
            .iter()
            .map(|b| b.1.clone())
            .chain([plan.last.clone()])
        {
            if statement.contains("from seg_0 ") {
                let text = run_statement(&client, None, &format!("explain {statement}"), true)
                    .await
                    .expect("explain");
                let text: Vec<&str> = text.iter().filter_map(|r| r.get(0)).collect();
                by_index("the await check", &text.join("\n"));
            }
        }

        let (window, _) = crate::staging::seal::fenced_window_plan(&mut client, 999)
            .await
            .expect("batch 999's window");
        by_index("batch 999's window", &window);

        let fence = PendingFence::read(&client).await.expect("read S_P");
        let pending = explain(
            &client,
            &format!(
                "with pfx as materialized ({}) select r.key from seg_0 r cross join pfx \
                 where {} and {}",
                pending_prefix_sql(),
                ring_pending_range_sql(0, None, &fence),
                ring_row_pending_sql(0, None),
            ),
        )
        .await;
        by_index("the pending read", &pending);

        let idle = crate::staging::seal::idle_probe_plan(&mut client)
            .await
            .expect("the idle probe's plan");
        by_index("the idle rule's probe", &idle);

        let gauges = crate::staging::ring_gauges::plan(&client).await;
        assert!(
            gauges.contains("seg_0_row_txid_idx") && !gauges.contains("Seq Scan on seg_0 seg_0_1"),
            "the gauges' unfenced arm reads slot 0 through its row_txid index:\n{gauges}"
        );

        let retire = crate::staging::retire::free_plan(&mut client, 0).await;
        by_index("retire's applied-rows check", &retire);
        let chunk = crate::staging::build::chunk_allowed_plan(&mut client).await;
        by_index("a build chunk's backlog bound", &chunk);
    }
}
