//! Lock discipline: ADR-0002 invariants I6 and I7.
//!
//! **I7: no Trellis transaction waits for a lock while it holds a snapshot
//! open.** Every connection Trellis opens (pooled, unpooled and dedicated)
//! starts its session with `lock_timeout` capped at [`LOCK_TIMEOUT`]
//! ([`session_lock_timeout_sql`]), so every lock wait in every Trellis
//! transaction ends by then. That covers the explicit lock statements
//! (`for update`, `for share`, advisory locks, DDL) and the implicit ones: an
//! `insert ... on conflict` waiting on another transaction's uncommitted key,
//! an `update` waiting on a locked row. A session setting, rather than a
//! `set local` per transaction, is what makes this hold for a transaction
//! nobody audited. On `55P03` the transaction rolls back and the
//! caller retries from outside it: the drain in
//! `staging::apply::drain_batch`, the background loops on their next tick.
//!
//! **I6: never block an application writer.** DDL on a user table runs in
//! its own short transactions, each under a per-attempt `lock_timeout`, retried
//! once per [`USER_TABLE_DDL_RETRY_INTERVAL`] until it lands ([`DdlRetry`]).
//! That DDL is `CREATE`/`DROP TRIGGER`, whose `SHARE ROW EXCLUSIVE`
//! conflicts with writers' `ROW EXCLUSIVE`: a DDL statement queued for it
//! makes every later writer queue behind it, so the queue must be short and
//! keep emptying: [`USER_TABLE_DDL_LOCK_TIMEOUT`]. A bare `CREATE
//! TRIGGER` stalled every writer for 25 s behind one open transaction; a
//! 50 ms `lock_timeout` retried every 200 ms held the worst writer wait to
//! 52 ms. An autovacuum holding the table is waited out, never cancelled.

use std::time::{Duration, Instant};

use crate::error_code::ErrorId;

/// The longest any Trellis statement waits for a lock (I7). A session whose
/// `lock_timeout` is already set shorter (a DSN's `options`, a role or
/// database default) keeps its own; anything longer, or unset, is capped
/// here.
///
/// Long enough that a lock wait between Trellis's own transactions never
/// reaches it: a claim waiting behind a page's `segments` update, and drain
/// pages queued on the same ledger entries and group rows. The retries it
/// forces are for a transaction that holds a lock for much longer than that:
/// a long application transaction, a stuck chunk, an operator's `LOCK
/// TABLE`. A drain once waited 1 h 50 min; this bounds that to 30 seconds.
///
/// **Sizing.** There is no aggregate group pre-lock to wait on. The shape
/// that queued worst on a pre-lock, `bench --disk fold-in-ratio --ratios 10`
/// (40k groups at 400k rows/s, eight workers, every page touching most
/// groups), has its longest page transaction, wait included, at 6.6 s, and
/// no page waits out the cap at either 30 s or 10 s. The benchmark round,
/// with a checkpoint every 30 s, saw 7.6 s at most. The rule was the
/// smallest of 30 s and 10 s with no timeouts and the longest page under a
/// third of the cap, which 10 s misses (6.6 s against 3.3 s): a cap that
/// close to a normal page would turn a slow checkpoint into retries, and
/// each retry loses its place in the queue. Going lower needs #629's
/// measurements first.
pub const LOCK_TIMEOUT: Duration = Duration::from_secs(30);

/// The per-attempt `lock_timeout` for DDL on a user table whose lock
/// conflicts with writers' `ROW EXCLUSIVE` (I6): `CREATE`/`DROP TRIGGER`.
/// See [`DdlRetry`].
pub const USER_TABLE_DDL_LOCK_TIMEOUT: Duration = Duration::from_millis(50);

/// How long [`DdlRetry`] waits between two attempts at DDL on a user table.
pub const USER_TABLE_DDL_RETRY_INTERVAL: Duration = Duration::from_millis(200);

/// Milliseconds for a `lock_timeout` setting: at least 1, since 0 disables
/// the timeout, and at most the GUC's `int` ceiling.
fn millis(timeout: Duration) -> u128 {
    timeout.as_millis().clamp(1, i32::MAX as u128)
}

/// A `select set_config(...)` statement capping the timeout GUC `name`
/// (`lock_timeout`, `statement_timeout`) at `ms` milliseconds: it keeps a
/// shorter setting already in force and replaces a longer one or `0` (no
/// timeout, Postgres's default). `local` is `set_config`'s `is_local`.
///
/// The setting in force is read with `current_setting`, whose text (`50ms`,
/// `90s`, `2min`, `0`) parses as an interval, not from `pg_settings`: that
/// view builds every setting the server has on each read, about 0.28 ms
/// against 0.016 ms. `name` and `ms` are trusted, not user input.
pub(crate) fn cap_timeout_sql(name: &str, ms: u128, local: bool) -> String {
    format!(
        "select set_config('{name}', \
             case when kept between 1 and {ms} then kept::text else '{ms}' end, \
             {local}) \
         from (select (extract(epoch from current_setting('{name}')::interval) * 1000)::bigint \
                   as kept) as in_force"
    )
}

/// The statement a session runs at connect to cap its `lock_timeout` at
/// [`LOCK_TIMEOUT`]: keeps a shorter setting already in force, replaces a
/// longer one or `0` (no timeout, Postgres's default).
pub(crate) fn session_lock_timeout_sql() -> String {
    cap_timeout_sql("lock_timeout", millis(LOCK_TIMEOUT), false)
}

/// Sets the current transaction's `lock_timeout` to `timeout` (`set local`,
/// so it ends with the transaction).
pub async fn set_local_lock_timeout(
    txn: &impl tokio_postgres::GenericClient,
    timeout: Duration,
) -> Result<(), tokio_postgres::Error> {
    txn.batch_execute(&format!("set local lock_timeout = {}", millis(timeout)))
        .await
}

/// Whether `err`, or any error on its [`std::error::Error::source`] chain, is
/// Postgres's `55P03` (`lock_not_available`): a `lock_timeout` firing or a
/// `NOWAIT` lock refused. The first `tokio_postgres::Error` on the chain
/// decides, the same walk `staging::quarantine`'s transient classification
/// makes.
pub fn is_lock_not_available(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut link = Some(err);
    while let Some(err) = link {
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.code() == Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE);
        }
        link = err.source();
    }
    false
}

/// What a lock wait [`is_lock_not_available`] accepts waited on, as
/// Postgres's `CONTEXT` line names it (`while updating tuple (0,1) in
/// relation "orders"` for a row lock, in the server's `lc_messages`);
/// `None` where Postgres names nothing, as for a table or advisory lock.
pub(crate) fn lock_wait_context(err: &(dyn std::error::Error + 'static)) -> Option<String> {
    let mut link = Some(err);
    while let Some(err) = link {
        if let Some(pg) = err.downcast_ref::<tokio_postgres::Error>() {
            return pg.as_db_error()?.where_().map(str::to_string);
        }
        link = err.source();
    }
    None
}

/// The first int of the column-pause lock's key.
const COLUMN_PAUSE_LOCK_CLASS: i32 = 922;

/// The advisory lock key of `schema`'s column-pause lock, the one lock every
/// read-to-decide and every write of that instance's column-pause state takes
/// (ADR-0014, "One lock orders every column-pause write and read"):
/// `column_status` rows, the cascade edges (`column_pause_cascades`) and the
/// pending marks on them.
///
/// Advisory locks are keyed by `(database, key)` and know nothing of schemas,
/// so the instance schema is hashed into the key, as the producer singleton's
/// is (`staging::session::producer_singleton_lock_key`): instances
/// sharing a database don't serialize each other's pauses. A two-int
/// key, so it shares nothing with the single-`bigint` session locks. Two
/// schemas whose hashes collide would share the lock, which costs those two
/// instances the coupling this avoids and nothing else.
pub fn column_pause_lock_key(schema: &str) -> (i32, i32) {
    let hash = crate::staging::session::fnv1a_64(schema);
    // Fold the 64 bits onto 32, then reinterpret as the signed `int4` the
    // lock function takes.
    (COLUMN_PAUSE_LOCK_CLASS, ((hash >> 32) ^ hash) as u32 as i32)
}

/// How a transaction holds the column-pause lock ([`lock_column_pauses`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnPauseLock {
    /// A pause, fuse trip, cascade pair, `RESUME`, `DROP TRANSFORM`, an
    /// `ALTER TRANSFORM` that builds or drops a field, and a build start's
    /// release of `awaiting_capture` rows: transactions that write the
    /// pause state. They serialize with each other and with a define.
    Exclusive,
    /// A define: it reads the pause state of what it reads and writes the
    /// rows of its own new target. Defines run together.
    Shared,
}

/// Who takes the column-pause lock, the `op` label of
/// `trellis_column_pause_lock_timeouts_total` and the name in
/// [`ColumnPauseLockTimeout`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ColumnPauseOp {
    /// `PAUSE TRANSFORM t.col`.
    Pause,
    /// `RESUME TRANSFORM t.col`.
    Resume,
    /// A column fuse trip.
    Fuse,
    /// One pair of a pause's cascade walk.
    Cascade,
    /// A define.
    Define,
    /// `DROP TRANSFORM`.
    Drop,
    /// `ALTER TRANSFORM` that builds or drops a field.
    Alter,
    /// A build's release of the `awaiting_capture` pauses an `ALTER`
    /// made.
    Capture,
}

impl ColumnPauseOp {
    /// The metric label.
    pub fn label(self) -> &'static str {
        match self {
            ColumnPauseOp::Pause => "pause",
            ColumnPauseOp::Resume => "resume",
            ColumnPauseOp::Fuse => "fuse",
            ColumnPauseOp::Cascade => "cascade",
            ColumnPauseOp::Define => "define",
            ColumnPauseOp::Drop => "drop",
            ColumnPauseOp::Alter => "alter",
            ColumnPauseOp::Capture => "capture",
        }
    }
}

/// The column-pause lock wasn't granted before the transaction's
/// `lock_timeout` ran out (`55P03`). The transaction has failed and rolls
/// back with nothing written; the call is retryable. A fuse trip and the
/// capture pass's callers retry on their next pass.
///
/// A call made of several such transactions can have committed some before
/// one times out: a `PAUSE` whose own row committed and whose cascade pair
/// timed out (the walk stays owed, and the capture pass finishes it), or a
/// `RESUME` that resumed one target before the next timed out. Each is
/// idempotent, so a retry finishes the rest.
#[derive(Debug)]
pub struct ColumnPauseLockTimeout {
    /// Which operation was waiting.
    pub op: ColumnPauseOp,
    source: tokio_postgres::Error,
}

impl ColumnPauseLockTimeout {
    /// The code of the error variants that carry this, one in each of
    /// `CatalogError` and `ApplyError`: one condition, one code. Written as a `match` arm,
    /// the form `error_code::assigned`'s test reads.
    #[allow(clippy::match_single_binding)]
    pub(crate) fn error_id(&self) -> ErrorId {
        match self {
            ColumnPauseLockTimeout { .. } => ErrorId(158),
        }
    }
}

impl std::fmt::Display for ColumnPauseLockTimeout {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "{}: timed out waiting for the column-pause lock, which another pause, resume, \
             define, alter or drop holds; this step wrote nothing: retry",
            self.op.label()
        )
    }
}

impl std::error::Error for ColumnPauseLockTimeout {
    /// The `55P03` itself, so a retry classifier that walks the chain
    /// (`staging::quarantine::is_transient_error`) sees a lock timeout.
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        Some(&self.source)
    }
}

/// [`lock_column_pauses`]'s failure.
#[derive(Debug)]
pub enum ColumnPauseLockError {
    /// The wait ran out ([`ColumnPauseLockTimeout`]).
    Timeout(ColumnPauseLockTimeout),
    /// Any other database error.
    Db(tokio_postgres::Error),
}

/// Takes the transaction-scoped column-pause lock of the instance whose
/// schema is `schema` in `mode` for `op`: the only place a column-pause
/// advisory lock is taken (the guard
/// `tests::only_the_helper_takes_the_column_pause_lock` greps for it).
///
/// **Lock order.** A transaction that needs it takes these in this order,
/// and holds each to its commit:
///
/// 1. in a state-changing call, the handover lock shared, as the
///    transaction's first statement ([`fence_call_txn`]);
/// 2. its source's version fence (`staging::build::bump_version_fence`),
///    when it needs one: the wait there can last the whole `lock_timeout`
///    behind busy writers, so nothing else is held for it but the first;
/// 3. this lock;
/// 4. the fuse gate (`transform_fuse_gate`), when it needs one. No column-pause
///    site takes the gate today; `evict_for` takes it and then the definition
///    row without this lock;
/// 5. definition rows and `column_status` / cascade-edge rows.
///
/// With one lock for every writer and reader of the pause state, no two of
/// these transactions can each hold a row the other waits for: the second to
/// arrive waits here, holding only what comes before this in the order.
///
/// It waits as long as the transaction's `lock_timeout` in force: the
/// session's ([`LOCK_TIMEOUT`], 30 s) unless the caller narrowed it (a
/// capture-pass cascade pair uses one second). On `55P03` it counts
/// `trellis_column_pause_lock_timeouts_total{op}` and returns
/// [`ColumnPauseLockError::Timeout`]; the caller's transaction is aborted.
pub async fn lock_column_pauses(
    txn: &impl tokio_postgres::GenericClient,
    schema: &str,
    mode: ColumnPauseLock,
    op: ColumnPauseOp,
) -> Result<(), ColumnPauseLockError> {
    let sql = match mode {
        ColumnPauseLock::Exclusive => "select pg_advisory_xact_lock($1, $2)",
        ColumnPauseLock::Shared => "select pg_advisory_xact_lock_shared($1, $2)",
    };
    let (class, object) = column_pause_lock_key(schema);
    match txn.execute(sql, &[&class, &object]).await {
        Ok(_) => Ok(()),
        Err(err) if is_lock_not_available(&err) => {
            crate::metrics::increment_column_pause_lock_timeouts(op.label());
            Err(ColumnPauseLockError::Timeout(ColumnPauseLockTimeout {
                op,
                source: err,
            }))
        }
        Err(err) => Err(ColumnPauseLockError::Db(err)),
    }
}

/// How a transaction takes the version-fence gate ([`gate_version_fences`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum FenceGate {
    /// A reader of the fence, before it takes the row `for share`: a page, a
    /// build chunk, a sweep batch, a fan-out chunk.
    Shared,
    /// A bump, before its upsert (`staging::build::bump_version_fences`).
    Exclusive,
}

/// The gate's key over the SQL text expression `table`: the instance's
/// `source_table_versions` oid, so instances sharing a database share no
/// gate, and the table name's hash ([`fence_gate_hash_sql`]). Two names
/// whose hashes collide share a gate, which costs only waiting.
fn fence_gate_key_sql(table: &str) -> String {
    format!(
        "'source_table_versions'::regclass::oid::int4, {}",
        fence_gate_hash_sql(table)
    )
}

/// The varying half of [`fence_gate_key_sql`], which the gates are also
/// sorted by.
fn fence_gate_hash_sql(table: &str) -> String {
    format!("hashtext({table})")
}

fn fence_gate_function(mode: FenceGate) -> &'static str {
    match mode {
        FenceGate::Shared => "pg_advisory_xact_lock_shared",
        FenceGate::Exclusive => "pg_advisory_xact_lock",
    }
}

/// Takes the version-fence gate of each of `tables` in `mode`, in one
/// statement, in key order. Every reader takes its gates before its fence
/// rows and every bump before its upsert, and each holds them to its
/// commit. Key order, not the rows' table-name order: two names whose
/// hashes collide share a gate, and in name order a table sorting between
/// them would put the shared gate both before and after its own, a cycle.
///
/// A share locker of a row that only share lockers hold never queues, so
/// readers that overlap without a gap would starve a bump queued on the row
/// for ever. The lock manager queues a shared request behind a waiting
/// exclusive one, so with the gate in front a bump waits only for the
/// readers present when it arrives, and a later reader waits for the bump
/// and then misses the fence.
pub(crate) async fn gate_version_fences(
    txn: &impl tokio_postgres::GenericClient,
    tables: &[&str],
    mode: FenceGate,
) -> Result<(), tokio_postgres::Error> {
    // The subquery's `order by` keeps the planner from pulling it up, so
    // the locks are taken in its order. A tie is one gate, taken again.
    let sql = format!(
        "select {}({}) from (select t from unnest($1::text[]) t order by {}) s",
        fence_gate_function(mode),
        fence_gate_key_sql("s.t"),
        fence_gate_hash_sql("t"),
    );
    txn.execute(&sql, &[&tables]).await?;
    Ok(())
}

/// Takes the version-fence gate of definition `id`'s source, shared
/// ([`gate_version_fences`]).
pub(crate) async fn gate_definition_version_fence(
    txn: &impl tokio_postgres::GenericClient,
    id: i64,
) -> Result<(), tokio_postgres::Error> {
    let sql = format!(
        "select {}({}) from transform_definitions d where d.id = $1",
        fence_gate_function(FenceGate::Shared),
        fence_gate_key_sql("d.source_table"),
    );
    txn.execute(&sql, &[&id]).await?;
    Ok(())
}

/// The SQLSTATE a [`fence_call_txn`] that refuses aborts its transaction
/// with. Nothing outside Trellis sees it: the call returns the refusal itself
/// ([`CallRefused`]).
pub(crate) const CALL_FENCE_REFUSED_SQLSTATE: &str = "TRVFR";

/// Why a state-changing call's fence ([`fence_call_txn`]) refused one of its
/// transactions.
#[derive(Debug, Clone)]
pub(crate) enum CallRefused {
    /// The binary is below the catalog floor (ADR-0024, rule 2).
    Floor(crate::catalog_floor::FloorRefused),
    /// Another version owns the instance (ADR-0023, rule 10).
    Handover(crate::handover::NotOwner),
}

impl std::fmt::Display for CallRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            CallRefused::Floor(refused) => write!(f, "{}", refused.clone().into_error()),
            CallRefused::Handover(seen) => write!(f, "refused: {seen}"),
        }
    }
}

/// The state-changing call this task is running: the instance and version its
/// fences check against, and the first refusal one of them made.
struct CallScope {
    schema: String,
    binary_version: String,
    refused: std::sync::Mutex<Option<CallRefused>>,
    fenced: std::sync::atomic::AtomicUsize,
}

tokio::task_local! {
    static CALL_SCOPE: std::sync::Arc<CallScope>;
}

/// Runs `call`, a state-changing call's body, with [`fence_call_txn`] armed
/// for every transaction it opens in this task, against the instance whose
/// catalog schema is `schema` as a binary of `binary_version`. Returns the
/// body's output and, when a fence refused, the first refusal: the call's
/// error whatever the body returned, since a refused transaction wrote
/// nothing.
///
/// The facade's state-changing calls are its only caller. A background
/// process running the same functions (a cascade, the capture pass) and
/// `migrate` restoring a queued schema dump run outside any call, so their
/// transactions are not fenced: they are under the handover protocol
/// already, and `migrate` holds the handover lock exclusive while it
/// restores, so a shared fence there would wait on `migrate` itself.
pub(crate) async fn in_state_changing_call<F: std::future::Future>(
    schema: &str,
    binary_version: &str,
    call: F,
) -> (F::Output, Option<CallRefused>) {
    let scope = std::sync::Arc::new(CallScope {
        schema: schema.to_string(),
        binary_version: binary_version.to_string(),
        refused: std::sync::Mutex::new(None),
        fenced: std::sync::atomic::AtomicUsize::new(0),
    });
    let output = CALL_SCOPE
        .scope(scope.clone(), crate::fence::nesting::scope(call))
        .await;
    let refused = scope.refused.lock().expect("call scope lock").take();
    (output, refused)
}

/// Whether the running task is a state-changing call
/// ([`in_state_changing_call`]): its write transactions take
/// [`fence_call_txn`] (`crate::fence`).
pub(crate) fn in_call() -> bool {
    CALL_SCOPE.try_with(|_| ()).is_ok()
}

/// The fence of one write transaction of a state-changing call (ADR-0023,
/// rules 8 and 10; ADR-0024, rule 2): the transaction's first statement is
/// the instance's owner function (`trellis_fence`), which takes the handover
/// lock shared and refuses unless this binary's version owns the instance;
/// then it checks the catalog floor, under that lock and in that
/// transaction. A no-op outside a state-changing call
/// ([`in_state_changing_call`]).
///
/// A claim takes the handover lock exclusive, so it can't land between this
/// check and the transaction's commit: it waits for the commit, and the
/// call's next transaction refuses. The call's pre-check, before its body
/// runs, stays for the fast refusal and for pausing what this release can't
/// run; this closes the window between that check and each write.
///
/// On a refusal it records it for the call and aborts the transaction with
/// [`CALL_FENCE_REFUSED_SQLSTATE`], so the error travels out through the
/// caller's own error type as any failed statement's does, and the call
/// returns the refusal in its place. A call of several transactions
/// overtaken between two of them keeps the ones that committed, as a process
/// stopped mid-call does; each step is idempotent, and a retry under the new
/// release finishes it.
///
/// **Lock order.** It is the first statement of its transaction, before
/// every other lock: a call's write transaction takes, in this order and
/// each held to its commit,
///
/// 1. the handover lock, shared (this);
/// 2. its source's version fence (`staging::build::bump_version_fence`);
/// 3. the column-pause lock ([`lock_column_pauses`]);
/// 4. the fuse gate (`transform_fuse_gate`);
/// 5. rows.
///
/// Every exclusive holder of the handover lock takes it holding nothing
/// else, so a fence waiting here (behind a queued claim) is in
/// no cycle. Taken after any of the others, a fence could wait on `migrate`
/// while `migrate` waits on a row or table the transaction holds.
pub(crate) async fn fence_call_txn(
    txn: &impl tokio_postgres::GenericClient,
) -> Result<(), tokio_postgres::Error> {
    let Ok(scope) = CALL_SCOPE.try_with(std::sync::Arc::clone) else {
        return Ok(());
    };
    let ordinal = scope
        .fenced
        .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
        + 1;
    #[cfg(any(test, feature = "test-util"))]
    let gate = format!("call-fence-{ordinal}");
    #[cfg(not(any(test, feature = "test-util")))]
    let _ = ordinal;
    #[cfg(any(test, feature = "test-util"))]
    assert_first_lock(txn).await?;
    #[cfg(any(test, feature = "test-util"))]
    crate::staging::interleave::pause_at(
        txn,
        crate::staging::interleave::PausePoint::BeforeCallFence,
        &gate,
    )
    .await?;
    // The owner function: the handover lock shared, then the owner, in one
    // call (ADR-0023, rule 8).
    let fenced = txn
        .execute(
            &format!(
                "select {}.trellis_fence($1, $2)",
                crate::pool::quote_ident(&scope.schema)
            ),
            &[
                &crate::handover::handover_lock_key(&scope.schema),
                &scope.binary_version,
            ],
        )
        .await;
    if let Err(err) = fenced {
        if let Some(db) = err.as_db_error()
            && db.code().code() == CALL_FENCE_REFUSED_SQLSTATE
        {
            let owner = db.detail().filter(|owner| !owner.is_empty());
            // The fence names the owner alone; the call's refusal reads
            // the rest again (`Trellis::state_changing`).
            let seen = crate::handover::NotOwner {
                this_version: scope.binary_version.clone(),
                owner: owner.map(str::to_string),
                by_rollback: false,
                processes: Vec::new(),
                claims_at: None,
                rollback_hold: None,
            };
            scope
                .refused
                .lock()
                .expect("call scope lock")
                .get_or_insert(CallRefused::Handover(seen));
        }
        return Err(err);
    }
    let refused = crate::migrate::below_catalog_floor(txn, &scope.schema, &scope.binary_version)
        .await?
        .map(CallRefused::Floor);
    if let Some(refused) = refused {
        let message = refused.to_string();
        scope
            .refused
            .lock()
            .expect("call scope lock")
            .get_or_insert(refused);
        txn.batch_execute(&format!(
            "do $fence$ begin raise exception using errcode = '{CALL_FENCE_REFUSED_SQLSTATE}', \
             message = {}; end $fence$",
            crate::pool::quote_literal(&message)
        ))
        .await?;
        // A raise always fails; this only gives the arm its type.
        return txn.query_one("select 1 where false", &[]).await.map(|_| ());
    }
    #[cfg(any(test, feature = "test-util"))]
    crate::staging::interleave::pause_at(
        txn,
        crate::staging::interleave::PausePoint::AfterCallFence,
        &gate,
    )
    .await?;
    Ok(())
}

/// Test builds only: panics unless the transaction holds no lock yet but its
/// own virtual transaction id, so every test that runs a state-changing call
/// checks [`fence_call_txn`]'s place in the lock order. A transaction id
/// held would mean a write before the fence.
#[cfg(any(test, feature = "test-util"))]
async fn assert_first_lock(
    txn: &impl tokio_postgres::GenericClient,
) -> Result<(), tokio_postgres::Error> {
    let held: Vec<String> = txn
        .query(
            "select locktype || coalesce(' ' || relation::regclass::text, '') \
                 || coalesce(' ' || objid::text, '') || ' ' || mode \
             from pg_catalog.pg_locks \
             where pid = pg_catalog.pg_backend_pid() and locktype <> 'virtualxid' \
               and relation is distinct from 'pg_catalog.pg_locks'::regclass \
             order by 1",
            &[],
        )
        .await?
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert!(
        held.is_empty(),
        "a state-changing call's fence must be its transaction's first lock; held: {held:?}"
    );
    Ok(())
}

/// The retry loop for DDL on a user table (I6): `CREATE`/`DROP TRIGGER`,
/// under [`USER_TABLE_DDL_LOCK_TIMEOUT`] per attempt (the module
/// doc). Each attempt is its own transaction that runs its DDL under
/// `set_local_lock_timeout(txn, retry.lock_timeout())`; the caller loops:
///
/// ```ignore
/// let mut retry = DdlRetry::new("create trigger", USER_TABLE_DDL_LOCK_TIMEOUT, None);
/// loop {
///     match attempt(client, retry.lock_timeout()).await {
///         Err(err) if retry.again(&err).await => continue,
///         other => return other,
///     }
/// }
/// ```
///
/// [`DdlRetry::again`] says whether to go round again: only for a lock
/// timeout, after sleeping [`USER_TABLE_DDL_RETRY_INTERVAL`], and only if the
/// next attempt, timeout included, could end by the deadline. The first
/// attempt always runs, whatever the deadline. With no deadline the loop runs
/// until the DDL lands. A caller that must not stall for that long (the
/// maintenance loop, which is also the only sealer) passes one and treats
/// the returned lock timeout as "not yet".
///
/// A loop rather than a closure-taking function: an attempt borrows the
/// caller's `&mut` client, and a closure that lends it out again per call
/// can't name its future's `Send`-ness for the spawned loops that run it.
#[derive(Debug)]
pub struct DdlRetry {
    what: &'static str,
    lock_timeout: Duration,
    deadline: Option<Instant>,
    attempts: u32,
    started: Instant,
    last_logged: Option<Instant>,
}

/// How often a [`DdlRetry`] still waiting logs that it is.
const DDL_RETRY_LOG_INTERVAL: Duration = Duration::from_secs(5);

impl DdlRetry {
    /// A retry loop whose attempts each run under `lock_timeout`, retried
    /// until the DDL lands or, with a `deadline`, until the next attempt
    /// could no longer end by it.
    pub fn new(what: &'static str, lock_timeout: Duration, deadline: Option<Instant>) -> Self {
        Self {
            what,
            lock_timeout,
            deadline,
            attempts: 0,
            started: crate::clock::now(),
            last_logged: None,
        }
    }

    /// The `lock_timeout` each attempt runs its DDL under.
    pub fn lock_timeout(&self) -> Duration {
        self.lock_timeout
    }

    /// Whether the attempt that just failed with `err` should be retried.
    /// When it should, this has already slept the retry interval.
    ///
    /// Decides before it returns the future, so the future doesn't borrow
    /// `err` (a `dyn Error` isn't `Sync`, and the loops that run this are
    /// spawned).
    pub fn again(
        &mut self,
        err: &(dyn std::error::Error + 'static),
    ) -> impl std::future::Future<Output = bool> + Send + 'static {
        let retry = self.decide(err);
        async move {
            if retry {
                tokio::time::sleep(USER_TABLE_DDL_RETRY_INTERVAL).await;
            }
            retry
        }
    }

    fn decide(&mut self, err: &(dyn std::error::Error + 'static)) -> bool {
        if !is_lock_not_available(err) {
            return false;
        }
        self.attempts += 1;
        let now = crate::clock::now();
        let next_ends = now + USER_TABLE_DDL_RETRY_INTERVAL + self.lock_timeout;
        if self.deadline.is_some_and(|deadline| next_ends > deadline) {
            crate::instance_log::info!(
                what = self.what,
                attempts = self.attempts,
                "user-table DDL still waiting for a lock at its deadline; leaving it for the \
                 next pass"
            );
            return false;
        }
        // One line per `DDL_RETRY_LOG_INTERVAL` of waiting, not per attempt.
        if self
            .last_logged
            .is_none_or(|logged| now.duration_since(logged) >= DDL_RETRY_LOG_INTERVAL)
        {
            self.last_logged = Some(now);
            crate::instance_log::info!(
                what = self.what,
                attempts = self.attempts,
                waited_ms = now.duration_since(self.started).as_millis() as u64,
                lock_timeout_ms = self.lock_timeout.as_millis() as u64,
                "user-table DDL waiting for a lock; retrying every {}ms",
                USER_TABLE_DDL_RETRY_INTERVAL.as_millis()
            );
        }
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn session_sql_caps_at_the_lock_timeout_and_keeps_a_shorter_one() {
        let sql = session_lock_timeout_sql();
        let ms = LOCK_TIMEOUT.as_millis();
        assert!(
            sql.contains(&format!("between 1 and {ms} then kept::text else '{ms}'")),
            "{sql}"
        );
    }

    #[test]
    fn millis_never_disables_the_timeout() {
        assert_eq!(millis(Duration::ZERO), 1);
        assert_eq!(millis(Duration::from_micros(10)), 1);
        assert_eq!(millis(Duration::from_millis(50)), 50);
        assert_eq!(millis(Duration::from_secs(1 << 40)), i32::MAX as u128);
    }

    /// A session's `lock_timeout` in milliseconds, as `pg_settings` shows it.
    const SETTING_MS: &str = "select setting from pg_settings where name = 'lock_timeout'";

    /// [`LOCK_TIMEOUT`] as [`SETTING_MS`] shows it.
    fn cap_ms() -> String {
        LOCK_TIMEOUT.as_millis().to_string()
    }

    async fn lock_timeout_of(pool: &crate::pool::Pool) -> String {
        let client = pool.get().await.expect("connect");
        let unpooled = pool.connect_unpooled().await.expect("unpooled");
        let pooled: String = client
            .query_one(SETTING_MS, &[])
            .await
            .expect("show")
            .get(0);
        let other: String = unpooled
            .query_one(SETTING_MS, &[])
            .await
            .expect("show")
            .get(0);
        assert_eq!(pooled, other, "pooled and unpooled sessions agree");
        pooled
    }

    /// A row-lock wait that ran out its `lock_timeout` names the relation
    /// and tuple it waited on; a table-lock wait names nothing.
    #[tokio::test]
    async fn a_row_lock_timeout_names_what_it_waited_on() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let holder = db.pool.get().await.expect("connection");
        let waiter = db.pool.get().await.expect("connection");
        holder
            .batch_execute(
                "create table public.orders (id int primary key); \
                 insert into public.orders values (1)",
            )
            .await
            .expect("the table");
        holder
            .batch_execute("begin; update public.orders set id = 1")
            .await
            .expect("hold the row");
        waiter
            .batch_execute("set lock_timeout = '50ms'")
            .await
            .expect("a short lock wait");
        let err = waiter
            .batch_execute("update public.orders set id = 1 where id = 1")
            .await
            .expect_err("the row is locked");
        assert!(is_lock_not_available(&err), "{err:?}");
        let context = lock_wait_context(&err).expect("a context");
        assert!(
            context.contains("tuple") && context.contains("relation \"orders\""),
            "{context}"
        );
        let err = waiter
            .batch_execute("begin; lock table public.orders in access exclusive mode")
            .await
            .expect_err("the table is locked");
        assert!(is_lock_not_available(&err), "{err:?}");
        assert_eq!(lock_wait_context(&err), None);
        waiter.batch_execute("rollback").await.expect("rollback");
        holder
            .batch_execute("rollback")
            .await
            .expect("release the row");
    }

    /// I7's floor: every session Trellis opens caps its `lock_timeout` at
    /// [`LOCK_TIMEOUT`], and keeps a shorter one it was given.
    #[tokio::test]
    async fn every_session_caps_its_lock_timeout() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let pool_with = |options: &str| {
            crate::pool::Pool::new(
                &crate::config::Config::from_dsn(format!("{} {options}", db.dsn()))
                    .expect("valid dsn"),
            )
            .expect("pool")
        };
        assert_eq!(lock_timeout_of(&pool_with("")).await, cap_ms());
        assert_eq!(
            lock_timeout_of(&pool_with("options='-c lock_timeout=200'")).await,
            "200"
        );
        assert_eq!(
            lock_timeout_of(&pool_with("options='-c lock_timeout=1h'")).await,
            cap_ms()
        );

        let (dedicated, connection) = crate::pool::connect_dedicated(db.dsn())
            .await
            .expect("dedicated");
        tokio::spawn(connection);
        dedicated
            .batch_execute(&crate::pool::dedicated_session_setup("public"))
            .await
            .expect("setup");
        let shown: String = dedicated
            .query_one(SETTING_MS, &[])
            .await
            .expect("show")
            .get(0);
        assert_eq!(shown, cap_ms());
    }

    /// The cap keeps a shorter setting in force whatever unit Postgres shows
    /// it in, and replaces a longer one or `0`, for both a session and a
    /// transaction-local setting, on both GUCs that use it. The
    /// result is read from `pg_settings` (a bare count of ms), not with the
    /// `current_setting` conversion under test.
    #[tokio::test]
    async fn cap_keeps_a_shorter_setting_in_any_unit() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let pool = crate::pool::Pool::new(
            &crate::config::Config::from_dsn(db.dsn().to_string()).expect("valid dsn"),
        )
        .expect("pool");
        let mut client = pool.connect_unpooled().await.expect("unpooled");
        let cap = 120_000u128;
        // (setting, what the cap leaves it as, in ms)
        let cases: [(&str, i64); 15] = [
            ("0", 120_000),
            ("1ms", 1),
            ("0.6ms", 1),
            ("200ms", 200),
            ("5000", 5_000), // a bare number is ms; `current_setting` shows `5s`
            ("1s", 1_000),
            ("1.5s", 1_500),
            ("119999ms", 119_999),
            ("120001ms", 120_000),
            ("90s", 90_000),
            ("1min", 60_000),
            ("2min", 120_000),
            ("3min", 120_000),
            ("1h", 120_000),
            ("1d", 120_000),
        ];
        let ms_in_force = |name: &'static str| {
            format!("select setting::bigint from pg_settings where name = '{name}'")
        };
        for name in ["lock_timeout", "statement_timeout"] {
            for (setting, expected) in cases {
                // One statement sets, caps and records the value in force:
                // a 1 ms `statement_timeout` is armed per top-level
                // statement, so a separate cap or verifying read would run
                // under it and can time out. The setting is reset to
                // 0 before the statement ends, so the read below runs with
                // no timeout.
                let cap_sql = cap_timeout_sql(name, cap, false).replace('\'', "''");
                client
                    .batch_execute(&format!(
                        "do $$ begin \
                             set {name} = '{setting}'; \
                             execute '{cap_sql}'; \
                             perform set_config('test.in_force', \
                                 (select setting from pg_settings where name = '{name}'), false); \
                             set {name} = 0; \
                         end $$"
                    ))
                    .await
                    .expect("set, cap and record");
                let ms: i64 = client
                    .query_one("select current_setting('test.in_force')::bigint", &[])
                    .await
                    .expect("read")
                    .get(0);
                assert_eq!(ms, expected, "{name} = {setting}");
            }
            // Transaction-local: capped inside, the session's own after a
            // commit (a rollback would undo a session-level one too).
            client
                .batch_execute(&format!("set {name} = '2h'"))
                .await
                .expect("set");
            let txn = crate::fence::begin(&mut client).await.expect("begin");
            txn.batch_execute(&cap_timeout_sql(name, cap, true))
                .await
                .expect("cap");
            let inside: i64 = txn
                .query_one(&ms_in_force(name), &[])
                .await
                .expect("read")
                .get(0);
            assert_eq!(inside, 120_000, "{name} inside the transaction");
            txn.commit().await.expect("commit");
            let after: i64 = client
                .query_one(&ms_in_force(name), &[])
                .await
                .expect("read")
                .get(0);
            assert_eq!(after, 7_200_000, "{name} after the transaction");
        }
    }

    #[tokio::test]
    async fn ddl_retry_gives_up_on_anything_but_a_lock_timeout() {
        let err = "port=not-a-port"
            .parse::<tokio_postgres::Config>()
            .expect_err("an unparseable port is a config error");
        let mut retry = DdlRetry::new("test", USER_TABLE_DDL_LOCK_TIMEOUT, None);
        assert!(!retry.again(&err).await);
        assert_eq!(retry.attempts, 0);
    }

    /// A deadline stops the retries once the next attempt, timeout
    /// included, could no longer end by it; the first attempt isn't asked.
    #[tokio::test]
    async fn ddl_retry_stops_before_an_attempt_that_would_overrun_its_deadline() {
        let err = lock_not_available().await;
        let long = Duration::from_secs(2);
        let mut retry = DdlRetry::new("test", long, Some(Instant::now() + Duration::from_secs(1)));
        assert!(
            !retry.again(&err).await,
            "a 2 s attempt can't end within 1 s"
        );

        let mut retry = DdlRetry::new(
            "test",
            USER_TABLE_DDL_LOCK_TIMEOUT,
            Some(Instant::now() + Duration::from_secs(1)),
        );
        assert!(retry.again(&err).await, "a 50 ms attempt fits");
    }

    /// How many timeouts `trellis_column_pause_lock_timeouts_total` has
    /// counted for `op` so far in this process.
    fn timeouts_counted(op: ColumnPauseOp) -> u64 {
        let prefix = format!(
            "trellis_column_pause_lock_timeouts_total{{trellis_instance=\"unknown\",op=\"{}\"}} ",
            op.label()
        );
        crate::metrics::Metrics::new()
            .render_prometheus()
            .lines()
            .find_map(|line| line.strip_prefix(&prefix))
            .map_or(0, |count| count.trim().parse().expect("a counter value"))
    }

    /// A wait that outlasts the transaction's
    /// `lock_timeout` returns the named, retryable error, counts the metric
    /// under its caller, and leaves the lock free for a retry. Two shared
    /// holders (defines) don't wait on each other; an exclusive one waits
    /// for them, and they wait for it.
    #[tokio::test]
    async fn a_held_lock_times_out_with_the_retryable_error_and_counts_the_metric() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let schema = crate::config::DEFAULT_SCHEMA;
        let mut holder = db.pool.get().await.expect("connect");
        let mut waiter = db.pool.get().await.expect("connect");
        let hold = holder.transaction().await.expect("begin");
        lock_column_pauses(
            &*hold,
            schema,
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Pause,
        )
        .await
        .expect("an idle lock is granted at once");

        let before = timeouts_counted(ColumnPauseOp::Resume);
        let attempt = waiter.transaction().await.expect("begin");
        set_local_lock_timeout(&*attempt, Duration::from_millis(100))
            .await
            .expect("set the timeout");
        let err = lock_column_pauses(
            &*attempt,
            schema,
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Resume,
        )
        .await
        .expect_err("the lock is held");
        let ColumnPauseLockError::Timeout(timeout) = &err else {
            panic!("a named timeout, got {err:?}");
        };
        assert_eq!(timeout.op, ColumnPauseOp::Resume);
        assert!(is_lock_not_available(timeout), "the 55P03 is its source");
        assert_eq!(timeouts_counted(ColumnPauseOp::Resume), before + 1);

        // Through the operator-facing errors: retryable, and still a
        // transient lock failure for the drain's and the build's retry rules.
        let apply: crate::staging::apply::ApplyError = err.into();
        assert_eq!(apply.code(), crate::error_code::ErrorCode::Timeout);
        assert!(crate::staging::quarantine::is_transient_error(&apply));
        drop(attempt);

        // A shared taker waits for the exclusive holder too.
        let attempt = waiter.transaction().await.expect("begin");
        set_local_lock_timeout(&*attempt, Duration::from_millis(100))
            .await
            .expect("set the timeout");
        let before = timeouts_counted(ColumnPauseOp::Define);
        let err = lock_column_pauses(
            &*attempt,
            schema,
            ColumnPauseLock::Shared,
            ColumnPauseOp::Define,
        )
        .await
        .expect_err("the lock is held exclusive");
        assert!(matches!(err, ColumnPauseLockError::Timeout(_)));
        assert_eq!(timeouts_counted(ColumnPauseOp::Define), before + 1);
        drop(attempt);

        hold.commit().await.expect("release");
        let retry = waiter.transaction().await.expect("begin");
        lock_column_pauses(
            &*retry,
            schema,
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Resume,
        )
        .await
        .expect("the retry finds it free");
        retry.commit().await.expect("commit");

        // Two shared holders at once, then an exclusive one that has to wait.
        let shared_a = holder.transaction().await.expect("begin");
        lock_column_pauses(
            &*shared_a,
            schema,
            ColumnPauseLock::Shared,
            ColumnPauseOp::Define,
        )
        .await
        .expect("shared");
        let shared_b = waiter.transaction().await.expect("begin");
        set_local_lock_timeout(&*shared_b, Duration::from_millis(100))
            .await
            .expect("set the timeout");
        lock_column_pauses(
            &*shared_b,
            schema,
            ColumnPauseLock::Shared,
            ColumnPauseOp::Define,
        )
        .await
        .expect("defines don't wait on each other");
        let mut third = db.pool.get().await.expect("connect");
        let exclusive = third.transaction().await.expect("begin");
        set_local_lock_timeout(&*exclusive, Duration::from_millis(100))
            .await
            .expect("set the timeout");
        assert!(
            lock_column_pauses(
                &*exclusive,
                schema,
                ColumnPauseLock::Exclusive,
                ColumnPauseOp::Alter
            )
            .await
            .is_err(),
            "an exclusive taker waits for the shared holders"
        );
    }

    /// The lock is one per instance, not per database. Instance A holds
    /// its column-pause lock in an open transaction; instance B, in the same
    /// database, takes its own at once (a `lock_timeout` of a few
    /// milliseconds turns any wait into a failure, so no polling), and a
    /// second taker of A's still waits.
    #[tokio::test]
    async fn instances_in_one_database_take_their_own_column_pause_lock() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut a = db.pool.get().await.expect("connect");
        let mut b = db.pool.get().await.expect("connect");
        let mut a_again = db.pool.get().await.expect("connect");
        let hold_a = a.transaction().await.expect("begin");
        lock_column_pauses(
            &*hold_a,
            "instance_a",
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Pause,
        )
        .await
        .expect("an idle lock is granted at once");

        let txn_b = b.transaction().await.expect("begin");
        set_local_lock_timeout(&*txn_b, Duration::from_millis(5))
            .await
            .expect("set the timeout");
        for mode in [ColumnPauseLock::Exclusive, ColumnPauseLock::Shared] {
            lock_column_pauses(&*txn_b, "instance_b", mode, ColumnPauseOp::Pause)
                .await
                .expect("another instance's lock is not held");
        }

        let txn_a = a_again.transaction().await.expect("begin");
        set_local_lock_timeout(&*txn_a, Duration::from_millis(5))
            .await
            .expect("set the timeout");
        // An op of its own: the timeout metric is process-wide, and
        // another test counts `resume`'s.
        let err = lock_column_pauses(
            &*txn_a,
            "instance_a",
            ColumnPauseLock::Exclusive,
            ColumnPauseOp::Fuse,
        )
        .await
        .expect_err("the same instance's lock is held");
        assert!(matches!(err, ColumnPauseLockError::Timeout(_)));
    }

    /// The key is a pure function of the schema: the same schema always
    /// takes the same lock, and distinct schemas take distinct ones, in the
    /// two-int key space (so never a single-`bigint` session lock).
    #[test]
    fn the_column_pause_lock_key_follows_the_schema() {
        assert_eq!(column_pause_lock_key("a"), column_pause_lock_key("a"));
        assert_ne!(column_pause_lock_key("a"), column_pause_lock_key("b"));
        assert_ne!(
            column_pause_lock_key("public"),
            column_pause_lock_key("trellis_b")
        );
        assert_eq!(column_pause_lock_key("a").0, COLUMN_PAUSE_LOCK_CLASS);
    }

    /// One function takes the column-pause lock, and one the version-fence
    /// gate, so a new call site can't skip the order or the timeout
    /// handling. Any `pg_advisory_xact_lock` in `src` outside their file
    /// fails this, except the test-only gates (`staging::interleave` and a gate
    /// function in `client.rs`'s tests), which hold a lock key of the test's
    /// choosing and never the pause lock's.
    #[test]
    fn only_the_helper_takes_the_column_pause_lock() {
        const ALLOWED: [&str; 3] = ["locks.rs", "client.rs", "staging/interleave.rs"];
        fn visit(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
            for entry in std::fs::read_dir(dir).expect("read src") {
                let path = entry.expect("dir entry").path();
                if path.is_dir() {
                    visit(&path, out);
                } else if path.extension().is_some_and(|ext| ext == "rs") {
                    out.push(path);
                }
            }
        }
        let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
        let mut files = Vec::new();
        visit(&src, &mut files);
        assert!(files.len() > 50, "the walk found the sources");
        let offenders: Vec<String> = files
            .iter()
            .filter_map(|path| {
                let rel = path.strip_prefix(&src).expect("under src");
                let rel = rel.to_string_lossy().replace('\\', "/");
                if ALLOWED.contains(&rel.as_str()) {
                    return None;
                }
                let text = std::fs::read_to_string(path).expect("read a source");
                text.contains("pg_advisory_xact_lock").then_some(rel)
            })
            .collect();
        assert!(
            offenders.is_empty(),
            "take the column-pause lock and the version-fence gate through their locks.rs helpers: {offenders:?}"
        );
    }

    /// A `NOWAIT` refusal that reaches a caller raw is the same retryable
    /// `timeout` a lock timeout is, and its hint doesn't claim a timeout ran
    /// out: no wait happened.
    #[tokio::test]
    async fn a_raw_nowait_refusal_is_a_retryable_timeout_that_names_no_lock_timeout() {
        let err = crate::defs::CatalogError::Db(lock_not_available().await);
        assert_eq!(err.code(), crate::error_code::ErrorCode::Timeout);
        let message = err.to_string();
        assert!(
            message.contains("retry once that transaction ends"),
            "{message}"
        );
        assert!(!message.contains("timeout"), "{message}");
    }

    /// A chunk's gate (by definition id) is the gate a bump of its source
    /// takes, and no other table's.
    #[tokio::test]
    async fn a_definitions_fence_gate_is_its_sources() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut holder = db.pool.get().await.expect("connect");
        let mut bumper = db.pool.get().await.expect("connect");
        holder
            .batch_execute(
                "insert into source_table_versions (source_table, version) \
                 values ('public.s', 1), ('public.u', 1); \
                 insert into transform_definitions \
                 (target_table, source_table, source_version, definition_text, status) \
                 values ('public.t', 'public.s', 1, 'TRANSFORM t FROM s SELECT a AS a', 'live')",
            )
            .await
            .expect("seed");
        let id: i64 = holder
            .query_one(
                "select id from transform_definitions where target_table = 'public.t'",
                &[],
            )
            .await
            .expect("id")
            .get(0);
        let hold = holder.transaction().await.expect("begin");
        gate_definition_version_fence(&*hold, id)
            .await
            .expect("share the gate");
        let bump = bumper.transaction().await.expect("begin");
        bump.batch_execute("set local lock_timeout = '100ms'")
            .await
            .expect("narrow");
        gate_version_fences(&*bump, &["public.u"], FenceGate::Exclusive)
            .await
            .expect("another table's gate is free");
        let err = gate_version_fences(&*bump, &["public.s"], FenceGate::Exclusive)
            .await
            .expect_err("the source's gate is held");
        assert!(is_lock_not_available(&err), "{err:?}");
    }

    /// Two names whose hashes collide share a gate, which costs only
    /// waiting. Names `a < b < c` with `a`'s and `c`'s gate shared: a bump
    /// of `b` and `c` queues on `b`'s gate behind a reader, and a reader of
    /// `a` and `b` arrives behind it. In name order the bump would take
    /// `b`'s gate and then wait on `c`'s, which the reader holds as `a`'s
    /// while it waits on `b`'s: a deadlock (`40P01`). In key order both
    /// finish once the first reader commits.
    #[tokio::test]
    async fn colliding_gates_cost_only_waiting() {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let raw = db.pool.get().await.expect("connect");
        let row = raw
            .query_one(
                "select min(n collate \"C\"), max(n collate \"C\") \
                 from (select 'f' || i as n from generate_series(1, 300000) i) s \
                 group by hashtext(n) having count(*) = 2 limit 1",
                &[],
            )
            .await
            .expect("find two names whose hashes collide");
        let (a, c): (String, String) = (row.get(0), row.get(1));
        let b = format!("{a}0");
        assert!(a.as_str() < b.as_str() && b.as_str() < c.as_str());
        let distinct: bool = raw
            .query_one("select hashtext($1) <> hashtext($2)", &[&a, &b])
            .await
            .expect("hash")
            .get(0);
        assert!(distinct, "{b} has a gate of its own");

        let blocked = async |pid: i32| {
            for _ in 0..500 {
                let blockers: Vec<i32> = raw
                    .query_one("select pg_blocking_pids($1)", &[&pid])
                    .await
                    .expect("read pg_blocking_pids")
                    .get(0);
                if !blockers.is_empty() {
                    return;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            panic!("session {pid} never queued on a gate");
        };
        let session = async |tables: Vec<String>, mode: FenceGate| {
            let mut client = db.pool.get().await.expect("connect");
            let pid: i32 = client
                .query_one("select pg_backend_pid()", &[])
                .await
                .expect("pid")
                .get(0);
            let task = tokio::spawn(async move {
                let txn = client.transaction().await?;
                let names: Vec<&str> = tables.iter().map(String::as_str).collect();
                gate_version_fences(&*txn, &names, mode).await?;
                txn.commit().await
            });
            (pid, task)
        };

        let mut holder = db.pool.get().await.expect("connect");
        let hold = holder.transaction().await.expect("begin");
        gate_version_fences(&*hold, &[b.as_str()], FenceGate::Shared)
            .await
            .expect("share b's gate");
        let (bump_pid, bump) = session(vec![b.clone(), c.clone()], FenceGate::Exclusive).await;
        blocked(bump_pid).await;
        let (read_pid, read) = session(vec![a.clone(), b.clone()], FenceGate::Shared).await;
        blocked(read_pid).await;
        hold.commit().await.expect("let the bump go");

        let bumped = bump.await.expect("join the bump");
        let read = read.await.expect("join the reader");
        assert!(bumped.is_ok(), "the bump: {bumped:?}");
        assert!(read.is_ok(), "the reader: {read:?}");
    }

    /// A real `55P03`, from a `NOWAIT` lock another session holds.
    async fn lock_not_available() -> tokio_postgres::Error {
        let cluster = testkit::TestCluster::start();
        let db = cluster.create_isolated_database().await;
        let mut holder = db.pool.get().await.expect("connect");
        let mut waiter = db.pool.get().await.expect("connect");
        holder
            .batch_execute("create table held (id int)")
            .await
            .expect("create");
        let hold = holder.transaction().await.expect("begin");
        hold.batch_execute("lock table held in access exclusive mode")
            .await
            .expect("hold");
        let attempt = waiter.transaction().await.expect("begin");
        let err = attempt
            .batch_execute("lock table held in access exclusive mode nowait")
            .await
            .expect_err("held");
        assert!(is_lock_not_available(&err));
        err
    }
}
