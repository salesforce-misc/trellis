//! The manual backend (design doc §4 "Two runtimes, one oracle"):
//! harness-driven, lockstep apply -> quiesce -> compare, driven by the
//! harness rather than a real subprocess-supervised deployment (that's what
//! "manual" names — the harness itself polls `quiesce()` rather than the
//! engine notifying it — *not* how many application workers the underlying
//! [`EngineClient`] runs). Drives the real engine as far as its current
//! 1-1/numeric-`+` subset allows — a real [`EngineClient`] (one staging
//! worker, one *or more* application workers — see
//! [`ManualBackend::connect_with_workers`]/[`ManualBackend::connect_with_options`])
//! against a real, already-migrated Postgres
//! database, reached only over raw source DML (never an application-level
//! notify API), matching the production ingestion path
//! (`docs/data-flow.md#capture-by-triggers`).
//!
//! **The concurrent runtime is this same type, started with more than one
//! application worker** — there is no separate `ConcurrentBackend`. Nothing
//! in `ManualBackend` (DDL rendering, DML rendering, `quiesce`, `snapshot`)
//! assumes a single worker; the worker count only sets `application_threads`
//! in [`Backend::install`]. A parameterized constructor shares the rendering
//! logic and keeps exactly one implementation of the seam's DDL/DML/read-back
//! logic. See `generative/tests/concurrent_convergence.rs` for the tests that
//! drive it.
//!
//! The DDL/DML/read-back rendering logic
//! (`render_definition`/`render_expr`/`create_source_table`/`apply_op`/
//! `read_table`/`read_aggregate_table`, none of which cares whether the
//! engine driving the ring is in-process or a real subprocess) lives in
//! [`super::sql`], shared with [`super::SubprocessBackend`], whose engine is
//! a subprocess `testkit::CrashGuard` can `SIGKILL` mid-drain. What differs
//! between `ManualBackend` and `SubprocessBackend` is *only* how the engine
//! itself is started, stopped, and restarted — never the DDL/DML/read-back
//! shape, so there is exactly one implementation of the seam's rendering
//! logic.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use tokio_postgres::NoTls;
use trellis::dev::clock::EngineClock;
use trellis::dev::defs::ast::{KeySpace, TransformDef, ValueType};
use trellis::dev::defs::{
    CatalogError, DdlError, install_definition, qualified_target_table, source_primary_key,
};
use trellis::dev::pool::Pool;
use trellis::dev::staging::{
    StagingError, has_pending as staging_has_pending, retire_drained_segments,
    seal_if_active_nonempty, seal_phase1, seal_phase2,
};
use trellis::{Client as EngineClient, ClientError, ClientOptions, Config};

use super::ring_wait::{ProgressDeadline, QuiesceBudget};
use super::roles::{Roles, connect_app};
use super::sql::{self, quote_ident};
use super::{DefinitionState, Snapshot};
use crate::model::{
    BurstAction, Column, CounterLimit, FieldEdit, NoiseAction, NoiseEvent, NoiseEventKind, Op,
    Program, Table,
};

/// How long [`ManualBackend::quiesce`] waits without the ring making any
/// progress before giving up, and the bound on this backend's other waits.
/// Generous: this backend targets correctness, not latency, and a genuinely
/// stuck pipeline is exactly what should time out loudly rather than hang
/// the test suite forever.
const QUIESCE_TIMEOUT: Duration = Duration::from_secs(30);

/// `ManualBackend::quiesce`'s budget: [`QUIESCE_TIMEOUT`] without progress,
/// restarted whenever the ring's drain state moves, and three minutes in
/// all. A drain whose pages stall at a commit-time pause point while holding
/// the `segments` row lock converges in about the sum of its stalls, which
/// can run past a fixed 30 s while every page still commits
/// (`sql::quiesce`).
const QUIESCE_BUDGET: QuiesceBudget = QuiesceBudget {
    no_progress: QUIESCE_TIMEOUT,
    cap: Duration::from_secs(180),
};

/// The reclaim TTL a run that stops Postgres under a running engine gives
/// its engine clients ([`ManualBackend::set_reclaim_ttl`]).
///
/// A server stop can strand a claim. A worker that claimed a
/// build job or a segment just before the stop loses its connection before
/// it can run the work or give the claim back, so the claim stays in the
/// catalog under a worker that isn't running it. The engine's stale-claim
/// sweep frees it once it is a reclaim TTL old. A cold copy carries the same
/// claim into the restored cluster, where its worker doesn't exist at all.
/// At the engine's default TTL (30 s, the same as [`QUIESCE_TIMEOUT`]),
/// the quiesce after the stop timed out on that recovery about half the time.
/// This TTL keeps the recovery well inside the quiesce's budget.
pub const SERVER_STOP_RECLAIM_TTL: Duration = Duration::from_secs(10);

// The sweep frees a stranded claim within a TTL plus one maintenance tick
// (300 ms by default), and the quiesce needs time left after that to
// finish the work. A third of the budget leaves twenty seconds.
const _: () = assert!(SERVER_STOP_RECLAIM_TTL.as_secs() * 3 <= QUIESCE_TIMEOUT.as_secs());

/// A maintenance interval ([`ManualBackend::connect_with_options`]) for a
/// pin that does all sealing itself, with
/// [`ManualBackend::force_seal_active_segment`] and
/// [`ManualBackend::quiesce_forcing_seals`]. The engine's
/// start-up capture pass, and the loop's first tick right after it, still
/// run when the engine client starts, so the definitions
/// [`Backend::install`](super::Backend::install) registered before starting
/// it go live as long as those two passes are enough. The next tick is an
/// hour away, past any test. Nothing orders that first tick's seal step
/// against what the caller does after `install`, though (it usually runs
/// within a millisecond of start-up), so a pin that must have no engine seal
/// between two of its own checks that the two sealed segments are
/// consecutive.
///
/// The tick's other jobs don't run after that first one either: retirement
/// (both seal helpers retire on `RingFull` themselves), stuck-seal recovery
/// (every seal here runs both phases at once, so none sticks), reclaiming
/// stale claims (no worker dies), and further reconcile passes. A pin that
/// needs any of those keeps a real interval.
pub const SEAL_ON_DEMAND_INTERVAL: Duration = Duration::from_secs(3600);

/// How long [`ManualBackend::restart`] waits for the old client's
/// staging-worker singleton to read free before starting the replacement.
const PRODUCER_RELEASE_TIMEOUT: Duration = Duration::from_secs(10);

/// Waits, bounded by [`PRODUCER_RELEASE_TIMEOUT`], until no session holds this
/// instance's staging-worker singleton.
///
/// `trellis::Client::shutdown` tears this process's connection down, but the
/// Postgres backend serving it releases the advisory lock only once it is
/// scheduled to read the closed socket, which under heavy CPU contention can
/// trail by tens of milliseconds. A replacement that asks for the lock first
/// would come up as a standby and poll for it every few seconds; waiting here
/// makes the release happen before the replacement's acquire. A lock still
/// held at the timeout (a genuinely live second producer) is left to the
/// replacement, which stands by.
async fn wait_for_producer_release(config: &Config) -> Result<(), ManualBackendError> {
    let pool = trellis::dev::pool::Pool::new(config)?;
    let deadline = tokio::time::Instant::now() + PRODUCER_RELEASE_TIMEOUT;
    while super::singleton_held::<ManualBackendError>(&pool, config.schema()).await?
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    Ok(())
}

/// How long [`ManualBackend::restart`] and [`ManualBackend::stop_engine`]
/// wait for the outgoing engine client's `shutdown`, which joins its thread
/// and has no limit of its own. A clean shutdown takes milliseconds; a
/// stalled one fails the case with [`ManualBackendError::ShutdownTimeout`]
/// instead of hanging the property.
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(60);

/// Shuts `client` down, bounded by [`SHUTDOWN_TIMEOUT`]. On a timeout the
/// client's thread is left behind (it can't be cancelled) and the error
/// carries [`activity_summary`] of `config`'s database.
async fn shutdown_within_timeout(
    what: &'static str,
    config: &Config,
    client: EngineClient,
) -> Result<(), ManualBackendError> {
    let started = tokio::time::Instant::now();
    match on_own_thread_within(SHUTDOWN_TIMEOUT, client.shutdown()).await {
        Some(result) => Ok(result?),
        None => Err(ManualBackendError::ShutdownTimeout {
            what,
            waited: started.elapsed(),
            activity: activity_summary(config).await,
        }),
    }
}

/// Runs `future` on a thread and runtime of its own, waiting at most `limit`
/// for its output: `None` on a timeout, leaving that thread behind.
///
/// Not a `tokio::time::timeout` on the caller's runtime: `Client::shutdown`
/// joins its thread through `spawn_blocking`, and dropping a runtime waits
/// with no limit for its blocking tasks. The properties keep one runtime per
/// test thread, dropped when the thread exits after a failure, so a join
/// left on it would hang the test before the failure was reported (#1641).
async fn on_own_thread_within<T: Send + 'static>(
    limit: Duration,
    future: impl std::future::Future<Output = T> + Send + 'static,
) -> Option<T> {
    let (tx, rx) = tokio::sync::oneshot::channel();
    std::thread::Builder::new()
        .name("generative-bounded-call".to_string())
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("build a runtime for a bounded call");
            let _ = tx.send(runtime.block_on(future));
        })
        .expect("spawn a thread for a bounded call");
    match tokio::time::timeout(limit, rx).await {
        Ok(Ok(output)) => Some(output),
        Ok(Err(_)) => panic!("a bounded call's thread panicked"),
        Err(_) => None,
    }
}

/// One line per other session on `config`'s database: its state, wait event,
/// how long its transaction and statement have run, and the statement's
/// start. On a fresh connection, bounded at 10 s; a failure to read it is
/// reported in its place. For timeout errors, so the next stall names what
/// each session was waiting on.
pub async fn activity_summary(config: &Config) -> String {
    let read = async {
        let (client, connection) = tokio_postgres::connect(config.dsn(), NoTls).await?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok::<_, tokio_postgres::Error>(activity_summary_on(&client).await)
    };
    match tokio::time::timeout(Duration::from_secs(10), read).await {
        Ok(Ok(summary)) => summary,
        Ok(Err(err)) => format!("(couldn't connect to read pg_stat_activity: {err})"),
        Err(_) => "(reading pg_stat_activity timed out)".to_string(),
    }
}

/// [`activity_summary`] on a session the caller already holds.
pub async fn activity_summary_on(client: &tokio_postgres::Client) -> String {
    let rows = client
        .query(
            "select pid, coalesce(state, ''), coalesce(wait_event_type, ''), \
                    coalesce(wait_event, ''), \
                    coalesce(extract(epoch from now() - xact_start)::float8, -1), \
                    coalesce(extract(epoch from now() - query_start)::float8, -1), \
                    left(regexp_replace(coalesce(query, ''), '\\s+', ' ', 'g'), 200) \
             from pg_stat_activity \
             where datname = current_database() and pid <> pg_backend_pid() \
             order by query_start",
            &[],
        )
        .await;
    match rows {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                format!(
                    "pid {} {} wait={}/{} xact={:.1}s query={:.1}s: {}",
                    row.get::<_, i32>(0),
                    row.get::<_, String>(1),
                    row.get::<_, String>(2),
                    row.get::<_, String>(3),
                    row.get::<_, f64>(4),
                    row.get::<_, f64>(5),
                    row.get::<_, String>(6),
                )
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Err(err) => format!("(couldn't read pg_stat_activity: {err})"),
    }
}

/// Opens the backend's own raw session: `search_path` pinned to the instance
/// schema, and the text-output settings `sql::read_table` relies on.
async fn connect_raw(config: &Config) -> Result<tokio_postgres::Client, tokio_postgres::Error> {
    let (raw, connection) = tokio_postgres::connect(config.dsn(), NoTls).await?;
    tokio::spawn(async move {
        let _ = connection.await;
    });
    // The engine's pool pins how `timestamptz` and `interval` print
    // (`trellis::pool`'s deterministic text output) and the oracle reads
    // through it, so a snapshot read here pins them the same way.
    raw.batch_execute(&format!(
        "set search_path to {}, public; set datestyle to 'ISO, YMD'; set bytea_output to 'hex'; \
         set timezone to 'UTC'; set intervalstyle to 'postgres'",
        config.schema()
    ))
    .await?;
    Ok(raw)
}

/// Failure modes across the manual backend's lifecycle. Composes the
/// engine's own error types via `From` rather than re-wrapping their
/// messages, matching `trellis::ClientError`'s own convention.
#[derive(Debug)]
pub enum ManualBackendError {
    /// An op named a table [`ManualBackend::install`] was never given.
    UnknownTable {
        table: String,
    },
    /// [`ManualBackend::connect`] was given no explicitly-named connection
    /// target. Design doc §6: refuse to run against a database the run did
    /// not name, so this stays enforced if a "point at an existing cluster"
    /// mode is ever added.
    UnnamedTarget,
    /// [`ManualBackend::restart`] was called before [`ManualBackend::install`]
    /// ever started a primary engine client — nothing to restart. A generator
    /// bug (`restart_after_ops` is only ever
    /// nonzero on a program that also has at least one table, so `install`
    /// always starts a client before any restart point is reached), not a
    /// condition a caller should need to handle gracefully.
    NoClientStarted,
    /// An engine client's `shutdown` didn't return within
    /// [`SHUTDOWN_TIMEOUT`]: `what` names the call, and `activity` is the
    /// database's `pg_stat_activity` at the timeout (what each of the
    /// client's sessions was running), for diagnosing the stall.
    ShutdownTimeout {
        what: &'static str,
        waited: Duration,
        activity: String,
    },
    /// [`ManualBackend::quiesce`] waited [`QUIESCE_TIMEOUT`] for every
    /// installed definition to reach a terminal backfill outcome (`live` or
    /// `quarantined`) and at least one never did — `unsettled` names every
    /// target table still short of that. Distinct from
    /// [`StagingError::ConvergenceTimeout`] (surfaced as
    /// [`ManualBackendError::Staging`]): that one covers the ring's own CDC
    /// convergence, this one covers a definition's build chunks, which the
    /// ring has no visibility into at all (ADR-0002).
    DefinitionSettleTimeout {
        unsettled: Vec<String>,
        waited: Duration,
    },
    /// `quiesce` gave up waiting for these partitioned sources' maintenance
    /// to be recorded and corrected (ADR-0017; see `sql::quiesce`).
    PartitionSettleTimeout {
        unsettled: Vec<String>,
        waited: Duration,
    },
    /// A drain page failed `ring_wait::MAX_DRAIN_ATTEMPTS` times in a
    /// row with no commit and is still failing (#2185 6c): the engine
    /// retries without bound. `holdups` names each such page.
    RetriesUnbounded {
        holdups: String,
    },
    /// A `DROP TRANSFORM` returned and left its target table behind, which
    /// it drops (`docs/transforms.md`).
    DroppedTargetRemains {
        target: String,
    },
    /// A statement sent through the `Trellis` facade (the
    /// operator's `RESUME TRANSFORM`) failed.
    Facade(trellis::TrellisError),
    Config(trellis::Error),
    Client(ClientError),
    Catalog(CatalogError),
    Ddl(DdlError),
    Staging(StagingError),
    Db(tokio_postgres::Error),
}

impl From<trellis::TrellisError> for ManualBackendError {
    fn from(err: trellis::TrellisError) -> Self {
        ManualBackendError::Facade(err)
    }
}

impl From<trellis::Error> for ManualBackendError {
    fn from(err: trellis::Error) -> Self {
        ManualBackendError::Config(err)
    }
}

impl From<ClientError> for ManualBackendError {
    fn from(err: ClientError) -> Self {
        ManualBackendError::Client(err)
    }
}

impl From<CatalogError> for ManualBackendError {
    fn from(err: CatalogError) -> Self {
        ManualBackendError::Catalog(err)
    }
}

impl From<DdlError> for ManualBackendError {
    fn from(err: DdlError) -> Self {
        ManualBackendError::Ddl(err)
    }
}

impl From<StagingError> for ManualBackendError {
    fn from(err: StagingError) -> Self {
        ManualBackendError::Staging(err)
    }
}

impl From<tokio_postgres::Error> for ManualBackendError {
    fn from(err: tokio_postgres::Error) -> Self {
        ManualBackendError::Db(err)
    }
}

impl From<sql::QuiesceError> for ManualBackendError {
    fn from(err: sql::QuiesceError) -> Self {
        match err {
            sql::QuiesceError::Db(err) => ManualBackendError::Db(err),
            sql::QuiesceError::Staging(err) => ManualBackendError::Staging(err),
            sql::QuiesceError::DefinitionsUnsettled { unsettled, waited } => {
                ManualBackendError::DefinitionSettleTimeout { unsettled, waited }
            }
            sql::QuiesceError::PartitionsUnsettled { unsettled, waited } => {
                ManualBackendError::PartitionSettleTimeout { unsettled, waited }
            }
            sql::QuiesceError::RetriesUnbounded { holdups } => {
                ManualBackendError::RetriesUnbounded { holdups }
            }
        }
    }
}

/// Renders one [`NoiseAction`] to the SQL text [`ManualBackend::fire_noise_event`]
/// runs directly — the noise-table analog of [`render_definition`]/
/// [`render_expr`], but for plain DDL/DML rather than a `TRANSFORM`
/// definition. `Insert`/`Update` target `table.columns[1]` by name (falling
/// back to the pk column if `table` is somehow columnless) — the one non-pk
/// column every noise table `crate::generate::noise_table` builds gives it —
/// so this works for any single-extra-column noise table shape without
/// needing to know that column's name in advance.
fn render_noise_action(table: &Table, action: &NoiseAction) -> String {
    let value_col = table
        .columns
        .get(1)
        .map(|c| c.name.as_str())
        .unwrap_or(&table.pk_col);
    match action {
        NoiseAction::Insert { pk, value } => format!(
            "insert into {} ({}, {}) values ({pk}, {})",
            quote_ident(&table.name),
            quote_ident(&table.pk_col),
            quote_ident(value_col),
            noise_sql_literal(value),
        ),
        NoiseAction::Update { pk, value } => format!(
            "update {} set {} = {} where {} = {pk}",
            quote_ident(&table.name),
            quote_ident(value_col),
            noise_sql_literal(value),
            quote_ident(&table.pk_col),
        ),
        NoiseAction::Delete { pk } => format!(
            "delete from {} where {} = {pk}",
            quote_ident(&table.name),
            quote_ident(&table.pk_col),
        ),
        NoiseAction::AddColumn { name, value_type } => format!(
            "alter table {} add column {} {}",
            quote_ident(&table.name),
            quote_ident(name),
            sql::pg_type_name(*value_type),
        ),
        NoiseAction::DropColumn { name } => format!(
            "alter table {} drop column {}",
            quote_ident(&table.name),
            quote_ident(name),
        ),
    }
}

/// A SQL literal for a noise [`NoiseAction`] value: `NULL`, or a
/// single-quoted, escaped text literal. Used unconditionally regardless of
/// the target column's declared type: an untyped string literal in an
/// `INSERT`/`UPDATE`'s value position is coerced to whatever the target
/// column's real type is (standard Postgres literal-type inference), so this
/// needs no type dispatch of its own the way [`sql::Assignment`]'s real-op
/// rendering does with its explicit `::text::<type>` casts.
fn noise_sql_literal(value: &Option<String>) -> String {
    match value {
        None => "NULL".to_string(),
        Some(text) => format!("'{}'", text.replace('\'', "''")),
    }
}

/// Where a [`ManualBackend`] keeps the source tables of the programs it
/// installs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SourceTables {
    /// Created unqualified, through the application's `search_path`: in
    /// `public` when the application has a role of its own
    /// ([`super::Roles`]), else in the instance's own catalog schema, which
    /// is first on the backend's `search_path`. The instance's own writes
    /// are the only ones the table sees, which is what every
    /// single-instance run wants.
    #[default]
    Own,
    /// In `public`, created by this backend. Several instances can read a
    /// table there, each through its own `search_path`, and the program that
    /// owns the writes is the one this backend installs.
    SharedCreate,
    /// Already in `public`, because another backend created it or because it
    /// is another instance's transform target. [`Backend::install`] only
    /// registers it, so the backend can snapshot it and apply ops to it.
    SharedExisting,
}

/// What one definition reports about its held keys
/// ([`ManualBackend::held_key_report`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HeldKeyReport {
    /// Its status, as `Trellis::status` spells it (`live`, `quarantined`).
    pub status: String,
    /// `held_keys.count`, 0 when `held_keys` is unset.
    pub count: u64,
    /// Every key `sample_quarantined` lists, as the text it reports.
    pub keys: std::collections::BTreeSet<String>,
    /// The source table of every key it lists, as it names them.
    pub tables: std::collections::BTreeSet<String>,
}

/// The manual backend. Owns a raw connection (DDL, DML, watermark reads,
/// snapshot reads) and, once [`ManualBackend::install`] has run, a live
/// [`EngineClient`] draining sealed batches into every installed
/// definition's target table.
pub struct ManualBackend {
    pool: Pool,
    raw: tokio_postgres::Client,
    /// Who runs what (`super::roles`): `raw` and every engine connection
    /// log in as `roles.trellis`.
    roles: Roles,
    /// The application's own session, when [`Self::roles`] gives it a role
    /// of its own: source DDL, every op's writes and [`Self::execute_raw`].
    /// `None` runs them on `raw`.
    app: Option<tokio_postgres::Client>,
    engine_client: Option<EngineClient>,
    /// The options the primary `engine_client` was started with — remembered
    /// so [`ManualBackend::restart`] can start a
    /// fresh client against the exact same target rather than needing the
    /// caller to hand the options back in.
    client_options: Option<ClientOptions>,
    /// Additional application-worker-only clients started by
    /// [`ManualBackend::scale_out`]. Kept alive for
    /// the backend's own lifetime (dropped, and so best-effort-signalled to
    /// stop, only when `self` is) — nothing here ever reads back out of this
    /// list, it exists purely so these clients keep running and aren't
    /// dropped the instant `scale_out` returns.
    scale_out_clients: Vec<EngineClient>,
    tables: HashMap<String, Table>,
    /// The name each table in it now has where it no longer has its own
    /// ([`Self::relocate_table`]).
    relocated: HashMap<String, String>,
    defs: Vec<TransformDef>,
    /// How many application-worker tasks [`Backend::install`] starts the
    /// underlying [`EngineClient`] with. `1` for
    /// a single-worker caller (the default via
    /// [`ManualBackend::connect`]); `>1` is the concurrent runtime
    /// `generative/tests/concurrent_convergence.rs` drives.
    application_threads: usize,
    /// How often the underlying `EngineClient`'s maintenance loop
    /// (seal/recover/reclaim) ticks — see [`ClientOptions::maintenance_interval`].
    /// Left at the engine's own default for every existing caller;
    /// overridable via [`ManualBackend::connect_with_options`] so a
    /// hand-built pin can widen it comfortably past how long a large burst of
    /// raw DML takes to apply, guaranteeing every row of that burst lands in
    /// the *same* sealed batch instead of splitting across an arbitrary
    /// number of 300ms-apart maintenance ticks (see the hand-built
    /// "genuinely exceeds `MIN_ROWS_TO_SPLIT`" pin in
    /// `generative/tests/concurrent_convergence.rs`).
    maintenance_interval: Duration,
    /// The rows per Re-derive build chunk the engine client plans
    /// ([`ClientOptions::build_chunk_rows`]), when a caller sets one with
    /// [`ManualBackend::set_build_chunk_rows`]; the engine's default
    /// otherwise.
    build_chunk_rows: Option<i64>,
    /// How often the engine client's maintenance loop runs its reconcile
    /// pass ([`ClientOptions::reconcile_interval`]), when a caller sets one
    /// with [`ManualBackend::set_reconcile_interval`]; the engine's default
    /// otherwise.
    reconcile_interval: Option<Duration>,
    /// How often the engine client's housekeeping runs
    /// ([`ClientOptions::housekeeping_interval`]), when a caller sets one
    /// with [`ManualBackend::set_housekeeping_interval`]; the engine's
    /// default otherwise.
    housekeeping_interval: Option<Duration>,
    /// The most folded records one drain holds
    /// ([`ClientOptions::drain_batch_cap`]), when a caller sets one with
    /// [`ManualBackend::set_drain_batch_cap`]; the engine's default
    /// otherwise.
    drain_batch_cap: Option<usize>,
    /// The reclaim TTL the engine client is started with
    /// ([`ClientOptions::reclaim_ttl`]), when a caller sets one with
    /// [`ManualBackend::set_reclaim_ttl`]; the engine's default otherwise.
    reclaim_ttl: Option<Duration>,
    /// The steppable clock every engine client this backend starts runs on
    /// (`trellis::dev::clock`), when a caller sets one with
    /// [`ManualBackend::set_engine_clock`]; real time otherwise.
    engine_clock: Option<EngineClock>,
    /// Whether [`Backend::quiesce`](super::Backend::quiesce) retires drained
    /// segments while it waits ([`ManualBackend::set_retire_during_quiesce`]).
    retire_during_quiesce: bool,
    /// The schema this backend's transform *target* tables are created
    /// under (`trellis::Config::target_schema`,
    /// `docs/instance-identity.md`): two instances sharing one
    /// database must not both write their targets into `public`, where two
    /// independently-generated programs' identically-named target tables
    /// would collide for reasons that have nothing to do with instance
    /// isolation.
    target_schema: String,
    /// Whether the first [`Backend::install`] draws [`Self::target_schema`]
    /// between `public` and [`super::TARGETS_SCHEMA`]: a backend connected
    /// as a provisioned case's roles to the default target schema.
    draw_target_schema: bool,
    /// Where [`Backend::install`] puts a program's source tables.
    source_tables: SourceTables,
    /// The schema of the application's own sources ([`SourceTables::Own`]
    /// only), when it isn't left to the application session's `search_path`:
    /// definitions and snapshot reads name it, so two instances can keep
    /// same-named sources apart.
    source_schema: Option<String>,
    /// The resolved [`Config`] this backend's [`Pool`] and every
    /// [`EngineClient`] it starts are built from — carrying
    /// the instance schema and [`Self::target_schema`]. Kept whole
    /// rather than rebuilt at each use so the engine client, the oracle's
    /// pool, and this backend's own raw connection provably share one
    /// instance identity.
    config: Config,
    /// The public [`trellis::Trellis`] facade [`super::ConcurrentBackend::act`]
    /// takes operator actions through, connected on first use. It runs no
    /// background work of its own.
    operator: Option<trellis::Trellis>,
    /// Whether [`super::ConcurrentBackend::strict_audit`] runs; see
    /// [`ManualBackend::set_strict_audit`].
    strict_audit: bool,
    /// How many targets [`super::ConcurrentBackend::strict_audit`] found
    /// clean, so a test can tell an audit that ran from one that skipped
    /// every target.
    strict_audits_converged: usize,
    held_keys: sql::HeldKeys,
    /// The application wiring [`Backend::install`](super::Backend::install)
    /// puts on the tables it creates (#2181).
    wiring: Vec<crate::model::Wiring>,
}

impl ManualBackend {
    /// Connects to `dsn` — an already-migrated Trellis database (see
    /// `testkit::TestCluster::create_isolated_database`) — but installs
    /// nothing yet. One application worker, the engine's default maintenance
    /// cadence — see [`ManualBackend::connect_with_options`] for a backend
    /// that can widen either.
    ///
    /// `dsn` must be given explicitly by the caller (never inferred from an
    /// environment default): design doc §6 wants every run to refuse an
    /// unnamed target, moot today since `testkit` always hands one over
    /// explicitly, but enforced so it stays moot if an external-cluster mode
    /// is ever added. The resolved target is printed so a run's connection
    /// is never silently ambiguous.
    pub async fn connect(dsn: impl Into<String>) -> Result<Self, ManualBackendError> {
        Self::connect_with_options(dsn, 1, None).await
    }

    /// [`ManualBackend::connect`], but with Trellis, the application and the
    /// operator each logging in as its own role (`super::roles`), as a
    /// [`super::CaseDatabase`] provisions them.
    pub async fn connect_as(roles: &Roles) -> Result<Self, ManualBackendError> {
        Self::connect_as_with_options(roles, 1, None).await
    }

    /// [`ManualBackend::connect_as`]'s general form, with
    /// [`ManualBackend::connect_with_options`]'s two knobs.
    pub async fn connect_as_with_options(
        roles: &Roles,
        application_threads: usize,
        maintenance_interval: Option<Duration>,
    ) -> Result<Self, ManualBackendError> {
        let mut backend = Self::connect_with_options(
            roles.trellis.clone(),
            application_threads,
            maintenance_interval,
        )
        .await?;
        backend.app = connect_app(roles, None).await?;
        backend.roles = roles.clone();
        backend.draw_target_schema = roles.separate_app() && backend.target_schema == "public";
        Ok(backend)
    }

    /// [`ManualBackend::connect_as`] for one of several instances sharing a
    /// database: Trellis in instance schema `schema` with targets in
    /// `target_schema`. With a `source_schema`, which must exist and be the
    /// application role's, the application's sources go there: its session
    /// has its `search_path` at it, and definitions and reads name it.
    /// Without one they go in `public`.
    pub async fn connect_as_instance(
        roles: &Roles,
        schema: &str,
        target_schema: &str,
        source_schema: Option<&str>,
    ) -> Result<Self, ManualBackendError> {
        let mut backend =
            Self::connect_with_instance(roles.trellis.clone(), schema, target_schema, 1, None)
                .await?;
        backend.source_schema = source_schema.map(str::to_string);
        backend.app = connect_app(roles, source_schema).await?;
        backend.roles = roles.clone();
        Ok(backend)
    }

    /// Moves the application's session to a login of `dsn`
    /// ([`super::Roles::writer`], say), or back to [`super::Roles::app`]
    /// for `None`: the application role changed mid-stream. A backend
    /// without a separate application role refuses.
    pub async fn write_as(&mut self, dsn: Option<&str>) -> Result<(), ManualBackendError> {
        assert!(
            self.roles.separate_app(),
            "write_as needs a backend connected with separate roles"
        );
        let dsn = dsn.unwrap_or(&self.roles.app).to_string();
        self.app = Some(super::roles::connect_app_as(&dsn, self.source_schema.as_deref()).await?);
        Ok(())
    }

    /// Who runs what.
    pub fn roles(&self) -> &Roles {
        &self.roles
    }

    /// One of the engine's own tables, `table`, schema-qualified.
    pub fn qualified_trellis_table(&self, table: &str) -> String {
        format!(
            "{}.{}",
            quote_ident(self.config.schema()),
            quote_ident(table)
        )
    }

    /// The schema this backend's targets are created in.
    pub fn target_schema(&self) -> &str {
        &self.target_schema
    }

    /// The first install's draw (`docs/recommendations.md`, "One Trellis
    /// role"): targets in [`super::TARGETS_SCHEMA`], which Trellis owns,
    /// for half the programs, by the program's digest so a seed replays
    /// it. A program with a definition reading another's target keeps
    /// `public`: its bare source names resolve there. The first of
    /// [`Backend::expect`] and [`Backend::install`] draws, so a runner
    /// installing in parts draws from every definition.
    fn draw_target_schema(&mut self, program: &Program) -> Result<(), ManualBackendError> {
        if !std::mem::take(&mut self.draw_target_schema) {
            return Ok(());
        }
        let chained = program
            .defs
            .iter()
            .any(|d| !program.tables.iter().any(|t| t.name == d.source));
        if chained || crate::generate::where_clause::digest(program) & 1 == 0 {
            return Ok(());
        }
        self.target_schema = super::TARGETS_SCHEMA.to_string();
        self.config = self
            .config
            .clone()
            .with_target_schema(self.target_schema.clone())?;
        self.pool = Pool::new(&self.config)?;
        Ok(())
    }

    /// Like [`ManualBackend::connect`], but starts the underlying
    /// [`EngineClient`] with `application_threads` app-worker tasks instead
    /// of a hardcoded `1` (the concurrent runtime —
    /// same `Backend` seam, same DDL/DML/quiesce/snapshot code, a real
    /// multi-worker pool underneath). The engine's default maintenance
    /// cadence is unchanged; see [`ManualBackend::connect_with_options`] if a
    /// caller also needs to widen that (e.g. to force a large hand-built
    /// burst into one sealed batch).
    pub async fn connect_with_workers(
        dsn: impl Into<String>,
        application_threads: usize,
    ) -> Result<Self, ManualBackendError> {
        Self::connect_with_options(dsn, application_threads, None).await
    }

    /// [`ManualBackend::connect`]'s general form: `application_threads`
    /// app-worker tasks, and — when `maintenance_interval` is `Some` — the
    /// underlying [`EngineClient`]'s maintenance-loop cadence overridden from
    /// [`ClientOptions`]'s own default (300ms). `None` keeps the engine's
    /// default, exactly like [`ManualBackend::connect`]/
    /// [`ManualBackend::connect_with_workers`].
    ///
    /// `dsn` must be given explicitly by the caller (never inferred from an
    /// environment default): design doc §6 wants every run to refuse an
    /// unnamed target, moot today since `testkit` always hands one over
    /// explicitly, but enforced so it stays moot if an external-cluster mode
    /// is ever added. The resolved target is printed so a run's connection
    /// is never silently ambiguous.
    pub async fn connect_with_options(
        dsn: impl Into<String>,
        application_threads: usize,
        maintenance_interval: Option<Duration>,
    ) -> Result<Self, ManualBackendError> {
        let dsn = dsn.into();
        // Resolved through the engine's own `Config::from_dsn` — i.e. from
        // `TRELLIS_SCHEMA`/`TRELLIS_TARGET_SCHEMA`, defaulting to
        // `DEFAULT_SCHEMA`/`DEFAULT_TARGET_SCHEMA` — so this constructor
        // follows the environment rather than hardcoding the
        // defaults and quietly ignoring an environment a caller set.
        let resolved = Config::from_dsn(dsn.clone())?;
        let (schema, target_schema) = (
            resolved.schema().to_string(),
            resolved.target_schema().to_string(),
        );
        Self::connect_with_instance(
            dsn,
            schema,
            target_schema,
            application_threads,
            maintenance_interval,
        )
        .await
    }

    /// [`ManualBackend::connect_with_options`]'s instance-aware general form:
    /// the same backend, but pinned to an explicitly-named
    /// Trellis **instance schema** and transform **target schema** rather
    /// than whatever `Config::from_dsn` resolves from the process's
    /// `TRELLIS_SCHEMA`/`TRELLIS_TARGET_SCHEMA` environment.
    ///
    /// This exists because the two-instance tests run *two* Trellis instances side by side
    /// inside one test process (see
    /// `generative/tests/two_instance_noise.rs`), and process-global
    /// environment variables structurally cannot give two in-process
    /// instances two different schemas. `docs/instance-identity.md`'s
    /// "several Trellis instances can coexist in one cluster — even one
    /// database — each isolated within its own schema" is exactly the
    /// topology this constructor makes reachable from the harness.
    ///
    /// The caller is responsible for the schemas existing and for `schema`
    /// having been migrated (`trellis::migrate` against a `Config` carrying
    /// the same schema) before connecting — this constructor only pins,
    /// it never creates.
    pub async fn connect_with_instance(
        dsn: impl Into<String>,
        schema: impl Into<String>,
        target_schema: impl Into<String>,
        application_threads: usize,
        maintenance_interval: Option<Duration>,
    ) -> Result<Self, ManualBackendError> {
        let dsn = dsn.into();
        let schema = schema.into();
        let target_schema = target_schema.into();
        if dsn.trim().is_empty() {
            return Err(ManualBackendError::UnnamedTarget);
        }
        println!(
            "generative: connecting ManualBackend to {dsn} (instance schema {schema:?}, target \
             schema {target_schema:?}, {application_threads} application worker(s))"
        );
        let config = Config::with_schema(dsn.clone(), schema.clone())?
            .with_target_schema(target_schema.clone())?;
        let pool = Pool::new(&config)?;

        let raw = connect_raw(&config).await?;

        Ok(Self {
            pool,
            raw,
            roles: Roles::single(dsn),
            app: None,
            engine_client: None,
            client_options: None,
            scale_out_clients: Vec::new(),
            tables: HashMap::new(),
            relocated: HashMap::new(),
            defs: Vec::new(),
            application_threads,
            maintenance_interval: maintenance_interval
                .unwrap_or_else(|| ClientOptions::default().maintenance_interval),
            build_chunk_rows: None,
            reconcile_interval: None,
            housekeeping_interval: None,
            drain_batch_cap: None,
            reclaim_ttl: None,
            engine_clock: None,
            retire_during_quiesce: false,
            strict_audit: false,
            strict_audits_converged: 0,
            target_schema,
            draw_target_schema: false,
            source_tables: SourceTables::Own,
            source_schema: None,
            config,
            operator: None,
            held_keys: sql::HeldKeys::Block,
            wiring: Vec::new(),
        })
    }

    /// Whether [`Backend::quiesce`](super::Backend::quiesce) settles past
    /// keys a definition holds in quarantine ([`sql::HeldKeys::Settle`]) or
    /// waits on them as every engine wait does ([`sql::HeldKeys::Block`],
    /// the default). Only a run that models held keys settles past them.
    pub fn set_held_keys(&mut self, held: sql::HeldKeys) {
        self.held_keys = held;
    }

    /// What `target`'s definition reports about its held keys, through the
    /// public facade a user reads: its status, `held_keys.count` from
    /// `Trellis::status`, and the keys `Trellis::sample_quarantined` lists.
    pub async fn held_key_report(
        &mut self,
        target: &str,
    ) -> Result<HeldKeyReport, ManualBackendError> {
        let operator = self.operator().await?;
        let status = operator.status(target).await?;
        let (status, count) = match status {
            Some(status) => (
                status.status.as_str().to_string(),
                status.held_keys.map_or(0, |held| held.count),
            ),
            None => ("<missing>".to_string(), 0),
        };
        let mut keys = std::collections::BTreeSet::new();
        let mut tables = std::collections::BTreeSet::new();
        let mut after = None;
        loop {
            let page = operator.sample_quarantined(target, after, 100).await?;
            let Some(last) = page.last() else { break };
            after = Some((last.src_table.clone(), last.key.clone()));
            for row in page {
                tables.insert(row.src_table);
                keys.insert(row.key);
            }
        }
        Ok(HeldKeyReport {
            status,
            count,
            keys,
            tables,
        })
    }

    /// The operator facade, connected on first use.
    async fn operator(&mut self) -> Result<&trellis::Trellis, ManualBackendError> {
        if self.operator.is_none() {
            self.operator = Some(
                trellis::Trellis::connect(self.config.clone(), trellis::TrellisOptions::default())
                    .await?,
            );
        }
        Ok(self.operator.as_ref().expect("connected just above"))
    }

    /// Sets the rows per Re-derive build chunk ([`ClientOptions::build_chunk_rows`])
    /// the engine client is started with. It takes effect at the first
    /// [`Backend::install`](super::Backend::install), which starts the
    /// client. The concurrent tier draws a few rows so that a build over its
    /// small hot table runs as many chunks, spread through the burst, the
    /// way a build over a large table does at the default size.
    pub fn set_build_chunk_rows(&mut self, rows: i64) {
        self.build_chunk_rows = Some(rows);
    }

    /// Turns on the `Strict` `self_check` of every installed target at each
    /// quiescence point of a concurrent run
    /// ([`super::ConcurrentBackend::strict_audit`]). Off by default: only
    /// the `JOIN` tier asks for it.
    pub fn set_strict_audit(&mut self, on: bool) {
        self.strict_audit = on;
    }

    /// How many targets the `Strict` audit has found clean so far
    /// ([`ManualBackend::set_strict_audit`]); a target it skipped as not
    /// `live` doesn't count.
    pub fn strict_audits_converged(&self) -> usize {
        self.strict_audits_converged
    }

    /// Sets how often the engine client's reconcile pass runs
    /// ([`ClientOptions::reconcile_interval`]), which is where a Re-derive
    /// build starts. Like [`ManualBackend::set_build_chunk_rows`], it takes
    /// effect at the first [`Backend::install`](super::Backend::install).
    pub fn set_reconcile_interval(&mut self, interval: Duration) {
        self.reconcile_interval = Some(interval);
    }

    /// Sets how often the engine client's housekeeping runs
    /// ([`ClientOptions::housekeeping_interval`]), which is where the
    /// zero-group and tombstone GC run. Like
    /// [`ManualBackend::set_build_chunk_rows`], it takes effect at the first
    /// [`Backend::install`](super::Backend::install).
    pub fn set_housekeeping_interval(&mut self, interval: Duration) {
        self.housekeeping_interval = Some(interval);
    }

    /// Sets the most folded records one drain holds
    /// ([`ClientOptions::drain_batch_cap`]), which also bounds how many
    /// sealed segments one drain coalesces. A small cap keeps a backlog of
    /// small segments from coalescing into one large page, so several
    /// workers' small pages run at once. Like
    /// [`ManualBackend::set_build_chunk_rows`], it takes effect at the first
    /// [`Backend::install`](super::Backend::install).
    pub fn set_drain_batch_cap(&mut self, cap: usize) {
        self.drain_batch_cap = Some(cap);
    }

    /// Sets how long a claim may sit unrefreshed before the engine takes it
    /// back ([`ClientOptions::reclaim_ttl`]), with claims refreshed every
    /// third of it ([`ClientOptions::heartbeat`]). A run that stops Postgres
    /// under the engine sets [`SERVER_STOP_RECLAIM_TTL`]. Like
    /// [`ManualBackend::set_build_chunk_rows`], it takes effect at the first
    /// [`Backend::install`](super::Backend::install), and
    /// [`ManualBackend::connect_to_restore`] carries it over.
    pub fn set_reclaim_ttl(&mut self, ttl: Duration) {
        self.reclaim_ttl = Some(ttl);
    }

    /// Runs every engine client started from now on on `clock`, so a step of
    /// it moves those engines' timers. Clients already running keep theirs.
    pub fn set_engine_clock(&mut self, clock: EngineClock) {
        self.engine_clock = Some(clock);
    }

    /// Starts an engine client on [`Self::engine_clock`], if one is set.
    fn start_client(&self, options: ClientOptions) -> Result<EngineClient, ClientError> {
        let _entered = self.engine_clock.as_ref().map(EngineClock::enter);
        EngineClient::start_with_config(self.config.clone(), options)
    }

    /// Makes [`Backend::quiesce`] retire drained segments
    /// (`retire_drained_segments`, the housekeeping pass's segment step)
    /// while it waits, on a session of its own.
    ///
    /// For a backend whose housekeeping is held off
    /// ([`ManualBackend::set_housekeeping_interval`] raised so the zero-group
    /// GC can't race a pin). Convergence counts a straggler row in a drained
    /// segment's slot as pending until the slot is retired, and with
    /// housekeeping off only a seal that hits `RingFull` retires; an idle
    /// seal reaches back one segment, so a straggler two or more behind an
    /// empty active segment would never clear (#2135). Only segments retire:
    /// tombstones and zero groups are left alone.
    pub fn set_retire_during_quiesce(&mut self, retire: bool) {
        self.retire_during_quiesce = retire;
    }

    /// Chooses where [`Backend::install`] puts the source tables.
    /// Call before installing. [`SourceTables::Own`] by default.
    pub fn set_source_tables(&mut self, source_tables: SourceTables) {
        self.source_tables = source_tables;
    }

    /// Stops reading `table`, which the database no longer has: a later
    /// [`Backend::snapshot`] leaves it out, and [`Backend::apply`] refuses an
    /// op naming it (another instance dropped the transform whose
    /// target this instance read as a source).
    pub fn forget_table(&mut self, table: &str) {
        self.tables.remove(table);
    }

    /// Stops reading `column` of `table`, which the table no longer has
    /// under that name (renamed away or dropped, #2184): a later
    /// [`Backend::snapshot`] reads the table without it.
    pub fn forget_column(&mut self, table: &str, column: &str) {
        if let Some(table) = self.tables.get_mut(table) {
            table.columns.retain(|c| c.name != column);
        }
    }

    /// Reads `table` under `name`, in the same schema, from now on: it was
    /// renamed away for good (#2184). A later [`Backend::snapshot`] reads
    /// it there and still reports it as `table`.
    pub fn relocate_table(&mut self, table: &str, name: &str) {
        self.relocated.insert(table.to_string(), name.to_string());
    }

    /// Runs `sql` (one or more statements) on the application's session:
    /// DDL the application makes as the tables' owner, or a `SET` its
    /// later writes run under.
    pub async fn execute_app(&self, sql: &str) -> Result<(), ManualBackendError> {
        Ok(self.app_session().batch_execute(sql).await?)
    }

    /// `PAUSE TRANSFORM <target>` and then `DROP TRANSFORM <target>` (the
    /// statement refuses a transform that isn't paused), through the public
    /// `Trellis` facade an operator would use, and forgets the definition
    /// here, so a later
    /// [`Backend::quiesce`] or [`Backend::snapshot`] no longer expects it.
    /// The facade removes the target table with it.
    pub async fn drop_transform(&mut self, target: &str) -> Result<(), ManualBackendError> {
        let facade =
            trellis::Trellis::connect(self.config.clone(), trellis::TrellisOptions::default())
                .await?;
        facade.apply(&format!("PAUSE TRANSFORM {target}")).await?;
        facade.apply(&format!("DROP TRANSFORM {target}")).await?;
        facade.shutdown().await?;
        self.defs.retain(|def| def.target != target);
        Ok(())
    }

    /// The highest `seg_seq` the drain audit has seen sealed, or `0` before
    /// any seal: a baseline for
    /// [`ManualBackend::audited_capture_segments`]. Needs
    /// [`super::ConcurrentBackend::start_drain_audit`] first.
    pub async fn latest_audited_seal(&self) -> Result<i64, ManualBackendError> {
        let row = self
            .raw
            .query_one(
                "select coalesce(max(seg_seq), 0) from generative_audit_sealed",
                &[],
            )
            .await?;
        Ok(row.get(0))
    }

    /// The segments sealed after `after_seg` whose slot held, when its fence
    /// was published, a change captured from `table`: a source write's ring
    /// row, not a drain's `Recompute`. The drain audit's seal
    /// trigger records them, so this reads where a change actually landed
    /// rather than which seal a caller forced, even once the segment has
    /// drained and retired. `table` is named as the backend's own connection
    /// resolves it. Needs [`super::ConcurrentBackend::start_drain_audit`]
    /// first.
    pub async fn audited_capture_segments(
        &self,
        table: &str,
        after_seg: i64,
    ) -> Result<Vec<i64>, ManualBackendError> {
        let rows = self
            .raw
            .query(
                "select distinct seg_seq from generative_audit_keys \
                 where seg_seq > $2 and op <> 'recompute' \
                   and to_regclass(src_table) = to_regclass($1) \
                 order by seg_seq",
                &[&table, &after_seg],
            )
            .await?;
        Ok(rows.iter().map(|row| row.get(0)).collect())
    }

    /// Diagnostic-only: the largest `bucket_count` across every segment sealed so far, straight
    /// from the engine's own `staging::claim` partition decision (`segments.bucket_count`,
    /// fixed at seal time from row count alone — see
    /// `staging::claim::MIN_ROWS_TO_SPLIT`/`SEG_BUCKETS`). `0` if no
    /// segment has sealed yet.
    ///
    /// This module is the one place the backend seam (its own doc comment)
    /// allows to know the `segments` table exists at all — everything outside
    /// it, including `generative/tests/concurrent_convergence.rs`'s hand-built
    /// "a big batch really gets split across workers" pin, reaches this fact
    /// only through this method, never by querying `segments` itself.
    pub async fn max_bucket_count(&self) -> Result<i64, ManualBackendError> {
        let row = self
            .raw
            .query_one(
                "select coalesce(max(bucket_count)::int8, 0) from segments",
                &[],
            )
            .await?;
        Ok(row.get(0))
    }

    /// How many group-basis hidden tables (`<instance schema>.agg_<id>`, one
    /// per definition maintained on the group basis) the
    /// instance has. A coverage floor compares this with the aggregate
    /// definitions it installed, so "every aggregate runs on the group basis"
    /// is checked against the catalog rather than assumed.
    pub async fn group_basis_table_count(&self) -> Result<i64, ManualBackendError> {
        let row = self
            .raw
            .query_one(
                "select count(*) from pg_class c join pg_namespace n on n.oid = c.relnamespace \
                 where n.nspname = $1 and c.relkind in ('r', 'p') and c.relname ~ '^agg_[0-9]+$'",
                &[&self.config.schema()],
            )
            .await?;
        Ok(row.get(0))
    }

    /// Whether anything committed so far is still sitting in the ring,
    /// un-drained: a thin wrapper around
    /// `trellis::dev::staging::has_pending`, exposed so a pin that seals by
    /// hand can confirm "the op I just committed is in the ring" before
    /// calling
    /// [`ManualBackend::force_seal_active_segment`] — sealing an empty (or
    /// stale) active segment would silently defeat the deterministic
    /// seal-boundary reproduction the caller is trying to build. A capture
    /// trigger stages a change in the writer's own transaction, so it
    /// is there at commit.
    ///
    /// Not a substitute for [`ManualBackend::quiesce`]: this only reports
    /// whether something is *staged*, not whether it has been
    /// applied/drained.
    pub async fn has_pending(&self) -> Result<bool, ManualBackendError> {
        Ok(staging_has_pending(&self.raw).await?)
    }

    /// Forces whatever is currently active in the ring to seal immediately,
    /// returning the sealed segment's `seg_seq`: a direct
    /// wrapper around `trellis::dev::staging::seal_phase1`/`seal_phase2`, the
    /// same two-phase seal the engine's own maintenance loop performs on its
    /// normal cadence. Sealing one change into its own segment, then a later
    /// change into a strictly later one, lands the two in different segments
    /// deterministically instead of hoping a maintenance tick's timing does
    /// it for you.
    ///
    /// Callers **must** first confirm the change they mean to seal is in
    /// the ring ([`ManualBackend::has_pending`]) — see that method's doc
    /// comment.
    ///
    /// `seal_phase1`'s three refusals (`RingFull`, `SealGateBlocked`,
    /// `Raced`) are backpressure the caller must retry through, not
    /// failures (see its doc comment), so this retries them the way the
    /// engine's own `seal_if_active_nonempty` does. On `RingFull` it runs a
    /// retirement pass first. Nothing else in this harness retires a
    /// drained slot: only the engine's maintenance tick does. Without that
    /// pass, whether the next slot is free depends on whether a tick
    /// happened to land between the slot's occupant becoming retirable and
    /// this call. If the ring is really full of undrained work (a
    /// maintenance tick sealed an extra segment just before this call and
    /// the drain workers haven't caught up), the retry waits for the
    /// workers to drain it, bounded by [`QUIESCE_TIMEOUT`] like
    /// [`ManualBackend::quiesce`]. After that the last refusal is returned
    /// as the error.
    ///
    /// This module is the one place the backend seam allows direct access
    /// to `trellis::staging`'s seal machinery — see the module doc comment
    /// and [`ManualBackend::max_bucket_count`]'s own precedent for the same
    /// door.
    pub async fn force_seal_active_segment(&mut self) -> Result<i64, ManualBackendError> {
        const INITIAL_BACKOFF: Duration = Duration::from_millis(5);
        const MAX_BACKOFF: Duration = Duration::from_millis(250);
        let started = std::time::Instant::now();
        let mut backoff = INITIAL_BACKOFF;
        let outcome = loop {
            let refusal = match seal_phase1(&mut self.raw).await {
                Ok(outcome) => break outcome,
                Err(StagingError::Raced) => continue,
                Err(err @ StagingError::RingFull { .. }) => {
                    if !retire_drained_segments(&mut self.raw).await?.is_empty() {
                        continue;
                    }
                    err
                }
                Err(err @ StagingError::SealGateBlocked) => err,
                Err(other) => return Err(other.into()),
            };
            let waited = started.elapsed();
            if waited >= QUIESCE_TIMEOUT {
                return Err(refusal.into());
            }
            tokio::time::sleep(backoff.min(QUIESCE_TIMEOUT - waited)).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        };
        let wake_channel = self.wake_channel();
        seal_phase2(&self.raw, outcome.sealed_seg_seq, &wake_channel).await?;
        Ok(outcome.sealed_seg_seq)
    }

    /// [`Backend::quiesce`](super::Backend::quiesce) that seals what the
    /// maintenance tick would have, instead of waiting for the tick:
    /// for a backend whose tick is off ([`SEAL_ON_DEMAND_INTERVAL`])
    /// or widened. Draining can stage more rows into the active segment, and
    /// only a seal makes them drainable.
    ///
    /// Each pass seals the active segment if it holds anything, with the
    /// tick's own seal step (`seal_if_active_nonempty`), then checks
    /// [`sql::settled`]. It backs off only after a pass that found nothing
    /// to seal. Once settled, a plain quiesce confirms it, so this never
    /// returns on weaker evidence than [`Backend::quiesce`](super::Backend::quiesce)
    /// does. The whole call is bounded by [`QUIESCE_TIMEOUT`]; past it, that
    /// confirming quiesce checks once and reports what is still outstanding.
    pub async fn quiesce_forcing_seals(&mut self) -> Result<(), ManualBackendError> {
        const INITIAL_BACKOFF: Duration = Duration::from_millis(5);
        const MAX_BACKOFF: Duration = Duration::from_millis(100);
        let started = std::time::Instant::now();
        let wake_channel = self.wake_channel();
        let mut backoff = INITIAL_BACKOFF;
        while started.elapsed() < QUIESCE_TIMEOUT {
            let sealed = match seal_if_active_nonempty(&mut self.raw, &wake_channel).await {
                Ok(outcome) => outcome.is_some(),
                // Every slot holds an undrained segment: the workers free one.
                // Or a tick's seal got there first.
                Err(StagingError::RingFull { .. } | StagingError::Raced) => false,
                Err(other) => return Err(other.into()),
            };
            if sealed {
                backoff = INITIAL_BACKOFF;
                continue;
            }
            if sql::settled(&self.raw, &self.defs).await? {
                break;
            }
            tokio::time::sleep(backoff).await;
            backoff = (backoff * 2).min(MAX_BACKOFF);
        }
        let budget = QuiesceBudget {
            no_progress: QUIESCE_TIMEOUT.saturating_sub(started.elapsed()),
            cap: QUIESCE_BUDGET.cap.saturating_sub(started.elapsed()),
        };
        Ok(sql::quiesce(&self.raw, &self.defs, budget).await?)
    }

    /// The channel a seal notifies (`seal_phase2` `pg_notify`s it
    /// the instant it publishes the fence). This backend never overrides the
    /// wake channel, so it is the schema's default channel (what an engine
    /// client started with these options listens on) when no engine client has
    /// started yet to remember its own options.
    fn wake_channel(&self) -> String {
        self.client_options
            .clone()
            .unwrap_or_default()
            .wake_channel_for(self.config.schema())
    }

    /// Delegates to the shared [`sql::create_source_table`] — see that
    /// function's doc comment for the exact DDL shape (`crate::model::PRIMARY_KEY_VALUE_TYPE`
    /// pk, per-column `UNIQUE`).
    async fn create_source_table(&self, table: &Table) -> Result<(), ManualBackendError> {
        let schema = self.source_qualifier();
        Ok(sql::create_source_table(self.app_session(), schema, table).await?)
    }

    /// Starts the first engine client (its staging worker included), unless
    /// one is running: the staging worker captures whatever the registered
    /// definitions read, straight from the catalog.
    async fn start_first_engine(&mut self) -> Result<(), ManualBackendError> {
        if self.engine_client.is_some() {
            return Ok(());
        }
        let mut options = ClientOptions {
            staging_worker: true,
            application_threads: self.application_threads,
            maintenance_interval: self.maintenance_interval,
            build_chunk_rows: self
                .build_chunk_rows
                .unwrap_or_else(|| ClientOptions::default().build_chunk_rows),
            reconcile_interval: self
                .reconcile_interval
                .unwrap_or_else(|| ClientOptions::default().reconcile_interval),
            ..Default::default()
        };
        if let Some(interval) = self.housekeeping_interval {
            options.housekeeping_interval = interval;
        }
        if let Some(cap) = self.drain_batch_cap {
            options.drain_batch_cap = cap;
        }
        if let Some(ttl) = self.reclaim_ttl {
            options.reclaim_ttl = ttl;
            options.heartbeat.interval = ttl / 3;
        }
        let client = self.start_client(options.clone())?;
        self.engine_client = Some(client);
        // Remembered so `restart` can start an
        // equivalent replacement client without the caller needing to
        // hand these options back in.
        self.client_options = Some(options);
        Ok(())
    }

    /// The installed definitions whose target `def` reads, as its source or
    /// a `JOIN`'s joined table.
    fn upstreams_of(&self, def: &TransformDef) -> Vec<TransformDef> {
        let right = match &def.key_space {
            KeySpace::Join(join) => Some(join.joins[0].right.as_str()),
            KeySpace::JoinOneToOne(join) => Some(join.joins[0].right.as_str()),
            _ => None,
        };
        self.defs
            .iter()
            .filter(|d| d.target == def.source || Some(d.target.as_str()) == right)
            .cloned()
            .collect()
    }

    fn reads_installed_target(&self, def: &TransformDef) -> bool {
        !self.upstreams_of(def).is_empty()
    }

    async fn install_definition(&mut self, def: &TransformDef) -> Result<(), ManualBackendError> {
        // A definition reading another's target (a chained side) defines
        // only once that upstream is `live` (`TransformNotLive` otherwise),
        // so it first waits for the upstream to settle: right after the
        // upstream's own install, or while a resume or an `ALTER` of it
        // rebuilds it.
        let upstreams = self.upstreams_of(def);
        if !upstreams.is_empty() {
            sql::await_settled(&self.raw, &upstreams, QUIESCE_TIMEOUT).await?;
        }
        let source_table = match self.tables.get(&def.source) {
            Some(table) => table.clone(),
            None => upstreams
                .iter()
                .find(|d| d.target == def.source && matches!(d.key_space, KeySpace::OneToOne))
                .and_then(|upstream| {
                    let source = self.tables.get(&upstream.source)?;
                    Some(crate::oracle::one_to_one_target_table(upstream, source))
                })
                .ok_or_else(|| ManualBackendError::UnknownTable {
                    table: def.source.clone(),
                })?,
        };
        let source_columns = sql::source_columns(&source_table);

        // The engine refuses a GROUP BY or JOIN definition whose
        // source lacks the index its self_check walk pages by.
        let schema = self.source_qualifier();
        // A table's owner indexes it: the application its sources, Trellis
        // the upstream targets a chained definition reads, which are in the
        // target schema.
        let source = |table: &str| self.tables.contains_key(table);
        sql::create_source_indexes_where(self.app_session(), schema, def, source).await?;
        sql::create_source_indexes_where(&self.raw, Some(&self.target_schema), def, |table| {
            !source(table)
        })
        .await?;

        let qualified;
        let def = match &self.source_schema {
            Some(schema) if self.source_tables == SourceTables::Own => {
                qualified =
                    sql::with_source_schema(def, schema, |table| self.tables.contains_key(table));
                &qualified
            }
            _ => def,
        };
        let text = sql::render_definition(def);

        // `install_definition` is the same front door real
        // callers use. It creates the target table and records the
        // definition `waiting_to_backfill`; the staging worker's capture
        // pass starts its build in the background (ADR-0002). Routing the fuzz
        // harness through it, instead of hand-rolling the same
        // create-table/persist sequence, keeps this backend exercising the
        // exact path production traffic takes.
        // `self.target_schema`, not a hardcoded `"public"` — see
        // that field's doc comment. `connect`/`connect_with_workers`/
        // `connect_with_options` all still resolve it to exactly what a
        // literal `"public"` would mean.
        install_definition(&self.pool, &text, &source_columns, &self.target_schema).await?;
        Ok(())
    }

    /// Creates a table with the exact same DDL shape [`ManualBackend::install`]
    /// gives a real source table (untracked-object noise), so it is
    /// indistinguishable from a real one at the DDL level, but never
    /// registers it in `self.tables`, and no definition reads it, so the
    /// engine never captures it (the engine captures exactly the tables
    /// registered definitions read). Those are the only ways a table is "tracked" by this backend
    /// or watched by the engine (see [`ManualBackend::install`]/
    /// [`ManualBackend::snapshot`]), and `run::check_program`'s oracle never
    /// looks at "every table in the schema" either — it only ever resolves a
    /// definition's source/target through `Program.tables`/`Program.defs`
    /// (see that function's own doc comment) — so a table installed this way
    /// is structurally invisible to every check this suite runs, regardless
    /// of what DML/DDL later targets it, or what its name/columns happen to
    /// look like.
    pub async fn install_noise_table(&mut self, table: &Table) -> Result<(), ManualBackendError> {
        self.create_source_table(table).await
    }

    /// Runs one arbitrary SQL statement directly against this backend's own
    /// connection, bypassing [`ManualBackend::apply`]'s op-shaped DML
    /// entirely (noise DDL/DML, a pin's hand-made statement). Returns the
    /// statement's affected-row count (`0` for a DDL statement).
    ///
    /// It runs as the application ([`super::Roles::app`]), like every other
    /// write; [`ManualBackend::execute_admin`] runs an operator's statement.
    pub async fn execute_raw(&self, sql: &str) -> Result<u64, ManualBackendError> {
        Ok(self.app_session().execute(sql, &[]).await?)
    }

    /// Runs one statement as Trellis ([`super::Roles::trellis`]), on its
    /// instance's session: a read of the instance schema's own tables, which
    /// the application cannot see.
    pub async fn execute_trellis(&self, sql: &str) -> Result<u64, ManualBackendError> {
        Ok(self.raw.execute(sql, &[]).await?)
    }

    /// Runs one statement as the operator ([`super::Roles::admin`]), on a
    /// session of its own: `CHECKPOINT`, which neither the application nor
    /// Trellis may run.
    pub async fn execute_admin(&self, sql: &str) -> Result<u64, ManualBackendError> {
        if !self.roles.separate_app() {
            return self.execute_raw(sql).await;
        }
        let (admin, connection) = tokio_postgres::connect(&self.roles.admin, NoTls).await?;
        let connection = tokio::spawn(connection);
        let result = admin.execute(sql, &[]).await;
        drop(admin);
        let _ = connection.await;
        Ok(result?)
    }

    /// Starts the engine's `bigint` counters near `limit`, as the operator:
    /// every `bigint` sequence of the instance schema (the ring's
    /// `staging_change_id_seq` and the catalog's identity ids: definitions,
    /// builds, self-check runs, partition corrections) is set up to the
    /// target, and the ring's segment number (`segment_pointer.active_seq`,
    /// which every ordering argument is expressed in) moves there too. The
    /// next ids the engine draws, and the next segments it seals, are then
    /// past `2^31` or within a million of `2^63`.
    ///
    /// Nothing here touches the engine: the counters are plain Postgres
    /// sequences and columns, so there is no hook to compile out of a release
    /// build. `ring_slot_mirror` is a `smallint` over its own four values and
    /// has no headroom to spend.
    ///
    /// A sequence only ever moves up, so ids already drawn stay unique. The
    /// segment number moves only while the ring is pristine (its one segment
    /// the active one, nothing parked against it): a sealed or draining
    /// segment's `seal_step2` is written by the *next* seal, and renumbering
    /// the active segment would strand it. Call it before the install, so the
    /// definitions and their builds draw past the start too, and no engine
    /// races the renumbering. Fails if the ring isn't pristine.
    ///
    /// The result is a state the engine reaches on its own: one active
    /// segment numbered above every earlier one, with none left below it, is
    /// what retiring every drained segment leaves, and what a restore's
    /// response (`capture::restore::respond`) writes.
    ///
    /// Returns the segment number the ring is at afterwards.
    pub async fn advance_counters(&self, limit: CounterLimit) -> Result<i64, ManualBackendError> {
        let target = limit.target();
        let q = quote_ident(self.config.schema());
        let lit = self.config.schema().replace('\'', "''");
        let body = format!(
            "do $do$ \
             declare r record; old bigint; \
             begin \
               for r in select c.oid::regclass as seq from pg_class c \
                          join pg_sequence q on q.seqrelid = c.oid \
                         where c.relnamespace = '{lit}'::regnamespace \
                           and q.seqtypid = 'int8'::regtype \
               loop \
                 if coalesce(pg_sequence_last_value(r.seq), 0) < {target} then \
                   perform setval(r.seq, {target}); \
                 end if; \
               end loop; \
               lock table {q}.segment_pointer in access exclusive mode; \
               select active_seq into old from {q}.segment_pointer; \
               if old < {target} then \
                 if (select count(*) from {q}.segments) <> 1 \
                    or exists (select 1 from {q}.segments where state <> 'active') \
                    or exists (select 1 from {q}.poison_held) \
                    or exists (select 1 from {q}.join1_fan_out) then \
                   raise exception 'the ring is not pristine: its segments have moved on'; \
                 end if; \
                 insert into {q}.segments (seg_seq, ring_slot, state, created_at, bucket_count) \
                   select {target}, ring_slot, state, created_at, bucket_count \
                     from {q}.segments where seg_seq = old; \
                 update {q}.segment_pointer set active_seq = {target}; \
                 delete from {q}.segments where seg_seq = old; \
               end if; \
             end $do$"
        );
        let (admin, connection) = tokio_postgres::connect(&self.roles.admin, NoTls).await?;
        let connection = tokio::spawn(connection);
        let result = async {
            admin.batch_execute(&body).await?;
            admin
                .query_one(&format!("select active_seq from {q}.segment_pointer"), &[])
                .await
                .map(|row| row.get::<_, i64>(0))
        }
        .await;
        drop(admin);
        let _ = connection.await;
        Ok(result?)
    }

    /// The highest value any `bigint` sequence of the instance schema has
    /// drawn, or the ring's active segment number, whichever is greater: how
    /// far [`Self::advance_counters`]'s counters have got.
    pub async fn counter_high_water(&self) -> Result<i64, ManualBackendError> {
        let q = quote_ident(self.config.schema());
        let lit = self.config.schema().replace('\'', "''");
        let sql = format!(
            "select greatest( \
               (select max(coalesce(pg_sequence_last_value(c.oid::regclass), 0)) \
                  from pg_class c join pg_sequence s on s.seqrelid = c.oid \
                 where c.relnamespace = '{lit}'::regnamespace and s.seqtypid = 'int8'::regtype), \
               (select active_seq from {q}.segment_pointer))"
        );
        let (admin, connection) = tokio_postgres::connect(&self.roles.admin, NoTls).await?;
        let connection = tokio::spawn(connection);
        let result = admin.query_one(&sql, &[]).await.map(|r| r.get::<_, i64>(0));
        drop(admin);
        let _ = connection.await;
        Ok(result?)
    }

    /// The ids of the instance's definitions, in order: whether
    /// [`Self::advance_counters`] started them past a limit.
    pub async fn definition_ids(&self) -> Result<Vec<i64>, ManualBackendError> {
        let q = quote_ident(self.config.schema());
        let rows = self
            .raw
            .query(
                &format!("select id from {q}.transform_definitions order by id"),
                &[],
            )
            .await?;
        Ok(rows.iter().map(|r| r.get(0)).collect())
    }

    /// The connection string every Trellis connection of this backend logs
    /// in with ([`super::Roles::trellis`]); an oracle's pool uses it too.
    pub fn trellis_dsn(&self) -> &str {
        self.config.dsn()
    }

    /// The schema the application's source tables are in, when that is not
    /// left to a session's `search_path`.
    fn source_qualifier(&self) -> Option<&str> {
        match self.source_tables {
            SourceTables::Own => self.source_schema.as_deref(),
            SourceTables::SharedCreate | SourceTables::SharedExisting => Some("public"),
        }
    }

    /// The session application statements run on: the application's own, or
    /// `raw` when it has none.
    fn app_session(&self) -> &tokio_postgres::Client {
        self.app.as_ref().unwrap_or(&self.raw)
    }

    /// `target`'s qualified, quoted name in this backend's target schema,
    /// for DDL a run puts on a target (a unique index, a trigger).
    pub fn qualified_target(&self, target: &str) -> String {
        format!(
            "{}.{}",
            quote_ident(&self.target_schema),
            quote_ident(target)
        )
    }

    /// What, once the engine has settled, still keeps the ring from
    /// retiring: a drain holdup, or a segment sealed or draining. `None`
    /// when nothing does: every page committed, so each segment is drained
    /// and housekeeping may retire it. A page stuck failing shows here
    /// (#2130: a holdup fills the ring and stops every target).
    ///
    /// A quiesce settles on the ring's rows, not its segments' states, so a
    /// segment can still read `sealed` or `draining` for a moment after it.
    /// This waits up to `within` for that to clear, and answers what's
    /// still left then.
    pub async fn ring_unretired(
        &self,
        within: Duration,
    ) -> Result<Option<String>, ManualBackendError> {
        let deadline = std::time::Instant::now() + within;
        loop {
            let left = self.ring_unretired_now().await?;
            if left.is_none() || std::time::Instant::now() >= deadline {
                return Ok(left);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }

    async fn ring_unretired_now(&self) -> Result<Option<String>, ManualBackendError> {
        let row = self
            .raw
            .query_one(
                "select (select string_agg(seg_seq || ' ' || state, ', ' order by seg_seq) \
                           from segments where state in ('sealed', 'draining')), \
                        (select string_agg(seg_seq || ': ' || left(error, 200), '; ' \
                                           order by seg_seq) \
                           from drain_holdups)",
                &[],
            )
            .await?;
        let segments: Option<String> = row.get(0);
        let holdups: Option<String> = row.get(1);
        Ok(match (segments, holdups) {
            (None, None) => None,
            (segments, holdups) => Some(format!(
                "undrained segments: {}; holdups: {}",
                segments.as_deref().unwrap_or("none"),
                holdups.as_deref().unwrap_or("none")
            )),
        })
    }

    /// Fires one [`NoiseEvent`]'s [`NoiseEventKind`]: renders it to SQL text
    /// ([`render_noise_action`] for a `Table` event, used as-is for an
    /// `Admin` one) and runs it via [`ManualBackend::execute_raw`]. Errors
    /// are swallowed (logged to stderr, never returned) — noise/
    /// administration is deliberately allowed to fail (e.g. a `DROP COLUMN`
    /// on a column an earlier event already dropped) without that ever
    /// counting as a run failure; the whole point of noise events is that
    /// nothing here can affect the tracked convergence check regardless of
    /// whether it succeeds.
    pub async fn fire_noise_event(&self, table: Option<&Table>, event: &NoiseEvent) {
        let (sql, admin) = match &event.kind {
            NoiseEventKind::Admin(sql) => (sql.clone(), true),
            NoiseEventKind::Table(action) => {
                let Some(table) = table else {
                    eprintln!(
                        "generative: noise event {event:?} names a Table(..) action but no \
                         noise table was installed — skipping"
                    );
                    return;
                };
                (render_noise_action(table, action), false)
            }
        };
        let result = if admin {
            self.execute_admin(&sql).await
        } else {
            self.execute_raw(&sql).await
        };
        if let Err(err) = result {
            eprintln!("generative: noise statement {sql:?} failed (expected/ignored): {err:?}");
        }
    }
}

/// How long [`await_pool_usable`] keeps trying after a Postgres restart.
const POOL_USABLE_TIMEOUT: Duration = Duration::from_secs(15);

/// Blocks until `pool` hands out a connection that can run a query, after a
/// Postgres restart severed every connection it held.
///
/// A pooled connection is recycled only once its driver task has noticed the
/// server closed it. One the pool hasn't caught up on yet looks healthy and
/// fails its first query, and the failed attempt is what gets it discarded.
/// So this just retries a trivial query until one succeeds, working through
/// the stale connections.
pub async fn await_pool_usable(pool: &Pool) -> Result<(), ManualBackendError> {
    let started = std::time::Instant::now();
    loop {
        let attempt = match pool.get().await {
            Ok(conn) => conn
                .query_one("select 1", &[])
                .await
                .map(|_| ())
                .map_err(ManualBackendError::from),
            Err(err) => Err(ManualBackendError::from(err)),
        };
        match attempt {
            Ok(()) => return Ok(()),
            Err(err) if started.elapsed() >= POOL_USABLE_TIMEOUT => return Err(err),
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    }
}

/// The database-administration actions
/// (`crate::model::DbAdminAction`). The harness side of each one lives here,
/// because it has to reach the engine client and the backend's own
/// connections. Restarting the server itself is the cluster's job
/// ([`super::ClusterControl`]), since only the cluster knows its data
/// directory.
impl ManualBackend {
    /// Replaces the backend's raw session and waits for its pool to work
    /// again, after a Postgres restart severed both. The engine client is
    /// left alone: reconnecting is its own job, and that is what a
    /// restart action tests.
    pub async fn reconnect_after_server_restart(&mut self) -> Result<(), ManualBackendError> {
        self.raw = connect_raw(&self.config).await?;
        self.app = connect_app(&self.roles, self.source_schema.as_deref()).await?;
        await_pool_usable(&self.pool).await
    }

    /// Shuts the primary engine client down. [`Self::start_engine`] brings
    /// an equivalent client back.
    pub async fn stop_engine(&mut self) -> Result<(), ManualBackendError> {
        if let Some(client) = self.engine_client.take() {
            shutdown_within_timeout("stop_engine", &self.config, client).await?;
        }
        Ok(())
    }

    /// Starts a primary engine client with the options [`Backend::install`]
    /// remembered, after [`Self::stop_engine`]. Same producer-lock wait as
    /// [`Backend::restart`].
    pub async fn start_engine(&mut self) -> Result<(), ManualBackendError> {
        let options = self
            .client_options
            .clone()
            .ok_or(ManualBackendError::NoClientStarted)?;
        wait_for_producer_release(&self.config).await?;
        let client = self.start_client(options)?;
        self.engine_client = Some(client);
        Ok(())
    }

    /// A second backend over a restored copy of this backend's database at
    /// `dsn`, with this one's engine client already started on
    /// it. Nothing is installed: the restored database already holds the
    /// program's tables, catalog, ring and targets as of the backup, so this
    /// only carries over what the harness itself remembers (the tables and
    /// definitions it snapshots, and the client options) and starts an equivalent client, the way
    /// an operator would start Trellis again on a restored server.
    ///
    /// Fails with [`ManualBackendError::NoClientStarted`] if this backend
    /// never installed anything.
    pub async fn connect_to_restore(
        &self,
        dsn: impl Into<String>,
    ) -> Result<Self, ManualBackendError> {
        let dsn = dsn.into();
        // The restored server carries the roles over; only the address
        // changed.
        let roles = if self.roles.separate_app() {
            Roles {
                trellis: super::as_role(&dsn, super::TRELLIS_ROLE),
                app: super::as_role(&dsn, super::APP_ROLE),
                admin: dsn.clone(),
            }
        } else {
            Roles::single(dsn.clone())
        };
        let mut restored = Self::connect_with_instance(
            roles.trellis.clone(),
            self.config.schema(),
            self.target_schema.clone(),
            self.application_threads,
            Some(self.maintenance_interval),
        )
        .await?;
        restored.app = connect_app(&roles, self.source_schema.as_deref()).await?;
        restored.source_schema = self.source_schema.clone();
        restored.roles = roles;
        restored.client_options = self.client_options.clone();
        restored.tables = self.tables.clone();
        restored.defs = self.defs.clone();
        restored.start_engine().await?;
        Ok(restored)
    }

    /// Every installed definition's persisted status, as
    /// `(target, status)` in install order. A definition with no catalog
    /// row at all reads as `"<missing>"`.
    pub async fn definition_statuses(&self) -> Result<Vec<(String, String)>, ManualBackendError> {
        let mut statuses = Vec::with_capacity(self.defs.len());
        for def in &self.defs {
            let status = self
                .raw
                .query_opt(
                    "select status from transform_definitions \
                     where split_part(target_table, '.', 2) = $1",
                    &[&def.target],
                )
                .await?
                .map(|row| row.get::<_, String>(0))
                .unwrap_or_else(|| "<missing>".to_string());
            statuses.push((def.target.clone(), status));
        }
        Ok(statuses)
    }

    /// The operator's recovery step: `RESUME TRANSFORM` on
    /// every installed definition, through the public `Trellis` facade an
    /// operator would use. Each resume is a fresh backfill from current
    /// source data; [`Backend::quiesce`] waits for them to finish.
    pub async fn resume_all(&self) -> Result<(), ManualBackendError> {
        let facade =
            trellis::Trellis::connect(self.config.clone(), trellis::TrellisOptions::default())
                .await?;
        for def in &self.defs {
            facade
                .apply(&format!("RESUME TRANSFORM {}", def.target))
                .await?;
        }
        facade.shutdown().await?;
        Ok(())
    }
}

impl super::Backend for ManualBackend {
    type Error = ManualBackendError;

    fn expect(&mut self, program: &Program) -> Result<(), ManualBackendError> {
        if self.engine_client.is_none() && self.defs.is_empty() {
            self.draw_target_schema(program)?;
        }
        Ok(())
    }

    async fn install(&mut self, program: &Program) -> Result<(), ManualBackendError> {
        super::assert_installs_now(program);
        if self.engine_client.is_none() && self.defs.is_empty() {
            self.draw_target_schema(program)?;
        }
        for table in &program.tables {
            if self.source_tables != SourceTables::SharedExisting {
                self.create_source_table(table).await?;
            }
            self.tables.insert(table.name.clone(), table.clone());
        }
        // Once, with the tables: a mid-burst install comes through here too.
        let wiring = std::mem::take(&mut self.wiring);
        if self.source_tables != SourceTables::SharedExisting {
            for wiring in &wiring {
                self.raw
                    .batch_execute(&super::wiring::wiring_ddl(&self.tables, wiring))
                    .await?;
            }
        }
        for def in &program.defs {
            // A definition reading an earlier one's target waits for it to
            // build (`install_definition`), which needs the engine running.
            if self.reads_installed_target(def) {
                self.start_first_engine().await?;
            }
            self.install_definition(def).await?;
            self.defs.push(def.clone());
        }

        // The staging worker captures whatever the definitions just
        // registered read, straight from the catalog.
        if !program.tables.is_empty() {
            self.start_first_engine().await?;
        }
        Ok(())
    }

    /// Delegates to the shared [`sql::apply_op`] — see that function's doc
    /// comment. Every op shape's exact SQL rendering (the `$n::text::<type>`
    /// cast discipline, the transactional count-then-truncate) lives there
    /// now, shared verbatim with [`super::SubprocessBackend::apply`].
    async fn apply(&mut self, op: &Op) -> Result<u64, ManualBackendError> {
        let session = self.app.as_mut().unwrap_or(&mut self.raw);
        sql::apply_op(session, &self.tables, op)
            .await
            .map_err(|err| match err {
                sql::ApplyOpError::UnknownTable(table) => {
                    ManualBackendError::UnknownTable { table }
                }
                sql::ApplyOpError::Db(err) => ManualBackendError::Db(err),
            })
    }

    async fn quiesce(&mut self) -> Result<(), ManualBackendError> {
        // Opt-in per-call timing: the whole quiesce (the settle and
        // partition waits as well as the watermark -> converge round trip),
        // the ring wait's share of it, and how often the ring's progress
        // extended the deadline past a no-progress window. Silent and free
        // unless `GENERATIVE_QUIESCE_TIMING` is set: the env lookup happens
        // once per call.
        let timing_enabled = std::env::var_os("GENERATIVE_QUIESCE_TIMING").is_some();
        let start = std::time::Instant::now();
        let mut deadline = ProgressDeadline::new(QUIESCE_BUDGET, start);

        // Partition maintenance, definition status and the ring,
        // in that order — see `sql::quiesce` for why the order matters.
        let result = if self.retire_during_quiesce {
            let mut retirer = connect_raw(&self.config).await?;
            let retiring = async {
                loop {
                    if let Err(err) = retire_drained_segments(&mut retirer).await {
                        break err;
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            };
            tokio::select! {
                result = sql::quiesce_within(&self.raw, &self.defs, &mut deadline, self.held_keys) => result,
                err = retiring => return Err(err.into()),
            }
        } else {
            sql::quiesce_within(&self.raw, &self.defs, &mut deadline, self.held_keys).await
        };

        if timing_enabled {
            eprintln!(
                "QUIESCE_TIMING {} ring_ms={} progress_restarts={} ok={}",
                start.elapsed().as_millis(),
                deadline.ring_waited().as_millis(),
                deadline.restarts(),
                result.is_ok()
            );
        }
        Ok(result?)
    }

    async fn definition_states(
        &mut self,
        defs: &[TransformDef],
    ) -> Result<Vec<DefinitionState>, ManualBackendError> {
        let reported = sql::reported_statuses(self.config.clone()).await?;
        Ok(sql::definition_states(&self.raw, defs, &reported).await?)
    }

    async fn snapshot(&mut self) -> Result<Snapshot, ManualBackendError> {
        let mut snapshot: Snapshot = BTreeMap::new();

        for table in self.tables.values() {
            let name = self.relocated.get(&table.name).unwrap_or(&table.name);
            let relation = match self.source_qualifier() {
                Some(schema) => format!("{}.{}", quote_ident(schema), quote_ident(name)),
                None => quote_ident(name),
            };
            let rows = sql::read_table(&self.raw, &relation, &table.pk_col, &table.columns).await?;
            snapshot.insert(table.name.clone(), rows);
        }

        for def in &self.defs {
            // `self.target_schema`, not a hardcoded `"public"` —
            // see `install_definition` above and that field's doc comment.
            let qualified = qualified_target_table(&self.target_schema, def);
            let rows = match &def.key_space {
                // The JOIN tier: a `JOIN` target's group columns
                // are named after the columns its `GROUP BY` keys name.
                KeySpace::Join(join) => {
                    let group_by_names: Vec<String> =
                        join.group_by.iter().map(|k| k.column.clone()).collect();
                    sql::read_aggregate_table(&self.raw, &qualified, &group_by_names, &def.fields)
                        .await?
                }
                // The 1-1 JOIN tier: a target keyed by `a`'s primary key,
                // read as a 1-1 target is.
                // A 1-1 target over a `KEY (...)` source is keyed by the key.
                KeySpace::OneToOne if def.source_key.is_some() => {
                    let key = def.source_key.as_deref().unwrap_or_default();
                    sql::read_keyed_table(&self.raw, &qualified, key, &def.fields).await?
                }
                KeySpace::JoinOneToOne(_) | KeySpace::OneToOne => {
                    // `source_primary_key` accepts an arbitrary-arity source
                    // primary key, and the
                    // engine's own 1-1 target DDL mirrors a composite key in
                    // full rather than narrowing it to one column. This
                    // generative suite, though, never itself constructs a
                    // composite-PK 1-1 definition, and `sql::read_table`'s snapshot reader below
                    // only takes one `pk_col` name — narrowed to the first
                    // (and, for every definition this suite actually
                    // generates, only) column.
                    let source = sql::persisted_source(&self.raw, &def.target).await?;
                    let relocated = self
                        .relocated
                        .contains_key(&def.source)
                        .then(|| self.tables.get(&def.source))
                        .flatten();
                    let pk = match relocated {
                        // Gone from its name: the key is the model's.
                        Some(table) => table.pk_col.clone(),
                        None => match source_primary_key(&self.pool, &source).await {
                            Ok(pk) => pk[0].name.clone(),
                            // A source key re-typed to a type define refuses as
                            // a key (#2184): the target, paused, still holds
                            // the column it copied.
                            Err(DdlError::UnsupportedPrimaryKeyType { column, .. }) => column,
                            Err(other) => return Err(other.into()),
                        },
                    };
                    let target_columns: Vec<Column> = std::iter::once(Column {
                        name: pk.clone(),
                        value_type: ValueType::Numeric,
                    })
                    .chain(def.fields.iter().map(|f| Column {
                        name: f.name.clone(),
                        // The physical column type doesn't matter for a
                        // `::text` read; only the name is used below.
                        value_type: ValueType::Text,
                    }))
                    .collect();
                    sql::read_table(&self.raw, &qualified, &pk, &target_columns).await?
                }
                KeySpace::Aggregate { group_by } => {
                    // Every key's target column name is read straight off
                    // the target table.
                    let group_by_names: Vec<String> = group_by.to_vec();
                    sql::read_aggregate_table(&self.raw, &qualified, &group_by_names, &def.fields)
                        .await?
                }
            };
            snapshot.insert(def.target.clone(), rows);
        }

        Ok(snapshot)
    }

    /// Tears down the current primary
    /// `trellis::Client` and starts a fresh one against the same dsn/options
    /// [`ManualBackend::install`] remembered. The ring is durable Postgres
    /// state untouched by any of this, so the new client resumes exactly
    /// where the old one left off.
    ///
    /// Two steps keep the replacement from racing the old producer's lock:
    ///
    /// 1. The outgoing client is shut down with `trellis::Client::shutdown`
    ///    (which joins its background thread), not dropped: `Drop` only
    ///    signals.
    /// 2. [`wait_for_producer_release`] waits for the singleton to read free
    ///    in `pg_locks`. `shutdown` tears down this process's connection,
    ///    but the Postgres backend serving it releases the advisory lock only
    ///    once it is scheduled to read the closed socket. A replacement that
    ///    asked first would come up as a standby and take the lock at its
    ///    next poll, seconds later.
    ///
    /// Matches [`super::SubprocessBackend::restart`], which kills its engine
    /// process, waits for it to exit and then waits for the singleton to read
    /// free before spawning.
    async fn restart(&mut self) -> Result<(), ManualBackendError> {
        let options = self
            .client_options
            .clone()
            .ok_or(ManualBackendError::NoClientStarted)?;
        // Take the old client and await its graceful shutdown — not just
        // drop it — before starting the replacement, so the old producer's
        // advisory lock is released (from this process's point of view)
        // before the new one tries to acquire it (layer 1 of `restart`'s fix).
        if let Some(old_client) = self.engine_client.take() {
            shutdown_within_timeout("restart", &self.config, old_client).await?;
        }
        // Layer 2: wait out the residual window `shutdown` alone can't close
        // (see this method's own doc comment).
        wait_for_producer_release(&self.config).await?;
        let client = self.start_client(options)?;
        self.engine_client = Some(client);
        Ok(())
    }

    /// Starts an additional, application-worker-only
    /// (`staging_worker: false`) `trellis::Client` against the same dsn,
    /// alongside whatever primary client `install` already started —
    /// confirming multiple clients can coexist draining the same ring (the
    /// module doc comment on `trellis::Client` claims this is supported; this
    /// is where the generative suite exercises that claim). Needs no state
    /// beyond the dsn.
    async fn scale_out(&mut self) -> Result<(), ManualBackendError> {
        let options = ClientOptions {
            staging_worker: false,
            application_threads: 1,
            ..Default::default()
        };
        let client = self.start_client(options)?;
        self.scale_out_clients.push(client);
        Ok(())
    }
}

/// A [`ManualBackend`]'s [`super::OpApplier`]: its own raw
/// session, set up exactly like the backend's, and a copy of the installed
/// tables to render ops against.
pub struct ManualApplier {
    raw: tokio_postgres::Client,
    tables: HashMap<String, Table>,
}

impl super::OpApplier for ManualApplier {
    type Error = ManualBackendError;

    /// [`super::Backend::apply`] on this applier's own connection.
    async fn apply(&mut self, op: &Op) -> Result<u64, ManualBackendError> {
        sql::apply_op(&mut self.raw, &self.tables, op)
            .await
            .map_err(|err| match err {
                sql::ApplyOpError::UnknownTable(table) => {
                    ManualBackendError::UnknownTable { table }
                }
                sql::ApplyOpError::Db(err) => ManualBackendError::Db(err),
            })
    }

    async fn apply_txn(
        &mut self,
        wrap: &crate::model::TxnWrap,
        ops: &[Op],
    ) -> Result<super::TxnApplied, ManualBackendError> {
        sql::apply_txn(&mut self.raw, &self.tables, wrap, ops)
            .await
            .map_err(|err| match err {
                sql::ApplyOpError::UnknownTable(table) => {
                    ManualBackendError::UnknownTable { table }
                }
                sql::ApplyOpError::Db(err) => ManualBackendError::Db(err),
            })
    }

    async fn finish_prepared(
        &mut self,
        held: &super::HeldPrepared,
        wrap: &crate::model::TxnWrap,
        ops: &[Op],
    ) -> Result<super::TxnApplied, ManualBackendError> {
        sql::finish_prepared(&mut self.raw, &self.tables, held, wrap, ops)
            .await
            .map_err(|err| match err {
                sql::ApplyOpError::UnknownTable(table) => {
                    ManualBackendError::UnknownTable { table }
                }
                sql::ApplyOpError::Db(err) => ManualBackendError::Db(err),
            })
    }
}

/// The drain audit's tables, triggers and trigger functions,
/// created in the instance schema `schema` (already quoted). Two
/// `AFTER` row triggers on the engine's own staging registry: one on a
/// segment's fence being published, which records the batch's bucket count
/// and row count and every `(table, key, op)` in its slot, and one on each
/// `seg_claims` insert, which records which worker claimed which bucket. A
/// retired segment's registry rows are deleted, so the audit keeps its own
/// copy. The seal decides the bucket count and row count in the statement
/// that publishes the fence, so the trigger records the
/// registry's own values.
///
/// Each seal is tagged with the burst the harness last announced
/// ([`super::ConcurrentBackend::begin_burst`]). The concurrent runner
/// quiesces between bursts, so every batch sealed after the announcement
/// holds that burst's changes.
fn drain_audit_ddl(schema: &str) -> String {
    format!(
        "create table {schema}.generative_audit_burst (burst int not null); \
         insert into {schema}.generative_audit_burst values (0); \
         create table {schema}.generative_audit_sealed ( \
             seg_seq bigint primary key, burst int not null, \
             bucket_count smallint not null, row_count bigint not null); \
         create table {schema}.generative_audit_keys ( \
             seg_seq bigint not null, burst int not null, \
             src_table text not null, key text not null, op text not null); \
         create table {schema}.generative_audit_claims ( \
             seg_seq bigint not null, bucket smallint not null, claimed_by text not null); \
         create function {schema}.generative_audit_on_seal() returns trigger \
         language plpgsql as $audit$ \
         declare \
             current_burst int; \
             ring text := '{schema}.' || quote_ident('seg_' || new.ring_slot); \
         begin \
             select burst into current_burst from {schema}.generative_audit_burst; \
             insert into {schema}.generative_audit_sealed \
                 values (new.seg_seq, current_burst, new.bucket_count, new.row_count); \
             execute format('insert into {schema}.generative_audit_keys \
                 select distinct $1, $2, src_table, key, op from %s', ring) \
                 using new.seg_seq, current_burst; \
             return null; \
         end $audit$; \
         create trigger generative_audit_on_seal after update of fence_snapshot on {schema}.segments \
             for each row when (old.fence_snapshot is null and new.fence_snapshot is not null) \
             execute function {schema}.generative_audit_on_seal(); \
         create function {schema}.generative_audit_on_claim() returns trigger \
         language plpgsql as $audit$ \
         begin \
             insert into {schema}.generative_audit_claims \
                 values (new.seg_seq, new.bucket, new.claimed_by); \
             return null; \
         end $audit$; \
         create trigger generative_audit_on_claim after insert on {schema}.seg_claims \
             for each row execute function {schema}.generative_audit_on_claim();"
    )
}

impl super::ConcurrentBackend for ManualBackend {
    type Applier = ManualApplier;

    fn set_wiring(&mut self, wiring: &[crate::model::Wiring]) {
        self.wiring = wiring.to_vec();
    }

    async fn applier(&self) -> Result<ManualApplier, ManualBackendError> {
        let raw = match connect_app(&self.roles, self.source_schema.as_deref()).await? {
            Some(app) => app,
            None => connect_raw(&self.config).await?,
        };
        Ok(ManualApplier {
            raw,
            tables: self.tables.clone(),
        })
    }

    async fn start_drain_audit(&mut self) -> Result<(), ManualBackendError> {
        let schema = quote_ident(self.config.schema());
        self.raw.batch_execute(&drain_audit_ddl(&schema)).await?;
        Ok(())
    }

    async fn strict_audit(
        &mut self,
        targets: &[String],
    ) -> Result<Vec<String>, ManualBackendError> {
        if !self.strict_audit {
            return Ok(Vec::new());
        }
        let facade =
            trellis::Trellis::connect(self.config.clone(), trellis::TrellisOptions::default())
                .await?;
        let worker = trellis::dev::staging::SelfCheckWorkerOptions::new(Duration::from_secs(30));
        let mut failures = Vec::new();
        for target in targets {
            let job = facade
                .self_check(target, trellis::SelfCheckMode::Strict, QUIESCE_TIMEOUT)
                .await?;
            // The engine's own worker may run the job too: a claim is
            // exclusive, so whichever page this loop doesn't get is the
            // worker's, and the poll below waits for the job to end.
            let deadline = std::time::Instant::now() + QUIESCE_TIMEOUT + Duration::from_secs(60);
            let finished = loop {
                trellis::dev::staging::work_self_check_once(&self.pool, "generative", &worker)
                    .await
                    .map_err(trellis::TrellisError::SelfCheck)?;
                let Some(polled) = facade.self_check_job(job.id).await? else {
                    break None;
                };
                if polled.report.is_some() || polled.error.is_some() {
                    break Some(polled);
                }
                if std::time::Instant::now() > deadline {
                    break Some(polled);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            };
            match finished {
                None => failures.push(format!("{target}: the self_check job vanished")),
                Some(job) => match job.report {
                    Some(report) => match &report.outcome {
                        trellis::SelfCheckOutcome::Converged => {
                            self.strict_audits_converged += 1;
                        }
                        // Not a verdict on correctness: a definition an
                        // operator action left paused, or one reading it
                        // (reported `catching_up`), is checked by the
                        // run's unexpected-pause check (`run::pause`).
                        trellis::SelfCheckOutcome::NotLive(_) => {}
                        _ => failures.push(format!("{target}: {report:#?}")),
                    },
                    None => failures.push(format!(
                        "{target}: the job ended {:?} with no report: {:?}",
                        job.state, job.error
                    )),
                },
            }
        }
        facade.shutdown().await?;
        Ok(failures)
    }

    async fn begin_burst(&mut self, burst: usize) -> Result<(), ManualBackendError> {
        let burst = i32::try_from(burst).expect("a run has fewer than 2^31 bursts");
        self.raw
            .execute("update generative_audit_burst set burst = $1", &[&burst])
            .await?;
        Ok(())
    }

    async fn drain_audit(&mut self) -> Result<super::DrainAudit, ManualBackendError> {
        let row = self
            .raw
            .query_one(
                "select \
                   (select count(*) from generative_audit_sealed), \
                   (select count(*) from generative_audit_sealed where bucket_count > 1), \
                   (select count(*) from ( \
                       select s.seg_seq from generative_audit_sealed s \
                       join generative_audit_claims c using (seg_seq) \
                       where s.bucket_count > 1 \
                       group by s.seg_seq \
                       having count(distinct c.claimed_by) >= 2) split), \
                   (select coalesce(max(n), 0) from ( \
                       select count(distinct claimed_by) as n from generative_audit_claims \
                       group by seg_seq) workers), \
                   (select coalesce(max(row_count), 0) from generative_audit_sealed), \
                   (select count(*) from ( \
                       select 1 from generative_audit_keys \
                       group by burst, src_table, key \
                       having count(distinct seg_seq) >= 2) keys)",
                &[],
            )
            .await?;
        let count = |i: usize| row.get::<_, i64>(i) as u64;
        Ok(super::DrainAudit {
            sealed: count(0),
            split: count(1),
            split_across_workers: count(2),
            max_workers_per_batch: count(3),
            max_rows_per_batch: count(4),
            keys_in_several_batches: count(5),
        })
    }

    async fn act(
        &mut self,
        program: &Program,
        action: &BurstAction,
    ) -> Result<(), ManualBackendError> {
        if let BurstAction::Install { def } = action {
            // The same front door as an up-front install: the tables went
            // in with the first `install`.
            let def = program.defs[*def].clone();
            return super::Backend::install(
                self,
                &Program {
                    tables: Vec::new(),
                    defs: vec![def],
                    def_install_after_op: vec![0],
                    ops: Vec::new(),
                    restart_after_ops: Vec::new(),
                    scale_out_after_ops: Vec::new(),
                },
            )
            .await;
        }
        if self.operator.is_none() {
            self.operator = Some(
                trellis::Trellis::connect(self.config.clone(), trellis::TrellisOptions::default())
                    .await?,
            );
        }
        let operator = self.operator.as_ref().expect("connected just above");
        let address = |target: &str, column: &Option<String>| match column {
            Some(column) => format!("{target}.{column}"),
            None => target.to_string(),
        };
        match action {
            BurstAction::RequestBackfill { table } => operator.request_backfill(table).await?,
            BurstAction::Pause { target, column } => {
                operator
                    .apply(&format!("PAUSE TRANSFORM {}", address(target, column)))
                    .await?;
            }
            BurstAction::Resume { target, column } => {
                operator
                    .apply(&format!("RESUME TRANSFORM {}", address(target, column)))
                    .await?;
            }
            BurstAction::Alter { def, field, expr } => {
                // `ALTER TRANSFORM` refuses a transform that isn't `live`
                // (`TransformNotLive`): one a resume or an earlier `ALTER` is
                // still rebuilding waits for it first.
                sql::await_settled(&self.raw, std::slice::from_ref(&**def), QUIESCE_TIMEOUT)
                    .await?;
                operator
                    .apply(&format!(
                        "ALTER TRANSFORM {} ALTER {field} AS {expr}",
                        def.target
                    ))
                    .await?;
            }
            BurstAction::EditField { def, edit } => {
                // As for `Alter`: the statement refuses a transform that
                // isn't `live`.
                sql::await_settled(&self.raw, std::slice::from_ref(&**def), QUIESCE_TIMEOUT)
                    .await?;
                let expr = |field: &str| {
                    let field = def
                        .fields
                        .iter()
                        .find(|f| f.name == field)
                        .expect("an added or altered field is in the definition it leaves");
                    sql::render_expr(&field.expr)
                };
                let change = match edit {
                    FieldEdit::Add { field, .. } => format!("ADD {} AS {field}", expr(field)),
                    FieldEdit::Alter { field } => format!("ALTER {field} AS {}", expr(field)),
                    FieldEdit::Drop { field } => format!("DROP {field}"),
                };
                operator
                    .apply(&format!("ALTER TRANSFORM {} {change}", def.target))
                    .await?;
                let at = self
                    .defs
                    .iter()
                    .position(|d| d.target == def.target)
                    .expect("an edit names an installed definition — a generator bug");
                self.defs[at] = (**def).clone();
            }
            BurstAction::Drop { target } => {
                operator.apply(&format!("PAUSE TRANSFORM {target}")).await?;
                operator.apply(&format!("DROP TRANSFORM {target}")).await?;
                // The oracle stops checking the definition, so check here
                // that the drop took its target with it.
                if let Some(def) = self.defs.iter().find(|def| &def.target == target) {
                    let qualified = qualified_target_table(&self.target_schema, def);
                    let remains: bool = self
                        .raw
                        .query_one("select to_regclass($1) is not null", &[&qualified])
                        .await?
                        .get(0);
                    if remains {
                        return Err(ManualBackendError::DroppedTargetRemains {
                            target: target.clone(),
                        });
                    }
                }
                self.defs.retain(|def| &def.target != target);
            }
            BurstAction::Define { def, .. } => {
                super::Backend::install(
                    self,
                    &Program {
                        tables: Vec::new(),
                        defs: vec![(**def).clone()],
                        def_install_after_op: vec![0],
                        ops: Vec::new(),
                        restart_after_ops: Vec::new(),
                        scale_out_after_ops: Vec::new(),
                    },
                )
                .await?;
            }
            BurstAction::Install { .. } => unreachable!("handled above"),
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #1641: a bounded call that times out on a blocking join leaves
    /// nothing on the caller's runtime, so dropping that runtime (as a test
    /// thread's exit does to the properties' thread-local one) returns. A
    /// `tokio::time::timeout` over the same future on the caller's runtime
    /// would leave the `spawn_blocking` join there, and the drop would wait
    /// for it with no limit.
    #[test]
    fn a_timed_out_bounded_call_does_not_hold_up_the_callers_runtime() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let stuck = std::thread::spawn(|| std::thread::sleep(Duration::from_secs(3600)));
        let output = runtime.block_on(on_own_thread_within(
            Duration::from_millis(200),
            async move { tokio::task::spawn_blocking(move || stuck.join()).await },
        ));
        assert!(output.is_none(), "the stuck join times out");

        let (dropped_tx, dropped_rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            drop(runtime);
            let _ = dropped_tx.send(());
        });
        assert!(
            dropped_rx.recv_timeout(Duration::from_secs(10)).is_ok(),
            "dropping the caller's runtime waited on the timed-out call"
        );
    }

    #[test]
    fn a_bounded_call_that_finishes_returns_its_output() {
        let runtime = tokio::runtime::Runtime::new().expect("runtime");
        let output = runtime.block_on(on_own_thread_within(Duration::from_secs(10), async {
            tokio::task::spawn_blocking(|| 7).await.expect("join")
        }));
        assert_eq!(output, Some(7));
    }
}
