//! An ephemeral, disposable Postgres instance for integration tests, plus
//! per-scenario database isolation on top of one running instance.
//!
//! [`TestCluster`] owns one `postgres` server process listening on a unix
//! socket in a throwaway temp directory (and on loopback TCP only when
//! started with [`TestCluster::start_with_tcp`]); both are cleaned up when
//! it's dropped. [`TestCluster::create_isolated_database`] then hands out a fresh,
//! migrated database per logical test scenario, so several scenarios can
//! share one running instance — avoiding a repeated `initdb` per test —
//! without bleeding state into each other.
//!
//! Each test function is expected to own its own [`TestCluster`] as a local
//! variable. That keeps teardown a plain, guaranteed `Drop` at the end of
//! the test — including on panic/unwind — rather than relying on a shared
//! global that would risk leaking a `postgres` process, since Rust doesn't
//! run statics' destructors on normal process exit.
//!
//! `Drop` only covers a *normal unwind*, though. A signal-kill of the test
//! binary (Ctrl-C, an editor/CI cancel, SIGKILL) runs no destructor, so every
//! live cluster leaks its temp dir *and* the SysV shared-memory segment
//! Postgres holds as a startup interlock. Because that segment table is tiny
//! on macOS (`kern.sysv.shmmni` defaults to 32), a few killed runs exhaust it
//! and `initdb` starts failing for everyone. Since no handler
//! can trap SIGKILL, teardown can't be the only defense: [`TestCluster::start`]
//! first runs a self-healing reaper ([`reap_orphans_in`]) that sweeps orphaned
//! `trellis-testkit-*` dirs from dead prior runs, freeing each one's leaked
//! segment before allocating a new one. A killed run's postmaster doesn't die
//! with it either; it's reparented and keeps running, so the reaper also stops
//! a postmaster whose owning test process is gone.
//!
//! **Template.** `initdb` and the migrations run once per engine build, not
//! once per test: the `template` module keeps a migrated data directory under
//! `trellis-template-<key>` in the temp dir, shared by every test binary and
//! built behind a file lock. [`TestCluster::start`] copies it and starts its
//! own postmaster on the copy, and [`TestCluster::create_isolated_database`]
//! is `createdb -T trellis_template`. The reaper never touches a template: it
//! only sweeps `trellis-testkit-*`. Two things follow from the copy. Every
//! cluster started this way has the same `system_identifier` (as a
//! [`TestCluster::from_backup`] copy already shares its source's), and holds a
//! `trellis_template` database next to the test's own. A test that needs two
//! servers with different identifiers (a restore into another cluster, a
//! `pg_upgrade`) starts them with [`TestCluster::start_initdb`];
//! [`TestCluster::start_in`] also runs `initdb`.
//!
//! **Teardown.** Dropping a cluster stops the postmaster with SIGQUIT (the
//! immediate shutdown `pg_ctl stop -m immediate` sends) and waits on the
//! child, falling back to `pg_ctl` and then SIGKILL; whichever way it dies,
//! the SysV segment is freed. The cluster's directory goes with it, so a
//! [`TestDatabase`] does not run `dropdb` (its checkpoint costs more than
//! the rest of the teardown) unless the cluster was marked
//! [`TestCluster::long_lived`], as a property test's thread-local cluster is.
//!
//! **Extra server settings.** `TRELLIS_TESTKIT_PG_OPTIONS` holds
//! whitespace-separated `key=value` pairs, each passed to `postgres` as its
//! own `-c key=value` after the built-in ones (so a later one wins), e.g.
//! `TRELLIS_TESTKIT_PG_OPTIONS='shared_buffers=1GB checkpoint_timeout=1min
//! max_wal_size=4GB'` for a benchmark on disk. No shell parsing or quoting: a
//! value can't contain whitespace, and a token without `=` (or with an empty
//! key) panics rather than being passed through. See [`extra_pg_options`].

use crate::faketime::FakeClock;
use std::fs;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Condvar, Mutex, MutexGuard, Once, PoisonError};
use std::time::{Duration, Instant};
#[cfg(feature = "engine-access")]
use trellis::dev::pool::Pool;
use trellis::{Config, migrate};

mod template;
pub mod tls;

static COUNTER: AtomicU32 = AtomicU32::new(0);

fn unique_suffix() -> String {
    format!(
        "{}-{}",
        std::process::id(),
        COUNTER.fetch_add(1, Ordering::Relaxed)
    )
}

/// Cap on concurrently-live clusters within a test process. Each running
/// `postgres` holds one SysV shared-memory segment as a startup interlock,
/// and macOS's `kern.sysv.shmseg` defaults to 8; without a cap, libtest
/// fanning tests across many cores starts enough clusters at once to exhaust
/// the segment table and fail `initdb`.
///
/// Clusters come from two pools, so the most live at once is
/// `MAX_LIVE_CLUSTERS + MAX_RESTORED_CLUSTERS` (6 on macOS), still under the
/// limit.
/// [`TestCluster::start`] takes from [`CLUSTERS`];
/// [`TestCluster::from_backup`] takes from [`RESTORED_CLUSTERS`]. A restore
/// is the one place a test starts a second cluster while it still holds its
/// first, and with a single pool, `MAX_LIVE_CLUSTERS` tests each holding
/// one and waiting in `from_backup` for another would wait forever. With two, a restore only ever
/// waits on other restores, which wait on nothing unless they restore again, so one level of
/// nesting can't deadlock.
///
/// Linux has no such limit worth a cap (SysV segments are bounded by memory
/// there), so it allows 16, the width of the box `verify` runs on: a test
/// binary at 16 threads with 4 clusters spends most of its time waiting for a
/// permit.
#[cfg(target_os = "linux")]
const MAX_LIVE_CLUSTERS: usize = 16;
#[cfg(not(target_os = "linux"))]
const MAX_LIVE_CLUSTERS: usize = 4;
/// Cap on clusters started by [`TestCluster::from_backup`]; see
/// [`MAX_LIVE_CLUSTERS`].
const MAX_RESTORED_CLUSTERS: usize = 2;

/// How long a wait for a permit may go without *any* permit in its pool
/// being released before it panics. The deadline resets on every release,
/// so a long queue behind busy tests never trips it; only a pool where
/// nothing moves at all does, which is a deadlock rather than contention:
/// e.g. tests that each hold a restored cluster and restore again. Generous,
/// because a long-running property can legitimately hold a cluster for many
/// minutes.
const PERMIT_STALL_TIMEOUT: Duration = Duration::from_secs(30 * 60);

static CLUSTERS: PermitPool = PermitPool::new("cluster", MAX_LIVE_CLUSTERS, PERMIT_STALL_TIMEOUT);
static RESTORED_CLUSTERS: PermitPool = PermitPool::new(
    "restored-cluster",
    MAX_RESTORED_CLUSTERS,
    PERMIT_STALL_TIMEOUT,
);

/// A counting semaphore over live clusters. See [`MAX_LIVE_CLUSTERS`].
struct PermitPool {
    name: &'static str,
    max: usize,
    stall_timeout: Duration,
    state: Mutex<PoolState>,
    released: Condvar,
}

struct PoolState {
    live: usize,
    /// Bumped on every release, so a waiter can tell a pool that is moving
    /// from one that is stuck.
    releases: u64,
}

impl PermitPool {
    const fn new(name: &'static str, max: usize, stall_timeout: Duration) -> Self {
        Self {
            name,
            max,
            stall_timeout,
            state: Mutex::new(PoolState {
                live: 0,
                releases: 0,
            }),
            released: Condvar::new(),
        }
    }

    // A panic elsewhere while the lock is held says nothing about the count,
    // so poisoning is ignored rather than cascading into every later test.
    fn lock(&self) -> MutexGuard<'_, PoolState> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Waits for a free permit. Panics if the pool is full and no permit is
    /// released for [`PermitPool::stall_timeout`], rather than hanging the
    /// test binary with no error.
    fn acquire(&'static self) -> ClusterPermit {
        let mut state = self.lock();
        let mut stall = StallClock::start(self.stall_timeout, state.releases, Instant::now());
        while state.live >= self.max {
            let remaining = stall.remaining(state.releases, Instant::now());
            if remaining.is_zero() {
                let held = state.live;
                // Unlock before panicking so the pool stays usable.
                drop(state);
                panic!(
                    "{} permit exhausted: {held} of {} held and none released in {:?}; \
                     is a test holding a cluster while it waits for another (nested from_backup)?",
                    self.name, self.max, self.stall_timeout
                );
            }
            state = self
                .released
                .wait_timeout(state, remaining)
                .unwrap_or_else(PoisonError::into_inner)
                .0;
        }
        state.live += 1;
        ClusterPermit { pool: self }
    }
}

/// When a permit wait counts as stalled: `timeout` after the last release
/// it saw, or after it started if it has seen none. Takes the time as an
/// argument so the reset can be tested without sleeping.
struct StallClock {
    timeout: Duration,
    seen: u64,
    deadline: Instant,
}

impl StallClock {
    fn start(timeout: Duration, releases: u64, now: Instant) -> Self {
        Self {
            timeout,
            seen: releases,
            deadline: now + timeout,
        }
    }

    /// How much longer the wait may go, given the pool's release count at
    /// `now`. A release since the last call restarts the clock; zero means
    /// stalled. Checked on every wakeup, a timed-out one included, so a
    /// waiter that no release woke still sees the count move.
    fn remaining(&mut self, releases: u64, now: Instant) -> Duration {
        if releases != self.seen {
            self.seen = releases;
            self.deadline = now + self.timeout;
        }
        self.deadline.saturating_duration_since(now)
    }
}

/// RAII permit for one live cluster. Acquired before `initdb` and released
/// only when dropped — which, for a permit held in [`TestCluster`], happens
/// after the server has been stopped and its segment freed. Held as a local
/// first in `start()` so a panic during setup releases it rather than
/// deadlocking later tests.
struct ClusterPermit {
    pool: &'static PermitPool,
}

impl Drop for ClusterPermit {
    fn drop(&mut self) {
        let mut state = self.pool.lock();
        state.live -= 1;
        state.releases += 1;
        drop(state);
        // One waiter is enough: the others see `releases` move when their
        // own stall deadline wakes them (see `StallClock::remaining`).
        self.pool.released.notify_one();
    }
}

/// One ephemeral Postgres server, reachable over a unix socket (and, when
/// started with [`TestCluster::start_with_tcp`], over loopback TCP too).
pub struct TestCluster {
    root: PathBuf,
    data_dir: PathBuf,
    socket_dir: PathBuf,
    port: u16,
    /// Whether the server also listens on `127.0.0.1:port`. See
    /// [`TestCluster::start_with_tcp`].
    tcp: bool,
    /// Whether this cluster outlives its databases, so a [`TestDatabase`]
    /// must drop its database when it goes. See
    /// [`TestCluster::long_lived`].
    long_lived: bool,
    /// Whether the data directory is a copy of the migrated template, so the
    /// server holds [`template::TEMPLATE_DB`] to clone databases from.
    from_template: bool,
    /// Extra `key=value` server settings from
    /// [`TestCluster::start_with_settings`], re-applied by a restart.
    settings: Vec<String>,
    /// The wall clock the server runs on, when it has a fake one
    /// ([`TestCluster::start_with_fake_clock`]); a restart keeps it.
    clock: Option<FakeClock>,
    // Behind a `Mutex` so [`TestCluster::restart`] can replace the process
    // through a shared reference: the generative suite keeps its cluster in
    // a `thread_local` and only ever hands out `&TestCluster`.
    server: Mutex<Child>,
    // Released after `Drop` stops the server (fields drop after the explicit
    // `Drop::drop` body), so a freed permit means a freed shmem segment.
    _permit: ClusterPermit,
}

impl TestCluster {
    /// Initializes and starts a fresh, empty Postgres instance, waiting until
    /// it accepts connections. It runs at the default `wal_level`
    /// (`replica`), as a user's server would: Trellis needs nothing more. Panics on any setup failure —
    /// this is test-only scaffolding, not a place to build resilient error
    /// handling.
    pub fn start() -> Self {
        Self::start_listening(false)
    }

    /// Marks this cluster as one that serves many databases over its life,
    /// such as a property test's thread-local cluster that every case takes
    /// a database from. A [`TestDatabase`] on it drops its database when it
    /// goes, so the cases do not pile up. On a cluster not so marked the drop
    /// is skipped: the cluster is deleted with the test, and `DROP
    /// DATABASE`'s checkpoint costs ~110 ms per test.
    pub fn long_lived(mut self) -> Self {
        self.long_lived = true;
        self
    }

    /// [`TestCluster::start`], plus a loopback TCP listener on a free port
    /// that [`TestCluster::tcp_database_dsn`] reaches. For the few tests that
    /// need a TCP session rather than a unix-socket one: Postgres ignores
    /// the `tcp_keepalives_*`/`tcp_user_timeout` settings on a unix socket
    /// and always reads them back as `0` there.
    ///
    /// The port comes from binding `127.0.0.1:0` and letting it go just
    /// before the server starts, so another process can take it in between.
    /// When the server then fails to bind (`Address already in use` in its
    /// log), it is started again on a fresh port, up to [`PORT_ATTEMPTS`]
    /// times in all; any other startup failure panics at once, like any other
    /// setup failure here.
    pub fn start_with_tcp() -> Self {
        Self::start_listening(true)
    }

    /// [`TestCluster::start`], but with the cluster's directory created under
    /// `parent` rather than the system temp dir: for a run that needs the
    /// cluster on a real disk, where the temp dir is a tmpfs (fsync, full-page
    /// writes and WAL bandwidth cost nothing there). `parent` must exist, and
    /// be short enough that the socket path stays under Postgres's 107-byte
    /// limit. Orphans a killed earlier run left under `parent` are reaped
    /// first, as [`TestCluster::start`] does for the temp dir.
    pub fn start_in(parent: &Path) -> Self {
        reap_orphans_in(parent);
        Self::start_listening_in(parent, false, DataDirSource::Initdb, Vec::new(), false)
    }

    /// [`TestCluster::start`], but with a data directory of its own from
    /// `initdb` rather than a copy of the shared template, so the cluster has
    /// its own `system_identifier` (every other cluster here shares one) and
    /// no `trellis_template` database. For a test that simulates two
    /// distinct servers, such as a restore into a different cluster or a
    /// `pg_upgrade`. Costs ~300 ms more than [`TestCluster::start`].
    pub fn start_initdb() -> Self {
        reap_orphans_once();
        Self::start_listening_in(
            &std::env::temp_dir(),
            false,
            DataDirSource::Initdb,
            Vec::new(),
            false,
        )
    }

    fn start_listening(tcp: bool) -> Self {
        // Reclaim segments/dirs leaked by prior runs that were killed before
        // `Drop` could stop their server. Once per process is enough: our own
        // live clusters are protected by the liveness check, and `Drop` frees
        // this process's segments directly, so nothing new to reap accrues
        // from us mid-run.
        reap_orphans_once();
        Self::start_listening_in(
            &std::env::temp_dir(),
            tcp,
            DataDirSource::Template,
            Vec::new(),
            false,
        )
    }

    /// [`TestCluster::start`], with the server preloaded with libfaketime
    /// (`lib`, from [`crate::faketime::require`]) so [`TestCluster::step_clock`]
    /// can move its wall clock. A restart keeps the clock and its offset.
    pub fn start_with_fake_clock(lib: &Path) -> Self {
        reap_orphans_once();
        Self::start_listening_with(
            &std::env::temp_dir(),
            false,
            DataDirSource::Template,
            Vec::new(),
            false,
            Some(lib.to_path_buf()),
            &mut free_loopback_port,
        )
    }

    /// Puts the server's wall clock `seconds` ahead of real time (behind,
    /// when negative), replacing any earlier step. Running backends see it
    /// at once. Panics on a cluster without a fake clock.
    pub fn step_clock(&self, seconds: i64) {
        self.clock
            .as_ref()
            .expect("step_clock needs a cluster started with start_with_fake_clock")
            .set_offset(seconds);
    }

    /// How far the server's wall clock stands ahead of real time (behind,
    /// when negative): the last [`TestCluster::step_clock`], or zero. Panics
    /// on a cluster without a fake clock.
    pub fn clock_offset(&self) -> i64 {
        self.clock
            .as_ref()
            .expect("clock_offset needs a cluster started with start_with_fake_clock")
            .offset()
    }

    /// [`TestCluster::start`], with each `key=value` of `settings` passed to
    /// `postgres` as `-c key=value` (and again by [`TestCluster::restart`]):
    /// for a test that needs a postmaster-level setting such as
    /// `shared_preload_libraries`. They follow the built-in settings, so a
    /// setting here wins over them.
    pub fn start_with_settings(settings: &[&str]) -> Self {
        reap_orphans_once();
        Self::start_listening_in(
            &std::env::temp_dir(),
            false,
            DataDirSource::Template,
            settings.iter().map(|s| s.to_string()).collect(),
            false,
        )
    }

    /// [`TestCluster::start_with_tcp`], with TLS on. The server listens on
    /// loopback TCP only over TLS (its `pg_hba.conf` has `hostssl` entries
    /// and no `host` one), and the database `certdb` also demands a client
    /// certificate. The unix socket stays plaintext: Postgres cannot carry
    /// TLS over it. The throwaway certificates are in
    /// [`TestCluster::tls_dir`]. Needs `openssl` on `PATH`.
    pub fn start_with_tls() -> Self {
        Self::start_with_tls_settings(&[])
    }

    /// [`TestCluster::start_with_tls`], plus `settings` as
    /// [`TestCluster::start_with_settings`] passes them.
    pub fn start_with_tls_settings(settings: &[&str]) -> Self {
        reap_orphans_once();
        Self::start_listening_in(
            &std::env::temp_dir(),
            true,
            DataDirSource::Template,
            settings.iter().map(|s| s.to_string()).collect(),
            true,
        )
    }

    /// The directory of a [`TestCluster::start_with_tls`] cluster's
    /// certificates: `ca.crt`, `other-ca.crt` (a CA that signed nothing),
    /// `server.crt`, and the `client.crt`/`client.key` pair (common name
    /// `postgres`). Removed with the cluster.
    pub fn tls_dir(&self) -> PathBuf {
        let dir = self.root.join("tls");
        assert!(
            dir.is_dir(),
            "tls_dir needs a cluster started with TestCluster::start_with_tls"
        );
        dir
    }

    fn start_listening_in(
        parent: &Path,
        tcp: bool,
        source: DataDirSource,
        settings: Vec<String>,
        tls: bool,
    ) -> Self {
        Self::start_listening_with(
            parent,
            tcp,
            source,
            settings,
            tls,
            None,
            &mut free_loopback_port,
        )
    }

    /// [`TestCluster::start_listening_in`], with the loopback port for a TCP
    /// listener chosen by `pick_port`, called once per attempt (see
    /// [`PORT_ATTEMPTS`]) and never for a unix-socket-only cluster. A seam so
    /// a test can force the first attempt onto a port it holds.
    fn start_listening_with(
        parent: &Path,
        tcp: bool,
        source: DataDirSource,
        mut settings: Vec<String>,
        tls: bool,
        fake_clock_lib: Option<PathBuf>,
        pick_port: &mut dyn FnMut() -> u16,
    ) -> Self {
        // The template is built (or found) before taking a permit: building
        // it starts a cluster of its own, and a thread holding a permit while
        // it waits for that one could starve it.
        let template = (source == DataDirSource::Template).then(template::data_dir);
        // Gate concurrent clusters before any `initdb`; a local so setup
        // panics release it, then moved into the returned cluster.
        let permit = CLUSTERS.acquire();

        let root = parent.join(format!("trellis-testkit-{}", unique_suffix()));
        let data_dir = root.join("data");
        let socket_dir = root.join("sock");
        fs::create_dir_all(&socket_dir).expect("create socket dir");

        if let Some(template) = template {
            template::mark_used(template);
            copy_data_dir(template, &data_dir);
        } else {
            // `initdb`'s bootstrap backend transiently allocates a SysV segment,
            // so on a machine whose small system-wide table (macOS `shmmni`
            // defaults to 32) is under pressure from other Postgres instances it
            // can fail spuriously. Retry a few times with backoff before giving
            // up — the pressure is transient as other segments are freed.
            run_with_retries(
                || {
                    // A failed `initdb` can leave a partial data dir it would then
                    // refuse to reuse, so clear it before each attempt.
                    let _ = fs::remove_dir_all(&data_dir);
                    initdb_command(&data_dir)
                },
                "initdb",
            );
        }

        // Unix-socket-only clusters all share 5432: the port only names the
        // socket file, which lives in each cluster's own directory. A TCP
        // listener needs a port nobody else holds, picked only now, after
        // `initdb`, so the window in which another process could take it is
        // milliseconds rather than seconds. Should another process take it
        // even so, the server starts again on a new one: see `PORT_ATTEMPTS`.
        let port: u16 = if tcp { pick_port() } else { 5432 };

        if tls {
            let tls_dir = root.join("tls");
            tls::write_material(&tls_dir);
            settings.extend(tls::settings(&tls_dir));
        }

        let log_path = root.join("postgres.log");
        let clock = fake_clock_lib.map(|lib| FakeClock::new(lib, &root));
        let server = spawn_server(
            &data_dir,
            &socket_dir,
            port,
            tcp,
            &log_path,
            &settings,
            clock.as_ref(),
        );

        // Built before the wait, so a panic anywhere below drops the cluster,
        // which stops the server and deletes the directory.
        let mut cluster = Self {
            root,
            data_dir,
            socket_dir,
            port,
            tcp,
            long_lived: false,
            from_template: template.is_some(),
            settings,
            clock,
            server: Mutex::new(server),
            _permit: permit,
        };
        let mut attempt = 1;
        let mut attempt_log_start = 0;
        loop {
            let Err(failure) = cluster.poll_ready(&log_path, attempt_log_start) else {
                return cluster;
            };
            // Only what this attempt logged: an earlier attempt's bind
            // failure must not excuse a different failure of this one.
            let log = fs::read(&log_path).unwrap_or_default();
            let attempt_log =
                String::from_utf8_lossy(&log[attempt_log_start.min(log.len())..]).into_owned();
            let port_taken = tcp
                && matches!(failure, ReadyFailure::Exited(_))
                && attempt_log.contains(ADDRESS_IN_USE);
            if !port_taken || attempt == PORT_ATTEMPTS {
                panic!(
                    "postgres {failure} (port attempt {attempt} of {PORT_ATTEMPTS}); log:\n{}",
                    String::from_utf8_lossy(&log)
                );
            }
            // The server lost the race for the port and has exited (and been
            // reaped by `poll_ready`). Start again on a fresh port, in the
            // same directory: `postgres` binds its TCP port before it takes
            // a shared-memory segment or creates its unix socket, and the
            // `postmaster.pid` it wrote before the bind it removes on the way
            // out, so a failed bind leaves nothing to clean up (the test of
            // this checks the socket directory).
            attempt += 1;
            attempt_log_start = log.len();
            cluster.port = pick_port();
            *cluster.server.get_mut().unwrap_or_else(|e| e.into_inner()) = spawn_server(
                &cluster.data_dir,
                &cluster.socket_dir,
                cluster.port,
                tcp,
                &log_path,
                &cluster.settings,
                cluster.clock.as_ref(),
            );
        }
    }

    /// Waits until the server accepts connections, panicking, with the log,
    /// if it exits or does not within the [`TestCluster::poll_ready`] deadline.
    fn wait_ready(&self, log_path: &Path, log_start: usize) {
        if let Err(failure) = self.poll_ready(log_path, log_start) {
            let log = fs::read_to_string(log_path).unwrap_or_default();
            panic!("postgres {failure}; log:\n{log}");
        }
    }

    /// Polls `pg_isready` until it succeeds, the server exits, or 60 s pass
    /// (a loaded CI runner can take over 10 s).
    /// Returns as soon as the server has exited rather than waiting out the
    /// deadline, reaping it. A timeout with nothing logged past `log_start`
    /// (the log's length when this server was spawned) is reported apart:
    /// the server hung before its first log line, not in startup.
    fn poll_ready(&self, log_path: &Path, log_start: usize) -> Result<(), ReadyFailure> {
        let deadline = Instant::now() + Duration::from_secs(60);
        loop {
            let status = Command::new("pg_isready")
                .arg("-h")
                .arg(&self.socket_dir)
                .arg("-p")
                .arg(self.port.to_string())
                .arg("-U")
                .arg("postgres")
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status();

            if matches!(status, Ok(s) if s.success()) {
                return Ok(());
            }

            // A server that has exited will never answer: don't wait out the
            // deadline. Checked after `pg_isready`, so one that came up and
            // was stopped since still counts as having been ready.
            let exited = self.server.lock().expect("server lock").try_wait();
            if let Ok(Some(status)) = exited {
                return Err(ReadyFailure::Exited(status));
            }
            if Instant::now() >= deadline {
                let logged = fs::metadata(log_path).map_or(0, |m| m.len() as usize);
                return Err(if logged <= log_start {
                    ReadyFailure::Silent
                } else {
                    ReadyFailure::TimedOut
                });
            }

            // Real startup takes ~15 ms; a coarse poll would be the bulk of it.
            std::thread::sleep(Duration::from_millis(5));
        }
    }

    /// The temp directory backing this instance (data dir, socket dir,
    /// log). Exposed mainly so tests of the harness itself can assert it's
    /// gone after teardown.
    pub fn root(&self) -> &Path {
        &self.root
    }

    /// The cluster's data directory (inside [`TestCluster::root`]).
    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    /// The directory holding the cluster's unix socket; libpq and most
    /// Postgres clients take it as the `host`.
    pub fn socket_dir(&self) -> &Path {
        &self.socket_dir
    }

    /// The port the server listens on. With no TCP listener it only names
    /// the socket file (`.s.PGSQL.<port>`) inside
    /// [`TestCluster::socket_dir`].
    pub fn port(&self) -> u16 {
        self.port
    }

    /// The OS process id of the `postgres` server. Exposed mainly so tests
    /// of the harness itself can assert the process has exited after
    /// teardown.
    pub fn server_pid(&self) -> u32 {
        self.server.lock().expect("server lock").id()
    }

    /// Stops the server and starts it again on the same data directory,
    /// socket and port, waiting until it accepts connections. Every open
    /// connection is severed, the way a real Postgres restart severs them;
    /// data and configuration survive.
    ///
    /// [`StopMode::Fast`] is an orderly shutdown (a shutdown checkpoint, then
    /// exit). [`StopMode::Immediate`] skips the checkpoint, so the next start
    /// runs crash recovery from WAL — the same path a power loss takes.
    ///
    /// Panics if the server doesn't stop or doesn't come back, like the rest
    /// of this module.
    pub fn restart(&self, mode: StopMode) {
        self.while_stopped(mode, || {});
    }

    /// Takes a cold, file-level backup: stops the server with a
    /// [`StopMode::Fast`] shutdown (so the copy is of a cleanly shut-down
    /// cluster, shutdown checkpoint and all), copies the whole data
    /// directory, and starts the server again on the original. Every open
    /// connection is severed, as with [`TestCluster::restart`].
    ///
    /// The backup lives in its own temp directory until the returned
    /// [`ClusterBackup`] is dropped. It is a full copy of the cluster, WAL
    /// included, so drop it as soon as it has been restored from.
    pub fn cold_backup(&self) -> ClusterBackup {
        let root = std::env::temp_dir().join(format!("trellis-testkit-{}", unique_suffix()));
        let backup = ClusterBackup { root };
        fs::create_dir_all(&backup.root).expect("create backup dir");
        self.while_stopped(StopMode::Fast, || {
            copy_data_dir(&self.data_dir, &backup.data_dir());
        });
        backup
    }

    /// Starts a new, independent cluster on a copy of `backup`'s data
    /// directory, in its own temp directory and on its own socket, and waits
    /// until it accepts connections. The server comes up the way a restored
    /// production server would: from the backed-up files, with no `initdb`
    /// and no migration. Every database the backed-up cluster had is there
    /// under the same name; [`TestCluster::database_dsn`] reaches one.
    ///
    /// `backup` is copied, not consumed, so it can be restored from more
    /// than once. Torn down on drop like any other [`TestCluster`].
    ///
    /// Safe to call while holding the cluster the backup came from: restored
    /// clusters have their own, smaller cap (see `MAX_LIVE_CLUSTERS`), so a
    /// restore never waits on a regular cluster being dropped. Restoring
    /// again while holding a *restored* cluster isn't covered by that; if
    /// that exhausts the restored pool, this panics after a long stall
    /// rather than hanging.
    pub fn from_backup(backup: &ClusterBackup) -> Self {
        reap_orphans_once();
        // From its own pool: the caller usually still holds the cluster the
        // backup came from. See `MAX_LIVE_CLUSTERS`.
        let permit = RESTORED_CLUSTERS.acquire();

        let root = std::env::temp_dir().join(format!("trellis-testkit-{}", unique_suffix()));
        let data_dir = root.join("data");
        let socket_dir = root.join("sock");
        fs::create_dir_all(&socket_dir).expect("create socket dir");
        copy_data_dir(&backup.data_dir(), &data_dir);

        let port: u16 = 5432;
        let log_path = root.join("postgres.log");
        let server = spawn_server(&data_dir, &socket_dir, port, false, &log_path, &[], None);

        let cluster = Self {
            root,
            data_dir,
            socket_dir,
            port,
            tcp: false,
            long_lived: false,
            // The backup's own databases are what it has.
            from_template: false,
            settings: Vec::new(),
            clock: None,
            server: Mutex::new(server),
            _permit: permit,
        };
        cluster.wait_ready(&log_path, 0);
        cluster
    }

    /// The libpq keyword/value connection string for database `name` on
    /// this cluster. Mostly for reaching a database on a cluster started
    /// [`TestCluster::from_backup`], which has no [`TestDatabase`] handle
    /// for it.
    pub fn database_dsn(&self, name: &str) -> String {
        format!(
            "host={} port={} user=postgres dbname={}",
            self.socket_dir.display(),
            self.port,
            name
        )
    }

    /// [`TestCluster::database_dsn`], but over loopback TCP rather than the
    /// unix socket. Panics unless this cluster was started with
    /// [`TestCluster::start_with_tcp`].
    pub fn tcp_database_dsn(&self, name: &str) -> String {
        assert!(
            self.tcp,
            "tcp_database_dsn needs a cluster started with TestCluster::start_with_tcp"
        );
        format!(
            "host=127.0.0.1 port={} user=postgres dbname={}",
            self.port, name
        )
    }

    /// Stops the server in `mode`, runs `while_down` with it stopped, then
    /// starts it again on the same data directory, socket and port and
    /// waits until it accepts connections.
    pub(crate) fn while_stopped(&self, mode: StopMode, while_down: impl FnOnce()) {
        self.step_off_epoch_start();
        let mut server = self.server.lock().expect("server lock");
        run_to_completion(
            Command::new("pg_ctl")
                .arg("stop")
                .arg("-D")
                .arg(&self.data_dir)
                .arg("-m")
                .arg(mode.as_pg_ctl_arg())
                .arg("-w")
                .arg("-t")
                .arg("30"),
            "pg_ctl stop",
        );
        let _ = server.wait();
        while_down();
        let log_path = self.root.join("postgres.log");
        let log_start = fs::metadata(&log_path).map_or(0, |m| m.len() as usize);
        *server = spawn_server(
            &self.data_dir,
            &self.socket_dir,
            self.port,
            self.tcp,
            &log_path,
            &self.settings,
            self.clock.as_ref(),
        );
        drop(server);
        self.wait_ready(&log_path, log_start);
    }

    /// Creates an empty database called `name` on this instance and returns
    /// its connection string (see [`TestCluster::database_dsn`]). Unlike
    /// [`TestCluster::create_empty_database`] there is no handle: the
    /// database lives until the cluster is torn down. That suits the
    /// `trellis-testkit` binary, whose database goes with its cluster.
    pub fn create_database(&self, name: &str) -> String {
        run_to_completion(
            Command::new("createdb")
                .arg("-h")
                .arg(&self.socket_dir)
                .arg("-p")
                .arg(self.port.to_string())
                .arg("-U")
                .arg("postgres")
                .arg(name),
            "createdb",
        );
        self.database_dsn(name)
    }

    /// Creates a fresh, uniquely-named, otherwise-empty database on this
    /// instance with its own connection pool. No migrations are applied —
    /// useful for tests that exercise [`trellis::migrate`] itself. Most
    /// callers want [`TestCluster::create_isolated_database`] instead.
    pub async fn create_empty_database(&self) -> TestDatabase {
        let name = format!("trellis_test_{}", unique_suffix());
        self.create_database(&name);
        self.test_database(name)
    }

    /// Creates a fresh, uniquely-named database on this instance, applies
    /// the engine's migrations to it, and returns a handle with its own
    /// connection pool. The database is dropped when the returned
    /// [`TestDatabase`] is dropped, so concurrent callers against the same
    /// [`TestCluster`] never see each other's tables or data.
    pub async fn create_isolated_database(&self) -> TestDatabase {
        if self.from_template {
            // A copy of the migrated template database, ~20 ms against ~90
            // for creating and migrating one.
            let name = format!("trellis_test_{}", unique_suffix());
            run_to_completion(
                Command::new("createdb")
                    .arg("-h")
                    .arg(&self.socket_dir)
                    .arg("-p")
                    .arg(self.port.to_string())
                    .arg("-U")
                    .arg("postgres")
                    .arg("-T")
                    .arg(template::TEMPLATE_DB)
                    .arg(&name),
                "createdb -T",
            );
            return self.test_database(name);
        }
        let db = self.create_empty_database().await;
        Self::migrate(&db).await;
        db
    }

    /// A handle, with its own pool, on the already-created database `name`,
    /// which the handle's `Drop` drops.
    fn test_database(&self, name: String) -> TestDatabase {
        let dsn = self.database_dsn(&name);
        TestDatabase {
            socket_dir: self.socket_dir.clone(),
            port: self.port,
            name,
            #[cfg(feature = "engine-access")]
            pool: Pool::new(&Config::from_dsn(dsn.clone()).expect("valid schema"))
                .expect("build pool for isolated database"),
            dsn,
            drop_on_drop: self.long_lived,
        }
    }

    async fn migrate(db: &TestDatabase) {
        let config = Config::from_dsn(db.dsn().to_string()).expect("valid schema");
        migrate(&config)
            .await
            .expect("apply migrations to isolated database");
    }
}

impl Drop for TestCluster {
    fn drop(&mut self) {
        // Postgres can't trap SIGKILL, so a straight `Child::kill()` would
        // skip shutdown and leak the SysV shared memory segment it allocates
        // as a startup interlock — one per teardown, quickly exhausting the
        // (often tiny, e.g. macOS's 32-segment) system table and breaking
        // every subsequent `initdb`. Stop it with SIGQUIT first (the
        // postmaster frees its segment on the way out), falling back to
        // `pg_ctl` and then SIGKILL on timeout.
        //
        // SIGQUIT is the immediate shutdown `pg_ctl stop -m immediate` sends,
        // but waiting on the child skips `pg_ctl -w`'s 100 ms poll. Immediate,
        // not fast: the data directory is deleted right after this, so the
        // shutdown checkpoint buys nothing.
        let server = self.server.get_mut().unwrap_or_else(|e| e.into_inner());
        let stopped = signal_and_wait(server, "QUIT", Duration::from_secs(10))
            || stop_via_pg_ctl(&self.data_dir, server);
        if !stopped {
            // Neither stopped it; SIGKILL can't clean up, so free the
            // segment ourselves from the pidfile before it's lost. Log it: a
            // fallback here is the one leak path teardown *can* see, and a
            // silent one turns into flaky `initdb` failures later.
            eprintln!(
                "testkit: could not stop postgres cleanly (pid {}); \
                 falling back to SIGKILL and reaping its shmem segment",
                server.id()
            );
            let _ = server.kill();
            let _ = server.wait();
        }
        // A postmaster that exited cleanly removed its pidfile; one that
        // did not left the segment behind.
        reap_shmem_segment(&self.data_dir);
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Sends `signal` (`kill -<signal>`) to `server` and waits up to `timeout`
/// for it to exit. Polls `try_wait` at 1 ms, so a server that exits in a few
/// milliseconds is reaped in a few milliseconds.
fn signal_and_wait(server: &mut Child, signal: &str, timeout: Duration) -> bool {
    if matches!(server.try_wait(), Ok(Some(_))) {
        return true;
    }
    let _ = Command::new("kill")
        .arg(format!("-{signal}"))
        .arg(server.id().to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let deadline = Instant::now() + timeout;
    loop {
        if matches!(server.try_wait(), Ok(Some(_))) {
            return true;
        }
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(1));
    }
}

/// The fallback stop: `pg_ctl stop -m immediate`, then reap the child.
fn stop_via_pg_ctl(data_dir: &Path, server: &mut Child) -> bool {
    let stopped = Command::new("pg_ctl")
        .arg("stop")
        .arg("-D")
        .arg(data_dir)
        .arg("-m")
        .arg("immediate")
        .arg("-w")
        .arg("-t")
        .arg("10")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if stopped {
        let _ = server.wait();
    }
    stopped
}

/// A cold, file-level copy of a stopped [`TestCluster`]'s data directory,
/// from [`TestCluster::cold_backup`]. Restore it with
/// [`TestCluster::from_backup`]. The copy is deleted when this is dropped.
///
/// It sits in a `trellis-testkit-<pid>-<n>` temp directory like a cluster's
/// own, so if the test process is killed before `Drop` runs, the next
/// [`TestCluster::start`]'s orphan reaper removes it (it has no
/// `postmaster.pid`, and its owning process is dead).
pub struct ClusterBackup {
    root: PathBuf,
}

impl ClusterBackup {
    fn data_dir(&self) -> PathBuf {
        self.root.join("data")
    }

    /// The temp directory holding the copy. Exposed so tests of the harness
    /// itself can assert it's gone after drop.
    pub fn root(&self) -> &Path {
        &self.root
    }
}

impl Drop for ClusterBackup {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.root);
    }
}

/// Copies a stopped cluster's data directory `from` to `to` (which must not
/// exist yet), keeping permissions: Postgres refuses to start on a data
/// directory anyone but its owner can read.
fn copy_data_dir(from: &Path, to: &Path) {
    run_to_completion(
        Command::new("cp").arg("-Rp").arg(from).arg(to),
        "copy data directory",
    );
}

/// A uniquely-named database on a [`TestCluster`], with its own connection
/// pool. On a cluster from [`TestCluster::long_lived`] the database is
/// dropped when this handle goes out of scope; on any other it is left for
/// the cluster's teardown to delete with everything else.
pub struct TestDatabase {
    socket_dir: PathBuf,
    port: u16,
    name: String,
    dsn: String,
    /// Whether `Drop` drops the database; see
    /// [`TestCluster::long_lived`].
    drop_on_drop: bool,
    /// A Trellis pool on the database, with Trellis's own session settings
    /// (`engine-access` only).
    #[cfg(feature = "engine-access")]
    pub pool: Pool,
}

impl TestDatabase {
    /// The libpq keyword/value connection string for this database.
    pub fn dsn(&self) -> &str {
        &self.dsn
    }

    /// The database's name, e.g. for building a second connection outside
    /// the pool (as [`crate::crash::OpenTransaction`] does).
    pub fn name(&self) -> &str {
        &self.name
    }
}

/// How many times [`TestDatabase`]'s `Drop` tries `dropdb` before giving up,
/// [`DROP_RETRY_DELAY`] apart.
const DROP_ATTEMPTS: u32 = 50;
const DROP_RETRY_DELAY: Duration = Duration::from_millis(100);

impl Drop for TestDatabase {
    fn drop(&mut self) {
        // The cluster is deleted with the test, so the drop (and its
        // checkpoint) would only delay that.
        if !self.drop_on_drop {
            return;
        }
        // `--force` (PG 13+) disconnects any backends still attached before
        // dropping, so teardown doesn't race connections just released to
        // `pool`. Retried in case a backend is still being torn down.
        for _ in 0..DROP_ATTEMPTS {
            let dropped = Command::new("dropdb")
                .arg("-h")
                .arg(&self.socket_dir)
                .arg("-p")
                .arg(self.port.to_string())
                .arg("-U")
                .arg("postgres")
                .arg("--force")
                .arg("--if-exists")
                .arg(&self.name)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .status()
                .is_ok_and(|status| status.success());
            if dropped {
                return;
            }
            std::thread::sleep(DROP_RETRY_DELAY);
        }
        eprintln!(
            "testkit: could not drop database {} after {DROP_ATTEMPTS} attempts; \
             it is leaked",
            self.name
        );
    }
}

/// How [`TestCluster::restart`] stops the server (`pg_ctl stop -m <mode>`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StopMode {
    /// Roll back open transactions, disconnect clients, write a shutdown
    /// checkpoint, exit.
    Fast,
    /// Exit without a shutdown checkpoint. The next start replays WAL from
    /// the last checkpoint, as after a crash.
    Immediate,
}

impl StopMode {
    fn as_pg_ctl_arg(self) -> &'static str {
        match self {
            StopMode::Fast => "fast",
            StopMode::Immediate => "immediate",
        }
    }
}

/// How many ports a TCP cluster tries before giving up. A port is picked
/// ([`free_loopback_port`]) and released before `postgres` binds it, and in
/// between anything can take it: another cluster that picked the same port,
/// or the ephemeral port of any outgoing connection (the kernel hands out
/// both from the same range), of which a loaded `cargo test --workspace`
/// opens many. When the server then fails to bind,
/// [`TestCluster::start_listening_with`] starts it again on a fresh port.
/// Each retry is another independent draw, so a few is plenty.
const PORT_ATTEMPTS: u32 = 5;

/// What `postgres` logs, from the OS error text, when it cannot bind its
/// port. The only startup failure retried on a new port; any other panics.
const ADDRESS_IN_USE: &str = "Address already in use";

/// Why [`TestCluster::poll_ready`] gave up.
enum ReadyFailure {
    /// The server process exited (and has been reaped).
    Exited(std::process::ExitStatus),
    /// The server was still running but not accepting connections after 60 s.
    TimedOut,
    /// As `TimedOut`, but the server had logged nothing since it was spawned.
    Silent,
}

impl std::fmt::Display for ReadyFailure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ReadyFailure::Exited(status) => write!(f, "exited ({status}) before becoming ready"),
            ReadyFailure::TimedOut => write!(f, "did not become ready in time"),
            ReadyFailure::Silent => write!(
                f,
                "is running but logged nothing before the deadline: it hung before \
                 startup (on a fake clock, suspect libfaketime's init)"
            ),
        }
    }
}

/// A loopback TCP port that was free a moment ago. See [`PORT_ATTEMPTS`] for
/// the race this leaves open.
fn free_loopback_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .and_then(|listener| listener.local_addr())
        .expect("find a free loopback port")
        .port()
}

/// Starts `postgres` on `data_dir`, appending its output to `log_path` (so a
/// [`TestCluster::restart`] keeps the log from before the restart). It
/// listens on loopback TCP as well as the unix socket only when `tcp` is set.
fn spawn_server(
    data_dir: &Path,
    socket_dir: &Path,
    port: u16,
    tcp: bool,
    log_path: &Path,
    settings: &[String],
    clock: Option<&FakeClock>,
) -> Child {
    let log_file = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
        .expect("create postgres log file");
    let mut command = Command::new("postgres");
    command
        .arg("-D")
        .arg(data_dir)
        .arg("-h")
        // Unix socket only unless the cluster asked for loopback TCP.
        .arg(if tcp { "127.0.0.1" } else { "" })
        .arg("-k")
        .arg(socket_dir)
        .arg("-p")
        .arg(port.to_string())
        // The default (`posix`) puts dynamic shared memory segments in
        // `/dev/shm`, outside the cluster's temp dir. A postgres that is
        // SIGKILLed (the teardown fallback, or a killed test binary) never
        // unlinks them, and neither `Drop` nor the orphan reaper knows they
        // exist, so they pile up until `/dev/shm`'s quota is gone. `mmap`
        // keeps them in `$PGDATA/pg_dynshmem`, which both already delete.
        .arg("-c")
        .arg("dynamic_shared_memory_type=mmap")
        // Postgres's default of 0 refuses `PREPARE TRANSACTION`. Trigger
        // capture must stage a prepared transaction's rows into the
        // batch that claims it once `COMMIT PREPARED` lands, and
        // `trellis/tests/capture/capture_install.rs` checks that. A few slots cost
        // a few kilobytes of shared memory.
        .arg("-c")
        .arg("max_prepared_transactions=8")
        // Tests that assert on what the server logged (`log_statement =
        // 'all'`, see `trellis/tests/staging/apply.rs`) read the `postgres.log`
        // file the two `Stdio::from` handles below point at. That only
        // works while the server writes to its inherited stderr: with the
        // logging collector on, the postmaster hands logging to a
        // collector subprocess that writes its own rotated files under
        // `$PGDATA/log` instead, and everything those tests want to scrape
        // lands there rather than in the file they read.
        //
        // `logging_collector` defaults to `off` in vanilla Postgres, but
        // some distributions ship a `postgresql.conf.sample` that turns it
        // on (Fedora's does), and `initdb` copies that sample verbatim into
        // the cluster it creates — so whether those tests pass depended on
        // the packaging of whichever Postgres happened to be on `PATH`.
        // Pinning it here makes the cluster's logging behaviour a property
        // of the harness rather than of the host. It is a postmaster-level
        // setting, so passing it on the command line also outranks both
        // `postgresql.conf` and any later `ALTER SYSTEM`.
        .arg("-c")
        .arg("logging_collector=off")
        .args(settings.iter().flat_map(|setting| ["-c", setting.as_str()]))
        .args(
            extra_pg_options(&std::env::var(PG_OPTIONS_ENV).unwrap_or_default())
                .into_iter()
                .flat_map(|setting| ["-c".to_string(), setting]),
        )
        .stdout(Stdio::from(log_file.try_clone().expect("clone log handle")))
        .stderr(Stdio::from(log_file));
    if let Some(clock) = clock {
        clock.apply(&mut command);
    }
    command.spawn().expect("spawn postgres")
}

/// The environment variable [`extra_pg_options`] reads (see the module doc).
pub const PG_OPTIONS_ENV: &str = "TRELLIS_TESTKIT_PG_OPTIONS";

/// Splits [`PG_OPTIONS_ENV`]'s value into `key=value` settings, one per
/// whitespace-separated token, each to be passed as `-c <setting>`. Panics
/// on a token that isn't `key=value` with a non-empty key, so a typo fails
/// the run instead of silently measuring stock settings.
pub fn extra_pg_options(raw: &str) -> Vec<String> {
    raw.split_whitespace()
        .map(|token| {
            let (key, _value) = token.split_once('=').unwrap_or_else(|| {
                panic!("{PG_OPTIONS_ENV}: {token:?} is not a key=value setting")
            });
            assert!(
                !key.is_empty() && !key.starts_with('-'),
                "{PG_OPTIONS_ENV}: {token:?} has no setting name"
            );
            token.to_string()
        })
        .collect()
}

/// Runs [`reap_orphans_in`] against the system temp dir exactly once per
/// process, on the first [`TestCluster::start`].
fn reap_orphans_once() {
    static REAPED: Once = Once::new();
    REAPED.call_once(|| reap_orphans_in(&std::env::temp_dir()));
}

/// Sweeps `trellis-testkit-*` directories left in `tmp` by dead prior runs,
/// freeing each one's leaked SysV shared-memory segment (via its
/// `postmaster.pid`) and removing the directory. A dir whose recorded
/// postmaster is still alive is left untouched unless
/// [`stop_orphaned_postmaster`] confirms the test process that started it is
/// gone and stops the server first; one whose postmaster is dead (or has no
/// `postmaster.pid` at all) is only a genuine orphan if its *owning* process
/// (see [`owning_pid`]) is also confirmed dead — a live owner can be
/// mid-`initdb`/mid-startup (no pidfile yet) or mid-teardown of a
/// postgres it just had to SIGKILL and may still be depending on that
/// directory for (e.g. a retry) — so a live owner is left alone either way.
///
/// Everything here is best-effort: this reclaims resources that already leaked,
/// so any failure (a segment already gone, a dir we can't read) is not worth
/// failing a test over.
fn reap_orphans_in(tmp: &Path) {
    let Ok(entries) = fs::read_dir(tmp) else {
        return;
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let name = name.to_string_lossy();
        if !name.starts_with("trellis-testkit-") {
            continue;
        }
        let dir = entry.path();
        let data_dir = dir.join("data");
        match fs::read_to_string(data_dir.join("postmaster.pid")) {
            // First line of `postmaster.pid` is the postmaster PID. If it's
            // still alive, the cluster is either in use by a running test
            // process (possibly a parallel test binary) or orphaned by one
            // that was killed without running `Drop`. Only
            // `stop_orphaned_postmaster` may tell those apart; unless it
            // stops the server, the directory is left entirely alone.
            Ok(contents) => {
                let postmaster = contents
                    .lines()
                    .next()
                    .and_then(|line| line.trim().parse::<i32>().ok())
                    .filter(|&pid| process_alive(pid));
                if let Some(postmaster) = postmaster {
                    if stop_orphaned_postmaster(&name, &data_dir, postmaster) {
                        // A clean stop already freed the segment and deleted
                        // the pidfile, making this a no-op; after the SIGKILL
                        // fallback it frees what the server couldn't.
                        reap_shmem_segment(&data_dir);
                        let _ = fs::remove_dir_all(&dir);
                    }
                    continue;
                }
                // Postgres itself is confirmed dead, but a dead postmaster
                // doesn't make the *directory* an orphan: testkit's own
                // teardown (`TestCluster::drop`) SIGKILLs a wedged postgres
                // as a fallback while its owning harness process is still
                // alive and using this directory — so, exactly like
                // the no-pidfile case below, only reap once the owning
                // process is confirmed dead too. A name that doesn't match
                // the `<owning-pid>-<counter>` shape (so `owning_pid`
                // returns `None`) falls back to reaping on the
                // postmaster PID alone, since there's no
                // owner to check.
                match owning_pid(&name) {
                    Some(pid) if process_alive(pid) => continue,
                    Some(_) | None => {
                        reap_shmem_segment(&data_dir);
                        let _ = fs::remove_dir_all(&dir);
                    }
                }
            }
            // No `postmaster.pid`: either a run was killed mid-`initdb` (no
            // server, no segment — safe to drop) or a cluster in *another*,
            // still-live process whose postgres hasn't written its pidfile
            // yet (still mid-`initdb`, possibly for a while under load). The directory name itself
            // encodes the answer: it's `trellis-testkit-<owning-pid>-<counter>` (see
            // [`unique_suffix`]), so check that PID directly rather than guessing from age. A
            // dir whose owning process is still alive is left alone no
            // matter how long setup takes; one whose owner is confirmed dead
            // is a genuine orphan and reaped immediately.
            Err(_) => match owning_pid(&name) {
                Some(pid) if process_alive(pid) => {}
                Some(_) => {
                    let _ = fs::remove_dir_all(&dir);
                }
                // Name doesn't match the `<owning-pid>-<counter>` shape we
                // generate (e.g. some future/foreign layout) — fall back to
                // the conservative age guard rather than guessing wrong.
                None => {
                    if older_than(&dir, Duration::from_secs(60)) {
                        let _ = fs::remove_dir_all(&dir);
                    }
                }
            },
        }
    }
}

/// Extracts the owning process's PID from a `trellis-testkit-<pid>-<counter>`
/// directory name, as produced by [`unique_suffix`]. Returns `None` unless
/// the name has exactly that shape, both parts all digits (e.g. it's not one
/// this build of testkit created), or the PID can't be a test process's.
fn owning_pid(dir_name: &str) -> Option<i32> {
    let (pid, counter) = dir_name.strip_prefix("trellis-testkit-")?.split_once('-')?;
    let all_digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !all_digits(pid) || !all_digits(counter) {
        return None;
    }
    pid.parse::<i32>().ok().filter(|&pid| pid > 1)
}

/// Stops `postmaster`, a live process named by the `postmaster.pid` in
/// `data_dir`, if the test process that started it is gone. Returns
/// whether the server is now stopped; on `false` the caller must leave the
/// directory alone.
///
/// A test binary killed without unwinding (SIGKILL, `timeout`, an OOM kill, a
/// CI cancel) runs no `Drop`, so its postmaster is reparented and runs on
/// forever, holding a whole cluster's memory and disk. Everything here errs
/// towards leaving a server running, because stopping one a live test is
/// using fails that test. It stops the server only when all of these hold:
///
/// - `dir_name` is exactly `trellis-testkit-<owner>-<n>` ([`owning_pid`]).
///   Clusters anyone else runs on the box live elsewhere or under other
///   names, and nothing about them is even looked at.
/// - The owner is gone: `kill -0` finds no such process, or the process
///   holding that PID now isn't the postmaster's parent. testkit starts every
///   postmaster as a direct child of the owner ([`spawn_server`]), so a live
///   owner is always its parent, and a killed owner's postmaster is
///   reparented to init or a subreaper. So a PID the kernel reused for an
///   unrelated process can't pass for the owner, and no clock comparison is
///   needed. If `ps` can't report the parent, the owner counts as alive.
/// - `ps` shows `postmaster` running `postgres` on this `data_dir`, so a
///   stale pidfile whose PID was reused is never signalled.
///
/// It stops the server with `pg_ctl stop -m immediate`, as `Drop` does
/// (the data is about to be deleted, so a shutdown checkpoint buys nothing),
/// falling back to SIGKILL.
fn stop_orphaned_postmaster(dir_name: &str, data_dir: &Path, postmaster: i32) -> bool {
    let Some(owner) = owning_pid(dir_name) else {
        return false;
    };
    if postmaster <= 1 {
        return false;
    }
    let owner_gone = !process_alive(owner)
        || ps_field(postmaster, "ppid")
            .and_then(|ppid| ppid.parse::<i32>().ok())
            .is_some_and(|ppid| ppid != owner);
    if !owner_gone || !serves_data_dir(postmaster, data_dir) {
        return false;
    }
    let _ = writeln!(
        std::io::stderr(),
        "testkit: stopping orphaned postgres (pid {postmaster}) in {}; the test process \
         that started it (pid {owner}) is gone",
        data_dir.display()
    );
    let stopped = Command::new("pg_ctl")
        .arg("stop")
        .arg("-D")
        .arg(data_dir)
        .arg("-m")
        .arg("immediate")
        .arg("-w")
        .arg("-t")
        .arg("10")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|status| status.success());
    if stopped {
        return true;
    }
    let _ = Command::new("kill")
        .arg("-KILL")
        .arg(postmaster.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status();
    let deadline = Instant::now() + Duration::from_secs(5);
    while process_alive(postmaster) {
        if Instant::now() >= deadline {
            return false;
        }
        std::thread::sleep(Duration::from_millis(50));
    }
    true
}

/// Whether `pid` is a `postgres` started on `data_dir`. A postmaster keeps
/// its original command line (`postgres -D <data_dir> ...`), unlike its
/// children, which retitle themselves.
fn serves_data_dir(pid: i32, data_dir: &Path) -> bool {
    let Some(command) = ps_field(pid, "command") else {
        return false;
    };
    let mut args = command.split_whitespace();
    let is_postgres = args
        .next()
        .and_then(|program| Path::new(program).file_name())
        .is_some_and(|program| program == "postgres");
    let data_dir = data_dir.to_string_lossy();
    is_postgres && args.any(|arg| arg == data_dir)
}

/// One `ps` column for `pid`, trimmed, or `None` if `ps` fails or has no
/// such process. `-ww` keeps a long command line from being cut to the
/// terminal width.
fn ps_field(pid: i32, field: &str) -> Option<String> {
    let output = Command::new("ps")
        .arg("-ww")
        .arg("-o")
        .arg(format!("{field}="))
        .arg("-p")
        .arg(pid.to_string())
        .stderr(Stdio::null())
        .output()
        .ok()?;
    let value = String::from_utf8_lossy(&output.stdout).trim().to_owned();
    (output.status.success() && !value.is_empty()).then_some(value)
}

/// Whether `path`'s last modification was more than `age` ago. Conservative on
/// any uncertainty (unreadable mtime, a clock that won't subtract): returns
/// `false` so the caller leaves the path alone.
fn older_than(path: &Path, age: Duration) -> bool {
    fs::metadata(path)
        .and_then(|meta| meta.modified())
        .ok()
        .and_then(|modified| modified.elapsed().ok())
        .is_some_and(|elapsed| elapsed > age)
}

/// Frees the SysV shared-memory segment Postgres recorded in
/// `<data_dir>/postmaster.pid`. Postgres writes the segment's key and id on
/// line 7 (`LOCK_FILE_LINE_SHMEM_KEY`) as `<key> <id>`, and reclaims stale
/// segments this same way on its own restart. A clean `pg_ctl stop` frees the
/// segment and deletes the file, so this only does anything after a server was
/// killed without cleanup. Best-effort and silent: the id feeds a plain
/// `ipcrm -m`, and a missing file / already-freed segment is exactly the state
/// we want anyway.
fn reap_shmem_segment(data_dir: &Path) {
    let Ok(contents) = fs::read_to_string(data_dir.join("postmaster.pid")) else {
        return;
    };
    let shmid = contents
        .lines()
        .nth(6)
        .and_then(|line| line.split_whitespace().nth(1))
        .filter(|id| id.parse::<u64>().is_ok());
    if let Some(shmid) = shmid {
        let _ = Command::new("ipcrm")
            .arg("-m")
            .arg(shmid)
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status();
    }
}

/// Whether a process with `pid` currently exists. `kill -0` sends no signal —
/// it just probes existence, exiting non-zero (ESRCH) when there's no such
/// process. Dependency-free, matching how the harness self-tests check it. A
/// reused PID makes a dead postmaster look alive, which only makes reaping more
/// conservative (we skip it), never destructive.
fn process_alive(pid: i32) -> bool {
    Command::new("kill")
        .arg("-0")
        .arg(pid.to_string())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|status| status.success())
        .unwrap_or(false)
}

/// Where a new cluster's data directory comes from.
#[derive(Clone, Copy, PartialEq, Eq)]
enum DataDirSource {
    /// A copy of the shared migrated template (see the `template` module).
    Template,
    /// A fresh `initdb`.
    Initdb,
}

/// The `initdb` every test (and benchmark) cluster is made with.
///
/// The collation is pinned rather than taken from `LANG`, so a test database
/// orders text the same on every machine. Unpinned, this box's
/// `en_US.UTF-8` gave linguistic ordering while GitHub's ubuntu runners
/// (`C.UTF-8`) gave bytewise ordering, and a test could pass here and fail on
/// CI.
///
/// The default collation is ICU `en-US`: ICU sorts the same everywhere
/// (libc locales don't), a query that forgets `collate "C"` where it needs
/// bytewise order fails in every test rather than only on some machines, and
/// benchmarks pay the collation cost a production database would. UTF8 is
/// what ICU needs. `initdb` still wants a libc locale for `lc_ctype` and
/// `lc_collate`; `C.UTF-8` is present on every glibc since 2.35 and is what
/// CI's runners default to.
fn initdb_command(data_dir: &Path) -> Command {
    let mut cmd = Command::new("initdb");
    cmd.arg("-D")
        .arg(data_dir)
        .arg("-U")
        .arg("postgres")
        .arg("--auth=trust")
        .arg("--no-sync")
        .arg("--encoding=UTF8")
        .arg("--locale=C.UTF-8")
        .arg("--locale-provider=icu")
        .arg("--icu-locale=en-US");
    cmd
}

/// Like [`run_to_completion`] but retries on failure with linear backoff,
/// re-building the command each attempt (so a per-attempt reset — e.g.
/// clearing a partial data dir — can live in the closure). Panics with the
/// last attempt's output once retries are exhausted.
fn run_with_retries(mut make_command: impl FnMut() -> Command, label: &str) {
    const MAX_ATTEMPTS: u32 = 5;
    for attempt in 1..=MAX_ATTEMPTS {
        let output = make_command()
            .output()
            .unwrap_or_else(|e| panic!("failed to run {label}: {e}"));
        if output.status.success() {
            return;
        }
        if attempt == MAX_ATTEMPTS {
            panic!(
                "{label} failed after {attempt} attempts: {}\nstdout:\n{}\nstderr:\n{}",
                output.status,
                String::from_utf8_lossy(&output.stdout),
                String::from_utf8_lossy(&output.stderr),
            );
        }
        std::thread::sleep(Duration::from_millis(300 * attempt as u64));
    }
}

fn run_to_completion(command: &mut Command, label: &str) {
    let output = command
        .output()
        .unwrap_or_else(|e| panic!("failed to run {label}: {e}"));
    if !output.status.success() {
        panic!(
            "{label} failed: {}\nstdout:\n{}\nstderr:\n{}",
            output.status,
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extra_pg_options_split_on_whitespace() {
        assert!(extra_pg_options("").is_empty());
        assert!(extra_pg_options("  \n ").is_empty());
        assert_eq!(
            extra_pg_options(" shared_buffers=1GB\tcheckpoint_timeout=1min  max_wal_size=4GB "),
            [
                "shared_buffers=1GB",
                "checkpoint_timeout=1min",
                "max_wal_size=4GB"
            ]
        );
        // `=` inside the value is the value's business.
        assert_eq!(extra_pg_options("search_path=a=b"), ["search_path=a=b"]);
    }

    #[test]
    #[should_panic(expected = "is not a key=value setting")]
    fn extra_pg_options_reject_a_bare_word() {
        extra_pg_options("shared_buffers=1GB fsync");
    }

    #[test]
    #[should_panic(expected = "has no setting name")]
    fn extra_pg_options_reject_an_empty_key() {
        extra_pg_options("=off");
    }

    // No real postmaster runs here, so the shmem id on line 7 is a bogus one
    // that can't match a live segment; `reap_shmem_segment`'s `ipcrm` on it is
    // a harmless no-op. What we're exercising is the dir-sweep and liveness
    // gating, not the actual segment free.
    fn write_fake_cluster(sandbox: &Path, suffix: &str, postmaster_pid: Option<i32>) -> PathBuf {
        let dir = sandbox.join(format!("trellis-testkit-{suffix}"));
        let data_dir = dir.join("data");
        fs::create_dir_all(&data_dir).expect("create fake data dir");
        if let Some(pid) = postmaster_pid {
            // Mimic Postgres's pidfile: line 1 is the PID, line 7 is
            // `<shmKey> <shmId>`.
            let contents = format!(
                "{pid}\n{}\n0\n5432\n\n\n123 987654321\nready\n",
                dir.display()
            );
            fs::write(data_dir.join("postmaster.pid"), contents).expect("write fake pidfile");
        }
        dir
    }

    // Like `write_fake_cluster`, but names the directory the way
    // `unique_suffix` actually does (`<owning-pid>-<counter>`), so
    // `owning_pid` can parse a PID back out of it. Never writes a
    // `postmaster.pid` — these are for exercising the no-pidfile branch's
    // owning-process check specifically.
    fn write_fake_cluster_owned_by(sandbox: &Path, owning_pid: i32, counter: u32) -> PathBuf {
        let dir = sandbox.join(format!("trellis-testkit-{owning_pid}-{counter}"));
        fs::create_dir_all(dir.join("data")).expect("create fake data dir");
        dir
    }

    // Std has no set-mtime API, so shell out to `touch -t` to push a dir's
    // modification time far enough back to clear `older_than`'s guard.
    fn backdate(path: &Path) {
        let status = Command::new("touch")
            .arg("-t")
            .arg("202001010000")
            .arg(path)
            .status()
            .expect("run touch");
        assert!(status.success(), "touch should backdate the dir");
    }

    fn fresh_sandbox(tag: &str) -> PathBuf {
        let sandbox =
            std::env::temp_dir().join(format!("trellis-reap-test-{}-{tag}", unique_suffix()));
        fs::create_dir_all(&sandbox).expect("create sandbox");
        sandbox
    }

    #[test]
    fn reaps_dir_whose_postmaster_is_dead() {
        let sandbox = fresh_sandbox("dead");
        // i32::MAX is above macOS's PID ceiling, so it's reliably not a live
        // process.
        let dir = write_fake_cluster(&sandbox, "dead", Some(i32::MAX));

        reap_orphans_in(&sandbox);

        assert!(
            !dir.exists(),
            "orphan of a dead postmaster should be removed"
        );
        let _ = fs::remove_dir_all(&sandbox);
    }

    #[test]
    fn keeps_dir_whose_postmaster_is_alive() {
        let sandbox = fresh_sandbox("alive");
        // Our own process is unquestionably alive, standing in for a running
        // test binary's postmaster.
        let dir = write_fake_cluster(&sandbox, "alive", Some(std::process::id() as i32));

        reap_orphans_in(&sandbox);

        assert!(
            dir.exists(),
            "a cluster whose postmaster is still alive must not be reaped"
        );
        let _ = fs::remove_dir_all(&sandbox);
    }

    #[test]
    fn reaps_stale_dir_with_no_pidfile_and_unparseable_name() {
        // A name that doesn't match `<owning-pid>-<counter>` falls back to
        // the age guard rather than the owning-pid check exercised below.
        let sandbox = fresh_sandbox("nopid-stale");
        let dir = write_fake_cluster(&sandbox, "nopid-stale", None);
        // Backdate it well past the age guard so it reads as a genuine
        // leftover, not an in-flight setup in another process.
        backdate(&dir);

        reap_orphans_in(&sandbox);

        assert!(
            !dir.exists(),
            "a stale leftover with no postmaster.pid has no segment to free and should be removed"
        );
        let _ = fs::remove_dir_all(&sandbox);
    }

    #[test]
    fn keeps_fresh_dir_with_no_pidfile_and_unparseable_name() {
        // Same fallback path as above, but fresh: must not be swept.
        let sandbox = fresh_sandbox("nopid-fresh");
        let dir = write_fake_cluster(&sandbox, "nopid-fresh", None);

        reap_orphans_in(&sandbox);

        assert!(
            dir.exists(),
            "a just-created pidfile-less dir may be mid-setup elsewhere and must be left alone"
        );
        let _ = fs::remove_dir_all(&sandbox);
    }

    #[test]
    fn keeps_dir_with_no_pidfile_whose_owning_process_is_alive() {
        // Regression case: a cluster whose owning process
        // is still alive and mid-`initdb` (no postmaster.pid yet) must never
        // be reaped, no matter how long setup takes. Backdate it well past
        // the old 60s age guard to prove it's the owning-pid check — not
        // age — that's protecting it now.
        let sandbox = fresh_sandbox("owner-alive");
        let dir = write_fake_cluster_owned_by(&sandbox, std::process::id() as i32, 0);
        backdate(&dir);

        reap_orphans_in(&sandbox);

        assert!(
            dir.exists(),
            "a pidfile-less dir whose owning process is still alive must never be reaped, \
             regardless of age"
        );
        let _ = fs::remove_dir_all(&sandbox);
    }

    #[test]
    fn reaps_dir_with_no_pidfile_whose_owning_process_is_dead() {
        // The flip side: once the owning process is confirmed dead, the
        // orphan is real and gets reaped immediately — no need to wait out
        // an age guard.
        let sandbox = fresh_sandbox("owner-dead");
        // i32::MAX is above macOS's PID ceiling, so it's reliably not a live
        // process.
        let dir = write_fake_cluster_owned_by(&sandbox, i32::MAX, 0);

        reap_orphans_in(&sandbox);

        assert!(
            !dir.exists(),
            "a pidfile-less dir whose owning process is confirmed dead is a genuine orphan \
             and should be removed immediately"
        );
        let _ = fs::remove_dir_all(&sandbox);
    }

    /// Regression test: two independent OS processes concurrently
    /// running `reap_orphans_in` against the same shared temp root must
    /// never reap a directory that belongs to the *other*, still-live
    /// process — even though that directory has no `postmaster.pid` yet
    /// (still mid-`initdb`) and even though its age alone would look old
    /// enough to sweep under the old heuristic.
    ///
    /// A real child process stands in for "the other process": its PID is
    /// embedded in the directory name exactly as `unique_suffix` would, so
    /// this exercises the actual mechanism (`owning_pid` + `process_alive`)
    /// rather than merely simulating it.
    #[test]
    fn does_not_reap_concurrent_processes_in_flight_cluster() {
        let sandbox = fresh_sandbox("race");

        // Stand-in for another live `TestCluster::start()` in a different
        // process: something that reliably stays alive until we kill it.
        let mut other_process = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn stand-in process");
        let other_pid = other_process.id() as i32;

        let dir = write_fake_cluster_owned_by(&sandbox, other_pid, 0);
        // Backdate past the old 60s guard: under load, real setup
        // (`initdb` retries, contention) can plausibly take this long, and
        // the fix must not depend on it staying "fresh".
        backdate(&dir);

        // A concurrent process's reap pass must leave the other process's
        // in-flight directory alone while it's still alive.
        reap_orphans_in(&sandbox);
        assert!(
            dir.exists(),
            "must not reap another live process's in-flight cluster directory"
        );

        // Once that process actually exits, its directory is a genuine
        // orphan and the next reap pass must clean it up.
        other_process.kill().expect("kill stand-in process");
        other_process.wait().expect("reap stand-in process");

        reap_orphans_in(&sandbox);
        assert!(
            !dir.exists(),
            "must reap the directory once its owning process has actually exited"
        );

        let _ = fs::remove_dir_all(&sandbox);
    }

    /// Regression test: the `Ok(contents)` (pidfile-present) branch
    /// must respect the same owning-process liveness check as the
    /// `Err(_)` (no-pidfile) branch. A `postmaster.pid` naming a dead
    /// postgres PID does not by itself mean the *directory* is an orphan —
    /// its owning process (the harness that called `TestCluster::start`,
    /// per the directory name) can still be alive and depending on that
    /// directory, e.g. immediately after SIGKILLing a wedged postgres as
    /// part of its own teardown. As in the no-pidfile regression test, a real
    /// child process stands in for that independent owner so this exercises
    /// `owning_pid` + `process_alive` for real, not a simulation that would
    /// all share this process's own PID.
    #[test]
    fn does_not_reap_live_owners_dir_with_stale_pidfile() {
        let sandbox = fresh_sandbox("stale-pidfile-owner-alive");

        // Stand-in for another live `TestCluster` owner in a different
        // process, analogous to `does_not_reap_concurrent_processes_in_flight_cluster`.
        let mut other_process = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn stand-in process");
        let other_pid = other_process.id() as i32;

        // Named the way `unique_suffix` does (`<owning-pid>-<counter>`), so
        // `owning_pid` parses that live process back out of it. i32::MAX is
        // above macOS's PID ceiling, so it's reliably not a live process:
        // this postmaster.pid is stale, naming a dead postgres PID, even
        // though the *owning* process is still alive.
        let dir = write_fake_cluster(&sandbox, &format!("{other_pid}-0"), Some(i32::MAX));

        reap_orphans_in(&sandbox);
        assert!(
            dir.exists(),
            "must not reap a directory whose owning process is alive, even if its \
             postmaster.pid names a dead PID"
        );

        // Once the owning process actually exits, the directory (stale
        // pidfile and all) is a genuine orphan and must be reaped.
        other_process.kill().expect("kill stand-in process");
        other_process.wait().expect("reap stand-in process");

        reap_orphans_in(&sandbox);
        assert!(
            !dir.exists(),
            "must reap the directory once its owning process has actually exited"
        );

        let _ = fs::remove_dir_all(&sandbox);
    }

    /// A PID that belonged to a real process and is now free: a child that
    /// has exited and been waited on.
    fn dead_pid() -> i32 {
        let mut child = Command::new("true").spawn().expect("spawn `true`");
        child.wait().expect("wait for `true`");
        child.id() as i32
    }

    /// A real `postgres`, a child of this test process, in a directory named
    /// the way `unique_suffix` names one owned by `owner`, alone in its own
    /// sandbox. Stopped, and the sandbox removed, on drop, so a failing
    /// assertion can't leak either.
    ///
    /// The socket goes in a short directory of its own, not in the cluster
    /// dir: nested two levels deep under a long `TMPDIR` (`verify` points it
    /// into `target/`), the socket path would pass the ~107-byte limit on
    /// unix socket paths, and postgres wouldn't start. The reaper never
    /// looks at the socket dir.
    struct RealPostmaster {
        sandbox: PathBuf,
        socket_dir: PathBuf,
        dir: PathBuf,
        data_dir: PathBuf,
        server: Child,
    }

    impl RealPostmaster {
        fn start(tag: &str, owner: i32) -> Self {
            let sandbox = fresh_sandbox(tag);
            let dir = sandbox.join(format!("trellis-testkit-{owner}-0"));
            let data_dir = dir.join("data");
            let socket_dir = std::env::temp_dir().join(format!("trs-{}", unique_suffix()));
            fs::create_dir_all(&socket_dir).expect("create socket dir");
            run_with_retries(
                || {
                    let _ = fs::remove_dir_all(&data_dir);
                    initdb_command(&data_dir)
                },
                "initdb",
            );
            let server = spawn_server(
                &data_dir,
                &socket_dir,
                5432,
                false,
                &dir.join("postgres.log"),
                &[],
                None,
            );
            let postmaster = Self {
                sandbox,
                socket_dir,
                dir,
                data_dir,
                server,
            };
            // The reaper only sees a postmaster once its pidfile names it.
            let deadline = Instant::now() + Duration::from_secs(30);
            while !fs::read_to_string(postmaster.data_dir.join("postmaster.pid"))
                .is_ok_and(|pidfile| pidfile.lines().any(|line| line.trim() == "ready"))
            {
                assert!(Instant::now() < deadline, "postgres did not start");
                std::thread::sleep(Duration::from_millis(50));
            }
            postmaster
        }

        /// Waits (bounded) for the server to exit, returning whether it did.
        fn exited_within(&mut self, timeout: Duration) -> bool {
            let deadline = Instant::now() + timeout;
            loop {
                if self.server.try_wait().expect("poll postgres").is_some() {
                    return true;
                }
                if Instant::now() >= deadline {
                    return false;
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
    }

    impl Drop for RealPostmaster {
        fn drop(&mut self) {
            if self.server.try_wait().ok().flatten().is_none() {
                let _ = Command::new("pg_ctl")
                    .args(["stop", "-m", "immediate", "-w", "-D"])
                    .arg(&self.data_dir)
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .status();
                let _ = self.server.kill();
                let _ = self.server.wait();
            }
            let _ = fs::remove_dir_all(&self.sandbox);
            let _ = fs::remove_dir_all(&self.socket_dir);
        }
    }

    /// A test binary killed without unwinding leaves its
    /// postmaster running. The reaper stops it once the owner in the
    /// directory name is dead, and removes the directory.
    #[test]
    fn stops_a_live_postmaster_whose_owner_is_dead() {
        let mut postmaster = RealPostmaster::start("live-orphan", dead_pid());

        reap_orphans_in(&postmaster.sandbox);

        assert!(
            postmaster.exited_within(Duration::from_secs(10)),
            "the orphaned postmaster should have been stopped"
        );
        assert!(
            !postmaster.dir.exists(),
            "the orphaned cluster's directory should have been removed"
        );
    }

    /// A running cluster whose owner is alive (here, this very
    /// test process, the postmaster's parent) is never touched.
    #[test]
    fn leaves_a_live_postmaster_whose_owner_is_alive() {
        let mut postmaster = RealPostmaster::start("live-owned", std::process::id() as i32);

        reap_orphans_in(&postmaster.sandbox);

        assert!(
            postmaster
                .server
                .try_wait()
                .expect("poll postgres")
                .is_none(),
            "a postmaster whose owner is alive must keep running"
        );
        assert!(
            postmaster.data_dir.join("postmaster.pid").exists(),
            "a live owner's cluster directory must be left alone"
        );
    }

    /// If the owner's PID has been reused, the process now
    /// holding it is alive but isn't the postmaster's parent. That still
    /// counts as the owner being gone.
    #[test]
    fn stops_a_live_postmaster_whose_owner_pid_was_reused() {
        // Alive, but not the postmaster's parent: this test process is.
        let mut reused = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn stand-in process");
        let mut postmaster = RealPostmaster::start("live-reused", reused.id() as i32);

        reap_orphans_in(&postmaster.sandbox);

        assert!(
            postmaster.exited_within(Duration::from_secs(10)),
            "a postmaster whose owner PID now belongs to an unrelated process should be stopped"
        );
        assert!(!postmaster.dir.exists());
        assert!(
            reused.try_wait().expect("poll stand-in").is_none(),
            "the process holding the reused PID must not be signalled"
        );
        let _ = reused.kill();
        let _ = reused.wait();
    }

    /// A pidfile whose PID now belongs to something other than
    /// this cluster's postgres is never signalled, even with the owner dead.
    #[test]
    fn never_signals_a_live_pid_that_is_not_the_clusters_postgres() {
        let sandbox = fresh_sandbox("live-not-postgres");
        let mut other = Command::new("sleep")
            .arg("30")
            .spawn()
            .expect("spawn stand-in process");
        let dir = write_fake_cluster(
            &sandbox,
            &format!("{}-0", dead_pid()),
            Some(other.id() as i32),
        );

        reap_orphans_in(&sandbox);

        assert!(
            other.try_wait().expect("poll stand-in").is_none(),
            "a live process that isn't this cluster's postgres must not be signalled"
        );
        assert!(dir.exists(), "its directory must be left alone");
        let _ = other.kill();
        let _ = other.wait();
        let _ = fs::remove_dir_all(&sandbox);
    }

    #[test]
    fn owning_pid_accepts_only_the_exact_unique_suffix_shape() {
        assert_eq!(owning_pid("trellis-testkit-1234-0"), Some(1234));
        assert_eq!(owning_pid("trellis-testkit-1234-17"), Some(1234));
        for name in [
            "trellis-testkit-1234",
            "trellis-testkit-1234-",
            "trellis-testkit-1234-0-backup",
            "trellis-testkit-1234-x",
            "trellis-testkit--1234-0",
            "trellis-testkit-+1234-0",
            "trellis-testkit-1-0",
            "trellis-testkit-0-0",
            "trellis-testkit-dead",
            "cluster-1234-0",
        ] {
            assert_eq!(owning_pid(name), None, "{name}");
        }
    }

    #[test]
    fn ignores_unrelated_directories() {
        let sandbox = fresh_sandbox("unrelated");
        let dir = sandbox.join("some-other-tool-cache");
        fs::create_dir_all(&dir).expect("create unrelated dir");

        reap_orphans_in(&sandbox);

        assert!(
            dir.exists(),
            "directories without the trellis-testkit- prefix must be left alone"
        );
        let _ = fs::remove_dir_all(&sandbox);
    }

    /// A restore started while every regular cluster permit is
    /// held, the caller's own among them, comes up instead of waiting for a
    /// permit no one will release. If `from_backup` drew from the
    /// same pool it would block here forever; the restore runs on its own
    /// thread so that regression fails this test instead of hanging it.
    #[test]
    fn a_restore_comes_up_while_every_cluster_permit_is_held() {
        let source = TestCluster::start();
        let backup = source.cold_backup();
        // `source` holds one; take the rest. Nothing else in this binary
        // starts a cluster, so these never wait.
        let _rest: Vec<ClusterPermit> =
            (1..MAX_LIVE_CLUSTERS).map(|_| CLUSTERS.acquire()).collect();

        let (tx, rx) = std::sync::mpsc::channel();
        let restorer = std::thread::spawn(move || {
            let _ = tx.send(TestCluster::from_backup(&backup));
        });
        let restored = rx
            .recv_timeout(Duration::from_secs(120))
            .expect("from_backup blocked on the full cluster pool");
        assert_ne!(restored.root(), source.root());

        // The orphan reaper counts a live owner that isn't its
        // postmaster's parent as gone, and stops the server. That is only
        // safe while every postmaster is a direct child of the process named
        // in its directory, however it was started and whichever thread
        // started it. `source` was respawned by `cold_backup` (the `restart`
        // path); `restored` was started on a thread that has since exited.
        // The pid comes from the pidfile, as the reaper reads it, not from
        // the spawned `Child`, which a wrapper around `postgres` would be.
        restorer.join().expect("join the restoring thread");
        for (what, cluster) in [("restarted", &source), ("restored", &restored)] {
            let postmaster: i32 = fs::read_to_string(cluster.data_dir.join("postmaster.pid"))
                .expect("read postmaster.pid")
                .lines()
                .next()
                .and_then(|line| line.trim().parse().ok())
                .expect("postmaster pid on the pidfile's first line");
            let ppid = ps_field(postmaster, "ppid");
            assert_eq!(
                ppid.as_deref(),
                Some(std::process::id().to_string().as_str()),
                "the {what} postmaster must be a direct child of the test process"
            );
        }
    }

    /// Starts a TCP cluster whose ports come from `ports`, in order, recording
    /// each pick in `picks`. Past the end of `ports`, a free port is picked.
    fn start_tcp_on(ports: &[u16], settings: &[&str], picks: &mut Vec<u16>) -> TestCluster {
        reap_orphans_once();
        TestCluster::start_listening_with(
            &std::env::temp_dir(),
            true,
            DataDirSource::Template,
            settings.iter().map(|s| s.to_string()).collect(),
            false,
            None,
            &mut || {
                let port = ports
                    .get(picks.len())
                    .copied()
                    .unwrap_or_else(free_loopback_port);
                picks.push(port);
                port
            },
        )
    }

    /// A port taken between the pick and the server's bind (here: held by a
    /// listener, so the first attempt is certain to lose) costs a retry on a
    /// fresh port, not the test. The first server is gone, not leaked, and
    /// left nothing in the directory for the second to trip on.
    #[test]
    fn a_tcp_cluster_whose_port_is_taken_comes_up_on_another() {
        let held = std::net::TcpListener::bind("127.0.0.1:0").expect("hold a port");
        let taken = held.local_addr().expect("held address").port();

        let mut picks = Vec::new();
        let cluster = start_tcp_on(&[taken], &[], &mut picks);

        // Usually two picks. Not asserted: the free port picked for the
        // retry can itself be lost to the race this is about, at the odds
        // any TCP cluster runs, and costs one more.
        assert!(picks.len() >= 2, "no retry: {picks:?}");
        assert_eq!(picks[0], taken);
        assert_ne!(cluster.port(), taken);
        assert_eq!(Some(&cluster.port()), picks.last());
        // It serves over TCP on the new port, and its unix socket is named
        // for it, with nothing left from the attempt on the held port.
        let isready = Command::new("pg_isready")
            .args(["-h", "127.0.0.1", "-p"])
            .arg(cluster.port().to_string())
            .stdout(Stdio::null())
            .status()
            .expect("run pg_isready");
        assert!(isready.success(), "no TCP listener on the new port");
        let mut sockets: Vec<String> = fs::read_dir(cluster.socket_dir())
            .expect("read the socket dir")
            .map(|e| e.expect("entry").file_name().to_string_lossy().into_owned())
            .collect();
        sockets.sort();
        let new = cluster.port();
        assert_eq!(
            sockets,
            [format!(".s.PGSQL.{new}"), format!(".s.PGSQL.{new}.lock")]
        );

        // The log is appended to across attempts: the first server's pid is
        // on its bind error, and that process has been reaped.
        let log = fs::read_to_string(cluster.root().join("postgres.log")).expect("read the log");
        let first_error = log
            .lines()
            .find(|line| line.contains(ADDRESS_IN_USE))
            .unwrap_or_else(|| panic!("no bind error in the log:\n{log}"));
        let first_pid: i32 = first_error
            .split(['[', ']'])
            .nth(1)
            .and_then(|pid| pid.parse().ok())
            .unwrap_or_else(|| panic!("no pid on {first_error:?}"));
        assert_ne!(first_pid as u32, cluster.server_pid());
        assert!(
            !process_alive(first_pid),
            "the failed server was left running"
        );
    }

    /// Only a lost port is retried. A server that exits for another reason
    /// (here a setting it rejects) panics on the first attempt, with its log.
    #[test]
    fn a_tcp_cluster_that_fails_for_another_reason_panics_without_retrying() {
        let mut picks = Vec::new();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            start_tcp_on(&[], &["no_such_setting=1"], &mut picks)
        }));
        let message = *outcome
            .err()
            .expect("a server that cannot start must panic")
            .downcast::<String>()
            .expect("a formatted panic message");
        assert_eq!(picks.len(), 1, "no retry for a failure other than the port");
        assert!(message.contains("exited"), "{message}");
        assert!(
            message.contains("no_such_setting"),
            "the log is in it: {message}"
        );
    }

    /// A retry is judged on what its own attempt logged. The first attempt
    /// here loses its port and the second fails for another reason (a port
    /// number Postgres rejects): that panics at once, rather than the first
    /// attempt's bind error, still in the shared log, earning it a third.
    #[test]
    fn a_retry_that_fails_for_another_reason_panics_despite_the_earlier_bind_error() {
        let held = std::net::TcpListener::bind("127.0.0.1:0").expect("hold a port");
        let taken = held.local_addr().expect("held address").port();

        let mut picks = Vec::new();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            start_tcp_on(&[taken, 0], &[], &mut picks)
        }));
        let message = *outcome
            .err()
            .expect("a server that cannot start must panic")
            .downcast::<String>()
            .expect("a formatted panic message");
        assert_eq!(picks, [taken, 0], "no retry after the second failure");
        assert!(
            message.contains(&format!("port attempt 2 of {PORT_ATTEMPTS}")),
            "{message}"
        );
        assert!(
            message.contains("outside the valid range"),
            "the second attempt's error is in it: {message}"
        );
    }

    /// The retries are bounded: a port that is never free ends in a panic
    /// naming the attempts, not a loop.
    #[test]
    fn a_tcp_cluster_gives_up_after_a_bounded_number_of_taken_ports() {
        let held = std::net::TcpListener::bind("127.0.0.1:0").expect("hold a port");
        let taken = held.local_addr().expect("held address").port();

        let mut picks = Vec::new();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
            start_tcp_on(&[taken; PORT_ATTEMPTS as usize + 1], &[], &mut picks)
        }));
        let message = *outcome
            .err()
            .expect("a port that is never free must panic")
            .downcast::<String>()
            .expect("a formatted panic message");
        assert_eq!(picks.len(), PORT_ATTEMPTS as usize);
        assert!(
            message.contains(&format!("port attempt {PORT_ATTEMPTS} of {PORT_ATTEMPTS}")),
            "{message}"
        );
        assert!(message.contains(ADDRESS_IN_USE), "{message}");
    }

    /// A wait on a pool where nothing is ever released panics,
    /// with a message naming the likely cause, instead of hanging.
    #[test]
    #[should_panic(
        expected = "test-cluster permit exhausted: 1 of 1 held and none released in 100ms; \
                    is a test holding a cluster while it waits for another (nested from_backup)?"
    )]
    fn a_permit_wait_that_never_moves_panics_instead_of_hanging() {
        static POOL: PermitPool = PermitPool::new("test-cluster", 1, Duration::from_millis(100));
        let _held = POOL.acquire();
        let _never = POOL.acquire();
    }

    /// A wait behind a busy pool isn't a stall: every release restarts the
    /// clock, so a wait can run far past the stall timeout in total as long
    /// as releases keep coming, and only a full timeout with none stalls it.
    #[test]
    fn releases_keep_a_long_permit_wait_from_counting_as_a_stall() {
        let minute = Duration::from_secs(60);
        let start = Instant::now();
        let at = |minutes: u32| start + minute * minutes;
        let mut stall = StallClock::start(minute * 30, 0, start);

        assert_eq!(stall.remaining(0, at(29)), minute);
        // A release (seen whenever the waiter next wakes) restarts it...
        assert_eq!(stall.remaining(1, at(29)), minute * 30);
        // ...so 50 minutes in, past the first deadline, the wait goes on,
        assert_eq!(stall.remaining(1, at(50)), minute * 9);
        assert_eq!(stall.remaining(3, at(58)), minute * 30);
        // until a full timeout passes with no release.
        assert_eq!(stall.remaining(3, at(87)), minute);
        assert!(stall.remaining(3, at(88)).is_zero());
        assert!(stall.remaining(3, at(120)).is_zero());
    }
}
