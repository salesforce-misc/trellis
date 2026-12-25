#!/usr/bin/env python3
"""Chaos and soak harness: Trellis workers on a scratch Postgres, load, named faults, an oracle.

  soak/chaos.py setup [--accounts N --orders N] [--volume-mb MB] [--bin PATH]
  soak/chaos.py run (--scenario NAME | --step ACTION ...) [load and threshold flags]
  soak/chaos.py stop        stop the workers, the load and Postgres, by pid file
  soak/chaos.py actions     list the fault actions and the scenarios

`setup` builds the cluster, seeds it, defines the six transforms in defs.txt, waits for
them to go live and snapshots the result. Each `run` restores that snapshot, starts the
workers and the load, runs its steps in order, waits for the load to end, and then waits
for oracle.sql to report no differences. It reserves and finishes its own logbook entry,
and exits 0 when the oracle converged and every threshold held, 1 when not, 2 when the
harness itself failed and 64 on a usage error. See soak/README.md.
"""

import argparse
import datetime
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import threading
import time
import urllib.request

import psycopg2

import loadgen

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(HERE)
ADMIN = os.environ.get("USER", "postgres")  # the cluster's superuser: harness plumbing only
# The role Trellis runs as: not a superuser, and not named after Trellis's schema (`trellis`),
# which the default search_path would resolve first. It inherits the application role's
# ownership of the database and the sources, as docs/recommendations.md sets it up.
ROLE = "trellis_runner"
APP = "app"  # owns the database and the sources; the load runs as it
DB = "shop"
METRICS_BASE = 59500


class UsageError(Exception):
    pass


class Aborted(Exception):
    """The run is being torn down: an action must stop and start nothing new."""


class Harness:
    """Paths, processes and the event log for one cluster directory."""

    def __init__(self, root, port, bin_path=None, run_dir=None):
        self.root = root
        self.sock = os.path.join(root, "s")
        self.pids = os.path.join(root, "pids")
        self.cfg_path = os.path.join(root, "setup.json")
        self.cfg = {}
        if os.path.exists(self.cfg_path):
            with open(self.cfg_path) as f:
                self.cfg = json.load(f)
        self.port = self.cfg.get("port", port)  # a set-up cluster listens where setup put it
        self.bin = os.path.abspath(
            bin_path or self.cfg.get("bin") or os.path.join(REPO, "target", "release", "trellis")
        )
        self.run_dir = run_dir or os.path.join(root, "logs")
        self.workers = {}  # name -> {"proc", "bin", "expected_down"}
        self.metrics_base = METRICS_BASE  # worker wN serves /metrics on metrics_base + N
        # Each worker in its own `systemd-run --scope` with MemoryMax; False keeps the workers in
        # this process's cgroup (the canary's service caps them as a whole).
        self.scope = True
        self.probe_target = "acct_view"  # a 1-1 target of accounts with `uname` = name, for probe()
        self.lock = threading.Lock()
        self.failures = []
        self.cleanups = []  # callables run once, after Postgres stops
        self.aborting = threading.Event()
        self.timeline = None  # (start epoch, loadgen segments) once the load starts
        self.samples = []  # monitor rows as dicts, with "epoch"
        self.probes = []  # {"epoch", "segment", "tag", "latency", "error"}
        self.step_log = []  # (epoch, step text)
        self.oracle_failed = False  # a mid-run `oracle` step found a diff
        self.oracles_skipped = 0  # mid-run `oracle` steps that found no quiet point
        self.steps_skipped = 0  # define/drop targets found already in the wanted state
        self.step_timeouts = 0  # steps that ran out of time waiting (reported once, as TIMEOUT)
        self.dropped = set()  # defs.txt targets a `drop:` step dropped and no `define:` brought back
        self.unsettled = set()  # targets a timed-out `define:` left half-built or never applied
        self.new_bin = None  # what `handover:candidate` starts (run --new-bin)
        for d in (self.sock, self.pids, self.run_dir, os.path.join(root, "tmp")):
            os.makedirs(d, exist_ok=True)

    # -- paths -----------------------------------------------------------
    @property
    def data(self):
        return os.path.join(self.root, "vol" if self.cfg.get("volume_mb") else "", "data")

    @property
    def wal(self):
        return os.path.join(self.root, "wal")

    def dsn(self, user=ROLE, db=DB, tcp=False):
        host = "127.0.0.1" if tcp else self.sock
        return f"host={host} port={self.port} user={user} dbname={db}"

    @property
    def needle(self):
        """In the command line of every worker and load generator this harness starts, and
        specific to its port: a pid is signalled only if its command line contains it."""
        return f" port={self.port} user="

    def sleep(self, n):
        """Sleep for an action; raises Aborted as soon as the run is torn down."""
        if self.aborting.wait(n):
            raise Aborted("the run is being torn down")

    # -- logging ---------------------------------------------------------
    def event(self, msg):
        line = f"{time.strftime('%T')} {msg}"
        print(line, flush=True)
        with self.lock, open(os.path.join(self.run_dir, "events.log"), "a") as f:
            f.write(line + "\n")

    def fail(self, msg):
        self.event(f"FAIL {msg}")
        with self.lock:
            self.failures.append(msg)

    # -- commands --------------------------------------------------------
    def env(self):
        return dict(os.environ, PGHOST=self.sock, PGPORT=str(self.port), TMPDIR=os.path.join(self.root, "tmp"))

    def sh(self, cmd, check=True, **kw):
        return subprocess.run(cmd, check=check, env=self.env(), text=True, **kw)

    def psql(self, sql=None, user=ADMIN, db=DB, file=None, check=True, variables=()):
        cmd = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-U", user, "-d", db]
        for v in variables:
            cmd += ["-v", v]
        cmd += ["-f", file] if file else ["-c", sql]
        r = self.sh(cmd, check=check, capture_output=True)
        return r.stdout.strip()

    def sudo(self, *cmd):
        r = subprocess.run(["sudo", "-n", *cmd], text=True, capture_output=True)
        if r.returncode:
            raise RuntimeError(f"sudo -n {' '.join(cmd)} failed: {r.stderr.strip()}")

    # -- Postgres --------------------------------------------------------
    def pg_running(self):
        return self.sh(["pg_ctl", "-D", self.data, "status"], check=False, capture_output=True).returncode == 0

    def pg_start(self):
        self.sh(
            ["pg_ctl", "-D", self.data, "-w", "-t", "120", "-l", os.path.join(self.root, "pg_ctl.log"), "start"],
            capture_output=True,
        )

    def pg_stop(self, mode="fast"):
        if self.pg_running():
            self.sh(["pg_ctl", "-D", self.data, "-w", "-t", "120", "-m", mode, "stop"], capture_output=True)

    # -- pid files -------------------------------------------------------
    def pidfile(self, name):
        return os.path.join(self.pids, f"{name}.pid")

    def write_pid(self, name, pid):
        with open(self.pidfile(name), "w") as f:
            f.write(str(pid))

    def live_pid(self, name, needle):
        """The pid in <name>.pid if that process is alive and its command line has `needle`.

        Processes are only ever signalled through this, with `needle` = `self.needle`:
        `pkill -f` patterns match the harness's own command line, and a recycled pid (a
        stale pid file's) must not be killed."""
        try:
            with open(self.pidfile(name)) as f:
                pid = int(f.read().strip())
            with open(f"/proc/{pid}/cmdline") as f:
                cmdline = f.read().replace("\0", " ")
        except (OSError, ValueError):
            return None
        return pid if needle in cmdline else None

    def signal_pidfile(self, name, needle, sig, wait=10.0):
        pid = self.live_pid(name, needle)
        if pid is None:
            return False
        os.kill(pid, sig)
        deadline = time.time() + wait
        while time.time() < deadline and self.live_pid(name, needle) == pid:
            proc = self.workers.get(name, {}).get("proc")
            if proc is not None:
                proc.poll()  # reap our own child so it leaves /proc
            time.sleep(0.1)
        if self.live_pid(name, needle) == pid:
            os.kill(pid, signal.SIGKILL)
        return True

    # -- workers ---------------------------------------------------------
    def worker_names(self):
        return sorted(self.workers, key=lambda n: int(n[1:]))

    def start_worker(self, name, bin_path=None):
        if self.aborting.is_set():
            raise Aborted(f"not starting {name}: the run is being torn down")
        bin_path = bin_path or self.workers.get(name, {}).get("bin") or self.bin
        idx = int(name[1:])
        # w1 connects over TCP so the blackhole action reaches it; the others use the socket.
        dsn = self.dsn(tcp=(idx == 1))
        cmd = ["systemd-run", "--user", "--scope", "-q", "-p", f"MemoryMax={self.memory_max}"] if self.scope else []
        cmd += [
            bin_path,
            "run",
            "--drain-threads",
            str(self.drain_threads),
            "--prometheus-bind",
            f"127.0.0.1:{self.metrics_base + idx}",
            "-d",
            dsn,
        ]
        env = dict(self.env(), RUST_LOG=os.environ.get("RUST_LOG", "info"))
        out = open(os.path.join(self.run_dir, f"{name}.log"), "a")
        proc = subprocess.Popen(cmd, stdout=out, stderr=subprocess.STDOUT, env=env, start_new_session=True)
        self.write_pid(name, proc.pid)  # systemd-run --scope execs the command: same pid
        with self.lock:
            self.workers[name] = {"proc": proc, "bin": bin_path, "expected_down": False}
        self.event(f"start {name} pid {proc.pid} ({bin_path})")

    def stop_worker(self, name, sig=signal.SIGINT):
        with self.lock:
            if name in self.workers:
                self.workers[name]["expected_down"] = True
        if self.signal_pidfile(name, self.needle, sig):
            self.event(f"{'kill -9' if sig == signal.SIGKILL else 'stop'} {name}")
        proc = self.workers.get(name, {}).get("proc")
        if proc is not None:
            try:
                proc.wait(timeout=15)
            except subprocess.TimeoutExpired:
                pass

    def check_workers(self):
        """Fail on a worker that exited when no action stopped it (a crash, an OOM kill)."""
        for name in self.worker_names():
            w = self.workers[name]
            code = w["proc"].poll()
            if code is not None and not w["expected_down"]:
                w["expected_down"] = True
                self.fail(f"{name} exited unexpectedly with {code}; see {name}.log")

    def segment_at(self, t):
        """(index, profile) of the load schedule's segment at epoch t, or None outside it."""
        if not self.timeline:
            return None
        start, segments = self.timeline
        for i, (profile, secs, _) in enumerate(segments):
            if start <= t < start + secs:
                return i, profile
            start += secs
        return None

    def metrics(self, name):
        try:
            with urllib.request.urlopen(
                f"http://127.0.0.1:{self.metrics_base + int(name[1:])}/metrics", timeout=2
            ) as r:
                return r.read().decode()
        except Exception:
            return ""

    # -- teardown --------------------------------------------------------
    def nft_table(self):
        return f"trellis_soak_{self.port}"

    def stop_all(self):
        """Stop the load and every worker by pid file, then Postgres, then undo host changes.

        Workers stop before Postgres and before any restore, or they keep writing into
        (or reconnecting to) the cluster being replaced. The host changes (the blackhole's
        nft table, the tablespace mount) are undone even when a step before fails, and
        even when an earlier invocation was killed before it could undo them."""
        self.aborting.set()
        errors = []

        def attempt(what, fn):
            try:
                fn()
            except Exception as exc:
                errors.append(f"{what}: {exc}")
                self.event(f"teardown: {what} failed: {exc}")

        attempt("stop the load", lambda: self.signal_pidfile("loadgen", self.needle, signal.SIGTERM, wait=5))
        names = set(self.workers) | {f[:-4] for f in os.listdir(self.pids) if f.startswith("w") and f.endswith(".pid")}
        for name in sorted(names, key=lambda n: int(n[1:]) if n[1:].isdigit() else 0):
            attempt(f"stop {name}", lambda name=name: self.stop_worker(name))
        attempt("stop Postgres", self.pg_stop)
        for fn in self.cleanups:
            attempt("cleanup", fn)
        self.cleanups.clear()
        if (
            shutil.which("nft")
            and subprocess.run(
                ["sudo", "-n", "nft", "list", "table", "inet", self.nft_table()], capture_output=True
            ).returncode
            == 0
        ):
            attempt(
                "delete the blackhole's nft table",
                lambda: self.sudo("nft", "delete", "table", "inet", self.nft_table()),
            )
        tbs = os.path.join(self.root, "tbs")
        if os.path.ismount(tbs):
            attempt("unmount the tablespace", lambda: self.sudo("umount", tbs))
        if errors:
            raise RuntimeError("teardown incomplete: " + "; ".join(errors))

    def restore(self):
        self.stop_all()
        for name in os.listdir(self.pids):
            if name.startswith("w") and self.live_pid(name[:-4], self.needle):
                raise RuntimeError(f"worker {name[:-4]} is still running; not restoring under it")
        replace_tree(os.path.join(self.root, "data.base"), self.data)
        if self.cfg.get("volume_mb"):
            replace_tree(os.path.join(self.root, "wal.base"), self.wal)
        self.event("restored the base snapshot")
        self.aborting.clear()


def replace_tree(src, dst):
    if os.path.lexists(dst):
        shutil.rmtree(dst)
    subprocess.run(["cp", "-a", "--reflink=auto", src, dst], check=True)


# -- the monitor -------------------------------------------------------------

MON_COLUMNS = [
    "ts",
    "workers",
    "worker_rss_kb",
    "ring_rows",
    "ring_bytes",
    "oldest_age_s",
    "live",
    "paused",
    "backfilling",
    "catching_up",
    "quarantined",
    "drain_failures",
    "held_keys",
    "changes_applied",
    "trellis_conns",
    "trellis_schema_mb",
    "target_mb",
    "wal_bytes",
    "xmin_age",
    "xmin_hold_s",
    "idle_in_txn",
    "profile",
    "fan_out_pending",
]


def metric_max(text, name, label=""):
    """The largest sample of `name` (whose labels contain `label`), or None."""
    best = None
    for line in text.splitlines():
        if line.startswith("#") or not (line.startswith(name + "{") or line.startswith(name + " ")):
            continue
        if label and label not in line:
            continue
        try:
            v = float(line.rsplit(None, 1)[1])
        except (IndexError, ValueError):
            continue
        best = v if best is None else max(best, v)
    return best


def metric_sum(text, name):
    """The sum of every sample of `name`, or None when there is none."""
    vals = []
    for line in text.splitlines():
        if line.startswith("#") or not (line.startswith(name + "{") or line.startswith(name + " ")):
            continue
        try:
            vals.append(float(line.rsplit(None, 1)[1]))
        except (IndexError, ValueError):
            continue
    return sum(vals) if vals else None


def fan_out_pending(h):
    """Pending 1-1 JOIN fan-out markers, or None when the table doesn't exist (an older schema)."""
    if h.psql("select to_regclass('trellis.join1_fan_out') is not null", user=ROLE) != "t":
        return None
    return int(h.psql("select count(*) from trellis.join1_fan_out", user=ROLE))


def undrained_ring_bytes(h):
    """Undrained ring bytes summed over the workers, or None when no worker reports the ring gauges.

    A table's undrained-bytes series is zeroed once when it drains, then expires, so a staging
    leader with no series of it has nothing undrained. The leader's `trellis_ring_bytes` series
    says the ring gauges are being published at all.
    """
    total, seen = 0.0, False
    for n in h.worker_names():
        text = h.metrics(n)
        if metric_max(text, "trellis_ring_bytes") is None:
            continue
        seen = True
        total += metric_sum(text, "trellis_ring_undrained_bytes") or 0
    return int(total) if seen else None


def wait_drained(h, max_secs, poll=5.0, report_every=60.0):
    """Wait until no ring rows are undrained and no fan-out markers are pending.

    The oracle compares targets, and a fan-out marker's work isn't in the ring, so a quiet ring
    alone doesn't mean the targets are final. The undrained bytes are sampled from large slots,
    so the exact oldest-undrained age must read 0 too. Returns None once drained, else the
    failure text; a wait longer than a poll logs what is pending every `report_every` s.
    """
    t0 = time.time()
    last = t0 - report_every
    while True:
        h.check_workers()
        try:
            fan = fan_out_pending(h)
        except (subprocess.CalledProcessError, ValueError):
            fan = -1
        ring = undrained_ring_bytes(h)
        ages = [metric_max(h.metrics(n), "trellis_ring_oldest_undrained_age_seconds") for n in h.worker_names()]
        age = max((a for a in ages if a is not None), default=None)
        if fan in (None, 0) and ring == 0 and age == 0:
            if max_secs and time.time() - t0 >= poll:
                h.event(f"drained after {time.time() - t0:.0f}s")
            return None
        pending = (
            f"{'unknown' if fan == -1 else (fan or 0)} fan-out markers pending, "
            f"{'unknown' if ring is None else ring} undrained ring bytes, "
            f"oldest undrained age {'unknown' if age is None else f'{age:.0f}s'}"
        )
        if time.time() - t0 >= max_secs:
            return f"not converged after {max_secs}s: {pending}"
        if time.time() - last >= report_every:
            h.event(f"draining after {time.time() - t0:.0f}s: {pending}")
            last = time.time()
        time.sleep(poll)


def monitor(h, out_path, stop, interval=5.0):
    """One TSV row every `interval` s; tracks the peaks the thresholds read."""
    h.peak_rss_kb = 0
    h.peak_age = 0.0
    sizes = (
        "select (select round(sum(pg_total_relation_size(c.oid))/1048576.0) from pg_class c join pg_namespace n "
        "on n.oid = c.relnamespace where n.nspname = 'trellis' and c.relkind = 'r'), "
        # Targets by name, skipping any not defined (the canary's set differs, and churns).
        "(select round(sum(pg_total_relation_size(c.oid))/1048576.0) from pg_class c where c.oid = any(array["
        + ",".join(
            f"to_regclass('public.{t}')" for t in [*(def_target(d) for d in read_defs()), "acct_names", NEW_TARGET]
        )
        + "])), "
        f"(select count(*) from pg_stat_activity where usename = '{ROLE}'), "
        "pg_wal_lsn_diff(pg_current_wal_lsn(), '0/0')::bigint, "
        # How far Trellis's sessions hold back the vacuum horizon, in xids and in seconds.
        f"(select coalesce(max(age(backend_xmin)), 0) from pg_stat_activity where usename = '{ROLE}'), "
        "(select coalesce(round(extract(epoch from max(now() - xact_start))), 0)::bigint from pg_stat_activity "
        f"where usename = '{ROLE}' and backend_xmin is not null), "
        "(select count(*) from pg_stat_activity "
        f"where usename = '{ROLE}' and state like 'idle in transaction%')"
    )
    with open(out_path, "w") as f:
        f.write("\t".join(MON_COLUMNS) + "\n")
        while not stop.is_set():
            h.check_workers()
            alive = [n for n in h.worker_names() if h.workers[n]["proc"].poll() is None]
            rss = 0
            for n in alive:
                try:
                    rss += int(
                        next(
                            line.split()[1]
                            for line in open(f"/proc/{h.workers[n]['proc'].pid}/status")
                            if line.startswith("VmRSS")
                        )
                    )
                except (OSError, StopIteration):
                    pass
            h.peak_rss_kb = max(h.peak_rss_kb, rss)
            text = "\n".join(h.metrics(n) for n in alive)

            def g(name, label="", text=text):
                v = metric_max(text, name, label)
                return "NA" if v is None else (str(int(v)) if v.is_integer() else f"{v:.2f}")

            age = metric_max(text, "trellis_ring_oldest_undrained_age_seconds")
            if age is not None:
                h.peak_age = max(h.peak_age, age)
            now = time.time()
            try:
                schema_mb, target_mb, conns, wal, xmin_age, xmin_hold, idle_txn = h.psql(sizes, check=True).split("|")
            except Exception:
                schema_mb = target_mb = conns = wal = xmin_age = xmin_hold = idle_txn = "NA"
            seg = h.segment_at(now)
            try:
                fan_out = fan_out_pending(h)
            except (subprocess.CalledProcessError, ValueError):
                fan_out = None
            row = [
                time.strftime("%T"),
                str(len(alive)),
                str(rss),
                g("trellis_ring_rows"),
                g("trellis_ring_bytes"),
                g("trellis_ring_oldest_undrained_age_seconds"),
                *(
                    g("trellis_definitions", f'status="{s}"')
                    for s in ("live", "paused", "backfilling", "catching_up", "quarantined")
                ),
                g("trellis_drain_failures"),
                g("trellis_held_keys"),
                g("trellis_changes_applied_total"),
                conns,
                schema_mb,
                target_mb,
                wal,
                xmin_age,
                xmin_hold,
                idle_txn,
                seg[1] if seg else "-",
                "NA" if fan_out is None else str(fan_out),
            ]
            f.write("\t".join(row) + "\n")
            f.flush()
            with h.lock:
                h.samples.append(dict(zip(MON_COLUMNS, row, strict=True), epoch=now, rss_kb=rss))
            stop.wait(interval)


# -- the oracle --------------------------------------------------------------


def parse_oracle(text):
    """'target|count' lines -> {target: count}."""
    out = {}
    for line in text.splitlines():
        name, sep, n = line.rpartition("|")
        if sep and n.strip().isdigit():
            out[name.strip()] = int(n)
    return out


def oracle_parts():
    """target -> its query in oracle.sql, to check a subset of the targets."""
    lines = [line for line in open(os.path.join(HERE, "oracle.sql")).read().splitlines() if not line.startswith("--")]
    parts = [p.strip() for p in "\n".join(lines).strip().rstrip(";").split("\nunion all\n")]
    return {p.split("'")[1]: p for p in parts}


def expected_targets(h):
    """defs.txt's targets less those the run dropped: what the oracle checks."""
    return [def_target(d) for d in read_defs() if def_target(d) not in h.dropped]


def oracle(h, parts=None, user=ROLE):
    """{target: differing rows} for every expected target (oracle.sql less what the run dropped),
    or for the queries in `parts`."""
    if parts is None:
        every = oracle_parts()
        parts = [every[t] for t in expected_targets(h)]
    try:
        return parse_oracle(h.psql("\nunion all\n".join(parts), user=user))
    except subprocess.CalledProcessError as exc:
        h.event(f"oracle query failed: {(exc.stderr or '').strip()[:200]}")
        return None


def oracle_sample(h, target, limit=50, user=ROLE):
    """Up to `limit` of the rows `target`'s oracle query counts, as psql prints them."""
    part = re.sub(r"^select '[^']+'(?: t)?, count\(\*\) from ", "select * from ", oracle_parts()[target])
    try:
        return h.psql(f"{part} limit {limit}", user=user)
    except subprocess.CalledProcessError as exc:
        return f"query failed: {(exc.stderr or '').strip()[:200]}"


def bare(target):
    """'public.acct_view' -> 'acct_view': the catalog qualifies the names defs.txt and oracle.sql leave bare."""
    return target.rpartition(".")[2]


def definition_states(h):
    rows = h.psql("select target_table || '=' || status from trellis.transform_definitions order by 1", user=ROLE)
    return dict(r.split("=", 1) for r in rows.splitlines() if "=" in r)


# -- write probes --------------------------------------------------------------
# A probe upserts one account outside the load's id range with a fresh name and times how
# long the name takes to reach acct_view after the commit. The prober probes every
# --probe-secs during steady and spike segments, every 10x that during a trickle, and once
# a second before each idle segment ends: the first write after the idle.


def probe_id(h):
    return 2 * h.cfg["accounts"] + 1  # loadgen's ids stop at 1.2x the seed


def probe(h, tag, timeout=300.0):
    t0 = time.time()
    seg = h.segment_at(t0)
    rec = {"epoch": t0, "segment": seg[0] if seg else None, "tag": tag, "latency": None, "error": None}
    name = f"probe {t0:.3f}"
    try:
        deadline = t0 + timeout
        while True:  # Postgres may be restarting: retry the write until the deadline
            try:
                conn = psycopg2.connect(h.dsn(user=APP), connect_timeout=5, options="-c statement_timeout=30s")
                break
            except psycopg2.OperationalError:
                if time.time() > deadline:
                    raise
                h.sleep(1)
        try:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(
                    "insert into accounts(id, region, name, balance) values (%s, 1, %s, 0)"
                    " on conflict (id) do update set name = excluded.name, active = true",
                    (probe_id(h), name),
                )
        finally:
            conn.close()
        committed = time.time()
        reader = psycopg2.connect(h.dsn(user=ADMIN), connect_timeout=5, options="-c statement_timeout=30s")
        try:
            reader.autocommit = True
            with reader.cursor() as cur:
                while True:
                    cur.execute(
                        f"select 1 from public.{h.probe_target} where id = %s and uname = %s", (probe_id(h), name)
                    )
                    if cur.fetchone():
                        rec["latency"] = time.time() - committed
                        break
                    if time.time() > deadline:
                        raise TimeoutError(f"not in {h.probe_target} after {timeout:.0f}s")
                    h.sleep(0.05)
        finally:
            reader.close()
    except Aborted:
        raise
    except Exception as exc:
        rec["error"] = f"{type(exc).__name__}: {str(exc).strip()[:120]}"
        h.event(f"probe ({tag}) failed: {rec['error']}")
    with h.lock:
        h.probes.append(rec)
    return rec


def prober(h, every):
    """Probes along the schedule in h.timeline until it ends or the run is torn down."""
    start, segments = h.timeline
    try:
        for profile, secs, _ in segments:
            end = start + secs
            if profile == "idle":
                h.sleep(max(0.0, end - 1 - time.time()))
                rec = probe(h, "after-idle")
                if rec["latency"] is not None:
                    h.event(f"first write after {secs:.0f}s idle: {rec['latency']:.3f}s")
            else:
                interval = every * (10 if profile == "trickle" else 1)
                t = start + min(5.0, secs / 2)
                while t < end - 1:
                    h.sleep(max(0.0, t - time.time()))
                    probe(h, profile)
                    t = max(t + interval, time.time())
            start = end
    except Aborted:
        pass


# -- operational metrics ---------------------------------------------------------
# Recorded for step 10b's thresholds; nothing here fails a run yet.

LOG_LINE = re.compile(r"^(\d{4}-\d\d-\d\dT[\d:.]+Z)\s+(WARN|ERROR)\s+(.*)$")
LOG_FIELD = re.compile(r"(\w+)=(\"[^\"]*\"|\S+)")


LOG_KEEP_FIELDS = {"error", "err", "reason", "cause"}  # what tells two failures apart


def log_template(text):
    """A log message with numbers and most field values blanked, to group repeats. Error
    fields and T-codes stay, so failures that differ only in their cause stay apart."""
    text = LOG_FIELD.sub(lambda m: m.group(0) if m.group(1) in LOG_KEEP_FIELDS else f"{m.group(1)}=…", text)
    return re.sub(r"\b(T\d{4})\b|\d+", lambda m: m.group(1) or "N", text).strip()[:400]


def parse_log_levels(lines):
    """Tracing lines -> [(epoch, level, template)] for WARN and ERROR."""
    out = []
    for line in lines:
        m = LOG_LINE.match(line)
        if m:
            ts = datetime.datetime.fromisoformat(m.group(1).replace("Z", "+00:00")).timestamp()
            out.append((ts, m.group(2), log_template(m.group(3))))
    return out


def percentile(values, q):
    v = sorted(values)
    return v[min(len(v) - 1, int(q * len(v)))] if v else None


def num(sample, key):
    try:
        return float(sample[key])
    except (KeyError, TypeError, ValueError):
        return None


def summarize(start, segments, loadgen_segments, samples, probes, log_lines, steps):
    """Per-segment operational metrics, plus first-write latency after idle against steady."""
    out = {"segments": [], "after_idle": []}
    steady = [p["latency"] for p in probes if p["tag"] == "steady" and p["latency"] is not None]
    out["steady_latency_p50"] = percentile(steady, 0.5)
    out["steady_latency_p95"] = percentile(steady, 0.95)
    t = start
    for i, (profile, secs, tps) in enumerate(segments):
        s, e = t, t + secs
        t = e
        within = [x for x in samples if s <= x["epoch"] < e]
        seg = {"segment": i + 1, "profile": profile, "start_offset": s - start, "secs": secs, "tps": tps}
        if i < len(loadgen_segments):
            seg["ok"], seg["err"] = loadgen_segments[i][1], loadgen_segments[i][2]
        seg["steps"] = [text for at, text in steps if s <= at < e]
        for key, col in (("xmin_age_max", "xmin_age"), ("xmin_hold_s_max", "xmin_hold_s")):
            vals = [v for v in (num(x, col) for x in within) if v is not None]
            seg[key] = max(vals) if vals else None
        settle = s + min(120.0, secs / 4)  # the drain of what the load before left, and autovacuum after it
        vals = [v for v in (num(x, "xmin_hold_s") for x in within if x["epoch"] >= settle) if v is not None]
        seg["xmin_hold_s_settled_max"] = max(vals) if vals else None
        vals = [v for v in (num(x, "idle_in_txn") for x in within) if v is not None]
        seg["idle_in_txn_max"] = max(vals) if vals else None
        if within:
            seg["rss_mb_end"] = round(within[-1]["rss_kb"] / 1024)
            seg["trellis_conns_end"] = num(within[-1], "trellis_conns")
            seg["ring_rows_end"] = num(within[-1], "ring_rows")
            seg["changes_applied_end"] = num(within[-1], "changes_applied")
        # Samples with a worker up whose gauges were missing (the recorder drops a gauge nothing
        # refreshes), after the settling time.
        alive = [x for x in within if x["epoch"] >= settle and (num(x, "workers") or 0) > 0]
        seg["gauges_missing"] = sum(1 for x in alive if num(x, "ring_rows") is None or num(x, "live") is None)
        seg["gauge_samples"] = len(alive)
        # WAL: the whole segment, and its rate after a settling time (the drain of what the
        # load before it left, and the autovacuum after it).
        wal = [(x["epoch"], num(x, "wal_bytes")) for x in within if num(x, "wal_bytes") is not None]
        if len(wal) >= 2:
            seg["wal_bytes"] = wal[-1][1] - wal[0][1]
            settled = [w for w in wal if settle <= w[0] <= e - 2]
            if len(settled) >= 2 and settled[-1][0] - settled[0][0] >= 30:
                span = settled[-1][0] - settled[0][0]
                seg["wal_bytes_per_hour_settled"] = round((settled[-1][1] - settled[0][1]) / span * 3600)
        logs = [(at, lvl, tpl) for at, lvl, tpl in log_lines if s <= at < e]
        for lvl in ("WARN", "ERROR"):
            counts = {}
            for _, level, tpl in logs:
                if level == lvl:
                    counts[tpl] = counts.get(tpl, 0) + 1
            seg[lvl.lower()] = dict(sorted(counts.items(), key=lambda kv: -kv[1]))
        spans = {}  # each WARN template's first and last line in the segment
        for at, level, tpl in logs:
            if level == "WARN":
                spans.setdefault(tpl, [at, at])[1] = at
        seg["warn_span_s"] = {tpl: round(last - first) for tpl, (first, last) in spans.items()}
        if profile == "idle":
            seg["warn_per_hour"] = round(sum(seg["warn"].values()) / secs * 3600, 1)
        lat = [p["latency"] for p in probes if p["segment"] == i and p["latency"] is not None and p["tag"] == profile]
        if lat:
            seg["probe_latency_p50"], seg["probe_latency_max"] = percentile(lat, 0.5), max(lat)
        out["segments"].append(seg)
        for p in probes:
            if p["segment"] == i and p["tag"] == "after-idle":
                ratio = None
                if p["latency"] is not None and out["steady_latency_p50"]:
                    ratio = round(p["latency"] / out["steady_latency_p50"], 1)
                out["after_idle"].append(
                    {"segment": i + 1, "idle_secs": secs, "latency": p["latency"], "ratio": ratio, "error": p["error"]}
                )
    return out


def metrics_lines(m):
    """A few human lines for the event log, and a compact one for the logbook note."""

    def fmt(v, unit="s"):
        return "NA" if v is None else f"{v:.3f}{unit}"

    lines = [f"steady write->target latency p50 {fmt(m['steady_latency_p50'])}, p95 {fmt(m['steady_latency_p95'])}"]
    for a in m["after_idle"]:
        lines.append(
            f"first write after {a['idle_secs']:.0f}s idle (segment {a['segment']}): {fmt(a['latency'])}"
            + (f" = {a['ratio']}x steady" if a["ratio"] is not None else "")
            + (f" ({a['error']})" if a["error"] else "")
        )
    for seg in m["segments"]:
        bits = [f"segment {seg['segment']} {seg['profile']} {seg['secs']:.0f}s"]
        if "ok" in seg:
            bits.append(f"{seg['ok']} writes, {seg['ok'] / seg['secs']:.4g}/s (planned {seg['tps']:.4g}/s)")
        if "probe_latency_p50" in seg:
            bits.append(f"latency p50 {fmt(seg['probe_latency_p50'])}")
        if "wal_bytes_per_hour_settled" in seg:
            bits.append(f"WAL {seg['wal_bytes_per_hour_settled'] / 1048576:.2f} MB/h settled")
        bits.append(f"xmin hold max {seg['xmin_hold_s_max']}s / {seg['xmin_age_max']} xids")
        if seg["profile"] == "idle":
            bits.append(f"WARN {seg['warn_per_hour']}/h")
        if seg["steps"]:
            bits.append(f"steps {', '.join(seg['steps'])}")
        lines.append("; ".join(bits))
        for tpl, n in list(seg["warn"].items())[:5] + list(seg["error"].items())[:5]:
            lines.append(f"    {n} x {tpl}")
    idle = [s for s in m["segments"] if s["profile"] == "idle"]
    wal = [s["wal_bytes_per_hour_settled"] for s in idle if "wal_bytes_per_hour_settled" in s]
    ratios = [a["ratio"] for a in m["after_idle"] if a["ratio"] is not None]
    holds = [s["xmin_hold_s_max"] for s in m["segments"] if s["xmin_hold_s_max"] is not None]
    short = (
        f"steady p50 {fmt(m['steady_latency_p50'])}"
        + (f"; after-idle max {max(ratios)}x" if ratios else "")
        + (f"; idle WAL max {max(wal) / 1048576:.2f} MB/h" if wal else "")
        + (f"; xmin hold max {max(holds):.0f}s" if holds else "")
        + (f"; idle WARN max {max(s['warn_per_hour'] for s in idle)}/h" if idle else "")
    )
    return lines, short


# -- profile gates (#2189, 10b) -------------------------------------------------
# Thresholds signed off on the issue (2026-11-21) at about 2x the 10a baselines.

GATE_AFTER_IDLE_RATIO = 2.0  # first write after an idle, as a multiple of steady p50
GATE_IDLE_WAL_MB_PER_HOUR = 6.5  # settled WAL rate of an idle segment
GATE_XMIN_HOLD_SECS = 2.0  # settled backend_xmin hold of Trellis's sessions
# Steps that hold the vacuum horizon back on purpose; a segment with one is exempt from the hold
# gate. A define or a RESUME starts a build, and an aggregate's or a JOIN's build is one
# transaction (docs/staging-and-claiming/builds.md#an-aggregates-or-a-joins-build).
HOLDS_XMIN_STEPS = ("long-txn", "pg-dump", "held-page", "define", "pause-resume")


def check_gates(m, after_idle_floor_s=0.0):
    """Breaches of the profile thresholds in a metrics dict, as messages naming the metric and
    segment. A first write after idle breaches only when it is over the ratio and slower than
    `after_idle_floor_s` (0 for chaos runs; the canary passes a floor, since one sample against a
    fast steady p50 is noisy). Empty for a run with no idle segment: those aren't profile runs.
    WARN and ERROR lines in an idle segment that had a fault injected aren't gated."""
    segs = m["segments"]
    if not any(s["profile"] == "idle" for s in segs):
        return []
    out = []
    p50 = m["steady_latency_p50"]
    for a in m["after_idle"]:
        ratio = a["latency"] / p50 if a["latency"] is not None and p50 else None  # unrounded, unlike a["ratio"]
        if ratio is not None and ratio > GATE_AFTER_IDLE_RATIO and a["latency"] > after_idle_floor_s:
            out.append(
                f"first write after idle (segment {a['segment']}) took {ratio:.2f}x steady p50,"
                f" over {GATE_AFTER_IDLE_RATIO}x"
            )
        elif a["latency"] is None:
            out.append(f"first write after idle (segment {a['segment']}) never reached its target: {a['error']}")
    for seg in segs:
        n, profile = seg["segment"], seg["profile"]
        wal = seg.get("wal_bytes_per_hour_settled")
        if profile == "idle" and wal is not None and wal / 1048576 > GATE_IDLE_WAL_MB_PER_HOUR:
            out.append(
                f"idle WAL (segment {n}) {wal / 1048576:.2f} MB/h settled, over {GATE_IDLE_WAL_MB_PER_HOUR} MB/h"
            )
        hold = seg.get("xmin_hold_s_settled_max")
        deliberate = any(step.startswith(HOLDS_XMIN_STEPS) for step in seg["steps"])
        if hold is not None and hold > GATE_XMIN_HOLD_SECS and not deliberate:
            out.append(
                f"backend_xmin hold ({profile} segment {n}) {hold:.0f}s settled, over {GATE_XMIN_HOLD_SECS:.0f}s"
            )
        if profile == "idle" and not seg["steps"]:
            for lvl in ("WARN", "ERROR"):
                lines = seg[lvl.lower()]
                if lines:
                    out.append(
                        f"{lvl} in a quiet idle (segment {n}): {sum(lines.values())} lines, e.g. {next(iter(lines))}"
                    )
    return out


# Gates of #2261, enabled per run (`--recovery-gates`, set by the scenarios that rely on them).
# PROVISIONAL: these are not signed off; #2261 holds the baseline for the user's decision.
RECOVERY_PROFILES = ("spike", "saw")  # a run of these is one spike; the segment after it must recover
GATE_RECOVERY_RSS_RATIO = 1.5  # RSS after a spike, over the RSS before it ...
GATE_RECOVERY_RSS_SLACK_MB = 64  # ... plus this
GATE_RECOVERY_CONNS_SLACK = 2  # Trellis connections after, over those before
GATE_RECOVERY_RING_RATIO = 2.0  # ring rows after, over those before ...
GATE_RECOVERY_RING_SLACK = 500  # ... plus this
GATE_FRESH_IDLE_SECS = 3600  # an idle at least this long must leave metrics fresh


def check_recovery_gates(m):
    """Breaches of the #2261 gates: after a spike (or a run of sawtooth ramps) memory, Trellis
    connections and ring depth are back at their value in the segment before it, measured at the
    end of the segment after it; and after an idle of an hour or more the gauges are still
    exported and the counters move again once writes resume. A spike with no segment before or
    after it, or an idle that has an injected step, isn't judged."""
    segs = m["segments"]
    out = []
    i = 0
    while i < len(segs):
        if segs[i]["profile"] not in RECOVERY_PROFILES:
            i += 1
            continue
        j = i
        while j + 1 < len(segs) and segs[j + 1]["profile"] in RECOVERY_PROFILES:
            j += 1
        if i > 0 and j + 1 < len(segs):
            before, after = segs[i - 1], segs[j + 1]
            what = f"{segs[i]['profile']} (segments {segs[i]['segment']}-{segs[j]['segment']})"
            for key, label, bad in (
                ("rss_mb_end", "RSS", lambda b0, a0: a0 > b0 * GATE_RECOVERY_RSS_RATIO + GATE_RECOVERY_RSS_SLACK_MB),
                ("trellis_conns_end", "Trellis connections", lambda b0, a0: a0 > b0 + GATE_RECOVERY_CONNS_SLACK),
                (
                    "ring_rows_end",
                    "ring rows",
                    lambda b0, a0: a0 > b0 * GATE_RECOVERY_RING_RATIO + GATE_RECOVERY_RING_SLACK,
                ),
            ):
                v0, v1 = before.get(key), after.get(key)
                if v0 is None or v1 is None:  # a gate with no sample to judge fails, not passes
                    gone = f"segment {before['segment']}" if v0 is None else f"segment {after['segment']}"
                    out.append(f"{label} around {what}: no sample at the end of {gone}")
                elif bad(v0, v1):
                    out.append(f"{label} after {what} is {v1:.0f}, not back near {v0:.0f} before it")
        i = j + 1
    for k, seg in enumerate(segs):
        if seg["profile"] != "idle" or seg["secs"] < GATE_FRESH_IDLE_SECS or seg["steps"]:
            continue
        n = seg["segment"]
        if not seg.get("gauge_samples"):
            out.append(f"metrics stale in the idle (segment {n}): no sample with a worker up to judge")
        elif seg.get("gauges_missing"):
            out.append(
                f"metrics stale in the idle (segment {n}): ring or definition gauges missing from"
                f" {seg['gauges_missing']} of {seg['gauge_samples']} samples"
            )
        nxt = segs[k + 1] if k + 1 < len(segs) else None
        if nxt and nxt["profile"] != "idle" and nxt.get("ok"):  # writes resumed: the counter must move
            c0, c1 = seg.get("changes_applied_end"), nxt.get("changes_applied_end")
            if c0 is None or c1 is None:
                out.append(f"changes_applied missing around the idle (segment {n}): no sample to judge")
            elif c1 <= c0:
                out.append(f"changes_applied did not advance after the idle (segment {n}) once writes resumed")
    return out


# Steps that inject nothing: an idle segment holding only these is still a quiet idle.
QUIET_STEPS = ("until", "sleep", "oracle", "wait-caught-up")


def record_metrics(
    h, start, segments, loadgen_segments, out_dir=None, log_offsets=None, after_idle_floor_s=0.0, recovery_gates=False
):
    """Write metrics.json (in `out_dir`, default the run's) and log the summary. Returns (the
    logbook's short form, gate breaches). Worker logs are read from `log_offsets` ({name: byte
    offset}) on. A failure to compute them is logged and doesn't fail the run."""
    try:
        log_lines = []
        for name in h.worker_names():
            path = os.path.join(h.run_dir, f"{name}.log")
            if not os.path.exists(path):
                continue
            with open(path, errors="replace") as f:
                f.seek((log_offsets or {}).get(name, 0))
                log_lines += parse_log_levels(f)
        steps = [(at, t) for at, t in h.step_log if not t.startswith(QUIET_STEPS)]
        m = summarize(start, segments, loadgen_segments, h.samples, h.probes, log_lines, steps)
        with open(os.path.join(out_dir or h.run_dir, "metrics.json"), "w") as f:
            json.dump(m, f, indent=1)
        lines, short = metrics_lines(m)
        for line in lines:
            h.event(f"metric: {line}")
        breaches = check_gates(m, after_idle_floor_s)
        if recovery_gates:
            breaches += check_recovery_gates(m)
        return short, breaches
    except Exception as exc:
        h.event(f"metrics not recorded: {type(exc).__name__}: {exc}")
        return "metrics not recorded", []


# -- fault actions -------------------------------------------------------------
# Each takes the harness and its string arguments. Arguments are positional, after the
# name and separated by ':'. Steps joined with '+' run at the same time.

ACTIONS = {}


def action(usage, name=None):
    def deco(fn):
        ACTIONS[name or fn.__name__.replace("_", "-")] = (fn, usage, (fn.__doc__ or "").strip())
        return fn

    return deco


def bin_version(path):
    """The version a binary reports (`--version`'s last word); None if it won't say."""
    r = subprocess.run([path, "--version"], capture_output=True, text=True)
    return r.stdout.split()[-1] if r.returncode == 0 and r.stdout.split() else None


def secs(arg):
    v = float(arg)
    if v < 0:
        raise ValueError(f"negative duration {arg}")
    return v


def pick_worker(h, which):
    names = [n for n in h.worker_names() if h.workers[n]["proc"].poll() is None]
    if which in ("", "any"):
        if not names:
            raise RuntimeError("no running worker to pick")
        return names[int.from_bytes(os.urandom(2), "little") % len(names)]
    if which not in h.workers:
        raise UsageError(f"no worker {which}; workers are {', '.join(h.worker_names())}")
    return which


@action("sleep:SECS")
def sleep(h, n):
    """Do nothing for SECS seconds."""
    h.sleep(secs(n))


@action("until:SEGMENT[:OFFSET_SECS=0]")
def until(h, segment, offset="0"):
    """Wait until OFFSET s into load segment SEGMENT (from 1); a negative OFFSET counts back from its end."""
    if not h.timeline:
        raise RuntimeError("until: the load hasn't started")
    start, segments = h.timeline
    i, off = int(segment), float(offset)
    if not 1 <= i <= len(segments):
        raise UsageError(f"until: segment {segment} of {len(segments)}")
    at = start + sum(secs for _, secs, _ in segments[: i - 1]) + (off if off >= 0 else segments[i - 1][1] + off)
    if time.time() > at:
        h.event(f"until:{segment}:{offset} is already past by {time.time() - at:.0f}s")
    h.sleep(max(0.0, at - time.time()))


# -- idle-point actions (#2261): what an operator does while nothing is writing ------------

IDLE_DDL = {
    "add-column": "alter table orders add column if not exists soak_note text",
    "create-index": "create index if not exists soak_orders_status on orders (status)",
    "drop-index": "drop index if exists soak_orders_status",
    "drop-column": "alter table orders drop column if exists soak_note",
    "vacuum-full": "vacuum full orders",
    # Routine maintenance under load (`maintenance` runs them in this order); none may pause a
    # definition (docs/transforms.md#key, docs/operations.md).
    "create-index-concurrently": "create index concurrently if not exists soak_orders_amount on orders (amount)",
    "reindex-concurrently": "reindex table concurrently accounts",
    "vacuum-analyze": "vacuum (analyze) accounts",
    "vacuum": "vacuum orders",
    "analyze": "analyze",
    "add-account-column": "alter table accounts add column if not exists soak_note text",
    "drop-account-column": "alter table accounts drop column if exists soak_note",
    "drop-index-concurrently": "drop index concurrently if exists soak_orders_amount",
}
MAINTENANCE = [
    "create-index-concurrently",
    "reindex-concurrently",
    "vacuum-analyze",
    "vacuum",
    "analyze",
    "add-account-column",
    "drop-account-column",
    "drop-index-concurrently",
]
IDLE_DDL_MAX_SECS = 600
NEW_TARGET = "soak_new"
NEW_DEF = f"TRANSFORM {NEW_TARGET} FROM accounts SELECT name AS uname"


class StepTimeout(RuntimeError):
    """A step ran out of time waiting for the system (e.g. a DEFINE still backfilling), as
    opposed to refusing or finding a wrong state. It is reported once and later steps go on."""


def apply_statement(h, statement):
    r = h.sh([h.bin, "apply", "-d", h.dsn(), statement], check=False, capture_output=True)
    if r.returncode:
        raise RuntimeError(f"`{statement[:60]}` refused ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
    h.event(f"applied {statement[:80]}")


def wait_states_live(h, what, max_secs=300.0):
    """Wait until every definition is `live`, or fail naming `what` was the action."""
    deadline = time.time() + max_secs
    while True:
        not_live = {k: v for k, v in definition_states(h).items() if v != "live"}
        if not not_live:
            return
        if time.time() > deadline:
            raise StepTimeout(f"after {what}, not live in {max_secs:.0f}s: {not_live}")
        h.sleep(2)


@action("source-ddl:NAME")
def source_ddl(h, name):
    """Run a routine DDL on the source (see IDLE_DDL); every definition must stay live."""
    if name not in IDLE_DDL:
        raise UsageError(f"source-ddl: {name!r} isn't one of {', '.join(IDLE_DDL)}")
    # Bounded: a vacuum full of a large orders table rewrites it under an exclusive lock.
    cmd = ["psql", "-XAtq", "-v", "ON_ERROR_STOP=1", "-U", APP, "-d", DB]
    cmd += ["-c", f"set statement_timeout = '{IDLE_DDL_MAX_SECS}s'", "-c", IDLE_DDL[name]]
    try:
        h.sh(cmd, capture_output=True, timeout=IDLE_DDL_MAX_SECS + 60)
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(f"source DDL {name} failed: {(exc.stderr or exc.stdout or '').strip()[:300]}") from None
    h.event(f"source DDL {name}: {IDLE_DDL[name]}")
    wait_states_live(h, f"source DDL {name}")


@action("define-new")
def define_new(h):
    """Define a new 1-1 transform of accounts, wait for it to go live and match its source."""
    apply_statement(h, NEW_DEF)
    wait_states_live(h, "defining " + NEW_TARGET)
    check = (
        f"select count(*) from ((select id, name from accounts except all select id, uname from public.{NEW_TARGET})"
        f" union all (select id, uname from public.{NEW_TARGET} except all select id, name from accounts)) x"
    )
    deadline = time.time() + 120
    while h.psql(check, user=ROLE) != "0":
        if time.time() > deadline:
            raise RuntimeError(f"{NEW_TARGET} still differs from accounts after 120s")
        h.sleep(2)
    h.event(f"{NEW_TARGET} is live and matches")


@action("pause-resume:SECS:[TARGET=region_totals]:[MAX_SECS=900]")
def pause_resume(h, n, target="region_totals", max_secs="900"):
    """PAUSE TRANSFORM TARGET, wait SECS, RESUME it and wait up to MAX_SECS for its rebuild to go live."""
    apply_statement(h, f"PAUSE TRANSFORM {target}")
    h.sleep(secs(n))
    apply_statement(h, f"RESUME TRANSFORM {target}")
    wait_states_live(h, f"resuming {target}", secs(max_secs))


@action("maintenance")
def maintenance(h):
    """Run the routine DDL in MAINTENANCE (concurrent index builds, VACUUM, ANALYZE, an unread column).

    Every definition must stay live."""
    for name in MAINTENANCE:
        source_ddl(h, name)


def def_by_target():
    return {def_target(d): d for d in read_defs()}


def check_targets(targets, *_):
    unknown = [t for t in targets.split(",") if t not in def_by_target()]
    if unknown:
        raise UsageError(f"{', '.join(unknown)} isn't a defs.txt target")


@action("define:TARGET[,TARGET...][:MAX_SECS=900]")
def define(h, targets, max_secs="900"):
    """Define defs.txt's TARGETs in order (after a `drop:`), each live within MAX_SECS: a build under load."""
    defs = def_by_target()
    ts = targets.split(",")
    for i, t in enumerate(ts):
        if t in h.unsettled and t in {bare(k) for k in definition_states(h)}:
            # An earlier define of this text timed out after applying it. Redefining is refused
            # (T0141); waiting for it to go live keeps the oracle on a real target. Without an
            # earlier timeout an existing target is a real failure, so the apply below refuses.
            h.event(f"define {t}: already defined by a timed-out define, waiting for it to go live instead")
            h.steps_skipped += 1
        else:
            apply_statement(h, defs[t])
        h.dropped.discard(t)
        try:
            wait_states_live(h, f"defining {t}", secs(max_secs))
        except StepTimeout:
            h.unsettled.update(ts[i:])
            raise
        h.unsettled.discard(t)


define.check = check_targets
CAPTURE_GONE_SECS = 120  # a pass runs every 5 s; the last reader's drop uninstalls capture at the next


def capture_triggers(h, table):
    return int(
        h.psql(
            f"select count(*) from pg_trigger where tgrelid = to_regclass('public.{table}') "
            "and tgname like 'trellis\\_capture\\_%'"
        )
    )


@action("drop:TARGET[,TARGET...]")
def drop(h, targets):
    """PAUSE and DROP each TARGET in order; a source table left with no reader must lose its capture triggers."""
    defs = def_by_target()
    before = set().union(*(def_reads(defs[t]) for t in expected_targets(h)))
    had = {table: capture_triggers(h, table) for table in sorted(before - set(defs))}
    for t in targets.split(","):
        if t not in {bare(k) for k in definition_states(h)}:
            if t in h.unsettled:
                h.event(f"drop {t} SKIPPED: no such transform (a timed-out define never created it)")
                h.steps_skipped += 1
            else:
                h.fail(f"drop {t}: no such transform, though no timed-out define explains it")
            h.dropped.add(t)  # either way it's absent: the oracle must not query it
            h.unsettled.discard(t)
            continue
        apply_statement(h, f"PAUSE TRANSFORM {t}")  # a live definition can't be dropped
        apply_statement(h, f"DROP TRANSFORM {t}")
        h.dropped.add(t)
        h.unsettled.discard(t)
        if t in {bare(k) for k in definition_states(h)}:
            h.fail(f"drop {t}: DROP TRANSFORM succeeded but the definition is still registered")
    after = set().union(*(def_reads(defs[t]) for t in expected_targets(h)))
    if NEW_TARGET in {bare(k) for k in definition_states(h)}:
        after |= def_reads(NEW_DEF)
    orphaned = sorted(before - after - set(defs))  # targets are read through their change feed
    deadline = time.time() + CAPTURE_GONE_SECS
    for table in orphaned:
        if not had.get(table):
            h.fail(f"{table} had no capture triggers before dropping {targets}: the check would pass vacuously")
            continue
        while (n := capture_triggers(h, table)) and time.time() < deadline:
            h.sleep(2)
        if n:
            h.fail(f"{table} has no reader after dropping {targets}, but kept {n} capture triggers")
        else:
            h.event(f"{table} has no reader: its capture triggers are gone")


drop.check = check_targets


@action("rename-region:[COUNT=1]")
def rename_region(h, count="1"):
    """Rename COUNT regions acct_profile reads: a change of a joined row fans out over its accounts."""
    h.psql(
        "update regions set name = 'region ' || id || ' r' || floor(extract(epoch from clock_timestamp()))"
        f" where id in (select id from regions where id <= 45 order by random() limit {int(count)})",
        user=APP,
    )
    h.event(f"renamed {count} regions")


ORACLE_MIN_IDLE_SECS = 120


def idle_secs_left(h):
    """Seconds left in the idle load segment running now, or None outside one."""
    now = time.time()
    at = h.segment_at(now)
    if at is None or at[1] != "idle":
        return None
    start, segments = h.timeline
    return start + sum(secs for _, secs, _ in segments[: at[0] + 1]) - now


@action("oracle:[MAX_SECS=900]", name="oracle")
def oracle_step(h, max_secs="900"):
    """At a quiet point: wait for a drained ring and fan-out, then for 0 oracle diffs; one left after MAX_SECS fails.

    Checks defs.txt's targets less those a `drop:` removed. Outside an idle segment, or with
    under ORACLE_MIN_IDLE_SECS of it left (an earlier step overran), it is skipped and logged:
    under load the targets lag by design."""
    left = idle_secs_left(h)
    if left is None or left < ORACLE_MIN_IDLE_SECS:
        h.event(f"mid-run oracle SKIPPED: not in an idle with {ORACLE_MIN_IDLE_SECS}s left ({left})")
        h.oracles_skipped += 1
        return
    t0, budget = time.time(), min(secs(max_secs), left - 5)
    undrained = wait_drained(h, budget)
    if undrained:
        h.oracle_failed = True
        h.fail(f"mid-run oracle: {undrained}")
        return
    diffs, last = None, time.time()
    while True:
        # As the superuser: a Trellis-role session would count as Trellis's backend_xmin hold.
        diffs = oracle(h, user=ADMIN)
        if diffs is not None and not any(diffs.values()):
            h.event(f"mid-run oracle 0 diffs after {time.time() - t0:.0f}s ({len(diffs)} targets)")
            return
        if time.time() - t0 > budget:
            break
        if time.time() - last >= 60:
            h.event(f"mid-run oracle still differs after {time.time() - t0:.0f}s: {diffs}")
            last = time.time()
        h.sleep(10)
    path = os.path.join(h.run_dir, f"oracle-{time.strftime('%H%M%S')}.txt")
    with open(path, "w") as f:
        for t, n in (diffs or {}).items():
            if n:
                f.write(f"-- {t}: {n} rows\n{oracle_sample(h, t, user=ADMIN)}\n")
    h.oracle_failed = True
    h.fail(f"mid-run oracle differs after {budget:.0f}s: {diffs}; sample rows in {os.path.basename(path)}")


@action("add-worker")
def add_worker(h):
    """Start one more worker from the current binary (after a handover leaves one)."""
    h.start_worker(f"w{max(int(w[1:]) for w in h.workers) + 1}")


@action("kill9:[WORKER|any][:RESTART_AFTER_SECS=2]")
def kill9(h, which="any", after="2"):
    """kill -9 one worker, then start it again."""
    name = pick_worker(h, which)
    h.stop_worker(name, signal.SIGKILL)
    h.sleep(secs(after))
    h.start_worker(name)


@action("kill9-storm:SECS")
def kill9_storm(h, n):
    """For SECS: every 5-45 s kill -9 a random worker; one time in four, three fast start/kill cycles first."""
    rnd = __import__("random")
    end = time.time() + secs(n)
    while time.time() < end:
        h.sleep(min(5 + rnd.random() * 40, max(0, end - time.time())))
        if time.time() >= end:
            break
        name = pick_worker(h, "any")
        h.stop_worker(name, signal.SIGKILL)
        if rnd.random() < 0.25:
            for _ in range(3):
                h.start_worker(name)
                h.sleep(1 + rnd.random() * 2)
                h.stop_worker(name, signal.SIGKILL)
        h.sleep(rnd.random() * 5)
        h.start_worker(name)


@action("pg-restart:[fast|immediate]")
def pg_restart(h, mode="fast"):
    """Restart Postgres; `immediate` crashes it and runs recovery."""
    if mode not in ("fast", "immediate"):
        raise UsageError(f"pg-restart mode {mode!r}")
    h.event(f"pg restart -m {mode}")
    h.sh(
        ["pg_ctl", "-D", h.data, "-w", "-t", "300", "-m", mode, "-l", os.path.join(h.root, "pg_ctl.log"), "restart"],
        capture_output=True,
    )
    h.event("pg back")


@action("pg-outage:SECS[:fast|immediate]")
def pg_outage(h, n, mode="fast"):
    """Stop Postgres, keep it down for SECS, start it."""
    h.event(f"pg stop -m {mode}")
    h.pg_stop(mode)
    h.sleep(secs(n))
    h.pg_start()
    h.event("pg back")


@action("terminate-backends:[TIMES=5]:[INTERVAL_SECS=10]")
def terminate_backends(h, times="5", interval="10"):
    """pg_terminate_backend every Trellis client backend, TIMES times."""
    for i in range(int(times)):
        n = h.psql(
            f"select count(pg_terminate_backend(pid)) from pg_stat_activity where usename = '{ROLE}' "
            "and backend_type = 'client backend' and pid <> pg_backend_pid()",
            db="postgres",
        )
        h.event(f"terminated {n} backends")
        if i + 1 < int(times):
            h.sleep(secs(interval))


@action("blackhole:SECS")
def blackhole(h, n):
    """Drop TCP to Postgres's port on lo for SECS (sudo nft). Only w1 connects over TCP."""
    table = h.nft_table()
    h.sudo("nft", "add", "table", "inet", table)

    def undo():
        subprocess.run(["sudo", "-n", "nft", "delete", "table", "inet", table], capture_output=True)

    h.cleanups.append(undo)
    try:
        h.sudo("nft", "add", "chain", "inet", table, "input", "{ type filter hook input priority -10; }")
        for d in ("dport", "sport"):
            h.sudo("nft", "add", "rule", "inet", table, "input", "iifname", "lo", "tcp", d, str(h.port), "drop")
        h.event(f"blackhole on for {n}s")
        h.sleep(secs(n))
    finally:
        undo()
        if undo in h.cleanups:  # stop_all may have run it already
            h.cleanups.remove(undo)
        h.event("blackhole lifted")


@action("exhaust-conns:SECS")
def exhaust_conns(h, n):
    """Hold every non-reserved connection slot (as role app) for SECS."""
    conns = []
    try:
        while True:
            try:
                conns.append(psycopg2.connect(h.dsn(user=APP, db="postgres"), connect_timeout=5))
            except psycopg2.Error as exc:
                h.event(f"holding {len(conns)} connections ({str(exc).strip().splitlines()[-1][:100]})")
                break
        h.sleep(secs(n))
    finally:
        for c in conns:
            c.close()
        h.event("connections released")


@action("worker-outage:SECS")
def worker_outage(h, n):
    """Stop every worker (SIGINT), keep them down for SECS, start them."""
    names = [w for w in h.worker_names() if h.workers[w]["proc"].poll() is None]
    for w in names:
        h.stop_worker(w)
    h.sleep(secs(n))
    for w in names:
        h.start_worker(w)


@action("wait-caught-up:[MAX_SECS=900]:[AGE_SECS=10]")
def wait_caught_up(h, max_secs="900", age="10"):
    """Wait until the ring's oldest undrained change is younger than AGE_SECS; fail after MAX_SECS."""
    t0 = time.time()
    h.sleep(min(30, secs(max_secs)))  # let a freshly started worker publish its gauges
    while time.time() - t0 < secs(max_secs):
        ages = [metric_max(h.metrics(w), "trellis_ring_oldest_undrained_age_seconds") for w in h.worker_names()]
        ages = [a for a in ages if a is not None]
        if ages and max(ages) < secs(age):
            h.event(f"caught up after {time.time() - t0:.0f}s")
            return
        h.sleep(5)
    h.fail(f"not caught up (oldest undrained age >= {age}s) within {max_secs}s")


@action("long-txn:SECS[:unrelated]")
def long_txn(h, n, table="source"):
    """Hold an application transaction that wrote a row open for SECS, then commit; `unrelated`: a non-source table."""
    conn = psycopg2.connect(h.dsn(user=APP))
    try:
        with conn.cursor() as cur:
            if table == "unrelated":
                cur.execute("create table if not exists soak_unrelated (x int); insert into soak_unrelated values (1)")
            else:
                # An id outside the load's range: a row the load deleted would update nothing,
                # and the transaction would then take no xid and write no ring row.
                cur.execute(
                    "insert into accounts(id, region, name, balance) values (%s, 1, 'long txn', 0)"
                    " on conflict (id) do update set balance = accounts.balance + 1",
                    (probe_id(h) + 1,),
                )
        h.event(f"long transaction ({table}) open for {n}s")
        h.sleep(secs(n))
        conn.commit()
        h.event("long transaction committed")
    finally:
        conn.close()


@action("pg-dump:SECS")
def pg_dump(h, n):
    """Run pg_dump into a reader that stalls for SECS, so it holds ACCESS SHARE on every table."""
    p = subprocess.Popen(["pg_dump", "-U", ADMIN, DB], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, env=h.env())
    h.event(f"pg_dump started, stalled for {n}s")
    h.sleep(secs(n))
    shutil.copyfileobj(p.stdout, open(os.devnull, "wb"))
    h.event(f"pg_dump finished ({p.wait()})")


def hold_session(h, n, statements, what, user=ADMIN):
    """Run `statements` in a transaction on a session of its own, hold it open for SECS, roll back."""
    conn = psycopg2.connect(h.dsn(user=user))
    try:
        with conn.cursor() as cur:
            for sql in statements:
                cur.execute(sql)
        h.event(f"{what} held for {n}s")
        h.sleep(secs(n))
        conn.rollback()
        h.event(f"{what} released")
    finally:
        conn.close()


@action("ring-share-lock:SECS")
def ring_share_lock(h, n):
    """Hold ACCESS SHARE on every ring slot for SECS, as a dump of the trellis schema does: retire waits."""
    slots = h.psql(
        "select string_agg(format('trellis.%I', relname), ', ') from pg_class "
        "where relnamespace = 'trellis'::regnamespace and relname ~ '^seg_[0-9]+$'"
    )
    hold_session(h, n, [f"lock table {slots} in access share mode"], "ring ACCESS SHARE")


@action("long-snapshot:SECS")
def long_snapshot(h, n):
    """Hold a REPEATABLE READ snapshot with no transaction id for SECS: the vacuum horizon stops."""
    hold_session(h, n, ["set transaction isolation level repeatable read", "select 1"], "long snapshot", user=APP)


@action("held-page:SECS")
def held_page(h, n):
    """Lock one acct_view row FOR UPDATE for SECS: the page that writes it waits, later batches drain past it."""
    hold_session(h, n, ["select 1 from public.acct_view order by 1 limit 1 for update"], "held acct_view row")


@action("holdup:SECS")
def holdup(h, n):
    """Write two accounts in one statement and refuse the page that applies them for SECS: a drain holdup."""
    # The page fails only while acct_view holds the first key and region_totals the second's region
    # (51, which the load never writes). Each key alone, and each definition's share alone, applies,
    # so isolation charges nobody (docs/operations.md#a-page-that-fails-only-for-several-definitions-together).
    # The check reads the targets' state, which a rolled-back probe leaves untouched. Run it in an
    # idle segment, so the page holds no other table's rows.
    a, b = probe_id(h) + 2, probe_id(h) + 3
    h.psql(
        "create function public.soak_holdup_check() returns trigger language plpgsql as $$ begin "
        f"if exists (select from public.acct_view where id = {a}) "
        "and exists (select from public.region_totals where region = 51) then "
        "raise exception 'acct_view and region_totals wrote together' using errcode = '23514'; end if; "
        "return null; end $$; "
        "create constraint trigger soak_holdup after insert or update on public.acct_view "
        "deferrable initially deferred for each row execute function public.soak_holdup_check(); "
        "create constraint trigger soak_holdup after insert or update on public.region_totals "
        "deferrable initially deferred for each row execute function public.soak_holdup_check()"
    )
    try:
        h.psql(
            f"insert into accounts(id, region, name, balance) values ({a}, 1, 'holdup a', 0), ({b}, 51, 'holdup b', 0)",
            user=APP,
        )
        h.event(f"holdup on accounts {a} and {b} for {n}s")
        h.sleep(secs(n))
    finally:
        h.psql(
            "drop trigger soak_holdup on public.acct_view; drop trigger soak_holdup on public.region_totals; "
            "drop function public.soak_holdup_check()"
        )
        # Region 51 left in region_totals would make a later holdup's first key fail alone.
        h.psql(f"delete from accounts where id in ({a}, {b})", user=APP)
    h.event("holdup fixed")


def fill_and_hold(h, tablespace, n, rows_per_insert):
    """Fill `tablespace` with a ballast table until a write fails, hold SECS, drop it."""
    clause = f" tablespace {tablespace}" if tablespace else ""
    h.psql(f"drop table if exists soak_ballast; create table soak_ballast (x text){clause}")
    err = ""
    for _ in range(100000):
        r = h.sh(
            [
                "psql",
                "-XAtq",
                "-U",
                ADMIN,
                "-d",
                DB,
                "-c",
                "insert into soak_ballast select repeat(md5(g::text), 60)"
                f" from generate_series(1, {rows_per_insert}) g",
            ],
            check=False,
            capture_output=True,
        )
        if r.returncode:
            lines = r.stderr.strip().splitlines() or ["?"]
            err = next((ln for ln in lines if ln.startswith("ERROR")), lines[-1])
            break
    h.event(f"full: {err[:160]}")
    try:
        h.sleep(secs(n))
    finally:
        h.psql("drop table soak_ballast")
        h.event("ballast dropped")


@action("tablespace-full:SECS[:TABLE=order_view][:MB=auto]")
def tablespace_full(h, n, table="order_view", mb="auto"):
    """Move a target onto a small tmpfs tablespace (sudo mount), fill it for SECS, free it.

    `auto` sizes the tablespace at 1.3x the table plus 32 MB."""
    if mb == "auto":
        size = int(h.psql(f"select pg_total_relation_size('public.{table}'::regclass) / 1048576"))
        mb = str(int(size * 1.3) + 32)
    tbs = os.path.join(h.root, "tbs")
    os.makedirs(tbs, exist_ok=True)
    if not os.path.ismount(tbs):
        h.sudo(
            "mount", "-t", "tmpfs", "-o", f"size={int(mb)}m,uid={os.getuid()},gid={os.getgid()},mode=0700", "tmpfs", tbs
        )
    h.psql(f"create tablespace soak_small location '{tbs}'")
    h.psql(f"alter table public.{table} set tablespace soak_small")
    h.event(f"{table} moved to a {mb} MB tablespace")
    fill_and_hold(h, "soak_small", n, 2000)


@action("volume-full:SECS")
def volume_full(h, n):
    """Fill the data volume for SECS (needs `setup --volume-mb`; WAL lives elsewhere)."""
    if not h.cfg.get("volume_mb"):
        raise UsageError("volume-full needs a cluster set up with --volume-mb")
    fill_and_hold(h, "", n, 20000)


# What a release logs when it takes an instance over. The releases before 0.4.0 log "taking over";
# 0.4.0's claim protocol (ADR-0023) logs the "claim" lines. The catalog's owner is the stable signal.
TAKEOVER_LOG_PHRASES = ("taking over", "claimed the instance")


def took_over(h, log, new_version, old_version=None):
    """Whether the worker logging to `log` (running `new_version`) now runs the instance: the
    catalog names it as owner (releases that record one), or its log says it took over."""
    if new_version and new_version != old_version:
        try:
            if h.psql("select attached_version from trellis.trellis_instance", user=ROLE) == new_version:
                return True
        except Exception:  # no such table/column on a release that predates the owner, or Postgres busy
            pass
    text = open(log, errors="replace").read()
    return any(p in text for p in TAKEOVER_LOG_PHRASES)


@action("handover:NEW_BIN|same|candidate[:MAX_SECS=300]")
def handover(h, new_bin, max_secs="300"):
    """Start a worker from NEW_BIN beside the running ones, kill -9 them, wait for it to take over.

    NEW_BIN `same` is the running binary, `candidate` the run's --new-bin."""
    if new_bin == "candidate" and not h.new_bin:
        raise UsageError("handover:candidate needs run --new-bin")
    new_bin = {"same": h.bin, "candidate": h.new_bin}.get(new_bin, new_bin)
    old = [w for w in h.worker_names() if h.workers[w]["proc"].poll() is None]
    name = f"w{max(int(w[1:]) for w in h.workers) + 1}"
    new_bin = os.path.abspath(new_bin)
    new_version, old_version = bin_version(new_bin), bin_version(h.bin)
    h.start_worker(name, new_bin)
    h.sleep(30)
    for w in old:
        h.stop_worker(w, signal.SIGKILL)
    t0, log = time.time(), os.path.join(h.run_dir, f"{name}.log")
    if new_version == old_version:
        # The same version claims nothing (it owns the instance already), so there is no takeover
        # to see: it must outlive the old workers, and a wait-caught-up after it shows it drains.
        h.sleep(10)
        for _ in range(10):
            if h.workers[name]["proc"].poll() is not None:
                break
            if h.metrics(name):
                h.event(f"{name} runs alone on the same version")
                return
            h.sleep(2)
        h.fail(f"{name} (same version) isn't running and serving metrics 30s after the old workers were killed")
        return
    while time.time() - t0 < secs(max_secs):
        if took_over(h, log, new_version, old_version):
            h.event(f"{name} took over after {time.time() - t0:.1f}s")
            h.bin = new_bin  # later workers, statements and the final status run the new release
            return
        h.sleep(0.5)
    h.fail(f"{name} did not take over within {max_secs}s")


def parse_step(text):
    """'kill9:w1:3+long-txn:60' -> [(fn, ['w1', '3']), (fn, ['60'])]; raises UsageError."""
    parts = []
    for piece in text.split("+"):
        name, *args = piece.strip().split(":")
        if name not in ACTIONS:
            raise UsageError(f"unknown action {name!r} in step {text!r}; run `chaos.py actions`")
        fn = ACTIONS[name][0]
        nparams = fn.__code__.co_argcount - 1
        nrequired = nparams - len(fn.__defaults__ or ())
        if not nrequired <= len(args) <= nparams:
            raise UsageError(f"step {piece!r}: usage {ACTIONS[name][1]}")
        if hasattr(fn, "check"):
            fn.check(*args)
        parts.append((fn, args))
    return parts


def run_step(h, text):
    parts = parse_step(text)
    h.event(f"step {text}")
    h.step_log.append((time.time(), text))
    errors = []

    def one(fn, args):
        try:
            fn(h, *args)
        except StepTimeout as exc:
            # Its own outcome, reported once; the steps after it find the state and tolerate it.
            h.step_timeouts += 1
            h.fail(f"TIMEOUT step {text}: {exc}")
        except Exception as exc:
            errors.append(f"{fn.__name__}: {exc}")

    # Daemon threads: after Ctrl-C, stop_all sets h.aborting and the actions stop; nothing
    # may keep the interpreter alive starting workers after the teardown.
    threads = [threading.Thread(target=one, args=p, daemon=True) for p in parts]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    if errors:
        raise RuntimeError(f"step {text} failed: {'; '.join(errors)}")


# -- scenarios ---------------------------------------------------------------
# Load flags a scenario sets unless the command line does, then its steps.

SCENARIOS = {
    "smoke": ({"load_secs": 120, "tps": 1000}, ["sleep:60", "pg-restart:immediate"]),
    "kill-storm": ({"load_secs": 1200, "tps": 1500}, ["kill9-storm:1150"]),
    "pg-faults": (
        {"load_secs": 1500, "tps": 1000},
        [
            "sleep:120",
            "pg-restart:immediate",
            "sleep:180",
            "terminate-backends:5:10",
            "sleep:120",
            "blackhole:90",
            "sleep:150",
            "exhaust-conns:120",
            "sleep:120",
            "pg-outage:60",
        ],
    ),
    "outages": (
        {"load_secs": 2100, "tps": 1000, "workers": 1},
        ["sleep:120", "worker-outage:900", "wait-caught-up:1500", "sleep:60", "long-txn:300", "wait-caught-up:900"],
    ),
    "backup": ({"load_secs": 540, "tps": 150, "threads": 3, "workers": 1}, ["sleep:60", "pg-dump:240"]),
    "tablespace-full": (
        {"load_secs": 420, "tps": 200, "threads": 4, "workers": 1},
        ["sleep:30", "tablespace-full:120"],
    ),
    # The decoupled ring's stalls (#2200), one after another under load: each must leave
    # drain lag at its normal level, and the oracle exact once the run settles.
    "ring-stalls": (
        {"load_secs": 900, "tps": 1000},
        [
            "sleep:60",
            "ring-share-lock:120",
            "wait-caught-up:300",
            "long-txn:120",
            "wait-caught-up:300",
            "long-snapshot:120",
            "wait-caught-up:300",
            "held-page:60",
            "wait-caught-up:300",
        ],
    ),
    # A dump-length ACCESS SHARE hold on the ring (#2200): retire waits, and drain lag stays at
    # its normal level throughout, gated by the run's peak oldest-undrained age.
    "ring-dump-stall": (
        {"load_secs": 780, "tps": 1000, "max_age_secs": 30},
        ["sleep:60", "ring-share-lock:600", "wait-caught-up:120"],
    ),
    "soak": ({"load_secs": 10800, "tps": 1000}, []),
    # Load profiles (#2189). Steps at an idle point address it with until:SEGMENT:OFFSET.
    "profiles-short": (
        {"schedule": "steady:90,trickle:120,idle:240,spike:60:x10,idle:60", "tps": 200, "threads": 16},
        ["until:3:60", "worker-outage:5", "until:3:150", "pg-restart:fast"],
    ),
    "daily": (
        {"schedule": "idle:600,trickle:600,steady:900,spike:60:x10,steady:840,trickle:600", "tps": 100},
        [],
    ),
    # #2261: the sawtooth, the operator actions at an idle point, and the gates after them.
    # Thresholds of the recovery gates are provisional until the user signs off the baseline.
    "sawtooth": (
        {
            "schedule": "steady:300,saw:300:x10,saw:300:x10,saw:300:x10,idle:600,steady:300",
            "tps": 100,
            "threads": 32,
            "recovery_gates": True,
        },
        [],
    ),
    "idle-actions": (
        {
            "schedule": "steady:300,idle:1500,steady:300,idle:300,steady:120",
            "tps": 100,
            "threads": 16,
            "recovery_gates": True,
        },
        ["until:2:60", "source-ddl:add-column", "source-ddl:create-index", "define-new", "pause-resume:120"],
    ),
    "idle-fresh": (
        {"schedule": "steady:300,idle:3900,steady:300", "tps": 100, "threads": 16, "recovery_gates": True},
        [],
    ),
    # The baselines for #2189's thresholds: a clean 2 h idle, the silence after a 100x spike,
    # a trickle, then an idle hour with a worker restart and a Postgres restart in it.
    "idle-baseline": (
        {
            "schedule": "steady:1200,idle:7200,spike:60:x100,idle:1800,trickle:3600,idle:3600,steady:600",
            "tps": 50,
            "threads": 64,  # 16 threads reached 1739 of 2000 tps in profiles-short's spike
        },
        ["until:6:1200", "worker-outage:5", "until:6:2400", "pg-restart:fast"],
    ),
    # #2530: every newer action once, short (a trial of the harness, not a soak).
    "surface": (
        {
            "schedule": "steady:600:200,idle:600,steady:300:200,idle:600",
            "tps": 200,
            "threads": 16,
            "keep_going": True,
            "profile_gates": False,
        },
        [
            "until:1:30",
            "maintenance",
            "drop:region_scores,acct_profile",
            "rename-region:2",
            "define:acct_profile,region_scores",
            "rename-region",
            "pause-resume:30:paid_view",
            "handover:same",
            "add-worker",
            "wait-caught-up:300",
            "until:2:10",
            "oracle:560",
            "until:3:30",
            "kill9",
            "wait-caught-up:240",
            "until:4:10",
            "oracle:560",
        ],
    ),
}

# #2530: the release-gate marathon, 12 h. Cycles of idle, trickle, steady and spike with two 2 h
# blocks at 1000 tps; faults spread through the run, each followed by wait-caught-up, and an
# oracle in every idle after the first block. Each step is placed by `until:`, so one that runs
# long delays only the next.
MARATHON_SCHEDULE = ",".join(
    [
        "steady:1800:200",  # 1
        "idle:900",  # 2
        "trickle:900",  # 3
        "steady:7200:1000",  # 4
        "idle:1200",  # 5
        "spike:600:3000",  # 6
        "steady:3600:300",  # 7
        "idle:1200",  # 8
        "trickle:600",  # 9
        "saw:600:2000",  # 10
        "saw:600:2000",  # 11
        "saw:600:2000",  # 12
        "idle:1200",  # 13
        "steady:7200:1000",  # 14
        "idle:1200",  # 15
        "spike:600:3000",  # 16
        "steady:5400:500",  # 17
        "idle:1200",  # 18
        "trickle:1200",  # 19
        "steady:4800:1000",  # 20
        "idle:600",  # 21
    ]
)
CAUGHT = "wait-caught-up:900"
MARATHON_STEPS = [
    *("until:1:300", "kill9", CAUGHT, "until:1:900", "terminate-backends:3:10", CAUGHT),
    *("until:2:30", "oracle:840", "until:3:30", "source-ddl:vacuum-full"),
    *("until:4:600", "pg-restart:fast", CAUGHT, "until:4:1500", "long-txn:300", CAUGHT),
    *("until:4:2700", "maintenance", CAUGHT, "until:4:3600", "drop:region_scores,acct_profile"),
    *("until:4:3720", "rename-region:3", "until:4:3900", "define:acct_profile,region_scores", CAUGHT),
    *("until:4:4800", "ring-share-lock:300", CAUGHT, "until:4:5700", "worker-outage:120", CAUGHT),
    *("until:4:6300", "pause-resume:120:paid_view", CAUGHT),
    *("until:5:30", "oracle:1100"),
    *("until:6:120", "kill9", CAUGHT),
    *("until:7:600", "pg-restart:immediate", CAUGHT, "until:7:1500", "long-snapshot:300", CAUGHT),
    *("until:7:2400", "rename-region:2", "held-page:120", CAUGHT),
    *("until:8:30", "oracle:1100"),
    *("until:9:60", "define-new", "pause-resume:300:region_paid"),
    *("until:13:30", "oracle:1100"),
    *("until:14:300", "kill9-storm:300", CAUGHT, "until:14:1500", "handover:same", "add-worker", CAUGHT),
    *("until:14:2700", "terminate-backends:5:10", CAUGHT, "until:14:3600", "held-page:120", CAUGHT),
    *("until:14:4500", "maintenance", CAUGHT, "until:14:5400", "pause-resume:300:acct_profile", CAUGHT),
    *("until:14:6300", "long-txn:300", CAUGHT),
    *("until:15:30", "oracle:1100"),
    *("until:16:60", "terminate-backends:3:10", CAUGHT),
    *("until:17:300", "worker-outage:300", CAUGHT, "until:17:1500", "drop:region_scores,acct_profile"),
    *("until:17:1800", "rename-region:2", "until:17:2100", "define:acct_profile,region_scores", CAUGHT),
    *("until:17:3000", "pg-restart:fast", CAUGHT, "until:17:3900", "ring-share-lock:120", CAUGHT),
    *("until:17:4500", "long-snapshot:120", CAUGHT),
    *("until:18:30", "oracle:1100"),
    *("until:19:60", "pause-resume:120:region_totals"),
    *("until:20:300", "kill9", CAUGHT, "until:20:1200", "maintenance", CAUGHT),
    *("until:20:2100", "pg-restart:immediate", CAUGHT, "until:20:3000", "kill9-storm:300", CAUGHT),
    *("until:20:3900", "held-page:120", CAUGHT),
]
SCENARIOS["marathon"] = (
    # The profile gates are calibrated on long, clean idles (idle-baseline); here each idle follows
    # an hour or two of faulted load, whose autovacuum alone breaches the idle WAL gate. They're recorded.
    {"schedule": MARATHON_SCHEDULE, "tps": 1000, "threads": 48, "keep_going": True, "profile_gates": False},
    MARATHON_STEPS,
)
# An upgrade under load: run with --bin OLD on a cluster set up with the old release, and
# --new-bin CANDIDATE (README, "Upgrades").
SCENARIOS["upgrade-under-load"] = (
    {"schedule": "steady:600,steady:900", "tps": 1000, "threads": 24},
    ["until:1:300", "handover:candidate", CAUGHT, "add-worker", "sleep:120", "kill9", CAUGHT],
)


def logbook_path():
    """The main checkout's logbook script (worktrees share its git dir)."""
    if os.environ.get("TRELLIS_LOGBOOK_SCRIPT"):
        return os.environ["TRELLIS_LOGBOOK_SCRIPT"]
    common = subprocess.run(
        ["git", "-C", REPO, "rev-parse", "--path-format=absolute", "--git-common-dir"], capture_output=True, text=True
    ).stdout.strip()
    return os.path.join(os.path.dirname(common), ".claude", "scripts", "logbook")


def logbook_reserve(h, args, cmdline, expect_secs):
    """Reserve the box (waiting while another run holds it); the entry id, or None."""
    if args.no_logbook:
        return None
    cmd = [logbook_path(), "reserve", "--kind", args.kind, "--lane", args.lane, "--issue", str(args.issue)]
    cmd += ["--expect", f"{int(expect_secs)}s", "--cmd", cmdline, "--wait"]
    r = subprocess.run(cmd, stdout=subprocess.PIPE, text=True)  # stderr shows who holds the box
    if r.returncode:
        raise RuntimeError(f"logbook reserve failed ({r.returncode})")
    entry = r.stdout.strip().splitlines()[-1]
    h.event(f"logbook entry {entry}")
    return entry


def logbook_finish(h, entry, rows, outcome, note):
    if entry:
        r = subprocess.run(
            [logbook_path(), "finish", entry, "--rows", str(rows), "--outcome", outcome, "--note", note[:400]]
        )
        if r.returncode:
            h.event(f"logbook finish {entry} FAILED ({r.returncode}): finish it by hand")
    h.event(f"outcome {outcome}: {note}")


def no_interrupts():
    """From here the teardown must complete: ignore Ctrl-C, SIGTERM and SIGHUP."""
    for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
        signal.signal(sig, signal.SIG_IGN)


# -- commands ----------------------------------------------------------------


def build_cli():
    subprocess.run(["cargo", "build", "--release", "-p", "trellis-cli", "--bin", "trellis"], cwd=REPO, check=True)


def start_loadgen(h, schedule, tps, threads, mix, start_at, out_path, track_orders=False):
    """Start loadgen.py on `schedule` as the application role; its pid goes in loadgen.pid."""
    lg = subprocess.Popen(
        [
            sys.executable,
            os.path.join(HERE, "loadgen.py"),
            "--dsn",
            h.dsn(user=APP),
            "--threads",
            str(threads),
            "--tps",
            str(tps),
            "--schedule",
            schedule,
            "--start-at",
            repr(start_at),
            "--accounts",
            str(h.cfg["accounts"]),
            "--orders",
            str(h.cfg["orders"]),
            "--mix",
            mix,
            *(["--track-orders"] if track_orders else []),
        ],
        stdout=open(out_path, "w"),
        stderr=subprocess.STDOUT,
    )
    h.write_pid("loadgen", lg.pid)
    return lg


def load_totals(out_path):
    """The load generator's closing JSON line: {"ok", "err", "rows", "segments"}."""
    last = open(out_path).read().strip().splitlines()[-1:] or [""]
    try:
        return json.loads(last[0])
    except ValueError:
        raise RuntimeError(f"the load generator didn't report totals; see {out_path}") from None


def cmd_setup(args):
    h = Harness(args.dir, args.port, args.bin)
    if h.cfg and not args.force:
        raise UsageError(f"{args.dir} is already set up; pass --force to rebuild it")
    if not args.bin:
        build_cli()
    cmdline = f"soak/chaos.py setup accounts={args.accounts} orders={args.orders} volume_mb={args.volume_mb}"
    entry = logbook_reserve(h, args, cmdline, args.build_secs + 600)
    outcome, note = "aborted", "setup: harness error"
    try:
        setup_cluster(h, args)
        outcome, note = (
            "ok",
            f"setup: {args.accounts} accounts, {args.orders} orders, {len(read_defs())} transforms live, oracle 0",
        )
    except BaseException as exc:
        note = f"setup: aborted: {type(exc).__name__}: {exc}"
        raise
    finally:
        no_interrupts()
        try:
            h.stop_all()
        finally:
            logbook_finish(h, entry, args.accounts + args.orders + 50, outcome, note)


def read_defs():
    return [d for d in open(os.path.join(HERE, "defs.txt")).read().splitlines() if d.strip()]


def def_target(statement):
    return statement.split()[1]


def def_reads(statement):
    """The tables a TRANSFORM statement reads: its FROM and JOIN tables."""
    return set(re.findall(r"\b(?:FROM|JOIN)\s+([\w.]+)", statement))


def def_batches(defs):
    """`defs` in batches, each definition after every batch holding a target it reads."""
    targets = {def_target(d) for d in defs}
    done, batches, left = set(), [], list(defs)
    while left:
        batch = [d for d in left if (def_reads(d) & targets) <= done]
        if not batch:
            raise UsageError(f"definitions read each other in a cycle: {[def_target(d) for d in left]}")
        batches.append(batch)
        done |= {def_target(d) for d in batch}
        left = [d for d in left if d not in batch]
    return batches


def setup_cluster(h, args, snapshot=True, defs=None, parts=None):
    """Build, seed and define `defs` (default defs.txt), checked by the oracle `parts` (default
    oracle.sql); with `snapshot`, copy the result to the base snapshot `run` restores."""
    h.stop_all()
    h.aborting.clear()
    for d in ("data", "data.base", "wal", "wal.base", "vol/data"):
        p = os.path.join(args.dir, d)
        if os.path.lexists(p):
            shutil.rmtree(p)
    vol = os.path.join(args.dir, "vol")
    if args.volume_mb:
        os.makedirs(vol, exist_ok=True)
        if not os.path.ismount(vol):
            h.sudo(
                "mount",
                "-t",
                "tmpfs",
                "-o",
                f"size={args.volume_mb}m,uid={os.getuid()},gid={os.getgid()},mode=0700",
                "tmpfs",
                vol,
            )
    h.cfg = {
        "accounts": args.accounts,
        "orders": args.orders,
        "volume_mb": args.volume_mb,
        "bin": os.path.abspath(h.bin),
        "port": args.port,
    }
    h.port = args.port  # stop_all above used the old cluster's port
    initdb = ["initdb", "-U", ADMIN, "-A", "trust", "-D", h.data]
    if args.volume_mb:
        initdb += [f"--waldir={os.path.join(h.wal, 'pg_wal')}"]
    h.sh(initdb, capture_output=True)
    with open(os.path.join(h.data, "postgresql.conf"), "a") as f:
        f.write(f"""
port = {args.port}
unix_socket_directories = '{h.sock}'
listen_addresses = '127.0.0.1'
max_connections = 120
shared_buffers = {"64MB" if args.volume_mb else "512MB"}
max_wal_size = 4GB
logging_collector = on
log_directory = '{os.path.join(args.dir, "pglog")}'
log_filename = 'pg.log'
log_line_prefix = '%m [%p] %u %a '
log_min_duration_statement = 5000
log_lock_waits = on
""")
    h.pg_start()
    # As docs/recommendations.md sets it up: the application role owns the database and the
    # sources, and Trellis's role inherits that ownership.
    h.psql(f"create role {APP} login nosuperuser", db="postgres")
    h.psql(f"create role {ROLE} login nosuperuser in role {APP}", db="postgres")
    h.psql(f"create database {DB} owner {APP}", db="postgres")
    h.psql(
        file=os.path.join(HERE, "schema.sql"),
        user=APP,
        variables=(f"accounts={args.accounts}", f"orders={args.orders}"),
    )
    print(f"seeded {args.accounts} accounts and {args.orders} orders", flush=True)
    h.memory_max, h.drain_threads = args.memory_max, 4
    h.start_worker("w1")
    defs = defs or read_defs()
    # A definition that reads another's target waits for that target to go live.
    for batch in def_batches(defs):
        for d in batch:
            r = h.sh([h.bin, "apply", "-d", h.dsn(), d], check=False, capture_output=True)
            if r.returncode:
                raise RuntimeError(f"`{d[:80]}` refused ({r.returncode}): {(r.stderr or r.stdout).strip()[:300]}")
        deadline = time.time() + args.build_secs
        while True:
            states = definition_states(h)
            if {def_target(d) for d in batch} <= {bare(k) for k in states} and all(
                s == "live" for s in states.values()
            ):
                break
            if time.time() > deadline:
                raise RuntimeError(f"definitions not live after {args.build_secs}s: {states}")
            time.sleep(2)
    for _ in range(30):  # live can be reported a moment before the last page lands
        bad = {k: v for k, v in (oracle(h, parts) or {"oracle": -1}).items() if v}
        if not bad:
            break
        time.sleep(2)
    else:
        raise RuntimeError(f"oracle differs right after setup: {bad}")
    targets = [def_target(d) for d in defs]
    counts = h.psql(" union all ".join(f"select '{t}' || '|' || count(*) from public.{t}" for t in targets))
    empty = [t for t, n in parse_oracle(counts).items() if n == 0]
    if empty:  # an empty target makes its oracle line pass vacuously
        raise RuntimeError(f"targets empty after setup: {', '.join(empty)}; adjust the seed or defs.txt")
    h.stop_all()  # the cmd_setup teardown runs it again: it is idempotent
    if snapshot:
        replace_tree(h.data, os.path.join(args.dir, "data.base"))
    if snapshot and args.volume_mb:
        replace_tree(h.wal, os.path.join(args.dir, "wal.base"))
    json.dump(h.cfg, open(h.cfg_path, "w"), indent=1)
    print(f"{'base snapshot' if snapshot else 'cluster'} ready in {args.dir}", flush=True)


def cmd_stop(args):
    Harness(args.dir, args.port).stop_all()


def cmd_actions(_args):
    for _name, (_, usage, doc) in ACTIONS.items():
        print(f"  {usage:48} {doc.splitlines()[0] if doc else ''}")
    print("\nscenarios:")
    for name, (load, steps) in SCENARIOS.items():
        print(f"  {name:16} {' '.join(f'{k}={v}' for k, v in load.items())}: {' '.join(steps) or '(load only)'}")


def cmd_run(args):
    if bool(args.scenario) == bool(args.step):
        raise UsageError("give --scenario or --step, not both or neither")
    load, steps = SCENARIOS[args.scenario] if args.scenario else ({}, args.step)
    if args.schedule and args.load_secs:
        raise UsageError("give --schedule or --load-secs, not both")
    explicit_secs = args.load_secs is not None
    for k, v in load.items():
        if getattr(args, k) is None and not (k == "schedule" and explicit_secs):
            setattr(args, k, v)
    if args.schedule:
        args.load_secs = None
    for k, v in {"tps": 1000, "threads": 12, "workers": 2}.items():
        if getattr(args, k) is None:
            setattr(args, k, v)
    if not args.schedule:
        args.schedule = f"steady:{args.load_secs or 120}"
    try:
        segments = loadgen.parse_schedule(args.schedule, args.tps)
    except ValueError as exc:
        raise UsageError(str(exc)) from None
    args.load_secs = int(sum(secs for _, secs, _ in segments))
    for s in steps:
        parse_step(s)  # usage errors before anything starts
    if any("handover:candidate" in s for s in steps) and not args.new_bin:
        raise UsageError("a handover:candidate step needs --new-bin")
    if not os.path.exists(os.path.join(args.dir, "setup.json")):
        raise UsageError(f"{args.dir} isn't set up; run `chaos.py setup` first")
    if not args.bin:
        build_cli()

    label = args.scenario or "custom"
    run_dir = os.path.join(args.dir, "logs", time.strftime("%Y%m%dT%H%M%S") + "-" + label)
    h = Harness(args.dir, args.port, args.bin, run_dir)
    h.memory_max, h.drain_threads = args.memory_max, args.drain_threads
    h.new_bin = args.new_bin and os.path.abspath(args.new_bin)
    cmdline = "soak/chaos.py run " + (
        f"--scenario {label}" if args.scenario else " ".join(f"--step {s}" for s in steps)
    )
    cmdline += f" load={args.schedule}@{args.tps:g}tps workers={args.workers}"
    h.event(f"run {cmdline}; logs in {run_dir}")
    outcome, rows, note = "aborted", 0, "harness error"
    stop_mon = threading.Event()
    entry = logbook_reserve(h, args, cmdline, args.load_secs + args.converge_secs / 3 + 300)
    try:
        h.restore()
        h.pg_start()
        for i in range(1, args.workers + 1):
            h.start_worker(f"w{i}")
        mon = threading.Thread(target=monitor, args=(h, os.path.join(run_dir, "monitor.tsv"), stop_mon), daemon=True)
        mon.start()
        time.sleep(5)
        start_at = time.time() + 2
        h.timeline = (start_at, segments)
        load_out = os.path.join(run_dir, "load.log")
        lg = start_loadgen(h, args.schedule, args.tps, args.threads, args.mix, start_at, load_out)
        h.event(f"load: {args.threads} threads, {args.schedule} at {args.tps:g} tps ({args.load_secs}s)")
        probes = None
        if args.probe_secs > 0:
            probes = threading.Thread(target=prober, args=(h, args.probe_secs), daemon=True)
            probes.start()
        for s in steps:
            try:
                run_step(h, s)
            except RuntimeError as exc:
                if not args.keep_going or h.aborting.is_set():
                    raise
                h.fail(str(exc))  # a long run keeps its evidence: the failure is recorded, the run goes on
        lg.wait()
        if probes is not None:
            probes.join()
        totals = load_totals(load_out)
        rows = totals["rows"]
        h.event(f"load done: {totals['ok']} statements, {totals['err']} errors, {rows} rows")

        undrained = wait_drained(h, args.converge_secs)
        if undrained:
            h.event(undrained)
        t0, diffs = time.time(), None
        while undrained is None:
            h.check_workers()
            diffs = oracle(h)
            if diffs is not None and not any(diffs.values()):
                break
            if time.time() - t0 > args.converge_secs:
                break
            time.sleep(10)
        converged = undrained is None and diffs is not None and not any(diffs.values())
        if undrained is None:
            h.event(f"oracle {'converged' if converged else 'did NOT converge'} after {time.time() - t0:.0f}s: {diffs}")
        stop_mon.set()
        mon.join()
        h.check_workers()  # the monitor's last look may predate a crash
        if undrained:
            h.fail(undrained)
        elif not converged:
            h.fail(f"oracle differs after {args.converge_secs}s: {diffs}")
        states = definition_states(h)
        not_live = {k: v for k, v in states.items() if v != "live"}
        if not_live:
            h.fail(f"definitions not live at the end: {not_live}")
        missing = set(expected_targets(h)) - {bare(k) for k in states}
        if missing:
            h.fail(f"definitions missing at the end: {sorted(missing)}")
        if args.max_rss_mb and h.peak_rss_kb / 1024 > args.max_rss_mb:
            h.fail(f"peak worker RSS {h.peak_rss_kb / 1024:.0f} MB > {args.max_rss_mb} MB")
        if args.max_age_secs and h.peak_age > args.max_age_secs:
            h.fail(f"peak oldest-undrained age {h.peak_age:.0f}s > {args.max_age_secs}s")
        status = h.sh([h.bin, "status", "-d", h.dsn()], check=False, capture_output=True)
        open(os.path.join(run_dir, "status.txt"), "w").write(status.stdout + status.stderr)
        short, breaches = record_metrics(
            h, start_at, segments, totals.get("segments", []), recovery_gates=bool(args.recovery_gates)
        )
        unapplied = []
        if args.profile_gates is False:
            for b in breaches:
                h.event(f"gate not applied (--no-profile-gates): {b}")
            unapplied, breaches = breaches, []
        for b in breaches:
            h.fail(f"gate: {b}")
        oracle_failed = not converged or h.oracle_failed
        outcome = "ok" if not h.failures else ("fail" if oracle_failed or breaches else "miss")
        verdict = "oracle 0 diffs" if converged else ("NOT CONVERGED" if undrained else "ORACLE DIFF")
        note = (
            f"{label}: {verdict} after {time.time() - t0:.0f}s; "
            f"peak RSS {h.peak_rss_kb / 1024:.0f} MB, peak age {h.peak_age:.0f}s; load err {totals['err']}"
            + (f"; failures: {'; '.join(h.failures)}" if h.failures else "")
            + (f"; gates logged, not applied: {'; '.join(unapplied)}" if unapplied else "")
            + (
                f"; {h.steps_skipped} define/drop targets already in the wanted state (skipped)"
                if h.steps_skipped
                else ""
            )
            + (f"; {h.step_timeouts} steps TIMED OUT" if h.step_timeouts else "")
            + (f"; {h.oracles_skipped} mid-run oracles SKIPPED (no quiet point)" if h.oracles_skipped else "")
            + f"; {short}"
        )
    except BaseException as exc:
        h.event(f"aborted: {type(exc).__name__}: {exc}")
        note = f"{label}: aborted: {type(exc).__name__}: {exc}"
        raise
    finally:
        no_interrupts()
        stop_mon.set()
        try:
            h.stop_all()
        finally:
            logbook_finish(h, entry, rows, outcome, note)
    return 0 if outcome == "ok" else 1


def main(argv=None):
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument(
        "--dir",
        default=os.environ.get("TRELLIS_SOAK_DIR", os.path.join(REPO, "target", "soak")),
        help="cluster directory (default target/soak, or $TRELLIS_SOAK_DIR)",
    )
    ap.add_argument("--port", type=int, default=56701, help="Postgres port (default 56701)")
    sub = ap.add_subparsers(dest="cmd", required=True)
    book = argparse.ArgumentParser(add_help=False)
    book.add_argument("--no-logbook", action="store_true", help="don't reserve a logbook entry (short trials only)")
    book.add_argument("--kind", default="soak", choices=["soak", "repro", "acceptance"])
    book.add_argument("--lane", default=os.environ.get("TRELLIS_LANE", "x"))
    book.add_argument("--issue", type=int, default=0)

    s = sub.add_parser("setup", parents=[book], help="build, seed and snapshot the cluster")
    s.add_argument("--accounts", type=int, default=100000)
    s.add_argument("--orders", type=int, default=1000000)
    s.add_argument(
        "--volume-mb", type=int, default=0, help="put the data directory on a tmpfs this size (for volume-full)"
    )
    s.add_argument("--bin", help="trellis binary (default: build target/release/trellis)")
    s.add_argument("--memory-max", default="6G")
    s.add_argument("--build-secs", type=int, default=900, help="how long the definitions may take to go live")
    s.add_argument("--force", action="store_true", help="rebuild an existing cluster")

    r = sub.add_parser("run", parents=[book], help="run a scenario against the base snapshot")
    r.add_argument("--scenario", choices=sorted(SCENARIOS))
    r.add_argument("--step", action="append", default=[], help="ACTION[:ARG...][+ACTION...], repeatable, run in order")
    r.add_argument("--load-secs", type=int, help="shorthand for --schedule steady:SECS (default 120)")
    r.add_argument(
        "--schedule",
        help="load profile segments PROFILE:SECS[:RATE],...; profiles idle, trickle, steady, spike (see loadgen.py)",
    )
    r.add_argument(
        "--probe-secs", type=float, default=30, help="write-to-target latency probe interval while loaded; 0 disables"
    )
    r.add_argument("--tps", type=float)
    r.add_argument("--threads", type=int)
    r.add_argument("--mix", default="", help="loadgen op weights, e.g. insert_order=50,delete_account=0")
    r.add_argument("--workers", type=int)
    r.add_argument("--drain-threads", type=int, default=4)
    r.add_argument("--memory-max", default="6G", help="systemd-run MemoryMax per worker")
    r.add_argument("--bin", help="trellis binary for the workers (default: build target/release/trellis)")
    r.add_argument("--new-bin", help="the binary a handover:candidate step starts (an upgrade's release candidate)")
    r.add_argument("--converge-secs", type=int, default=900, help="how long the oracle may take to reach 0 diffs")
    r.add_argument("--max-rss-mb", type=float, help="fail if the workers' summed RSS ever exceeds this")
    r.add_argument(
        "--recovery-gates",
        action="store_const",
        const=True,
        help="also gate recovery after a spike or sawtooth (RSS, connections, ring rows) and metrics freshness"
        " after an idle of an hour or more (#2261)",
    )
    r.add_argument(
        "--no-profile-gates",
        dest="profile_gates",
        action="store_const",
        const=False,
        help="record the profile and recovery gates' breaches without failing on them (#2530: a fault-heavy run"
        " whose short idles follow heavy load)",
    )
    r.add_argument(
        "--keep-going",
        action="store_const",
        const=True,
        help="record a failed step as a failure and run the rest, instead of aborting the run",
    )
    r.add_argument("--max-age-secs", type=float, help="fail if the oldest undrained change ever gets this old")

    sub.add_parser("stop", help="stop the workers, the load and Postgres")
    sub.add_parser("actions", help="list fault actions and scenarios")
    args = ap.parse_args(argv)
    args.dir = os.path.abspath(args.dir)

    def interrupted(signum, _frame):
        raise KeyboardInterrupt(signal.Signals(signum).name)

    # SIGTERM and SIGHUP tear down like Ctrl-C: stop everything, undo host changes, finish
    # the logbook entry. Their default action would skip every `finally`.
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGHUP, interrupted)
    try:
        return {"setup": cmd_setup, "run": cmd_run, "stop": cmd_stop, "actions": cmd_actions}[args.cmd](args) or 0
    except UsageError as exc:
        print(f"chaos.py: {exc}", file=sys.stderr)
        return 64
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        print(f"chaos.py: {type(exc).__name__}: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
