"""Unit tests for the harness's pure parts.

Run: PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s soak -p 'test_*.py'
"""

import os
import signal
import subprocess
import sys
import tempfile
import time
import unittest
from unittest import mock

sys.dont_write_bytecode = True
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

import canary  # noqa: E402
import chaos  # noqa: E402
import loadgen  # noqa: E402


class ParseStep(unittest.TestCase):
    def test_sequential_and_parallel(self):
        parts = chaos.parse_step("kill9:w1:3+long-txn:60")
        self.assertEqual([(fn.__name__, args) for fn, args in parts], [("kill9", ["w1", "3"]), ("long_txn", ["60"])])

    def test_optional_args(self):
        self.assertEqual(chaos.parse_step("pg-restart")[0][1], [])

    def test_unknown_action(self):
        with self.assertRaisesRegex(chaos.UsageError, "unknown action"):
            chaos.parse_step("reboot:5")

    def test_arity(self):
        with self.assertRaisesRegex(chaos.UsageError, "usage sleep:SECS"):
            chaos.parse_step("sleep")
        with self.assertRaises(chaos.UsageError):
            chaos.parse_step("sleep:1:2")

    def test_every_scenario_parses(self):
        for name, (_, steps) in chaos.SCENARIOS.items():
            for s in steps:
                with self.subTest(scenario=name, step=s):
                    chaos.parse_step(s)


class DefineDropTolerance(unittest.TestCase):
    """A define/drop that finds the target already in the wanted state skips; a timeout is its own outcome."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.h = chaos.Harness(self.tmp.name, 56999)
        os.makedirs(self.h.run_dir, exist_ok=True)
        self.applied = []
        patches = [
            mock.patch.object(chaos, "apply_statement", lambda h, st: self.applied.append(st)),
            mock.patch.object(chaos, "definition_states", lambda h: self.states),
            mock.patch.object(chaos, "wait_states_live", lambda *a, **k: None),
            mock.patch.object(chaos, "capture_triggers", lambda h, t: 0),
        ]
        for p in patches:
            p.start()
            self.addCleanup(p.stop)

    def test_drop_of_a_target_a_timed_out_define_never_created_is_skipped(self):
        self.states = {"public.acct_view": "live"}
        self.h.unsettled = {"region_scores"}
        chaos.drop(self.h, "region_scores")
        self.assertEqual(self.applied, [])
        self.assertEqual(self.h.steps_skipped, 1)
        self.assertEqual(self.h.failures, [])
        self.assertIn("region_scores", self.h.dropped)
        self.assertEqual(self.h.unsettled, set())

    def test_drop_of_an_unexplained_missing_target_fails(self):
        self.states = {"public.acct_view": "live"}
        chaos.drop(self.h, "region_scores")
        self.assertEqual(self.applied, [])
        self.assertEqual(self.h.steps_skipped, 0)
        self.assertIn("region_scores", self.h.dropped)  # absent either way: the oracle skips it
        self.assertEqual(len(self.h.failures), 1)
        self.assertIn("no such transform", self.h.failures[0])

    def test_drop_that_leaves_the_definition_registered_fails(self):
        self.states = {"public.region_scores": "live"}  # DROP "succeeds", the catalog keeps it
        chaos.drop(self.h, "region_scores")
        self.assertEqual(len(self.h.failures), 1)
        self.assertIn("still registered", self.h.failures[0])

    def test_define_of_a_target_a_timed_out_define_left_is_not_redefined(self):
        self.states = {"public.acct_profile": "backfilling"}
        self.h.unsettled = {"acct_profile", "region_scores"}
        self.h.dropped = {"acct_profile", "region_scores"}
        chaos.define(self.h, "acct_profile")
        self.assertEqual(self.applied, [])
        self.assertEqual(self.h.steps_skipped, 1)
        self.assertEqual(self.h.unsettled, {"region_scores"})
        self.assertEqual(self.h.dropped, {"region_scores"})

    def test_define_of_an_unexplained_existing_target_is_applied_and_refused(self):
        self.states = {"public.acct_profile": "live"}
        chaos.define(self.h, "acct_profile")
        self.assertEqual(len(self.applied), 1)  # the real apply refuses it (T0141): a step failure
        self.assertEqual(self.h.steps_skipped, 0)

    def test_define_timeout_marks_the_rest_unsettled(self):
        self.states = {}

        def starve(h, what, max_secs=300.0):
            raise chaos.StepTimeout(f"after {what}, not live")

        with mock.patch.object(chaos, "wait_states_live", starve), self.assertRaises(chaos.StepTimeout):
            chaos.define(self.h, "acct_profile,region_scores")
        self.assertEqual(len(self.applied), 1)
        self.assertEqual(self.h.unsettled, {"acct_profile", "region_scores"})

    def test_timeout_is_one_outcome_and_does_not_raise(self):
        def boom(h, target):
            raise chaos.StepTimeout("after defining x, not live in 1s")

        with mock.patch.dict(chaos.ACTIONS, {"define": (boom, "u")}):
            chaos.run_step(self.h, "define:acct_view")
        self.assertEqual(self.h.step_timeouts, 1)
        self.assertEqual(len(self.h.failures), 1)
        self.assertTrue(self.h.failures[0].startswith("TIMEOUT step define:acct_view"))


class PidFiles(unittest.TestCase):
    """A pid is signalled only if its command line names this harness's port."""

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.h = chaos.Harness(self.tmp.name, 56999)
        self.procs = []

    def tearDown(self):
        for p in self.procs:
            p.kill()
            p.wait()
        self.tmp.cleanup()

    def spawn(self, name, *argv):
        p = subprocess.Popen(["sh", "-c", "sleep 30; :", "sh", *argv])
        self.procs.append(p)
        self.h.write_pid(name, p.pid)
        for _ in range(100):  # until the child has exec'd: before that /proc shows our cmdline
            with open(f"/proc/{p.pid}/cmdline") as f:
                if f.read().startswith("sh"):
                    break
            time.sleep(0.01)
        return p

    def test_signals_only_its_own_port(self):
        mine = self.spawn("w1", "host=/x port=56999 user=trellis_runner")
        other = self.spawn("w2", "host=/x port=56998 user=trellis_runner")
        self.assertIsNone(self.h.live_pid("w2", self.h.needle))
        self.assertFalse(self.h.signal_pidfile("w2", self.h.needle, signal.SIGTERM))
        self.assertTrue(self.h.signal_pidfile("w1", self.h.needle, signal.SIGTERM, wait=5))
        self.assertEqual(mine.wait(5), -signal.SIGTERM)
        self.assertIsNone(other.poll())

    def test_missing_or_garbled_pid_file(self):
        self.assertIsNone(self.h.live_pid("w9", self.h.needle))
        with open(self.h.pidfile("w8"), "w") as f:
            f.write("not a pid")
        self.assertIsNone(self.h.live_pid("w8", self.h.needle))

    def test_abort_stops_sleeps_and_starts(self):
        self.h.aborting.set()
        with self.assertRaises(chaos.Aborted):
            self.h.sleep(30)
        with self.assertRaises(chaos.Aborted):
            self.h.start_worker("w1")


class Oracle(unittest.TestCase):
    def test_parse(self):
        self.assertEqual(chaos.parse_oracle("acct_view|0\norder_view|12\n\nnoise"), {"acct_view": 0, "order_view": 12})

    def test_one_line_per_definition(self):
        with open(os.path.join(chaos.HERE, "oracle.sql")) as f:
            sql = f.read()
        with open(os.path.join(chaos.HERE, "defs.txt")) as f:
            defs = [d.split()[1] for d in f if d.strip()]
        for target in defs:
            self.assertIn(f"'{target}'", sql)


class Metrics(unittest.TestCase):
    TEXT = """# HELP x
trellis_definitions{trellis_instance="shop/trellis",status="live"} 6
trellis_definitions{trellis_instance="shop/trellis",status="paused"} 0
trellis_ring_rows{trellis_instance="shop/trellis"} 12
trellis_ring_rows_extra 99
"""

    def test_label_filter(self):
        self.assertEqual(chaos.metric_max(self.TEXT, "trellis_definitions", 'status="live"'), 6)
        self.assertEqual(chaos.metric_max(self.TEXT, "trellis_definitions", 'status="paused"'), 0)

    def test_name_is_exact(self):
        self.assertEqual(chaos.metric_max(self.TEXT, "trellis_ring_rows"), 12)
        self.assertIsNone(chaos.metric_max(self.TEXT, "trellis_ring"))


class Mix(unittest.TestCase):
    def test_overrides(self):
        w = loadgen.parse_mix("insert_order=50,delete_account=0")
        self.assertEqual((w["insert_order"], w["delete_account"], w["update_order"]), (50, 0, 25))

    def test_rejects_unknown(self):
        with self.assertRaises(ValueError):
            loadgen.parse_mix("truncate=1")


class Schedule(unittest.TestCase):
    def test_rates(self):
        self.assertEqual(loadgen.parse_rate("250", 100), 250)
        self.assertEqual(loadgen.parse_rate("6/m", 100), 0.1)
        self.assertEqual(loadgen.parse_rate("x100", 50), 5000)
        for bad in ("fast", "x", "/m", "-1", "x-2", "nan", "inf", "1/s"):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                loadgen.parse_rate(bad, 100)

    def test_defaults_and_overrides(self):
        segs = loadgen.parse_schedule("steady:60,trickle:120,idle:3600,spike:60,spike:30:x100", 50)
        self.assertEqual(
            segs,
            [("steady", 60, 50), ("trickle", 120, 1 / 60), ("idle", 3600, 0), ("spike", 60, 500), ("spike", 30, 5000)],
        )

    def test_rejects(self):
        bad_segments = (
            "",
            "burst:60",
            "idle",
            "idle:60:5",
            "steady:0",
            "steady:-5",
            "idle:nan",
            "steady:x",
            "steady:60:1:2",
        )
        for bad in bad_segments:
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                loadgen.parse_schedule(bad, 100)


class PacerTest(unittest.TestCase):
    def slots(self, schedule, base=10, now_of=lambda t: t):
        p = loadgen.Pacer(loadgen.parse_schedule(schedule, base), 1000.0)
        out = []
        while (slot := p.take(now_of(p.next))) is not None:
            out.append(slot)
        return out

    def test_steady_rate(self):
        out = self.slots("steady:10:2")
        self.assertEqual(len(out), 20)
        self.assertEqual(out[1][0] - out[0][0], 0.5)

    def test_idle_hands_out_nothing_and_next_segment_starts_on_time(self):
        out = self.slots("steady:1:1,idle:100,steady:1:1")
        self.assertEqual(out, [(1000.0, 0), (1101.0, 2)])

    def test_trickle_does_not_delay_the_spike(self):
        out = self.slots("trickle:30,spike:1:4")  # one a minute: one slot, then the spike at 1030
        self.assertEqual([t for t, _ in out], [1000.0, 1030.0, 1030.25, 1030.5, 1030.75])
        self.assertEqual([i for _, i in out], [0, 1, 1, 1, 1])

    def test_no_burst_after_falling_behind(self):
        p = loadgen.Pacer(loadgen.parse_schedule("steady:100:10", 1), 1000.0)
        p.take(1000.0)
        self.assertEqual(p.take(1060.0), (1060.0, 0))

    def test_a_backlog_does_not_carry_into_the_next_segment(self):
        # A spike 3 s behind at its end: no spike slot in the idle, the next one on time.
        p = loadgen.Pacer(loadgen.parse_schedule("spike:10:100,idle:10,steady:10:1", 1), 1000.0)
        p.next = 1007.0
        self.assertEqual(p.take(1011.0), (1020.0, 2))
        p = loadgen.Pacer(loadgen.parse_schedule("spike:10:100,idle:10", 1), 1000.0)
        p.next = 1007.0
        self.assertIsNone(p.take(1011.0))

    def test_nothing_after_the_end(self):
        p = loadgen.Pacer(loadgen.parse_schedule("steady:10:100", 1), 1000.0)
        p.next = 1008.0
        self.assertIsNone(p.take(1010.0))


class Until(unittest.TestCase):
    def test_offsets(self):
        with tempfile.TemporaryDirectory() as tmp:
            h = chaos.Harness(tmp, 56999)
            h.event = lambda msg: None
            waits = []
            h.sleep = waits.append
            now = time.time()
            h.timeline = (now + 100, loadgen.parse_schedule("steady:50,idle:200", 1))
            chaos.until(h, "2", "30")
            chaos.until(h, "2", "-10")
            self.assertAlmostEqual(waits[0], 180, delta=1)
            self.assertAlmostEqual(waits[1], 340, delta=1)
            self.assertEqual(h.segment_at(now + 160), (1, "idle"))
            self.assertIsNone(h.segment_at(now + 400))
            with self.assertRaises(chaos.UsageError):
                chaos.until(h, "3")


class OperationalMetrics(unittest.TestCase):
    LOG = [
        "2026-11-20T10:00:10.000000Z  WARN deadpool.postgres: Connection error: connection closed",
        "2026-11-20T10:00:20.000000Z  WARN trellis::client: LISTEN closed trellis_instance=shop/x retry_in=250ms",
        "2026-11-20T10:00:30.000000Z  WARN trellis::client: LISTEN closed trellis_instance=shop/x retry_in=500ms",
        "2026-11-20T10:00:40.000000Z  INFO trellis: fine",
        "2026-11-20T10:01:50.000000Z ERROR trellis: boom 42",
        "trellis running: staging=on",
    ]

    def test_log_templates_group_repeats(self):
        lines = chaos.parse_log_levels(self.LOG)
        self.assertEqual(len(lines), 4)
        self.assertEqual(lines[1][2], lines[2][2])
        self.assertEqual(lines[1][2], "trellis::client: LISTEN closed trellis_instance=… retry_in=…")
        self.assertEqual(lines[3][1:], ("ERROR", "trellis: boom N"))

    def test_log_templates_keep_the_cause(self):
        prefix = (
            "2026-11-20T10:00:10.000000Z  WARN trellis::client: maintenance step failed; retrying"
            ' trellis_instance=shop/trellis step="self_check" error=T0224: failed to acquire a connection: Error'
            " occurred while creating a new object: db error: FATAL: "
        )
        a, b, c = chaos.parse_log_levels(
            [
                prefix + "the database system is shutting down failures=1",
                prefix + "the database system is shutting down failures=12",
                prefix + "too many connections for role failures=1",
            ]
        )
        self.assertEqual(a[2], b[2])
        self.assertNotEqual(a[2], c[2])
        self.assertIn("error=T0224: failed", a[2])
        self.assertIn('error="cause N"', chaos.log_template('x error="cause 7"'))

    def test_summarize(self):
        start = chaos.parse_log_levels(self.LOG[:1])[0][0] - 10  # 10:00:00
        segments = loadgen.parse_schedule("steady:60,idle:3600", 10)
        samples = [
            {"epoch": start + t, "wal_bytes": str(w), "xmin_age": "3", "xmin_hold_s": str(hold), "idle_in_txn": "0",
             "trellis_conns": "4", "rss_kb": 2048}
            for t, w, hold in ((5, 0, 1), (55, 5000, 2), (60, 6000, 0), (180, 7000, 0), (3600, 7000 + 3420, 0))
        ]  # fmt: skip
        probes = [
            {"epoch": start + 10, "segment": 0, "tag": "steady", "latency": 0.2, "error": None},
            {"epoch": start + 30, "segment": 0, "tag": "steady", "latency": 0.4, "error": None},
            {"epoch": start + 3659, "segment": 1, "tag": "after-idle", "latency": 1.2, "error": None},
        ]
        log = chaos.parse_log_levels(self.LOG)
        m = chaos.summarize(start, segments, [["steady", 600, 1], ["idle", 0, 0]], samples, probes, log, [])
        self.assertEqual(m["steady_latency_p50"], 0.4)
        after = {"segment": 2, "idle_secs": 3600, "latency": 1.2, "ratio": 3.0, "error": None}
        self.assertEqual(m["after_idle"], [after])
        steady, idle = m["segments"]
        self.assertEqual((steady["ok"], steady["xmin_hold_s_max"], len(steady["warn"])), (600, 2, 2))
        self.assertEqual(idle["wal_bytes"], 4420)
        self.assertEqual(idle["wal_bytes_per_hour_settled"], 3600)  # 3420 bytes over 3420 s after settling
        self.assertEqual(idle["error"], {"trellis: boom N": 1})
        self.assertEqual(steady["warn_span_s"]["trellis::client: LISTEN closed trellis_instance=… retry_in=…"], 10)
        self.assertEqual(idle["warn_per_hour"], 0)
        lines, short = chaos.metrics_lines(m)
        self.assertIn("3.0x steady", lines[1])
        self.assertIn("after-idle max 3.0x", short)


class Gates(unittest.TestCase):
    """check_gates on synthetic metrics.json content."""

    @staticmethod
    def seg(n, profile, steps=(), **kw):
        base = {"segment": n, "profile": profile, "steps": list(steps), "warn": {}, "error": {}}
        return {**base, **kw}

    def metrics(self, **over):
        m = {
            "steady_latency_p50": 0.25,
            "segments": [
                self.seg(1, "steady", xmin_hold_s_settled_max=0),
                self.seg(2, "idle", wal_bytes_per_hour_settled=3 * 1048576, xmin_hold_s_settled_max=0),
                self.seg(3, "idle", steps=["pg-restart:fast"], warn={"closed": 41}, xmin_hold_s_settled_max=0),
            ],
            "after_idle": [
                {"segment": 2, "idle_secs": 7200, "latency": 0.1, "ratio": 0.4, "error": None},
                {"segment": 3, "idle_secs": 3600, "latency": 0.26, "ratio": 1.0, "error": None},
            ],
        }
        m.update(over)
        return m

    def test_baseline_passes(self):
        # Faulted idle WARNs are not gated.
        self.assertEqual(chaos.check_gates(self.metrics()), [])

    def test_no_idle_segment_is_not_gated(self):
        m = self.metrics(segments=[self.seg(1, "steady", xmin_hold_s_settled_max=99)], after_idle=[])
        self.assertEqual(chaos.check_gates(m), [])

    def test_first_write_ratio(self):
        m = self.metrics()
        m["after_idle"][1].update(latency=0.51, ratio=2.0)  # 2.04x: summarize's rounding must not pass it
        (msg,) = chaos.check_gates(m)
        self.assertIn("first write after idle (segment 3) took 2.04x", msg)
        m["after_idle"][1]["latency"] = 0.5  # the bound itself holds
        self.assertEqual(chaos.check_gates(m), [])

    def test_first_write_floor(self):
        # The canary's case: 2.34x a fast steady p50, but only 0.36 s, is under a 0.5 s floor.
        m = self.metrics(steady_latency_p50=0.154)
        m["after_idle"][1].update(latency=0.359, ratio=2.3)
        (msg,) = chaos.check_gates(m)  # no floor: a breach, as for chaos runs
        self.assertIn("2.33x", msg)
        self.assertEqual(chaos.check_gates(m, after_idle_floor_s=0.5), [])
        m["after_idle"][1]["latency"] = 0.51  # over both the ratio and the floor
        (msg,) = chaos.check_gates(m, after_idle_floor_s=0.5)
        self.assertIn("first write after idle (segment 3)", msg)

    def test_first_write_never_arrived(self):
        m = self.metrics()
        m["after_idle"][0].update(latency=None, ratio=None, error="timeout")
        (msg,) = chaos.check_gates(m)
        self.assertIn("segment 2", msg)
        self.assertIn("timeout", msg)

    def test_idle_wal(self):
        m = self.metrics()
        m["segments"][1]["wal_bytes_per_hour_settled"] = int(6.6 * 1048576)
        (msg,) = chaos.check_gates(m)
        self.assertIn("idle WAL (segment 2)", msg)
        m["segments"][1]["wal_bytes_per_hour_settled"] = int(6.5 * 1048576)  # the bound itself holds
        self.assertEqual(chaos.check_gates(m), [])

    def test_non_idle_wal_is_not_gated(self):
        m = self.metrics()
        m["segments"][0]["wal_bytes_per_hour_settled"] = 5 * 1024**3
        self.assertEqual(chaos.check_gates(m), [])

    def test_xmin_hold(self):
        m = self.metrics()
        m["segments"][0]["xmin_hold_s_settled_max"] = 3
        (msg,) = chaos.check_gates(m)
        self.assertIn("backend_xmin hold (steady segment 1)", msg)
        m["segments"][0]["xmin_hold_s_settled_max"] = 2  # the bound itself holds
        self.assertEqual(chaos.check_gates(m), [])

    def test_xmin_hold_deliberate_step_is_exempt(self):
        m = self.metrics()
        m["segments"][2].update(steps=["long-txn:60"], xmin_hold_s_settled_max=60)
        self.assertEqual(chaos.check_gates(m), [])

    def test_warn_in_quiet_idle(self):
        m = self.metrics()
        m["segments"][1]["warn"] = {"deadpool: Connection error": 2}
        (msg,) = chaos.check_gates(m)
        self.assertIn("WARN in a quiet idle (segment 2)", msg)

    def test_error_in_quiet_idle(self):
        m = self.metrics()
        m["segments"][1]["error"] = {"trellis: apply failed": 3}
        (msg,) = chaos.check_gates(m)
        self.assertIn("ERROR in a quiet idle (segment 2): 3 lines, e.g. trellis: apply failed", msg)
        self.assertNotIn("WARN", msg)

    def test_error_in_faulted_idle_is_not_gated(self):
        m = self.metrics()
        m["segments"][2]["error"] = {"trellis: apply failed": 9}
        self.assertEqual(chaos.check_gates(m), [])

    def test_every_breach_is_reported(self):
        m = self.metrics()
        m["segments"][1].update(wal_bytes_per_hour_settled=10 * 1048576, warn={"x": 1})
        m["after_idle"][0].update(latency=1.25, ratio=5.0)
        self.assertEqual(len(chaos.check_gates(m)), 3)

    def test_summarize_settled_hold_skips_the_drain(self):
        start = 1000.0
        segments = loadgen.parse_schedule("idle:400", 10)
        samples = [
            {"epoch": start + t, "xmin_hold_s": str(h), "xmin_age": "0", "idle_in_txn": "0", "rss_kb": 1024}
            for t, h in ((10, 30), (100, 0), (300, 1))
        ]
        (seg,) = chaos.summarize(start, segments, [], samples, [], [], [])["segments"]
        self.assertEqual((seg["xmin_hold_s_max"], seg["xmin_hold_s_settled_max"]), (30, 1))  # settle = 100 s


class Sawtooth(unittest.TestCase):
    def test_schedule_accepts_saw(self):
        self.assertEqual(loadgen.parse_schedule("saw:300", 100), [("saw", 300.0, 1000.0)])
        self.assertEqual(loadgen.parse_schedule("saw:300:x2", 100)[0][2], 200.0)

    def test_rate_ramps_up_and_restarts_each_tooth(self):
        p = loadgen.Pacer(loadgen.parse_schedule("saw:10:x1,saw:10:x1", 10), 1000.0)
        times = []
        while (slot := p.take(p.next)) is not None:
            times.append(slot)
        first = [t for t, i in times if i == 0]
        second = [t for t, i in times if i == 1]
        gaps = [b - a for a, b in zip(first, first[1:], strict=False)]
        self.assertTrue(all(b <= a for a, b in zip(gaps, gaps[1:], strict=False)))  # slots get closer
        self.assertGreater(gaps[0], 4 * gaps[-1])
        self.assertAlmostEqual(second[0], 1010.0)  # the next tooth starts on time, from the bottom
        self.assertAlmostEqual(second[1] - second[0], first[1] - first[0])
        # About half the area of a steady segment at the peak rate.
        self.assertTrue(35 < len(first) < 60, len(first))


class RecoveryGates(unittest.TestCase):
    @staticmethod
    def seg(n, profile, secs=300, steps=(), **kw):
        return {"segment": n, "profile": profile, "secs": secs, "steps": list(steps), **kw}

    def run_of(self, **after):
        state = {"rss_mb_end": 150, "trellis_conns_end": 6, "ring_rows_end": 200}
        return {
            "segments": [
                self.seg(1, "steady", **state),
                self.seg(2, "spike", rss_mb_end=900, trellis_conns_end=40, ring_rows_end=90000),
                self.seg(3, "idle", **{**state, **after}),
            ]
        }

    def test_back_at_baseline_passes(self):
        self.assertEqual(chaos.check_recovery_gates(self.run_of()), [])

    def test_each_metric_is_judged(self):
        out = chaos.check_recovery_gates(self.run_of(rss_mb_end=800, trellis_conns_end=30, ring_rows_end=50000))
        self.assertEqual(len(out), 3)
        self.assertIn("RSS after spike (segments 2-2)", out[0])
        self.assertIn("connections", out[1])
        self.assertIn("ring rows", out[2])

    def test_slack(self):
        self.assertEqual(chaos.check_recovery_gates(self.run_of(trellis_conns_end=8, ring_rows_end=700)), [])
        self.assertEqual(len(chaos.check_recovery_gates(self.run_of(trellis_conns_end=9))), 1)

    def test_a_run_of_sawteeth_is_one_spike(self):
        m = self.run_of()
        m["segments"].insert(2, self.seg(3, "saw", rss_mb_end=900, ring_rows_end=90000))
        m["segments"][3]["segment"] = 4
        self.assertEqual(chaos.check_recovery_gates(m), [])  # not judged between the teeth
        m["segments"][3]["ring_rows_end"] = 50000
        (msg,) = chaos.check_recovery_gates(m)
        self.assertIn("segments 2-3", msg)

    def test_a_spike_at_either_end_is_not_judged(self):
        m = {"segments": [self.seg(1, "spike", rss_mb_end=9999), self.seg(2, "idle", rss_mb_end=1)]}
        self.assertEqual(chaos.check_recovery_gates(m), [])

    def test_missing_values_fail(self):
        m = self.run_of()
        del m["segments"][2]["rss_mb_end"]
        (msg,) = chaos.check_recovery_gates(m)
        self.assertIn("RSS around spike", msg)
        self.assertIn("segment 3", msg)
        m = self.run_of()
        m["segments"][0]["ring_rows_end"] = None
        (msg,) = chaos.check_recovery_gates(m)
        self.assertIn("segment 1", msg)

    def test_no_gauge_samples_or_missing_counters_fail(self):
        (msg,) = chaos.check_recovery_gates(self.fresh(gauge_samples=0))
        self.assertIn("no sample", msg)
        m = self.fresh()
        del m["segments"][2]["changes_applied_end"]
        (msg,) = chaos.check_recovery_gates(m)
        self.assertIn("changes_applied missing", msg)

    def fresh(self, **over):
        idle = self.seg(2, "idle", secs=3900, changes_applied_end=100, gauges_missing=0, gauge_samples=700)
        idle.update(over)
        return {
            "segments": [
                self.seg(1, "steady", changes_applied_end=100),
                idle,
                self.seg(3, "steady", ok=500, changes_applied_end=900),
            ]
        }

    def test_fresh_after_an_hour_idle(self):
        self.assertEqual(chaos.check_recovery_gates(self.fresh()), [])

    def test_missing_gauges_in_a_long_idle(self):
        (msg,) = chaos.check_recovery_gates(self.fresh(gauges_missing=12))
        self.assertIn("metrics stale in the idle (segment 2)", msg)
        self.assertIn("12 of 700", msg)

    def test_short_or_faulted_idle_is_not_judged(self):
        self.assertEqual(chaos.check_recovery_gates(self.fresh(secs=1800, gauges_missing=12)), [])
        self.assertEqual(chaos.check_recovery_gates(self.fresh(steps=["pg-restart"], gauges_missing=12)), [])

    def test_counters_must_move_after_the_idle(self):
        m = self.fresh()
        m["segments"][2]["changes_applied_end"] = 100
        (msg,) = chaos.check_recovery_gates(m)
        self.assertIn("changes_applied did not advance", msg)

    def test_summarize_counts_missing_gauges_after_settling(self):
        start = 1000.0
        segments = loadgen.parse_schedule("idle:3600", 10)

        def sample(t, **kw):
            return {"epoch": start + t, "workers": "2", "ring_rows": "5", "live": "6", "rss_kb": 1024, **kw}

        samples = [sample(10, ring_rows="NA"), sample(500), sample(900, ring_rows="NA"), sample(1500, live="NA")]
        samples.append(sample(2000, workers="0", ring_rows="NA"))  # no worker: nothing to export
        m = chaos.summarize(start, segments, [["idle", 0, 0]], samples, [], [], [])
        self.assertEqual((m["segments"][0]["gauges_missing"], m["segments"][0]["gauge_samples"]), (2, 3))


class IdleActions(unittest.TestCase):
    def test_usage(self):
        chaos.parse_step("source-ddl:add-column")
        chaos.parse_step("define-new")
        chaos.parse_step("pause-resume:120+sleep:1")
        chaos.parse_step("pause-resume:120:big_accts")
        with self.assertRaises(chaos.UsageError):
            chaos.parse_step("source-ddl")

    def test_ddl_is_bounded_and_failure_surfaces(self):
        h = mock.Mock()
        h.sh.side_effect = chaos.subprocess.CalledProcessError(1, "psql", stderr="permission denied")
        with self.assertRaisesRegex(RuntimeError, "permission denied"):
            chaos.source_ddl(h, "vacuum-full")
        self.assertEqual(h.sh.call_args.kwargs["timeout"], chaos.IDLE_DDL_MAX_SECS + 60)
        self.assertIn(f"{chaos.IDLE_DDL_MAX_SECS}s", h.sh.call_args.args[0][-3])

    def test_unknown_ddl(self):
        with self.assertRaisesRegex(chaos.UsageError, "isn't one of"):
            chaos.source_ddl(mock.Mock(), "drop-everything")

    def test_new_scenarios_gate_recovery_and_old_ones_do_not(self):
        for name in ("sawtooth", "idle-actions", "idle-fresh"):
            self.assertTrue(chaos.SCENARIOS[name][0]["recovery_gates"])
        for name in ("daily", "profiles-short", "idle-baseline"):
            self.assertNotIn("recovery_gates", chaos.SCENARIOS[name][0])

    def test_new_scenario_schedules_parse(self):
        for name in ("sawtooth", "idle-actions", "idle-fresh"):
            loadgen.parse_schedule(chaos.SCENARIOS[name][0]["schedule"], chaos.SCENARIOS[name][0]["tps"])


class LoadgenRevive(unittest.TestCase):
    class Conn:
        def __init__(self, broken):
            self.broken, self.closed = broken, False

        def cursor(self):
            if self.broken:
                raise loadgen.psycopg2.OperationalError("server closed the connection unexpectedly")
            return self

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql):
            self.sql = sql

        def close(self):
            self.closed = True

    def test_live_connection_is_kept(self):
        c = self.Conn(False)
        self.assertIs(loadgen.revive(c), c)
        self.assertEqual(c.sql, "select 1")

    def test_broken_connection_is_dropped(self):
        c = self.Conn(True)
        self.assertIsNone(loadgen.revive(c))
        self.assertTrue(c.closed)


class LoadgenWorker(unittest.TestCase):
    """worker() against fake connections: a failed write counts once and is never retried."""

    class Conn:
        def __init__(self, log, writes=(False,), probe_fails=False):
            self.log, self.writes, self.probe_fails = log, list(writes), probe_fails  # writes: fails?
            self.rowcount = 1

        def cursor(self):
            return self

        def __enter__(self):
            return self

        def __exit__(self, *a):
            return False

        def execute(self, sql, params=None):
            probe = sql == "select 1"
            self.log.append("probe" if probe else "write")
            if self.probe_fails if probe else self.writes.pop(0):
                raise loadgen.psycopg2.OperationalError("server closed the connection unexpectedly")

        def close(self):
            pass

    class Pacer:
        def __init__(self, n):
            self.n = n

        def take(self, now):
            if self.n == 0:
                return None
            self.n -= 1
            return now, 0

    def run_worker(self, conns, slots):
        """Runs worker() over `slots` statements with every connection treated as idle."""
        args = type("A", (), {"dsn": "x", "accounts": 10, "orders": 10})()
        counters, pending = loadgen.Counters(), list(conns)
        saved = (loadgen.psycopg2.connect, loadgen.IDLE_PING_SECS, loadgen.time.sleep)
        loadgen.psycopg2.connect = lambda *a, **k: pending.pop(0)
        loadgen.IDLE_PING_SECS, loadgen.time.sleep = -1, lambda s: None
        try:
            loadgen.worker(args, loadgen.parse_mix(""), self.Pacer(slots), counters)
        finally:
            loadgen.psycopg2.connect, loadgen.IDLE_PING_SECS, loadgen.time.sleep = saved
        return (counters.ok, counters.err), pending

    def test_failed_write_counts_and_is_not_retried(self):
        log = []
        counts, pending = self.run_worker([self.Conn(log, [True]), self.Conn(log)], slots=1)
        self.assertEqual((counts, log, len(pending)), ((0, 1), ["write"], 1))

    def test_probe_does_not_hide_a_failing_write(self):
        log = []
        counts, _ = self.run_worker([self.Conn(log, [False, True])], slots=2)
        self.assertEqual((counts, log), ((1, 1), ["write", "probe", "write"]))

    def test_dead_idle_connection_is_replaced_before_the_write(self):
        log = []
        counts, pending = self.run_worker([self.Conn(log, probe_fails=True), self.Conn(log)], slots=2)
        self.assertEqual((counts, log, pending), ((2, 0), ["write", "probe", "write"], []))


class TookOver(unittest.TestCase):
    """The handover check reads the catalog's owner, then falls back to the release's log line."""

    class Harness:
        def __init__(self, owner):
            self.owner = owner

        def psql(self, sql, **kw):
            if isinstance(self.owner, Exception):
                raise self.owner
            return self.owner

    def log(self, text):
        f = tempfile.NamedTemporaryFile("w", suffix=".log", delete=False)
        self.addCleanup(os.unlink, f.name)
        f.write(text)
        f.close()
        return f.name

    def test_catalog_owner_is_enough(self):
        log = self.log("press Ctrl-C to stop\n")
        self.assertTrue(chaos.took_over(self.Harness("0.4.0"), log, "0.4.0", "0.3.1"))

    def test_old_owner_without_log_line_is_not_a_takeover(self):
        log = self.log("press Ctrl-C to stop\n")
        self.assertFalse(chaos.took_over(self.Harness("0.3.1"), log, "0.4.0", "0.3.1"))

    def test_040_claim_log_line(self):
        log = self.log(
            "claimed the instance: this version is newer than the owner (rule 5); ran its pending migrations\n"
        )
        self.assertTrue(chaos.took_over(self.Harness("0.3.1"), log, "0.4.0", "0.3.1"))

    def test_pre_040_log_line_when_the_catalog_cannot_say(self):
        log = self.log("INFO taking over\n")
        harness = self.Harness(subprocess.CalledProcessError(1, "psql"))
        self.assertTrue(chaos.took_over(harness, log, "0.3.1", "0.3.0"))

    def test_same_version_ignores_the_catalog(self):
        log = self.log("")
        self.assertFalse(chaos.took_over(self.Harness("0.4.0"), log, "0.4.0", "0.4.0"))


class Handover(unittest.TestCase):
    def test_a_040_claim_is_a_takeover(self):
        """0.4.0 logs "claimed the instance", not "taking over"; `handover:` must still see it."""
        with tempfile.TemporaryDirectory() as d:
            h = mock.Mock(bin="/old/trellis", run_dir=d)
            h.workers = {"w1": {"proc": mock.Mock(poll=lambda: None)}}
            h.worker_names.return_value = ["w1"]
            h.psql.return_value = "0.4.0"

            def start_worker(name, path):
                with open(os.path.join(d, f"{name}.log"), "w") as f:
                    f.write(
                        "claimed the instance: this version is newer than the owner (rule 5); ran its takeover work\n"
                    )

            h.start_worker.side_effect = start_worker
            versions = {"/new/trellis": "0.4.0", "/old/trellis": "0.3.1"}
            with mock.patch.object(chaos, "bin_version", versions.get):
                chaos.handover(h, "/new/trellis", "5")
            h.fail.assert_not_called()
            self.assertIn("w2 took over", h.event.call_args.args[0])


class WaitDrained(unittest.TestCase):
    def harness(self, fan, ring, age=0, gauges=True):
        """`ring` None: the table's undrained series has expired; `gauges` False: no ring gauges."""
        h = mock.Mock()
        h.worker_names.return_value = ["w1", "w2"]
        leader = ""
        if gauges:
            leader = f"trellis_ring_bytes 65536\ntrellis_ring_oldest_undrained_age_seconds {age}\n"
            if ring is not None:
                leader += f'trellis_ring_undrained_bytes{{source_table="public.a"}} {ring}\n'
        h.metrics.side_effect = lambda n: leader if n == "w1" else ""  # w2 stands by
        h.psql.side_effect = lambda sql, **_: (
            "f" if fan is None and "to_regclass" in sql else "t" if "to_regclass" in sql else str(fan)
        )
        return h

    def test_drained(self):
        self.assertIsNone(chaos.wait_drained(self.harness(0, 0), 0))

    def test_an_expired_undrained_series_counts_as_drained(self):
        self.assertIsNone(chaos.wait_drained(self.harness(0, None), 0))

    def test_old_schema_without_the_table_counts_as_none_pending(self):
        self.assertIsNone(chaos.wait_drained(self.harness(None, 0), 0))

    def test_pending_markers_time_out_as_their_own_failure(self):
        msg = chaos.wait_drained(self.harness(3, 0), 0)
        self.assertEqual(
            msg,
            "not converged after 0s: 3 fan-out markers pending, 0 undrained ring bytes, oldest undrained age 0s",
        )

    def test_undrained_ring_times_out(self):
        self.assertIn("0 fan-out markers pending, 512 undrained", chaos.wait_drained(self.harness(0, 512), 0))

    def test_an_undrained_age_is_not_drained_though_the_sample_reads_zero(self):
        self.assertIn("oldest undrained age 7s", chaos.wait_drained(self.harness(0, 0, age=7), 0))

    def test_no_ring_gauges_is_not_drained(self):
        msg = chaos.wait_drained(self.harness(0, None, gauges=False), 0)
        self.assertIn("unknown undrained ring bytes, oldest undrained age unknown", msg)

    def test_a_psql_error_is_not_drained(self):
        h = self.harness(0, 0)
        h.psql.side_effect = subprocess.CalledProcessError(2, "psql")
        self.assertIn("unknown fan-out markers", chaos.wait_drained(h, 0))

    def test_a_wait_reports_what_is_pending_then_that_it_drained(self):
        h = self.harness(0, 0)
        h.psql.side_effect = ["t", "2", "t", "0"]
        now = [0.0]  # a clock that only the poll's sleep advances
        with (
            mock.patch.object(chaos.time, "time", lambda: now[0]),
            mock.patch.object(chaos.time, "sleep", lambda s: now.__setitem__(0, now[0] + s)),
        ):
            self.assertIsNone(chaos.wait_drained(h, 900, poll=10))
        events = [c.args[0] for c in h.event.call_args_list]
        self.assertEqual(len(events), 2, events)
        self.assertTrue(events[0].startswith("draining after 0s: 2 fan-out markers pending"), events)
        self.assertEqual(events[1], "drained after 10s")

    def test_monitor_column_is_last(self):
        self.assertEqual(chaos.MON_COLUMNS[-1], "fan_out_pending")


class RunUsage(unittest.TestCase):
    def test_schedule_errors_are_usage_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = ["--dir", tmp, "run", "--no-logbook", "--step", "sleep:1"]
            self.assertEqual(chaos.main(base + ["--schedule", "steady:5", "--load-secs", "5"]), 64)
            self.assertEqual(chaos.main(base + ["--schedule", "burst:5"]), 64)
            self.assertEqual(chaos.main(base + ["--schedule", "steady:5"]), 64)  # not set up


class Surface(unittest.TestCase):
    """#2530: the definitions' order, the oracle's target set, and the newer actions' plumbing."""

    def test_reads_and_batches(self):
        defs = chaos.read_defs()
        profile = next(d for d in defs if chaos.def_target(d) == "acct_profile")
        self.assertEqual(chaos.def_reads(profile), {"accounts", "regions", "acct_order_totals"})
        order = [[chaos.def_target(d) for d in batch] for batch in chaos.def_batches(defs)]
        where = {t: i for i, batch in enumerate(order) for t in batch}
        self.assertEqual(sum(len(b) for b in order), len(defs))
        for target, upstream in (("big_accts", "acct_order_totals"), ("acct_profile", "acct_order_totals")):
            self.assertGreater(where[target], where[upstream])
        self.assertGreater(where["region_scores"], where["acct_profile"])

    def test_cycle_is_a_usage_error(self):
        with self.assertRaisesRegex(chaos.UsageError, "cycle"):
            chaos.def_batches(["TRANSFORM a FROM b SELECT x AS x", "TRANSFORM b FROM a SELECT x AS x"])

    def test_oracle_has_exactly_the_defs(self):
        self.assertEqual(set(chaos.oracle_parts()), {chaos.def_target(d) for d in chaos.read_defs()})

    def test_oracle_skips_dropped_targets(self):
        h = mock.Mock(dropped={"region_scores", "acct_profile"})
        h.psql.return_value = "acct_view|0"
        self.assertEqual(chaos.oracle(h, user=chaos.ADMIN), {"acct_view": 0})
        sql = h.psql.call_args.args[0]
        self.assertNotIn("'region_scores'", sql)
        self.assertNotIn("'acct_profile'", sql)
        self.assertIn("'paid_view'", sql)
        self.assertEqual(h.psql.call_args.kwargs["user"], chaos.ADMIN)

    def test_oracle_sample_lists_rows(self):
        h = mock.Mock()
        chaos.oracle_sample(h, "acct_view")
        chaos.oracle_sample(h, "paid_view")
        for call in h.psql.call_args_list:
            self.assertTrue(call.args[0].startswith("select * from (("), call.args[0][:40])
            self.assertTrue(call.args[0].endswith(") x limit 50"))

    def test_define_and_drop_take_defs_targets(self):
        chaos.parse_step("drop:region_scores,acct_profile")
        chaos.parse_step("define:acct_profile,region_scores:600")
        with self.assertRaisesRegex(chaos.UsageError, "soak_new isn't a defs.txt target"):
            chaos.parse_step("drop:soak_new")
        for step in ("oracle", "oracle:300", "maintenance", "rename-region:2", "add-worker", "handover:same"):
            chaos.parse_step(step)

    def drop_harness(self, triggers, before=5):
        """`before` capture triggers on each source until the drops, `triggers` after."""
        h = mock.Mock(dropped=set(), unsettled=set())
        h.psql.side_effect = lambda sql, **kw: str(triggers if h.dropped else before) if "pg_trigger" in sql else ""
        return h

    @staticmethod
    def live_until_dropped(h):
        """definition_states for drop_harness: both targets live until a drop removes them."""
        return lambda _h: {f"public.{t}": "live" for t in ("region_scores", "acct_profile") if t not in h.dropped}

    def test_drop_checks_capture_of_a_table_left_without_reader(self):
        h = self.drop_harness(0)
        with (
            mock.patch.object(chaos, "apply_statement") as apply,
            mock.patch.object(chaos, "definition_states", self.live_until_dropped(h)),
        ):
            chaos.drop(h, "region_scores,acct_profile")
        self.assertEqual(
            [c.args[1] for c in apply.call_args_list],
            [f"{verb} TRANSFORM {t}" for t in ("region_scores", "acct_profile") for verb in ("PAUSE", "DROP")],
        )
        self.assertEqual(h.dropped, {"region_scores", "acct_profile"})
        checked = [c.args[0] for c in h.psql.call_args_list if "pg_trigger" in c.args[0]]
        # Every source before the drops; after, regions only: accounts has readers, acct_order_totals is a target.
        self.assertEqual(len(checked), 4)
        self.assertNotIn("acct_order_totals", " ".join(checked))
        self.assertIn("public.regions", checked[-1])
        h.fail.assert_not_called()

    def test_drop_fails_when_capture_was_never_seen(self):
        h = self.drop_harness(0, before=0)  # e.g. a trigger-name pattern that matches nothing
        with (
            mock.patch.object(chaos, "apply_statement"),
            mock.patch.object(chaos, "definition_states", self.live_until_dropped(h)),
        ):
            chaos.drop(h, "region_scores,acct_profile")
        self.assertIn("regions had no capture triggers before", h.fail.call_args.args[0])

    def test_drop_fails_when_capture_stays(self):
        h = self.drop_harness(2)
        with (
            mock.patch.object(chaos, "apply_statement"),
            mock.patch.object(chaos, "definition_states", self.live_until_dropped(h)),
            mock.patch.object(chaos, "CAPTURE_GONE_SECS", 0),
        ):
            chaos.drop(h, "region_scores,acct_profile")
        self.assertIn("kept 2 capture triggers", h.fail.call_args.args[0])

    def test_define_brings_a_target_back(self):
        h = mock.Mock(dropped={"acct_profile", "region_scores"}, unsettled=set())
        with (
            mock.patch.object(chaos, "apply_statement") as apply,
            mock.patch.object(chaos, "wait_states_live"),
            mock.patch.object(chaos, "definition_states", return_value={}),
        ):
            chaos.define(h, "acct_profile")
        self.assertTrue(apply.call_args.args[1].startswith("TRANSFORM acct_profile FROM accounts"))
        self.assertEqual(h.dropped, {"region_scores"})

    real_idle_secs_left = staticmethod(chaos.idle_secs_left)

    def setUp(self):  # the oracle step's tests run inside an idle
        patcher = mock.patch.object(chaos, "idle_secs_left", return_value=600.0)
        patcher.start()
        self.addCleanup(patcher.stop)

    def test_mid_run_oracle(self):
        h = mock.Mock(run_dir=tempfile.mkdtemp(), dropped=set(), oracle_failed=False)
        with (
            mock.patch.object(chaos, "wait_drained", return_value=None),
            mock.patch.object(chaos, "oracle", return_value={"acct_view": 0}),
        ):
            chaos.oracle_step(h, "60")
        h.fail.assert_not_called()
        clock = iter(range(0, 10000, 30))
        with (
            mock.patch.object(chaos, "wait_drained", return_value=None),
            mock.patch.object(chaos, "oracle", return_value={"acct_view": 0, "paid_view": 3}),
            mock.patch.object(chaos, "oracle_sample", return_value="1|x"),
            mock.patch.object(chaos.time, "time", side_effect=lambda: next(clock)),
        ):
            chaos.oracle_step(h, "120")
        self.assertIn("mid-run oracle differs", h.fail.call_args.args[0])
        self.assertTrue(h.oracle_failed)  # the run's outcome is `fail`, not `miss`
        sample = [f for f in os.listdir(h.run_dir) if f.startswith("oracle-")]
        with open(os.path.join(h.run_dir, sample[0])) as f:
            self.assertIn("-- paid_view: 3 rows", f.read())

    def test_mid_run_oracle_not_drained_fails(self):
        h = mock.Mock(dropped=set())
        with mock.patch.object(chaos, "wait_drained", return_value="not converged after 60s: ..."):
            chaos.oracle_step(h, "60")
        self.assertIn("not converged", h.fail.call_args.args[0])

    def test_mid_run_oracle_skips_outside_an_idle(self):
        for left in (None, 60.0):  # under load, or an idle an earlier step overran
            h = mock.Mock(dropped=set(), oracle_failed=False, oracles_skipped=0)
            with (
                mock.patch.object(chaos, "idle_secs_left", return_value=left),
                mock.patch.object(chaos, "wait_drained") as drained,
            ):
                chaos.oracle_step(h, "60")
            drained.assert_not_called()
            h.fail.assert_not_called()
            self.assertIn("SKIPPED", h.event.call_args.args[0])
            self.assertEqual(h.oracles_skipped, 1)

    def test_idle_secs_left(self):
        h = mock.Mock(timeline=(1000.0, [("steady", 100, 10), ("idle", 300, 0), ("steady", 100, 10)]))
        with mock.patch.object(chaos.time, "time", return_value=1150.0):
            h.segment_at.return_value = (1, "idle")
            self.assertEqual(self.real_idle_secs_left(h), 250.0)
            h.segment_at.return_value = (0, "steady")
            self.assertIsNone(self.real_idle_secs_left(h))
            h.segment_at.return_value = None
            self.assertIsNone(self.real_idle_secs_left(h))

    def test_handover_candidate_needs_new_bin(self):
        with self.assertRaisesRegex(chaos.UsageError, "--new-bin"):
            chaos.handover(mock.Mock(new_bin=None), "candidate")

    def test_quiet_and_horizon_steps(self):
        self.assertTrue("oracle:900".startswith(chaos.QUIET_STEPS))
        self.assertTrue("wait-caught-up:900".startswith(chaos.QUIET_STEPS))
        self.assertFalse("maintenance".startswith(chaos.QUIET_STEPS))
        for step in ("define:acct_profile", "define-new", "pause-resume:60"):
            self.assertTrue(step.startswith(chaos.HOLDS_XMIN_STEPS), step)
        self.assertFalse("handover:same".startswith(chaos.HOLDS_XMIN_STEPS))

    def test_new_ops(self):
        p = loadgen.params(100, 1000)
        self.assertIn(f"({p['amt']} % 20)", loadgen.OPS["update_code"][1] % p)
        self.assertEqual(loadgen.parse_mix(canary.MIX)["update_score"], 0)
        self.assertEqual(loadgen.parse_mix(canary.MIX)["update_code"], 0)


class Marathon(unittest.TestCase):
    LOAD, STEPS = chaos.SCENARIOS["marathon"]
    FAULTS = (
        "kill9",
        "terminate-backends",
        "pg-restart",
        "long-txn",
        "maintenance",
        "ring-share-lock",
        "worker-outage",
        "long-snapshot",
        "held-page",
        "handover",
        "define:",
    )

    def segments(self):
        return loadgen.parse_schedule(self.LOAD["schedule"], self.LOAD["tps"])

    def test_twelve_hours_with_two_sustained_blocks(self):
        segs = self.segments()
        self.assertEqual(sum(s for _, s, _ in segs), 12 * 3600)
        self.assertGreaterEqual(sum(1 for p, s, r in segs if p == "steady" and s >= 7200 and r >= 1000), 2)
        self.assertEqual({p for p, _, _ in segs}, {"steady", "idle", "trickle", "spike", "saw"})

    def test_until_points_move_forward_within_their_segment(self):
        segs, last = self.segments(), (0, -1.0)
        for step in self.STEPS:
            if step.startswith("until:"):
                _, seg, off = step.split(":")
                seg, off = int(seg), float(off)
                self.assertLess(off, segs[seg - 1][1], step)
                self.assertGreater((seg, off), last, step)
                last = (seg, off)

    def test_every_fault_is_followed_by_wait_caught_up(self):
        for i, step in enumerate(self.STEPS):
            if step.startswith(self.FAULTS) and not step.startswith("define-new"):
                rest = self.STEPS[i + 1 :]
                upto = next((j for j, s in enumerate(rest) if s.startswith(("until:", "wait-caught-up"))), len(rest))
                self.assertTrue(upto < len(rest) and rest[upto].startswith("wait-caught-up"), step)

    def test_oracle_in_an_idle_at_least_every_two_and_a_half_hours(self):
        segs = self.segments()
        starts = [sum(s for _, s, _ in segs[:i]) for i in range(len(segs))]
        at, seg = [], None
        for step in self.STEPS:
            if step.startswith("until:"):
                seg = int(step.split(":")[1])
            if step.startswith("oracle"):
                self.assertEqual(segs[seg - 1][0], "idle", step)
                at.append(starts[seg - 1])
        ends = [0, *at, sum(s for _, s, _ in segs)]
        self.assertLessEqual(max(b - a for a, b in zip(ends, ends[1:], strict=False)), 2.5 * 3600)

    def test_every_action_class_is_scheduled(self):
        names = {s.split(":")[0] for s in self.STEPS}
        for action in (
            "kill9",
            "kill9-storm",
            "pg-restart",
            "terminate-backends",
            "worker-outage",
            "long-txn",
            "long-snapshot",
            "ring-share-lock",
            "held-page",
            "handover",
            "define",
            "drop",
            "pause-resume",
            "maintenance",
            "oracle",
            "rename-region",
        ):
            self.assertIn(action, names)
        self.assertIn("pg-restart:immediate", self.STEPS)
        self.assertIn("pg-restart:fast", self.STEPS)

    def test_drops_are_redefined(self):
        dropped = set()
        for step in self.STEPS:
            name, *args = step.split(":")
            if name == "drop":
                dropped |= set(args[0].split(","))
            elif name == "define":
                dropped -= set(args[0].split(","))
        self.assertEqual(dropped, set())

    def test_a_failed_step_does_not_end_the_marathon(self):
        self.assertTrue(self.LOAD["keep_going"])
        self.assertIs(self.LOAD["profile_gates"], False)
        self.assertEqual(chaos.parse_step("pause-resume:60:paid_view:1200")[0][1], ["60", "paid_view", "1200"])

    def test_upgrade_scenario_hands_over_to_the_candidate(self):
        load, steps = chaos.SCENARIOS["upgrade-under-load"]
        self.assertIn("handover:candidate", steps)
        loadgen.parse_schedule(load["schedule"], load["tps"])


if __name__ == "__main__":
    unittest.main()
