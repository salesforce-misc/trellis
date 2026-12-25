# Chaos and soak harness

Runs Trellis workers on a scratch Postgres under load, injects faults, and then checks every
target against a recompute. It runs by hand on a dev box, not in CI. It needs Postgres binaries
on `PATH`, `psycopg2`, `systemd-run --user`, and passwordless `sudo -n` for the blackhole,
tablespace and volume actions.

```sh
soak/chaos.py setup                                    # once: build, seed, define, snapshot
soak/chaos.py run --scenario smoke --lane f --issue 2188
soak/chaos.py run --step sleep:60 --step 'pg-restart:immediate+kill9:w2' --load-secs 300
soak/chaos.py run --schedule steady:600,idle:3600,spike:60:x100 --tps 50 --step until:2:1800 --step pg-restart
soak/chaos.py actions                                  # every action and scenario
soak/chaos.py stop                                     # after an interrupted run
```

## What a run does

- **Cluster.** `setup` puts a Postgres cluster in `target/soak/` (`--dir`, `$TRELLIS_SOAK_DIR`).
  It seeds `schema.sql` (100k accounts, 1M orders by default), applies the transforms in
  `defs.txt` (one reading another's target after it is live), waits for them to go live and
  snapshots the data directory. They cover 1-1, `GROUP BY`, join aggregates and 1-1 `JOIN`s
  (`LEFT`, `INNER`, a star through `regions` and another target), `WHERE` on each, float sums
  and a `bpchar` column. Float scores are quarters, so every sum is exact and the oracle
  compares floats exactly. The role `app` owns
  the database and the sources and runs the load. Trellis runs as `trellis_runner`, a member of
  `app` and not a superuser, as [the recommendations](../docs/recommendations.md) set it up.
  The harness itself uses the cluster's superuser.
- **Restore.** Every `run` stops the load and the workers by pid file, then stops Postgres,
  and only then restores the snapshot. A pid is signalled only if its command line names the
  cluster's port.
- **Teardown.** A run that ends, fails, or gets Ctrl-C, SIGTERM or SIGHUP stops everything,
  removes the blackhole's nft table and unmounts the tablespace. So does `stop`, after a
  `kill -9`.
- **Workers.** Each worker runs under `systemd-run --scope -p MemoryMax=6G` and serves
  `/metrics` on port 59501, 59502 and so on. `w1` connects over TCP so `blackhole` reaches it.
  A worker that exits when no action stopped it fails the run.
- **Load.** `loadgen.py` runs `--threads` connections with the op weights in `--mix`,
  following `--schedule` (default `steady:120`). It reconnects after every error. A connection
  unused for 2 s gets a `select 1` before its next write and is replaced if dead, so a Postgres
  restart during an idle doesn't count as load errors. A write that fails is never retried.
- **Profiles.** A schedule is `PROFILE:SECS[:RATE],...`: `idle` (no writes), `trickle` (one
  a minute), `steady` (`--tps`), `spike` (10× `--tps`) and `saw` (a ramp from near zero up to
  10× `--tps` over its segment; consecutive ones make a sawtooth). `RATE` is `N` per second, `N/m`
  per minute or `xN` times `--tps`.
- **Steps.** Each `--step` runs in order while the load runs. `a+b` runs `a` and `b` at the
  same time. `until:SEGMENT:OFFSET` waits for a point in the schedule, which places the next
  step at an idle point. A `--scenario` is a named step list with load defaults.
- **Probes.** Every `--probe-secs` while loaded, and a second before each idle segment ends,
  the harness writes one row and times how long it takes to reach its target.
- **Monitor.** It writes `monitor.tsv` every 5 s: worker RSS, ring rows, bytes and age,
  definitions by status, drain failures, held keys, Trellis connections, schema and target
  sizes, the WAL position, the `backend_xmin` hold of Trellis's sessions, and pending 1-1 JOIN
  fan-out markers (`fan_out_pending`, last column; `NA` on schemas without the table).
- **Oracle.** After the load ends, the harness first waits (up to `--converge-secs`, logging
  what is pending each minute) for an oldest undrained age of 0, no undrained ring bytes and no
  pending fan-out markers; a timeout fails as "not converged", not as an oracle diff. Then
  `oracle.sql` (a two-way `EXCEPT` per target) runs every 10 s until it reports no differences
  or `--converge-secs` passes. It checks `defs.txt`'s targets less those a `drop:` step left
  dropped, and fails a run that ends with one of those missing.

Each run's events, worker logs, load log, monitor series, `metrics.json` and final
`trellis status` are under `target/soak/logs/<time>-<scenario>/`.

## Operational metrics

`metrics.json` has, per schedule segment: the write rate achieved, probe latency, WAL bytes
(and the hourly rate after a settling time), the longest `backend_xmin` hold, idle-in-transaction
sessions, and WARN and ERROR lines grouped by message. Across segments, it compares each first
write after an idle with the steady-state latency. The run prints a summary and puts a short
form in the logbook note.

A run with an idle segment is gated on these thresholds (`GATE_*` in `chaos.py`); a breach fails
the run (outcome `fail`) with a message naming the metric and segment:

- first write after an idle at most 2.0x the steady p50, and it must reach its target;
- idle WAL at most 6.5 MB/h once settled;
- `backend_xmin` hold at most 2 s once settled, in every segment except one that starts a
  `long-txn`, `pg-dump`, `held-page`, `define` or `pause-resume` step (those hold the horizon on
  purpose: an aggregate's or a `JOIN`'s build is one transaction);
- no WARN or ERROR in an idle segment with no injected fault (neither is gated in a faulted idle).

`--recovery-gates` (set by the `sawtooth`, `idle-actions` and `idle-fresh` scenarios; `daily` and
`profiles-short` don't use it) adds, with provisional thresholds (`GATE_RECOVERY_*`, `GATE_FRESH_*`)
until the baseline is signed off:

- after a `spike` or a run of `saw` segments, worker RSS, Trellis connections and ring rows at the
  end of the next segment are back near their values at the end of the segment before;
- in an idle of an hour or more with no injected step, the ring and definition gauges are still
  exported, and `changes_applied` advances once writes resume.

A missing sample fails its gate; it never passes it. `chaos.py actions` lists the scenarios.

Operator actions (`chaos.py actions` has the usage). Each waits for every definition to be
`live` again:

- `source-ddl:NAME` runs one routine DDL (capped at 10 min); `maintenance` runs the ones that
  must never pause a definition under load: concurrent index build, reindex and drop, `VACUUM`,
  `ANALYZE`, and adding and dropping an unread column.
- `define-new` defines a new 1-1 transform and checks it against its source;
  `pause-resume:SECS[:TARGET]` pauses one and resumes it.
- `drop:T1,T2` pauses and drops `defs.txt` targets in order; a source left with no reader must
  lose its capture triggers within 2 minutes. `define:T1,T2` defines them again, a build
  under load. A step that times out waiting is reported once as `TIMEOUT` and the later steps go
  on. A `drop:` of a target a timed-out `define:` never created, or a `define:` of one it left
  half-built (it waits for that one to go live), is skipped and counted; without such a timeout,
  either mismatch fails, as does a target still registered after its `DROP`. `rename-region[:N]` renames regions, a joined row's fan-out.
- `oracle[:MAX_SECS]`, at an idle point, waits for the drain and fan-out, then for 0 diffs;
  a diff left after `MAX_SECS` fails the run and writes sample rows to `oracle-<time>.txt`.
  Outside an idle with 2 minutes left (an earlier step overran) it is skipped and logged.
  It runs as the cluster's superuser, so it doesn't count as Trellis's `backend_xmin` hold.

Scenarios of #2530: `surface` runs each of these once in 35 minutes (a harness trial).
`marathon` is the 12 h release-gate soak: idle, trickle, steady, spike and sawtooth segments,
two 2 h blocks at 1000 writes/s, every fault class (each followed by `wait-caught-up`) spread
through the run, and an `oracle` in an idle at least every 2.5 h. Both set `--keep-going` (a
failed step is a failure, and the run goes on) and `--no-profile-gates` (the gates' breaches
are logged and listed in the outcome's note, not failed: their idles follow faulted load, whose autovacuum alone breaches the
idle WAL gate).

## Outcome

`setup` and `run` each reserve a logbook entry (kind `soak`; pass `--lane` and `--issue`) and
wait for the box to be free. It finishes the entry with the rows the load wrote. It exits 0 when
the oracle converged and every threshold held, and 1 otherwise. The thresholds are an unexpected
worker exit, a definition not `live` at the end, `--max-rss-mb`, `--max-age-secs` and the profile
gates. It exits 2 when the harness itself failed and 64 on a usage error. Use `--no-logbook`
only for trial runs.

## Upgrades and full volumes

- **Upgrades.** `handover:NEW_BIN` tests an upgrade under load: it starts `NEW_BIN` beside the
  running workers, kills them with `kill -9` and waits for the new worker to take over; later
  steps run the new binary, and `add-worker` starts a second. `handover:same` hands over to the
  running binary. The `upgrade-under-load` scenario runs an old release's workers and hands
  over to `--new-bin`, which must report a newer version. Set it up with the old release in a
  cluster of its own:

  ```sh
  soak/chaos.py --dir target/soak-old --port 56702 setup --bin ~/canary/bin/0.4.0/trellis
  soak/chaos.py --dir target/soak-old --port 56702 run --scenario upgrade-under-load \
      --bin ~/canary/bin/0.4.0/trellis --new-bin CANDIDATE
  ```
- **Full volumes.** `volume-full` needs a cluster whose data directory is a small tmpfs, with
  WAL elsewhere: `setup --volume-mb 700 --accounts 10000 --orders 100000`. That tmpfs stays
  mounted for later runs; `sudo umount target/soak/vol` frees it.

## The canary

`canary.py` keeps one instance that is never reset, so each release is tested against state
that is weeks or months old (#2191). It reuses this harness's cluster, workers, load, oracle
and gates.

```sh
soak/canary.py provision --bin ~/canary/bin/0.3.1/trellis   # once
soak/canary.py run                                          # the daemon, under systemd
soak/canary.py upgrade --bin ~/canary/bin/0.4.0/trellis     # at a tag or release candidate
soak/canary.py clear                                        # after a failure was looked at
soak/canary.py status                                       # status.json and the latency trend
```

- **Instance.** Under `~/canary` (`--home`, `$TRELLIS_CANARY_HOME`), never under `/tmp` or a
  `target/`: 20k accounts, 200k orders, two workers, Postgres on port 56801. It defines
  `defs.txt` less what `--without` names (0.3.x has no `WHERE`), plus `acct_names`, which every
  release can define, for the probe; each daemon start and `upgrade` defines the rest once the
  release accepts them.
  The workers stay in the daemon's cgroup, so the service's memory cap and CPU weight cover them.
- **Load.** Hourly rounds from `ROUNDS`, rotating, over 80% idle and trickle (steady is
  20 writes/s), and no write touches `accounts.score` or `accounts.code`, which the instance
  predates. While a logbook reservation of kind `bench` is active the load stops and the
  daemon waits. The daemon holds one `--background` logbook entry per release, which doesn't
  hold the box.
- **Storage.** After every round (before its quiet point) the oldest orders go, so `orders` keeps
  as many as the seed (200k) instead of growing (#2415). A round deletes at most 30k rows, so an
  instance that grew before this drains its backlog over a few days; the load aims its order updates
  and deletes at the newest ids (`loadgen.py --track-orders`). Autovacuum reuses the freed pages.
  The churn returns the files to the live size: the weekly `vacuum full orders` compacts the
  source, and a redefine rebuilds a target and its hidden tables (`order_view`, the one that grows
  with `orders`, every five days). `pg_wal` is outside this: the daemon caps it at every start
  (`min_wal_size` 32 MB, `max_wal_size` 256 MB, through `ALTER SYSTEM`), where soak and chaos runs
  keep 4 GB. The extra checkpoints step the WAL-rate and latency series in `perf.jsonl` at that change.
- **Quiet points.** After every round, churn and upgrade (each a line in `history.tsv`). A quiet
  point holds only on correctness or a fault that doesn't recover:
  - every definition `live` and the oracle at no differences within 15 minutes;
  - `trellis self-check` on every live definition, after the oracle converges: exit 1 (an error
    or failed job) or 2 (a divergence) holds; exit 3 (inconclusive) or only cancelled jobs is
    retried 3 times, then logged, and holds at the third such quiet point running. A release
    without the subcommand (before 0.5.0) is skipped, and the quiet point's summary line says so;
  - no Trellis table with dead tuples after a `VACUUM` (vacuumed again while the workers' writes
    leave some, as the generative suite does). The pages backstop is the growth check below;
  - a committed first write after idle reaches its target within 5 minutes;
  - no worker lost, and worker RSS under 1 GB;
  - no ERROR, and no WARN, in a quiet idle segment (an idle system has nothing to report); a
    WARN that says it retries counts only if it is still logged 10 minutes after its first;
  - `backend_xmin` held over 10 minutes, or over 1 minute in 3 rounds running (a stuck horizon,
    not a slow drain);
  - peak RSS or the trellis schema still growing after a day on one release (each third of the
    day's quiet points above the one before, the last over 1.5x and 256 MB above the first).
- **Performance** is recorded, never a hold: each round's latency p50 and p95, after-idle
  ratios, per-segment `backend_xmin` hold and WAL rate go to `perf.jsonl` and `metrics.json`. The
  trend is write-to-target latency p50 over windows of at least an hour (`perf-windows.jsonl`),
  shown by `status` and the weekly summary. Three windows running over 1.5x, and 50 ms above, the
  median of the 24 before them are flagged there for the manager.
- **Churn.** Once a day it pauses a definition under a minute of load and resumes it, drops and
  redefines another, and runs the next migration in `MIGRATIONS`.
- **Weekly summary.** `summaries/<date>.md`: quiet points, rows, ring laps, sizes, RSS and
  latency p50 by day.
- **Upgrade.** `upgrade` queues the documented [handover](../docs/upgrading.md) for the next
  quiet point: the new release starts beside the old, the old stops, the new takes over.
- **Failure.** A failed check or a harness error stops the load and the workers, leaves
  Postgres up, writes `reports/<time>-<kind>.md` and holds, across restarts, until `clear`;
  a holding daemon then exits, and systemd restarts it.

`status.json` is the alerting contract:

| field | |
|---|---|
| `state` | `ok` or `failed` |
| `phase` | `running`, `yielding` (to a bench), `upgrading`, `held` (failed) or `stopped` |
| `heartbeat_at` | rewritten about every minute while the daemon is up |
| `checked_at` | the last quiet point that passed |
| `summary` | one line: the last check, or the failure |
| `report` | the failure report's path, or `null` |
| `version`, `weekly` | the release running, the latest weekly summary |

Alert when `state` is `failed`, or `heartbeat_at` is more than 15 minutes old (the daemon is
down or stuck).

## Checks

```sh
PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s soak -p 'test_*.py'
ruff check soak && ruff format --check soak
```
