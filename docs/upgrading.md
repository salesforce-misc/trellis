# Upgrading and rolling back

How to move a Trellis instance to another release, and back. Trellis's state
(its catalog, the staging ring, the hidden tables beside each target) lives in
your database, so a release changes that state. The instance belongs to the
release that last claimed it, and two releases never run it side by side
([ADR-0023](decisions/0023-version-handover.md)). Rolling back follows
[ADR-0024](decisions/0024-compatibility-floors-and-rollback.md).

## Upgrading

1. **Run `migrate` with the new release** (`trellis migrate`, `bin/rails
   trellis:migrate` or the [Rake hooks](../clients/ruby/README.md#rake-task-hooks),
   `mix trellis.migrate` or `Trellis.Migration.migrate_repos!/1`). It claims
   the instance at once, whatever is running: it runs the release's
   migrations and takeover work (pausing what the release can't run,
   converting stored layouts, a queued restore) and records the release as
   the owner.
2. **Roll out the new release.** The old release's processes stand by within
   a 5-second poll: they stage, drain and build nothing, and their
   state-changing calls refuse with [T0220](errors.md#t0220-notowner). The
   new release's first background process (a `trellis run`, or a handle with
   `staging` or `drain_threads`) drains what was staged meanwhile.

Capture never stops: the triggers keep staging changes in your application's
own transactions. A deploy with no `migrate` step needs none: the new
release's first background process claims by itself, since it is newer than
the owner, and runs the migrations as it does. A handle with no background
work (a web process, a canary) never claims; its state-changing calls refuse
until its release owns the instance.

Run every Trellis connection as [one role](recommendations.md#one-trellis-role).
A claim whose role can't alter Trellis's tables fails: the process logs why,
reports it in `migrations_pending.cannot_run`, and tries again every 5
seconds. A claim whose role doesn't own a source leaves that source's
out-of-date capture functions in place
([T0255](errors.md#t0255-capturerefreshrefused)).

A state-changing call that a claim, or a raised
[catalog floor](#the-catalog-floor), overtakes part way refuses at its next
write and keeps the steps it had committed; making it again under the new
release finishes it. While a release isn't the owner, its `status()` says who
is and when this release claims
([observability](observability.md#another-version-owns-the-instance)).

After the claim, a definition whose stored text the new grammar can't parse
pauses, naming the refusal: `DROP TRANSFORM` it and define it again. A
definition that fails one of the new release's define-time checks keeps
running as the old release left it; rows that arrive afterwards follow the new
rules. Each release's notes list both kinds, and every other change the claim
makes to a definition, with the remedy.

### Where `migrate` runs

Pick one place:

- **At every container boot** (the generated Rails Dockerfile's
  `db:prepare`, Kamal, a release's start script). Nothing else to wire, and a
  rollback deploy rolls back by itself at or above the
  [catalog floor](#the-catalog-floor) (below it, the older `migrate` refuses:
  use [`rollback`](#below-the-catalog-floor)). But every boot is a claim: an
  old container that restarts mid-deploy takes the instance back until the
  next new one boots, and a crash-looping old one keeps it while it loops.
- **As one deploy job** (a Heroku release phase, a Helm pre-upgrade Job, an
  Argo PreSync hook). The instance moves once per deploy, and restarts of old
  containers don't move it back. A rollback that skips the job (`helm
  rollback`) moves only when the older workers claim, one
  [grace period](#trellis-run) after the newer ones stop.

Either way a rolling restart needs no step of its own: old processes stand by
as the claim lands, and new ones pick up the work.

### The quiet window

Between a claim and the owner's first background process nothing stages,
drains or builds. Writes are unaffected, and targets are exact once the
owner's worker catches up. Where no `migrate` moves the instance (a rollback
with none, a deploy that failed after its `migrate`), the window lasts one
grace period.

Statuses don't change in the window: a `live` transform stays `live`.
`await_converged` on a write made in the window waits it out or times out
([T0189](errors.md#t0189-convergencetimeout)), so a deploy step that waits for
convergence has to run after the new workers start. The ring's age climbs,
since the processes standing by keep reporting the ring's gauges: alert on
`ring_oldest_undrained_age_seconds`, not on a status
([observability](observability.md#metrics)).

### `trellis run`

`trellis run` runs no `migrate`. It claims like any background process: at
once when it is newer than the owner and no explicit rollback set the owner,
otherwise once the owner's release has been silent (no live process, no
claim) for `--claim-grace-period <seconds>`, 600 by default
(`claim_grace_period` in
[configuration](embedding.md#configuration-from-the-environment)). Until then,
and while a [`rollback` hold](#below-the-catalog-floor) applies, it stands by
and logs why. Keep the grace period longer than your deploy's gap between
`migrate` and its first worker.

### From a release before 0.4.0

Releases before 0.4.0 don't check the owner, so the first claim by 0.4.0 or
later takes the instance from them once:

1. It raises the [catalog floor](#the-catalog-floor) to 0.4.0. The old
   release's processes stand by at their next poll, and its calls refuse
   with [T0229](errors.md#t0229-belowcatalogfloor).
2. It waits until their registry rows age out (about 30 seconds), the drains
   they had started finish, and their transactions in flight end.
3. It migrates and claims.

So that deploy's migration step takes about half a minute longer, more if the
old release was draining a large batch. `migrate` waits up to 60 seconds, then
fails with [T0256](errors.md#t0256-takeovertimeout); running it again
finishes. A background process that claims by itself waits as long as it
takes. One old build chunk can still commit after the claim
([gap](known-correctness-gaps.md#an-old-releases-build-chunk-after-the-claim)).

Raising the floor is the point of no return: the old release drains nothing
from then on. If the deploy stops after it, finish it forward (run `migrate`,
then start a process of the new release), or leave with
[`rollback`](#below-the-catalog-floor). Bump Trellis in a deploy of its own,
so nothing else in that deploy can stop it there.

### From a release before 0.5.0

A 1-1 or 1-1 `JOIN` definition that copies a `char(n)` column may hold rows
that 0.4.x and earlier trimmed of their trailing blanks, and 0.5.0 leaves them
until the key's next change
([gap](known-correctness-gaps.md#a-charn-copy-trimmed-by-04x-after-the-upgrade)).
After the upgrade, run `trellis self-check <target>` on each; where it reports
a divergence, run `trellis backfill <source>`.

## Rolling back

At or above the [catalog floor](#the-catalog-floor), roll back with the older
release's `migrate`. It claims the instance, and the claim sticks: a newer
process started meanwhile (a straggler, a restart) stands by instead of
claiming back, until a newer release's `migrate` runs. With no `migrate`
step, the older release's processes claim once the newer release has been
silent for the [grace period](#trellis-run). Below the floor, use
[`rollback`](#below-the-catalog-floor).

Rolling the application's code back doesn't roll its define migrations back:
the definitions and catalog state the newer release wrote stay. A define
migration's `down` that runs `PAUSE TRANSFORM` and `DROP TRANSFORM` drops the
target with its data, and defining it again builds it from empty.

### The catalog floor

The catalog floor is the oldest release that can read the instance's catalog.
0.2.0 records it at 0.2.0; a later release raises it only when an earlier one
can't read what it changes, and its release notes say so:

```sql
select version from trellis.catalog_floor;
```

Every handle checks it before it starts background work and before each
state-changing call, and `migrate` before it runs anything. Below the floor a
release changes nothing: `migrate` and its calls refuse with
[T0229](errors.md#t0229-belowcatalogfloor), its processes stand by rather
than exit, and `status()` keeps working
([observability](observability.md#below-the-catalog-floor)). Roll forward, or
leave the newer release with [`rollback`](#below-the-catalog-floor).

A release at or above the floor attaches to a catalog a later release
migrated, runs none of the later migrations, and logs which it doesn't
carry. `migrate` refuses a catalog whose history doesn't fit its own
migrations ([T0230](errors.md#t0230-migrationhistory)).

### Reading the floors

Each definition records its own **floor**, the oldest release that can run it
([floors](transforms.md#floors)). `status()` reports it as `floor`, and
`trellis status` prints `floor=` on each definition's line. The release notes
name the features each release introduces with a new floor.

### Before rolling back

Under the newer release, pause and drop every definition whose `floor` is
above the release you roll back to. Only a release that meets a definition's
floor knows everything it owns, so only it can drop it completely. Dropping
removes the target's data, and rolling forward doesn't bring it back: define
it again, or roll its migration back and forward.

If you skip this, the older release pauses each such definition as it
attaches, as it claims and before each state-changing call, and runs the
rest. A paused one keeps its rows, its `capture_failure` names the floor, and
readers of its target report `catching_up`. The same goes for a definition
stored under a newer grammar ([ADR-0018](decisions/0018-grammar-versioning.md)),
one holding a stored value the older release doesn't know, and one reading a
partitioned source whose partition tree is stored in a shape it can't read.
The older release refuses to resume, alter, `self_check` or drop it
([T0152](errors.md#t0152-cannotrun),
[T0151](errors.md#t0151-aboverunningrelease)), except that one paused only
for an unknown status or failure kind resumes. Roll forward, then `RESUME` it
(a rebuild) or drop it there; nothing resumes by itself.

### Below the catalog floor

Every target is a deterministic transform of its sources, so the newer
release's state can be thrown away and rebuilt by the older one:

1. Stop every process of the newer release, and keep them stopped. Run its
   `rollback` (`trellis rollback --to <release>`, `mix trellis.rollback --to
   <release>`, `bin/rails trellis:rollback TO=<release>`, or
   `Trellis::rollback`, with `rollback_plan` to list first). It lists what it
   drops and empties, names each definition whose floor is above the target
   release, and asks you to type `rollback` (`--yes`, or `CONFIRM=yes` for
   Rails). It drops Trellis's schema, the capture triggers and the ledgers,
   empties every target (indexes, grants and triggers stay), and leaves a
   restore queue of the definitions ([schema dumps](embedding.md#schema-dumps))
   and a version hold.
2. Run the older release's `migrate` (a CLI before 0.4.0 has none: its
   `trellis run` migrates), then its workers. It restores the queue and
   rebuilds every target. A definition above its floor is stored paused, with
   an empty target.

The hold keeps background processes of the release that ran `rollback`, and
of later ones, from taking the instance by themselves: they stand by and say
why. Any explicit `migrate` takes the instance and clears the hold, so a newer
container that runs `migrate` as it boots undoes the rollback.

What it costs:

- Targets are empty, then partial, until the rebuild ends (about 1 minute for
  1M source rows). Readers get wrong answers, not errors.
- Runtime state is gone: pauses, quarantined and held keys, pending
  backfills, `self_check` history, watermark tokens.
- Each source is locked `ACCESS EXCLUSIVE` while its triggers drop, and each
  target while it is emptied. A long-open transaction on a source makes the
  drop retry, stalling that table's writers one lock timeout (50 ms) per try.
- After rolling forward, `RESUME` each definition the older release stored
  paused. A 1-1 one can't be resumed: drop it and define it again.

### To a release before 0.2.0

Restore a backup of the whole database taken before the upgrade. That also
discards every write your application made since.

Without it, the older release's `migrate` refuses the database (`instance
format version 2`), and so does everything of it that migrates first. A
handle of such a release that connects without migrating, such as a worker
started at boot, checks nothing and runs on the newer database, and a
rollback deploy's `db:migrate` or `ecto.migrate` runs no helper. So where such
a rollback is possible, keep an explicit Trellis `migrate` step in your deploy
for it to stop at, and restore the backup before starting the older release.
