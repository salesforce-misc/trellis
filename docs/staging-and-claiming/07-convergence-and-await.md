# Cross-cutting — Convergence, and the read-your-writes predicate

← [Cleanup and reclaim](06-cleanup-and-reclaim.md) · next → [Invariants and the tests that pin them](08-invariants-and-pins.md)

**What this owns:** answering "has my write been reflected yet?" without lying.

**The guarantee:** *every un-reflected effect of a captured change committed at
position L is represented by at least one pending position at or below L.* The
predicate may over-report ("not yet" when actually done); it must never say "done"
when it is not. Which commits that covers is
[ADR-0002](../decisions/0002-async-data-flow.md#what-live-promises)'s rule.

Every naïve version produces **false `converged`** by narrowing the question to
something cheaper. If you build one thing from this series carefully, build this one.

## Watermark tokens

A caller reads its own writes without waiting for global idleness:

1. after its mutation commits, it reads `pg_current_wal_insert_lsn()` **on its own
   connection** — the **token**;
2. it polls until derived state reflects every commit at or below the token.

Taken *after* the write commits, the token bounds that write's position from above.
It is the WAL *insert* position, not `pg_current_wal_lsn()`'s *write* position: a
writer with `synchronous_commit = off` gets its commit back before its WAL is written,
so the write position can still sit below the `origin_lsn` its trigger stamped, and
the wait would return before the change is applied.
The engine's workers do the work; the caller only waits — no client-driven drain loop.
Capture triggers write a change's ring rows in the writer's own transaction
([01](01-capture-by-triggers.md)), so every commit at or below the token is already
in the ring when the token is read, and the waiter writes nothing; there is no
capture watermark to check. A transaction still open when the token is read can
have rows at or below it, so the wait over-reports for it, the safe direction.

## The predicate

`converged_through(token)` is true iff no **pending** ring row, parked quarantine
row or pending fan-out has an origin at or below the token. A ring row is pending
while it is not visible in the drained prefix's fence `S_P` and its owner, the
first fence after `P` that sees it, is missing or has not applied it
([ADR-0002](../decisions/0002-async-data-flow.md#convergence-and-status)). One
poll asks it by batch, in separate Read Committed statements, in this order:

1. **the registry read**: `P`, every fenced batch above `P` that has not drained
   with its fence, its predecessor's and both tags, and the newest fence `S_N`;
2. **one statement per listed batch, oldest first**: does its
   [window](03-sealing-and-the-fence.md#the-fence), built from the registry
   read's literals, hold a row with `origin_lsn <= token`? The poll stops at the
   first that does;
3. **one last statement** holding the tail and conditions 4 and 5. The tail is
   every row `S_N` doesn't show, plus every row of a slot a tagged batch after
   `N` owns ([03](03-sealing-and-the-fence.md#the-scoping-bug-worth-knowing-about)).

Conditions 4 and 5, numbered as in `staging::converge`:

4. **no parked quarantine row has `origin_lsn <= token`** — the poison band
   ([06](06-cleanup-and-reclaim.md)). Held rows are per transform; a
   wait scoped to one transform (`await_converged_for`, the self-check
   auditor's) counts only that transform's;
5. **no pending 1-1 `JOIN` fan-out has `origin_lsn <= token`**: a `b` change
   whose target rows a page left to chunks keeps a marker carrying the earliest
   origin of the `b` changes its remaining rows don't reflect yet
   ([ADR-0021](../decisions/0021-one-to-one-join-transforms.md#a-b-changes-fan-out-runs-in-chunks-under-a-pending-marker)).
   It is scoped like condition 4. A reader of the 1-1 `JOIN` target gets each
   chunk's rows staged with the marker's origin, as a page's fan-out rows carry
   the page's, so the cluster-wide wait holds a token for a reader through the
   upstream marker and through those rows. `await_converged_for` on the reader
   stays narrowed to the reader: its only caller, `self_check`, compares the
   reader with the 1-1 `JOIN` target's current state, which the reader matches
   once the ring has drained, mid-fan-out or not.

The tail and conditions 4 and 5 share one statement, run last: a park moves a
tail row into `poison_held` and a release moves it back, so split across two
snapshots either order loses one. The registry read supplies only literals, and
its staleness only widens the tail: a row written after it is not visible in
`S_N`. Never one snapshot across the statements: `TRUNCATE` is not MVCC-safe, so a
snapshot older than a retire reads the retired slot empty. A listed batch whose
predecessor fence is missing fails loud
([T0258](../errors.md#t0258-missingfence)). A row of unknown origin
(`NULL`) gates every token, in every statement.

`origin_lsn` is the **oldest un-reflected trigger position** carried by a pending
change. It LEAST-merges in the fold ([04](04-claiming-and-the-fold.md)) — a re-stage
can only make it older — while the ordinary position GREATEST-advances. Downstream
propagation carries the *minimum* trigger origin to the dependent it stages; `0`
means "unknown, conservatively old", and so does a `NULL` origin, which wins the
LEAST-merge rather than losing it. A capture trigger stamps each row with the
WAL insert position when it runs, below its commit's position; only rows with
genuinely unknown origin (a build's `NULL`-key recomputes, a write
made outside a drain) stay `NULL`.

> **Invariant (await soundness):** every un-reflected effect of a captured change
> committed at position L is represented by ≥1 pending change with
> `origin_lsn <= L`. Any staging path that sets `origin_lsn` higher than the oldest
> un-reflected trigger — i.e. forgets the LEAST-merge — silently breaks
> read-your-writes.

## The trap: no per-batch summary band

The ring keeps no per-batch summary of origin positions (a `min_origin_lsn`,
`max_lsn` pair). A predicate built on one is the obvious optimization — one indexed
comparison per batch instead of a scan — and it is **wrong**. A band the seal
aggregates describes the rows its fence shows. A **straddler**, a writer still
open at the fence, is in no band taken so far: a later batch claims it
([03](03-sealing-and-the-fence.md#the-fence)). It would surface as a false
`converged`, and a straddler term beside the band is the shape that leaks. The
poll **asks the batch's rows**, so it needs no band and cannot disagree with the
other pending readers.

**"Narrowing the question" is a recurring, unsound temptation** — drained-only,
straddler-only, band-only all admit a false `converged`. Buy the honest question back
with an index, not a weaker question. It is deliberately *not* narrowed to "buckets
not yet drained" either: a part-drained batch reports all its rows as pending. That
over-reports — the safe direction; the batch settles moments later.

## Making the honest question cheap

**Index it.** Every statement locates rows by `row_txid` through each slot's
[`row_txid` index](02-the-staging-ring.md#the-objects): a window by its fences'
literals, the tail by `S_N`'s. Ring tables carry no planner statistics
([02](02-the-staging-ring.md)), so each statement turns `enable_seqscan` off for
itself, in the same message as its `statement_timeout`. A converged poll costs one
round trip per undrained batch plus two; a poll that is not converged stops at the
first batch that gates.

## Ask for the sign, not the number

| Question | Shape | Cost | Use |
|---|---|---|---|
| "has my token converged?" | the registry read, a statement per undrained batch, the tail with conditions 4/5 | cheap — index-served | the await poll |
| "is anything pending at all?" | `EXISTS`, short-circuits on first pending row | cheapest | a polled gate (`has_pending`, test and harness builds) |
| "how much is pending?" | `count(*)` over every slot plus quarantine and pending fan-outs | expensive — full scan | observability only, **never polled** |

`pending_count` is linear in the ring and no index helps — there is no predicate to
index away. It stays **off the polling path**: the engine's await polls the token
predicate, and a polled consumer wants the sign, not the number, so the sign is its
own question. One asymmetry in the `EXISTS` form: `true` short-circuits, `false` does
not — it is a gate ("has my work drained?"), not a work-arrival poll.

## What the await waits for

`await_converged(client, token, timeout)` polls the predicate on the caller's
connection, with a backoff that starts at 5 ms and doubles to a 250 ms ceiling. It
drains nothing and claims nothing: the engine's workers do that, and the poll only
reads. Each poll runs under a server-side `statement_timeout` of the remaining budget
(never less than a floor, so a zero timeout still makes one real check), so a poll
that blocks on a lock cannot overrun the deadline by more than the floor. The poll
returns when the predicate reads `true`; anything else, including a result it cannot
read, means "not yet".

A poll that does not converge in time ends in `ConvergenceTimeout`, carrying the token
and how long it waited, and it is a timeout (retryable), not a verdict about the
schema. It does not say *why* the token has not cleared. The predicate does not
distinguish an idle ring from a refused or contended one: while a row at or below the
token is un-applied it reads "not yet", whether the batch is waiting for a seal, held
by a worker that is applying it, or held by a worker that died and awaits the reclaim
TTL ([06](06-cleanup-and-reclaim.md)). It is the caller's budget that bounds the wait.

**Convergence is cluster-wide**, deliberately: the predicate reads the pointer and
every slot and does not care which worker holds a claim. A peer that *stalls* makes the
wait longer; a peer that *dies* is bounded by the reclaim TTL.

**Parked quarantine work is counted.** Condition 4 holds the wait for a parked row at
or below the token, because that work is un-applied: a quarantined key keeps blocking
a caller waiting on its band until an operator release or the transform's resume
clears it. `await_converged_for` narrows condition 4 to one transform's held keys,
since a key another transform holds is applied by this one as usual. The ring's pending
rows count in full either way. A 1-1 `JOIN`'s pending fan-out
(condition 5) holds the wait the same way until its last chunk commits, and is
narrowed the same way. A paused transform runs no chunk, so its pending fan-out holds
the wait until its `RESUME` (whose rebuild recomputes every row) or `DROP` deletes it.

## No loose view feeds the predicate

A read of "every pending ring row" that is not fenced can include a straggler the fold
will attribute to a later batch. Over-exempting and over-reporting are both
conservative for a consumer that subtracts or reports unapplied rows, so
`self_check` reads the source's unapplied ring rows with its own predicate to subtract
them from a comparison (ADR-0013, "Quiescence"). That read is never wired into
`converged_through` or any other fenced read: the strict predicate above and a loose
view stay separate.

A 1-1 page expects a key as the row before its unapplied changes, read off their
transition rows, since a nested write's capture comes first with a mid-statement old
image. It can't vouch for a key with no ledger entry that had such a row (a build read
the source past those changes), nor for a key with an unapplied phase-gap row
([03](03-sealing-and-the-fence.md#the-scoping-bug-worth-knowing-about)). That row's
transaction may have rows in the batch before, already applied, and retire may have
truncated them: its unapplied rows then no longer telescope to the row the target holds.
