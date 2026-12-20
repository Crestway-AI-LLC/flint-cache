# ADR-0066: A slot freeze waits for the writes it has already admitted

Status: **ACCEPTED 2026-12-20, option A** (Jeff: "yes, build option A");
**BUILT 2026-12-20** (As built, below). **Proposed 2026-12-20.** From BUG-0297's "What it does not do"
(`docs/bugs/0297-a-slot-move-under-write-load-lost-writes-the-source-had-acknowledged.md`).

## Context

A slot move ends with three steps on the source: `FLINTSLOTFREEZE` (writes to
the slot answer `-TRYAGAIN`), a drain, then `FLINTSLOTMOVED` (the source
purges its copy). Since BUG-0297 the destination reads the source's write
position (`latest_seq`) right after the freeze, and drains until a
caught-up frame reaches that position.

That position covers every write that committed before it was read. It does
not cover a write that **passed the slot gate before the freeze and commits
after the read**. Such a write is answered `+OK`, and gets a sequence above
the position. If the source sends a caught-up frame between the read and
that commit, the destination ends the drain without the write, flips the
slot, and the source purges it.

Three things put time between a write's admission (`admit_write_path`, which
runs the slot gate) and its commit:

| Gap | How long | Where |
|---|---|---|
| Waiting for a write permit (`write_lock`'s stripe or `GLOBAL`) | As long as the writers ahead of it hold them | every write |
| The soft lag cap's delay | 2 ms per write, while a live replica lags past `--lag-soft-ms` | `admit_write_path`, after the slot gate |
| A pipelined batch | From the first staged write until the batch commits at the end of the pipeline | `PendingBatch` |

Two smaller gaps sit next to them. The source sets `migration_active` (which
turns the slot gate on) after it writes the `Migrating` phase, not before, so
a write in between skips the gate. Both use `Relaxed` ordering.

**Measured** (scratchpad probe, 2026-12-20, Mac, release build at
`c281c325`; one source with a replica, one destination, eight writers
setting unique keys in the moving slot, every acknowledged key checked on the
destination after a cutover, or on the source after a move that failed):

| Writers | Soft lag delay | Moves | Acknowledged | Lost |
|---|---|---|---|---|
| One `SET` at a time | `--lag-soft-ms 20`, replica stopped 250 ms in every 300 | 10 | 14,438 | 0 |
| One `SET` at a time | `--lag-soft-ms 1`, same replica | 30 | 17,357 | 0 |
| Pipelines of 200, 5 ms apart | off | 40 | 29,718,721 | 0 |
| Pipelines of 200, 5 ms apart | `--lag-soft-ms 1`, same replica (7,510 writes delayed) | 20 | 61,451 | 0 |

The gap was not observed. It is narrow: a loss needs the source to send a
caught-up frame inside one write's admission-to-commit time, and the source
sends one per pass over its log. It is not closed: nothing in the code
orders that frame after the commit.

One of the 40 pipelined moves wrote 20 million keys into the slot faster than
the destination applied them, and ended `-ERR migrate timed out before drain`
after 120 s. Every acknowledged key was still on the source. That is the
designed outcome for a slot that is written faster than it can be copied.

## Options

**A. The freeze waits for admitted writes (recommended).** Admission and the
freeze share an epoch:

- While `migration_active` is set, `admit_write_path` increments the
  current epoch's admitted count **before** it runs the slot gate, and
  returns a guard that the caller holds until the write commits (beside
  `WriteInFlight`; a batch holds one per staged write, as it does
  `WriteInFlight`).
- `FLINTSLOTFREEZE` sets `migration_active`, writes the `Migrating` phase,
  moves to the next epoch, and waits until the previous epoch's count is
  zero. Then it answers. A write that took the old epoch either commits
  before the freeze answers, or passed the gate after the phase was written,
  in which case it saw the freeze and answered `-TRYAGAIN`.
- The wait is bounded (2 s). On timeout the source puts the slot's phase back
  as it was, then answers an error. The destination treats it as any failed
  freeze: it clears its own record and does not call `FLINTSLOTABORT`, because
  it never saw the freeze succeed. Nothing is lost; the move is retried later.
- `SeqCst` on the flag, the epoch and the counts.

Cost: two atomic adds per write while any migration is active on the node,
nothing otherwise. One place to get right: every client write passes
`admit_write_path`, from the `EXEC` path or the command path (which also
carries scripts, pipelined batches and the async write queue).

**B. Re-check the gate where the write commits.** Each commit path (single
write, `EXEC`, scripts, `PendingBatch`, the async write queue) re-reads the
slot's phase while it holds its write permit, and the freeze takes
`write_lock::lock_all()` once after writing the phase, as a barrier. A write
that commits after the barrier sees the freeze. This closes the same gap
without a counter, but in five places instead of one, and a batch that finds
one of its writes frozen must fail all of it, after its writes were staged.
A commit path added later that forgets the check reopens the gap silently.

**C. Leave it.** The gap needs a caught-up frame to fall inside one write's
admission-to-commit time. Write it down and do nothing more.

## Decision: A (recommended, accepted 2026-12-20)

- **One place, not five.** The gate and the count sit together in
  `admit_write_path`. Every commit path is covered by the guard it already
  holds for `WriteInFlight`.
- **A failed wait fails safe.** The freeze is already allowed to fail, and the
  destination already rolls back on it. The one new step is the source undoing
  its own phase on timeout.
- **No cost outside a move.**

## Verification

- The scratchpad probe becomes a drill variant: pipelined writers, and
  writers held by the soft lag cap during the freeze. It must lose nothing
  over 40 moves. A negative control on `c281c325` shows how often it loses
  without the change.
- A unit test: a write admitted in epoch N and held across a freeze makes
  the freeze wait until it commits; a write admitted after the phase is
  written answers `-TRYAGAIN`.
- A unit test: a write held past the bound makes the freeze answer an error,
  and the slot is not frozen afterwards.

## As built (2026-12-20)

- `migrate::Admitted` counts a client write from before its slot gate until
  it commits, in one of two halves picked by `ADMIT_EPOCH`. The command path
  and `EXEC` take one before `admit_write_path`; a pipelined batch takes one
  per staged write and releases them after its commit, beside `WriteInFlight`.
- **Counted always, not only while `migration_active` is set.** The option
  above said the latter. On a source that flag is first set by the freeze
  itself, so every write in flight at the freeze had read it as false and
  would not have been counted. The cost is two atomic adds per write, the
  same as `WriteInFlight`'s.
- `FLINTSLOTFREEZE` (`freeze_slot`), one at a time: reads the slot's record,
  sets `migration_active` (`SeqCst`, as is the gate's read of it), writes
  `Migrating`, moves the epoch and waits for the previous half to empty, up to
  2 s. On timeout it puts the record back as it was, logs `slot <n> freeze:
  writes admitted before it were still running after 2000 ms; the slot is not
  frozen`, and answers an error. A freeze of a slot already `Migrating` (a
  retry of one that answered OK) answers OK without waiting.
- Test-only `FLINT_TEST_HOLD_ADMITTED_MS=<ms>` holds a write to a key
  containing `{held}:hold` that long after its slot gate.
- `tools/slot_freeze_admitted_drill.sh` (in the gate list): a write held
  800 ms with a freeze inside the hold is on the destination after the
  cutover; a write held 3000 ms makes the freeze refuse, and the write is on
  the source with no migration record left.
- Unit tests: `a_freeze_waits_for_the_writes_admitted_before_it_and_no_others`,
  `a_freeze_that_outwaits_its_bound_refuses_and_leaves_the_slot_unfrozen`.
