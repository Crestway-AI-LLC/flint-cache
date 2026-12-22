# BUG-0305: a pair of three failed over to the replica that was behind (FIXED)

**Status:** **FIXED 2026-12-21.** Found by the error-handling review's area M
sweep (`docs/error-handling-review.md`). Measured on release binaries of
public main `e147eacd`, 2026-12-21.
**Severity:** critical for a pair of three or more members: acknowledged
writes that a surviving replica held were lost for good, in a planned
failover as well as after a crash. A pair of two has one replica to choose and
is not affected.
**Area:** the controller's choice of survivor
(`crates/flint-controller/src/main.rs`), and `flintctl`'s `failover`,
`upgrade`, `swap-node` and `add-replica` (`crates/flint-ctl/src/main.rs`).

## What happens

A master reports `seq_lag` and `lag_ms` for its **freshest** replica, because
that is the best copy a failover could choose. Nothing chose it:

- The controller promoted the reachable replica with the highest role epoch
  and, among equals, the **lowest address**. Its journal line called that "the
  freshest survivor". It never read how far each replica had got.
- `flintctl failover` and `upgrade` promoted the **first other member** in the
  inventory. They waited for the demoted master's `seq_lag` to reach 0, which
  another replica could satisfy.
- `swap-node` and `add-replica` took the same `seq_lag` for proof that the
  **new** seat had converged, and a rolling restart did for the seat it had
  just restarted.

A planned failover also told the third member nothing. It went on following
the demoted master, now a replica itself, and `flintctl failover` ended with
`verify: failover still INCONSISTENT` on every pair of three, slow link or
not. (The controller re-points the others after its own promotions since
BUG-0076.)

The replica that was ahead was then past the point its new master was promoted
at, so it was re-seeded from it, and the last copy of those writes was gone.

## Measured, 2026-12-21

A master and two replicas on one machine, one replica behind a link slowed to
300 KB/s. About 100,000 writes of 1 KB were acknowledged, and the failover came
once the master showed `live_replicas 2` and `seq_lag 0`:

| | acknowledged | on the replica that kept up | promoted | lost |
|---|---|---|---|---|
| `flintctl failover`, which said "demoted + drained" | 101,313 | 101,313 | the slow one | **100,389** |
| the master killed, under a controller | 102,103 | all of them | the slow one | **101,331** |

The slow link makes the gap large. Any gap at the moment of a failover is lost
the same way: a replica still in its first sync's tail, or one a compaction or
a slow disk holds back.

## The fix

- **The controller** ranks survivors by role epoch, then by how much of the
  pair's stream each holds, then by address. A replica's place is its cursor
  (`last_applied`). For the pair's last master, self-fenced and still
  reachable, it is its own `latest_seq`, since a self-fence leaves the cursor
  naming an earlier life.
- **`failover` and `upgrade`** hand over to the replica that holds the most.
  Before anything is demoted, that replica must reach a point the master was
  at within the last 2 seconds; if it does not in 30 seconds, the command stops
  with "Nothing was demoted". After the demotion they wait for that replica's
  own cursor to reach the master's last write.
- **A planned failover tells the other members** to follow the new master, as
  the controller does. A replica found following another replica is never
  chosen over one that follows the master, since its cursor counts in a
  different numbering.
- **`swap-node`, `add-replica` and a rolling restart** ask the seat they are
  waiting for, not the master.

`tools/failover_freshest_drill.sh` (CORE, ports 6622 to 6626) asserts the
refusal, the planned failover and the crash.

## What it costs

A planned failover with no replica that keeps up is now refused, after 30
seconds, where it went ahead before. On a pair of two that is a new refusal
too: it used to demote the master first, and then wait up to 30 seconds with
the pair taking no writes.
