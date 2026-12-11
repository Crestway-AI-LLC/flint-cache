# BUG-0296: a slot move retried after one cut short brought back keys the source had deleted (FIXED)

**Status:** **FIXED 2026-12-10.** Found by the error-handling review's area I
question "is a batch that was partly copied safe to send again?"
(`docs/error-handling-review.md`), then measured.
**Severity:** high where slots move (rebalancing, `flint-ctl migrate-slots`,
a tenant move). A move cut short and then retried could end with the
destination serving keys the client had deleted, with their old values, and
with nothing to say so. Nothing else is lost: every key the source holds
arrives.
**Area:** `flint-server`'s `migrate.rs` (`migrate_in`, the destination side
of a cutover).

## What happens

- **A cutover copies the slot into the destination row by row:** first every
  row the source holds at its snapshot, then the writes after it, until the
  destination is caught up and the slot flips.
- **When the copy stops part way,** because the source died, the link broke
  or the destination's engine refused a row, the rows already copied stay on
  the destination. The rollback clears the migration record and leaves the
  rows; when the destination itself dies, nothing runs at all.
- **A retry copied on top of them.** It sends what the source holds now, and
  nothing about what it no longer holds. A key the source deleted between the
  two attempts is in neither the new snapshot nor its tail, so the
  destination kept the first attempt's copy, and once the retry flipped the
  slot, clients read it again.
- **The same applies to rows an earlier handoff away from the destination
  left behind** when its purge was cut short (`flintslotmoved` names that
  case: "a crash mid-purge leaves invisible orphans"). They are invisible
  only until the slot comes back.

## Measured, 2026-12-10

On two standalone seats (`--engine rocks`), release `flint-server` of `b0296`
(before the fix), a slot of 400,000 keys: the first `FLINTMIGRATEIN`, with
its source killed 0.4 s in, answered `ERR migrate source closed` and left
**170,040** of the slot's rows on the destination. The source restarted,
`DEL {mover}:key000000` answered `1`, and the retry answered
`MIGRATEIN-OK 399999 cutover`; the source then answered `MOVED`, and the
destination answered **`val-000000`** for the deleted key.

`tools/slot_move_retry_drill.sh` (60,000 keys, the copy paced to 1 MB/s so
the kill lands in it on any box), the same binary: attempt 1 left 28,340
rows, the retry completed, and the drill failed with `key000000, deleted on
the source before the retry, reads 'val-000000' on the destination after it`.

## The fix

**The destination empties the slot once the source has accepted the copy,
before the first row**: `migrate_in` runs `purge_slot_rows` when
`MIGRATEOUT-OK` arrives, for a cutover only, and logs how many rows it
removed. After a cutover the slot holds what the source held and nothing
else, so nothing that was there before the copy belongs in it.

- **Not before the source accepts:** a source that refuses (it has moved the
  slot already, or cannot read its migration record) must leave the
  destination's rows alone.
- **Not for a data-ship** (`FLINTMIGRATEIN` without a self address), which
  claims nothing.
- **The deletes ride the WAL** ahead of the copied rows, so the destination's
  replicas drop the leftovers too.

**Measured after the fix,** the same drill: `removed 28340 rows left from an
earlier import before pulling from 127.0.0.1:6648 (BUG-0296)`; the retry
completed, `key000000` stayed deleted, and the destination held 59,999 keys,
as the source did. `slot_cutover`, `slot_cutover_recovery`, `slot_migrate`,
`migrate_slots`, `slot_map` and `rebalance_execute` pass unchanged.

## What it does not do

- **It does not clear the leftovers when no retry comes.** Rows from an
  attempt that is never retried stay on the destination, invisible (the slot
  is not its) and counted in its `DBSIZE`, until the slot is moved there or a
  purge reaches them.
- **The purge is a scan and a delete per row** (`purge_slot_rows`, as the
  source's purge after a handoff), paid before the copy starts. On an empty
  slot, which is every first attempt, it costs one empty scan per column
  family.
