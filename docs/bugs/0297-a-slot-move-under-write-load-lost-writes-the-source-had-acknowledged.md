# BUG-0297: a slot move under write load lost writes the source had acknowledged (FIXED)

**Status:** **FIXED 2026-12-19.** Found by the error-handling review's area I
question "can `purge_slot_rows` run after a copy that did not complete?"
(`docs/error-handling-review.md`), then measured.
**Severity:** critical where slots move while clients write to them
(rebalancing, `flint-ctl migrate-slots`, a tenant move). Writes the source
answered `+OK` for were missing from the destination after the cutover, and
the source purged its copy, so they were gone from both, with nothing to say
so. A move with no writes to the slot during it lost nothing.
**Area:** `flint-server`'s `migrate.rs` (`migrate_in`, the destination side
of a cutover).

## What happens

- **The source streams the slot:** every row at its snapshot, then the
  slot's writes after it, with a `CAUGHTUP <cursor> <head>` frame after each
  pass over its log. `cursor >= head` means "caught up to my position when I
  sent this frame".
- **On the first caught-up frame, the destination freezes the source**
  (`FLINTSLOTFREEZE`: writes to the slot answer `-TRYAGAIN`), then drains
  what is left and flips the slot on the next caught-up frame.
- **That next frame was usually sent before the freeze.** The source sends
  a frame every pass, about every 20 ms when idle and after each batch under
  load, and the destination reads them later. While the freeze was in flight,
  the stream already held frames saying "caught up", each to a position
  before writes the source then accepted. The destination took the first of
  them as the end of the drain, flipped the slot, and told the source
  `FLINTSLOTMOVED`; the source purged the slot, including the writes still
  queued behind that frame.

## Measured, 2026-12-19

On two standalone seats (`--engine rocks`), release `flint-server` of
`b0297` (before the fix): 20 slot moves, each seeded with 5,000 keys, while
8 writers added new keys to the slot and kept every key the source answered
`+OK` for. After each `MIGRATEIN-OK ... cutover`, every acknowledged key was
looked up on the destination. **104,492 of 11,748,244 acknowledged writes
were missing**, with losses in 15 of the 20 moves (up to 11,855 in one); the
missing keys of a writer were consecutive, as a cut-off tail is.

`tools/slot_move_acked_writes_drill.sh` (6 moves, 6 writers), the same
binary: all 6 moves lost writes (22 to 677 each) and the drill failed with
`6 of 6 moves lost writes the source had acknowledged`.

## The fix

**The drain ends at the source's position read after the freeze.** Once
`FLINTSLOTFREEZE` answers, `migrate_in` asks the source for its
`latest_seq` (`FLINTINFO`, retried as the other control calls are) and flips
the slot only on a caught-up frame whose cursor is at or past it. Every write
the source accepted before the freeze is at or below that position, so it is
in the stream before such a frame. If the source cannot be asked, the move
rolls back and unfreezes the source, as a failed freeze does.

`FLINTINFO` already carries `latest_seq` in every release, so a new
destination drains correctly from an old source.

**Measured after the fix,** the same 20 moves: **0 of 9,751,846**
acknowledged writes missing. The drill passes, 6 of 6 moves with nothing
missing. `slot_cutover`, `slot_cutover_recovery`, `slot_migrate`,
`migrate_slots`, `slot_map`, `rebalance_execute` and `slot_move_retry` pass
unchanged.

## What it does not do

- **A write admitted before the freeze but applied after the position is
  read is not covered.** The slot gate runs when a write is admitted, and
  the write commits after it, possibly after waiting for a write permit. A
  write that passed the gate before the freeze and commits after the
  destination read the source's position is above that position, and the
  drain may end without it. Not observed: the drill, the 20-move probe, and
  on 2026-12-20 100 more moves with pipelined writers and with writers held
  by the soft lag cap (about 29.8 million acknowledged writes) lost nothing.
  **Closed 2026-12-20 by
  [ADR-0066](../adr/0066-a-slot-freeze-waits-for-writes-already-admitted.md):**
  the freeze waits up to 2 s for the writes it has already admitted, and
  refuses (the move fails and nothing is handed over) if one takes longer.
  `tools/slot_freeze_admitted_drill.sh` holds a write between its admission
  and its commit to put a freeze inside that window every time.
