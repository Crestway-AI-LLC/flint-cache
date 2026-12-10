# BUG-0295: an evicted key written again was dropped by every later compaction (FIXED)

**Status:** **FIXED 2026-12-10.** Found by the error-handling review's area A
question on eviction (`docs/error-handling-review.md`), by reading the mark
set's life, then measured.
**Severity:** high for a namespace declared evictable (`--evictable-ns`),
none for any other. In an evictable namespace, once eviction had dropped a
key, every value later written to that key was acknowledged and then dropped
by the next compaction that rewrote the row, for as long as the seat ran.
Eviction is allowed to drop cold data; it is not meant to drop a value the
client has just written, again and again. And over a seat's life eviction
could mark at most `MAX_MARKS` (100,000) keys: after that, reclaim marked
nothing, and an evictable namespace under disk pressure stopped reclaiming.
**Area:** `flint-storage` (`eviction.rs`, `rocks.rs`'s `compact_ns`).

## What happens

- **Reclaim marks cold keys, and the compaction filter drops every marked
  row it rewrites** (`EvictionState::should_drop`).
- **Nothing removed a mark once it had been acted on.** `MAX_MARKS`'s own
  documentation says the cycle is "mark up to this many, let compaction drop
  them, clear, go again", but only a change of `--evictable-ns` cleared the
  set. So a mark outlived the row it named:
  - **the key's next value**, written by a client after the eviction, was
    dropped by the next compaction too, forced or background;
  - **the set only grew** until `MAX_MARKS`, after which `mark` refused every
    new key (`overflow` in FLINTINFO's `evict:` line) and reclaim freed
    nothing more;
  - **the small-batch floor stopped binding:** `should_force_pass` asks for
    enough marks to be worth a full pass, and after the first pass there
    always were, so a full rewrite of the namespace was forced every cooldown
    interval whatever was newly marked.
- **A restart cleared it,** since the marks are in memory.

## Measured, 2026-12-10

- **Unit, real RocksDB** (`a_mark_is_spent_by_the_compaction_that_acts_on_it`,
  before the fix): a key marked and compacted was dropped (the positive
  control); `marked()` was still 1 after the pass; written again as `v2` and
  compacted again, `GET` answered nil.
- **Server, `evictable_pressure_drill.sh`** on a 512 MB disk image, before the
  fix: reclaim engaged after 4,000 cache keys, marked 4,000 and dropped 3,500,
  and all 200 durable keys survived. Then the pressure was removed, 50 of the
  evicted keys were written again and `FLINTCOMPACT cache` run: **all 50 were
  dropped**, and `marked_now` was still 4,000.

## The fix

**`compact_ns` forgets the namespace's marks when it returns**
(`EvictionState::forget_marks_in`): every row of the namespace has been
through the compaction filter by then, so its marks have been acted on. The
reclaim loop's forced pass and `FLINTCOMPACT` both go through `compact_ns`.
A mark taken while the pass ran is forgotten with the rest; losing a mark
costs a cold key's residency until the policy offers it again.

**Measured after the fix:** the unit test passes (the mark set is empty after
the pass, `v2` survives, and after a spent batch of `MAX_MARKS` there is room
for the next mark); the drill's new step passes, `every key written again
survived the compaction; marked_now=0`, with the earlier steps unchanged.

## What it does not do

- **A key written between its mark and the pass that acts on it** is still
  dropped by that pass. That window is the design's: it lasts from one disk
  sample to its forced pass, or to the background compaction that rewrites
  the row when the floors defer the pass.
- **A background compaction does not forget marks,** since it covers only
  part of the namespace; the next forced pass or `FLINTCOMPACT` does.
