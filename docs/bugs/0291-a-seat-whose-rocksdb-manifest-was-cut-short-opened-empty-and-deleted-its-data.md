# BUG-0291: a seat whose RocksDB MANIFEST was cut short opened empty and deleted its data (FIXED)

**Status:** **FIXED 2026-11-19** (option A below; B is still open). Found by the error-handling review's area L
question, "Opening a data directory that is corrupt, half written, or from a
newer format: does the node refuse with a clear message?"
(`docs/error-handling-review.md`), and measured on a release binary of
branch `b0290` (public main `702bfdd3` plus BUG-0288 to BUG-0290). Two fixes
were proposed; A was built under the standing rule that a decision not taken
in about 20 minutes goes to the recommended default.
**Severity:** high. Every acknowledged write in the store is lost for good,
the seat serves an empty database as if it were its own, and it claims its
role again at epoch (0,1), so its fence measures against nothing (the shape of
BUG-0286). A replica that re-seeds from it would lose its copy too (not
measured). It needs the MANIFEST to lose synced records: RocksDB syncs every
version edit, so a crash does not do it, damage does (a bad sector, a bad
copy, a restore that cut the file short).
**Area:** `flint-server` (startup); RocksDB's open in `flint-storage` is unchanged.

## What happens

- **RocksDB reads a MANIFEST cut short as one that ends there.** The
  versions recorded before the cut open cleanly, and the SSTs added after it
  are referenced by nothing.
- **A read-write open then deletes what nothing references.** RocksDB purges
  files it takes for obsolete as it opens, so the SSTs that held the data are
  gone from the directory.
- **Flint found no role row, and took that for a new node.** The role row
  lived in one of those SSTs. Startup claimed master, or whatever its flags
  named, at epoch (0,1), as it does on a first start.

## Measured, 2026-11-19

Release `flint-server` of `b0290`, `--engine rocks`. One seat taken to epoch
(0,7) (`FLINTDEMOTE 0 5`, `FLINTPROMOTE 0 7`), 2,000 keys written, killed and
started again so recovery flushed everything to one SST, killed again. The
MANIFEST, 249 bytes, truncated to 124. Started again:

| | before | after |
|---|---|---|
| `FLINTINFO` | `role:master role_epoch:(0,7) latest_seq:2006` | `role:master role_epoch:(0,1) latest_seq:2` |
| `DBSIZE` | 2000 | 0 |
| files | `000008.sst 000009.log … MANIFEST-000010` | `000013.log … MANIFEST-000014`: **`000008.sst` deleted** |
| log | | `booting as MASTER from durable role`, nothing about the loss |

The same run with other damage, for comparison: `CURRENT` removed, `CURRENT`
emptied, or the SST cut to half each refused to start with RocksDB's message
(`rocksdb open: Corruption: …`, status 1).

## The fix

**A. Check before opening for writing (built).** Open the store
read-only first, which deletes nothing, and read the role row checked
(BUG-0286). A directory RocksDB has already initialised (`CURRENT` present)
whose role row is absent is refused (one that cannot be read or decoded is
refused by BUG-0286's check): nothing is opened for writing, the SSTs stay on disk for recovery by hand, and the log
says so. Every store that has started once holds a role row: the first start
writes it. It catches this case and any damage that loses the role row's SST.
It costs one more open at each start, which replays the WAL a second time.
It is `refuse_a_store_that_lost_its_role`, run right after BUG-0279's
check, before anything opens the directory: `the store at <dir> has been
opened before but holds no role row: its MANIFEST may have lost records, and
opening it for writing would delete the data files it no longer lists.
Nothing was opened for writing; … (BUG-0291)`. A role row that cannot be read
is left to BUG-0286's check after the open, and a store the read-only open
cannot read at all to RocksDB's own refusal.

**Measured after the fix** on the run above: the seat refused to start,
status 1, naming BUG-0291, and `000008.sst` was still on disk; the control
restart before the cut came back at `(0,7)` with 2,000 keys. Held by
`tools/engine_read_fault_drill.sh`, whose last step is this run with the
seat given a stale `--replica-of`: it refuses, and keeps every SST. On the
binary before the fix that step fails: `FAIL (BUG-0291): the seat started on a
store that lost its MANIFEST's records: … role_epoch:(0,1), SSTs left: 0 of 1`.

**B. A durable floor beside the store (proposed, not built).** After each WAL sync that
succeeds, the WAL fsync thread records the store's `latest_seq` in a small
file next to the data, synced. At start, a read-only open whose `latest_seq`
is below that floor has lost data it had made durable, and is refused. It
catches a loss that keeps the role row's SST and drops others. It is a new
file in the data directory: checkpoints, full syncs and restores must carry
or reset it, and a seat's write path pays one more small fsync each tick.

## What it does not do

- **A MANIFEST that loses records but keeps the role row's SST** is not
  caught: A sees the role row and lets the open go on, and RocksDB deletes
  the other SSTs it no longer lists. B would catch it.
- **A restored store is not refused** (found by the EC2 gate of 2026-12-10,
  where `backup_drill` and `restore_cut_drill` failed: `flint-backup restore`
  scrubs the role row on purpose, ADR-0011 D4, and A refused the restored
  store). Restore now leaves a file, `FLINT-RESTORED`, beside each pair's
  store (`manifest::RESTORED_MARKER`), synced before it reports success. A
  role-less store carrying it starts; the seat flushes its first role row and
  then removes the file, so from its second start a restored seat is checked
  like any other. The file lives outside the store, so a MANIFEST that lost
  records cannot forge it. Held by `backup_drill` (the marker is on both
  restored pairs, and gone once pair 0 has booted) and by
  `a_restored_store_starts_and_one_that_lost_its_role_does_not`.
- **A seat whose first start was cut short** before it wrote its role row
  has a `CURRENT` and no role row, and is now refused too; the message says
  to remove the directory if the seat never served.
- **A data directory from a newer format** cannot be told apart: Flint
  records no format version of its own. Unchanged; noted in the review map.
