# BUG-0291: a seat whose RocksDB MANIFEST was cut short opened empty and deleted its data (OPEN)

**Status:** **OPEN 2026-11-19.** Found by the error-handling review's area L
question, "Opening a data directory that is corrupt, half written, or from a
newer format: does the node refuse with a clear message?"
(`docs/error-handling-review.md`), and measured on a release binary of
branch `b0290` (public main `702bfdd3` plus BUG-0288 to BUG-0290). The fix
needs a decision: a startup check before the store is opened for writing, or
a durable floor kept beside it. Proposed below, not built.
**Severity:** high. Every acknowledged write in the store is lost for good,
the seat serves an empty database as if it were its own, and it claims its
role again at epoch (0,1), so its fence measures against nothing (the shape of
BUG-0286). A replica that re-seeds from it would lose its copy too (not
measured). It needs the MANIFEST to lose synced records: RocksDB syncs every
version edit, so a crash does not do it, damage does (a bad sector, a bad
copy, a restore that cut the file short).
**Area:** `flint-server` (startup) and `flint-storage` (`RocksKv::open`).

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

## Proposed fix (not built; for decision)

**A. Check before opening for writing (recommended now).** Open the store
read-only first, which deletes nothing, and read the role row checked
(BUG-0286). A directory RocksDB has already initialised (`CURRENT` present)
whose role row is absent, unreadable or undecodable is refused: nothing is
opened for writing, the SSTs stay on disk for recovery by hand, and the log
says so. Every store that has started once holds a role row: the first start
writes it. It catches this case and any damage that loses the role row's SST.
It costs one more open at each start, which replays the WAL a second time.

**B. A durable floor beside the store (complete).** After each WAL sync that
succeeds, the WAL fsync thread records the store's `latest_seq` in a small
file next to the data, synced. At start, a read-only open whose `latest_seq`
is below that floor has lost data it had made durable, and is refused. It
catches a loss that keeps the role row's SST and drops others. It is a new
file in the data directory: checkpoints, full syncs and restores must carry
or reset it, and a seat's write path pays one more small fsync each tick.

## What it does not do

- **A data directory from a newer format** cannot be told apart: Flint
  records no format version of its own. Unchanged; noted in the review map.
