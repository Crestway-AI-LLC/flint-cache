# BUG-0293: an accept loop out of file descriptors spun a core and said nothing (OPEN)

**Status:** **OPEN, fix built, Linux measurement pending.** Found by the
error-handling review's area N sweep of long-lived loops
(`docs/error-handling-review.md`), 2026-12-10.
**Severity:** medium (to be confirmed on Linux). A seat, proxy or control-plane
seat that ran out of file descriptors kept its accept loop calling `accept`
with no pause and no log line, while new clients waited unanswered in the
backlog. A seat's descriptors are its connections plus RocksDB's open files,
so a large store with the default limit of 1,024 reaches it before the
connection cap (2,048), and the cap's `THROTTLED` answer is never sent.
**Area:** every daemon's accept loop: `flint-server` (serving and loading),
`flint-proxy`, `flint-controlplane` (client listener, Raft listener and the
single-seat listener), `flint-backup`'s proof listener, `flint-exporter`,
`flint-vec`.

## What happens

- **Each loop answered a failed accept with `continue`** (`let Ok(s) = s else
  { continue }`, or `.flatten()`).
- **On Linux, `accept` fails with `EMFILE` before it takes a connection off
  the queue.** The listener stays readable, the next `accept` fails at once,
  and the loop runs flat out until a descriptor is freed.
- **Nothing logged it,** so the only sign was a seat at 100% of one core with
  clients timing out.

## Measured

- **macOS, 2026-12-10,** release `flint-server` of `b0291` (before the fix),
  `--engine mem`, started with `ulimit -n 64`, 120 clients connected and held:
  60 answered `PING`, 60 waited, and the seat used **0%** CPU and logged
  nothing. macOS's `accept` does not fail that way, so this measures only the
  silence.
- **Linux:** pending, `tools/accept_exhaustion_drill.sh` on the verify box,
  against the binary before and after the fix.

## The fix

**`flint_log::AcceptFailures`:** each loop reports a failed accept and waits
what it answers before the next: 5 ms after one failure, doubling to 1 s while
they last. The first failure of a run is logged with its error, then one line
every 10 s counts the failures since; the first success after a run says that
accepting resumed. All nine loops use it.

## What it does not do

- **It does not free a descriptor.** New clients still wait until one is
  free; what changes is that the process does not burn a core meanwhile, and
  the log says why clients wait. Raising the limit is the operator's
  remedy, and the log line is what tells them to.
- **No counter yet:** the failure is a log line, not a `FLINTINFO` field.
