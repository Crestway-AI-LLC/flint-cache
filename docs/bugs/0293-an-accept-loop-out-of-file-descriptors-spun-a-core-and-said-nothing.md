# BUG-0293: an accept loop out of file descriptors spun a core and said nothing (FIXED)

**Status:** **FIXED 2026-12-10.** Found by the error-handling review's area N
sweep of long-lived loops (`docs/error-handling-review.md`), and measured on
Linux (AL2023 x86_64, c7i.xlarge), 2026-12-10.
**Severity:** medium. A seat, proxy or control-plane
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
- **Linux, 2026-12-10,** `tools/accept_exhaustion_drill.sh` on a verify box
  (AL2023 x86_64), the same seat and 120 clients, with `main.rs` before the
  fix: idle, 0 CPU ticks in 3 s; out of descriptors, **300 ticks in 3 s at
  HZ 100, one core flat out**, and nothing in the log.

## The fix

**`flint_log::AcceptFailures`:** each loop reports a failed accept and waits
what it answers before the next: 5 ms after one failure, doubling to 1 s while
they last. The first failure of a run is logged with its error, then one line
every 10 s counts the failures since; the first success after a run says that
accepting resumed. All nine loops use it.

**Measured after the fix,** the same drill on the same box: out of
descriptors, **1 tick in 3 s**; the log said `accepting a connection failed:
Too many open files (os error 24); waiting before the next accept`; with the
clients gone the seat answered `PONG` and logged `accepting connections again
after 11 failures (BUG-0293)`.

## What it does not do

- **It does not free a descriptor.** New clients still wait until one is
  free; what changes is that the process does not burn a core meanwhile, and
  the log says why clients wait. Raising the limit is the operator's
  remedy, and the log line is what tells them to.
- **No counter yet:** the failure is a log line, not a `FLINTINFO` field.
