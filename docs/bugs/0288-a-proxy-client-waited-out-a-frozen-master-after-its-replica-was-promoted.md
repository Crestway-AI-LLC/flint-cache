# BUG-0288: a proxy client waited out a frozen master after its replica was promoted (FIXED)

**Status:** **FIXED 2026-11-13.** Found by the error-handling review's area F
question, "Which backend errors are retried, how often, and is a
non-idempotent write ever retried after it may have applied?"
(`docs/error-handling-review.md`), and measured on release binaries of public
main `702bfdd3`.
**Severity:** medium. Through a failover of a master that froze rather than
died, every client of the proxy waited for as long as the freeze lasted, or
was answered an error, though the controller had promoted the replica within
seconds. `docs/slo.md` says a proxy client "typically sees no error at all,
only one slow write, because the proxy chases the promotion and retries
underneath". No write was lost or applied twice.
**Area:** `flint-proxy` (`apool::dial`).

## What happens

- **The proxy's budgets start after the dial.** A command waits
  `BACKEND_TIMEOUT` (5 s) for its reply, and `forward` retries within
  `RETRY_BUDGET` (10 s). Both assume a connection. Making one,
  `apool::dial`, is a TCP connect and then two request-reply exchanges,
  `HELLO 3` and `FLINTNS`, and none of the three had a budget.
- **A frozen master answers the TCP handshake.** Its kernel accepts the
  connection whether the process runs or not: a stalled disk, a paused VM,
  CPU starvation, or `SIGSTOP`. So a dial to it waited, inside the handshake,
  for as long as the freeze lasted.
- **Every retry dials.** A command that times out on a live connection
  retires it (its reply could arrive late and be handed to the next caller),
  and the retry dials again. A worker with no connection to the node yet
  dials first. Either way the request sat in a dial, `forward` never saw an
  error, and so it never rediscovered the pair's new master.

## Measured, 2026-11-13

Release binaries of `702bfdd3`. A controller-managed pair
(`--slow-promote-ms 2000`, as `controller_slow_master_drill.sh` runs it) with
a proxy in front; `SET c 0` through the proxy; the master `SIGSTOP`ped for 40
s with one `INCR c` sent through the proxy at once:

| | replica promoted | client answered | counter on the new master |
|---|---|---|---|
| `702bfdd3` | t+7.0 s | t+13.0 s: `ERR backend unavailable (failover did not settle)` | 0 |
| the fix, twice | t+7.0 s, t+7.1 s | t+7.8 s: `1`, both times | 1 |

At t+13 the controller had killed the frozen node to respawn it as a
replica, which closed the dial; by then the 10 s retry budget had run out.
Instrumented (a timestamp at each step, not committed): the client's command
reached `forward` 65 ms into the freeze, and the reply budget started only when
the freeze ended.

A single node with no controller, frozen 6 to 30 s: the client was answered
when it thawed, with the write applied once. The proxy did not apply it twice;
it only waited.

## The fix

**A dial gets the same budget as a command:** `apool::dial` runs the connect
and the handshake under `BACKEND_TIMEOUT`, and a dial that runs out is an error
(`backend <addr> did not complete its connection handshake within 5s`), which
`forward` handles like any backend failure: it rediscovers the pair's master
and retries within its budget. The unit test
`a_dial_to_a_backend_that_never_answers_fails_within_the_budget` holds it
against a listener that accepts and never answers.

**Measured after the fix** by `tools/proxy_frozen_master_drill.sh` (CORE,
ports 6619-6621), the measurement above as a drill with a 30 s freeze: the
replica was promoted at t+7.2 s, the client answered `1` at t+7.8 s, and the
counter on the new master was 1. The same drill on `702bfdd3`'s proxy: `FAIL
(BUG-0288): the client was answered 'ERR backend unavailable (failover did not
settle)' at t+13.0s, though the replica was promoted at t+7.1s`.

**What a client sees changes when nothing promotes.** A single node frozen 15 s
with no controller now answers `ERR no reachable master for this slot` at
10.5 s, the retry budget, with the write not applied, where it answered when
the node thawed. That is the budget `BACKEND_TIMEOUT`'s own comment states:
"a client waiting on GET wants to fail over, not to wait".

## What it does not do

- **A write staged on a live connection before the freeze can still apply on
  the old master after the thaw.** The proxy retires that connection at 5 s,
  but the command is already in the frozen node's receive buffer, and the
  node may read it when it thaws. If the node has not fenced itself by then
  (its lease, ADR-0018), the write lands there as well as, through the retry,
  on the new master. Not measured: in the runs above the controller killed
  the frozen node before it thawed.
- **The proxy's other dials are unchanged, and were bounded already where a
  frozen node could hold them:** `discover_master` bounds its connect and its
  read by `DISCOVER_BUDGET` (800 ms), and a co-processor call sets its read and
  write deadlines before its first exchange. Their TCP connects are bounded
  only by the operating system, which a frozen node answers at once and a
  black-holed address does not.
