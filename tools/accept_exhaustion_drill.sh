#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0293: an accept loop that met a failed accept called it again at once.
# On Linux, accept fails with EMFILE when the process is out of descriptors
# and leaves the connection queued, so the listener stays readable and the
# loop spun a core for as long as the shortage lasted, logging nothing, while
# new clients waited unanswered. Every daemon's accept loop had that shape.
#
# Asserts, on one seat started with 64 descriptors:
#   - the control: idle, the seat uses next to no CPU
#   - with 120 clients connected (more than it can hold), it still uses next
#     to no CPU, and its log says accepting failed, naming BUG-0293
#   - once the clients leave, it answers again, and its log says so
#
# Linux only: macOS's accept does not fail that way (measured 2026-12-10: no
# spin, no error, before the fix). Elsewhere it prints SKIP, which
# FLINT_GATE_STRICT=1 turns into a FAIL; the gate runs on Linux.
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-accept- 6647
if [ "$(uname -s)" != Linux ]; then
  echo "SKIP: accept_exhaustion_drill needs Linux (/proc, and accept failing with EMFILE)"
  exit 0
fi
fleet_guard
fleet_kill server; sleep 0.4
B=./target/release/flint-server
P=6647
D=$(mktemp -d $FLINT_DRILL_ROOT/flint-accept-d.XXXXXX)
HOLDER=
cleanup() {
  [ -n "$HOLDER" ] && kill "$HOLDER" 2>/dev/null
  fleet_kill server
  rm -rf "$D"
}
trap cleanup EXIT
[ -x "$B" ] || { echo "FAIL: $B not built (cargo build --release --features flint-server/rocks)"; exit 1; }

# CPU ticks (user + system, in clock ticks) a process has used.
ticks() { awk '{print $14 + $15}' "/proc/$1/stat"; }
HZ=$(getconf CLK_TCK)
# Ticks used over three seconds; a core spun flat out is 3 x HZ.
used_over_3s() { local a b; a=$(ticks "$1"); sleep 3; b=$(ticks "$1"); echo $((b - a)); }
# A tenth of a core over the window.
LIMIT=$((3 * HZ / 10))

( ulimit -n 64; exec $B --engine mem --port $P ) >"$D/s.log" 2>&1 &
SEAT=$!
fleet_wait_listen $P; fleet_wait_ping $P

echo "== the control: idle"
idle=$(used_over_3s $SEAT)
echo "  idle: $idle ticks in 3 s (HZ $HZ)"
[ "$idle" -le "$LIMIT" ] || { echo "FAIL: the idle seat used $idle ticks in 3 s; the measurement cannot tell a spin apart"; exit 1; }

echo "== 120 clients against 64 descriptors"
python3 -I - "$P" "$D/held" <<'PY' &
import socket, sys, time
port, out = int(sys.argv[1]), sys.argv[2]
held = []
for _ in range(120):
    s = socket.socket(); s.settimeout(2)
    s.connect(("127.0.0.1", port)); held.append(s)
open(out, "w").write(str(len(held)))
time.sleep(60)
PY
HOLDER=$!
for _ in $(seq 1 50); do [ -s "$D/held" ] && break; sleep 0.1; done
[ -s "$D/held" ] || { echo "FAIL: the clients did not connect"; exit 1; }
sleep 1
busy=$(used_over_3s $SEAT)
echo "  $(cat "$D/held") clients connected: the seat used $busy ticks in 3 s"
if [ "$busy" -gt "$LIMIT" ]; then
  echo "FAIL (BUG-0293): out of descriptors, the seat used $busy ticks in 3 s (a spun core is $((3 * HZ)))"
  exit 1
fi
grep -q 'accepting a connection failed.*BUG-0293' "$D/s.log" || {
  echo "FAIL: out of descriptors, the log does not say accepting failed:"; tail -3 "$D/s.log"; exit 1; }
echo "  log: $(grep -m1 'accepting a connection failed' "$D/s.log" | cut -c1-110)"

echo "== the clients leave"
kill $HOLDER; wait $HOLDER 2>/dev/null; HOLDER=
ok=
for _ in $(seq 1 30); do
  valkey-cli -p $P PING 2>/dev/null | grep -q PONG && { ok=1; break; }
  sleep 0.2
done
[ -n "$ok" ] || { echo "FAIL: the seat did not answer once descriptors were free"; exit 1; }
grep -q 'accepting connections again' "$D/s.log" || {
  echo "FAIL: the log does not say accepting resumed:"; tail -3 "$D/s.log"; exit 1; }
echo "  PONG; log: $(grep -m1 'accepting connections again' "$D/s.log" | cut -c1-90)"

echo "PASS: out of descriptors, a seat waits between failed accepts instead of"
echo "      spinning, says so, and answers again once they are free (BUG-0293)."
