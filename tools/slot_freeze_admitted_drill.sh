#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# ADR-0066: a slot freeze waits for the writes it has already admitted.
# The slot gate runs when a write is admitted, and the write commits later. A
# write admitted before FLINTSLOTFREEZE and committed after the destination
# read the source's position could miss the drain: the destination flipped
# the slot, the source purged it, and the write landed afterwards, answered
# +OK and on neither seat's copy of the slot (BUG-0297's remaining gap).
#
# FLINT_TEST_HOLD_ADMITTED_MS holds one write to `{held}:hold` between its
# admission and its commit, so the freeze lands inside that window every time.
# Asserts, on two standalone seats:
#   1. held 800 ms (inside the freeze's 2 s bound): the move completes with
#      MIGRATEIN-OK ... cutover, the held write is answered +OK, and it is on
#      the destination;
#   2. held 3000 ms (past the bound): the freeze refuses, the move fails, the
#      held write is answered +OK and is on the source, and the source has no
#      migration record left for the slot.
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-freezeadm- 6655 6656
fleet_guard
fleet_kill server; sleep 0.4
B=./target/release/flint-server
S=6655; D=6656
R=$(mktemp -d $FLINT_DRILL_ROOT/flint-freezeadm-d.XXXXXX)
SPID=; DPID=
cleanup() { kill -9 $SPID $DPID 2>/dev/null; fleet_kill server; rm -rf "$R"; }
trap cleanup EXIT
[ -x "$B" ] || { echo "FAIL: $B not built (cargo build --release --features flint-server/rocks)"; exit 1; }

ready() { for _ in $(seq 1 300); do [ "$(valkey-cli -p "$1" EXISTS nokey 2>/dev/null)" = "0" ] && return 0; sleep 0.1; done; return 1; }
start() { # start <hold_ms> <dir-tag>
  kill -9 $SPID $DPID 2>/dev/null; fleet_kill server; sleep 0.4
  FLINT_TEST_HOLD_ADMITTED_MS=$1 $B --port $S --engine rocks --data-dir "$R/s$2" 2>"$R/s$2.log" & SPID=$!
  $B --port $D --engine rocks --data-dir "$R/d$2" 2>"$R/d$2.log" & DPID=$!
  ready $S && ready $D || { echo "FAIL: the seats did not start"; exit 1; }
}

cat >"$R/held.py" <<'EOF'
import socket, sys, threading, time
S, D, EXPECT = int(sys.argv[1]), int(sys.argv[2]), sys.argv[3]

def crc16(d):
    x = 0
    for b in d:
        x ^= b << 8
        for _ in range(8):
            x = ((x << 1) ^ 0x1021) & 0xffff if x & 0x8000 else (x << 1) & 0xffff
    return x

def enc(*a):
    o = b"*%d\r\n" % len(a)
    for x in a:
        x = x if isinstance(x, bytes) else str(x).encode()
        o += b"$%d\r\n%s\r\n" % (len(x), x)
    return o

def call(port, *a):
    s = socket.create_connection(("127.0.0.1", port), timeout=60)
    s.sendall(enc(*a)); f = s.makefile("rb")
    def one():
        r = f.readline().rstrip(b"\r\n")
        if r[:1] == b"$":
            n = int(r[1:]); return f.read(n + 2)[:-2] if n >= 0 else b"(nil)"
        if r[:1] == b"*":
            return b"\n".join(one() for _ in range(max(int(r[1:]), 0)))
        return r
    r = one(); s.close(); return r.decode(errors="replace")

slot = crc16(b"held") % 16384
s = socket.create_connection(("127.0.0.1", S)); f = s.makefile("rb")
s.sendall(b"".join(enc(b"SET", b"{held}:seed%d" % i, b"x" * 100) for i in range(2000)))
for _ in range(2000): f.readline()
s.close()

held = {}
def writer():
    held["reply"] = call(S, b"SET", b"{held}:hold", b"v")
t = threading.Thread(target=writer, daemon=True); t.start()
time.sleep(0.15)  # admitted, and now held
move = call(D, b"FLINTMIGRATEIN", b"127.0.0.1:%d" % S, str(slot), b"127.0.0.1:%d" % D)
t.join(10)
reply = held.get("reply")
print(f"  move of slot {slot}: {move}")
print(f"  held write answered: {reply}")
if reply != "+OK":
    print("FAIL: the held write was not answered +OK"); sys.exit(1)
if EXPECT == "moved":
    if "MIGRATEIN-OK" not in move or "cutover" not in move:
        print(f"FAIL: the move did not complete: {move}"); sys.exit(1)
    got = call(D, b"GET", b"{held}:hold")
    if got != "v":
        print(f"FAIL (ADR-0066): the write admitted before the freeze was answered +OK and is not on the destination (GET: {got})"); sys.exit(1)
    print("  the held write is on the destination")
else:
    if "not frozen" not in move:
        print(f"FAIL: expected the freeze to refuse past its bound, got: {move}"); sys.exit(1)
    got = call(S, b"GET", b"{held}:hold")
    if got != "v":
        print(f"FAIL: after a refused freeze the held write is not on the source (GET: {got})"); sys.exit(1)
    recs = call(S, b"FLINTMIGRATIONS")
    if str(slot) in recs.split():
        print(f"FAIL: the source kept a migration record for slot {slot}: {recs}"); sys.exit(1)
    print("  the held write is on the source, and the slot is not frozen")
EOF

echo "== a write held 800 ms between admission and commit, with a freeze inside that window"
start 800 a
python3 -I "$R/held.py" $S $D moved || exit 1

echo "== a write held 3000 ms, past the freeze's 2 s bound"
start 3000 b
python3 -I "$R/held.py" $S $D refused || exit 1
grep -q 'freeze: writes admitted before it were still running' "$R/sb.log" \
  || { echo "FAIL: the source did not log the refused freeze"; exit 1; }

echo "PASS: a slot freeze waits for the writes it admitted before it, and"
echo "      refuses and leaves the slot unfrozen when one outlasts its bound (ADR-0066)."
