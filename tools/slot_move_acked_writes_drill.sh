#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0297: a slot move under write load lost writes the source had
# acknowledged. After freezing the source, the destination ended its drain at
# the first CAUGHTUP frame it read, but the frames still queued on the stream
# were sent before the freeze, and each was "caught up" only to the source's
# position when it was sent. The writes behind it never reached the
# destination, and the source purged them at the handoff.
# Measured before the fix: 104,492 of 11,748,244 acknowledged writes missing
# from the destination over 20 moves, with losses in 15 of the 20.
#
# Asserts, on two standalone seats: while writers keep writing new keys to a
# slot, the slot moves with MIGRATEIN-OK ... cutover, and every key the source
# answered +OK for is on the destination afterwards. Several moves, because
# one can miss the window.
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-ackedmove- 6651 6652
fleet_guard
fleet_kill server; sleep 0.4
B=./target/release/flint-server
S=6651; D=6652
R=$(mktemp -d $FLINT_DRILL_ROOT/flint-ackedmove-d.XXXXXX)
SPID=; DPID=
cleanup() { kill -9 $SPID $DPID 2>/dev/null; fleet_kill server; rm -rf "$R"; }
trap cleanup EXIT
[ -x "$B" ] || { echo "FAIL: $B not built (cargo build --release --features flint-server/rocks)"; exit 1; }
ROUNDS=${ROUNDS:-6}

ready() { for _ in $(seq 1 300); do [ "$(valkey-cli -p "$1" EXISTS nokey 2>/dev/null)" = "0" ] && return 0; sleep 0.1; done; return 1; }
$B --port $S --engine rocks --data-dir "$R/s" 2>"$R/s.log" & SPID=$!
$B --port $D --engine rocks --data-dir "$R/d" 2>"$R/d.log" & DPID=$!
ready $S && ready $D || { echo "FAIL: the seats did not start"; exit 1; }

echo "== $ROUNDS slot moves, each under 6 writers adding new keys to the slot"
cat >"$R/moves.py" <<'EOF'
import socket, sys, threading, time
S, D, ROUNDS, W = (int(a) for a in sys.argv[1:5])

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

def line(f):
    return f.readline().rstrip(b"\r\n")

def call(port, *a):
    s = socket.create_connection(("127.0.0.1", port), timeout=300)
    s.sendall(enc(*a)); r = line(s.makefile("rb")); s.close()
    return r.decode(errors="replace")

bad = 0
for rnd in range(ROUNDS):
    tag = b"acked%d" % rnd
    slot = crc16(tag) % 16384
    s = socket.create_connection(("127.0.0.1", S)); f = s.makefile("rb")
    s.sendall(b"".join(enc(b"SET", b"{%s}:seed%d" % (tag, i), b"x" * 100) for i in range(5000)))
    for _ in range(5000): line(f)
    s.close()
    acked = [[] for _ in range(W)]; stop = threading.Event()
    def writer(i):
        s = socket.create_connection(("127.0.0.1", S), timeout=30); f = s.makefile("rb"); n = 0
        while not stop.is_set():
            k = b"{%s}:w%d-%d" % (tag, i, n); n += 1
            s.sendall(enc(b"SET", k, b"v"))
            r = line(f)
            if r == b"+OK": acked[i].append(k)
            elif r.startswith(b"-MOVED"): break
            elif r.startswith(b"-TRYAGAIN"): time.sleep(0.001)
        s.close()
    ts = [threading.Thread(target=writer, args=(i,), daemon=True) for i in range(W)]
    for t in ts: t.start()
    time.sleep(0.3)
    r = call(D, b"FLINTMIGRATEIN", b"127.0.0.1:%d" % S, str(slot), b"127.0.0.1:%d" % D)
    stop.set()
    for t in ts: t.join()
    keys = [k for a in acked for k in a]
    if "MIGRATEIN-OK" not in r or "cutover" not in r:
        print(f"FAIL: move {rnd} (slot {slot}) did not complete: {r}"); sys.exit(1)
    s = socket.create_connection(("127.0.0.1", D)); f = s.makefile("rb"); lost = []
    for i in range(0, len(keys), 1000):
        chunk = keys[i:i + 1000]
        s.sendall(b"".join(enc(b"EXISTS", k) for k in chunk))
        lost += [k for k in chunk if line(f) != b":1"]
    s.close()
    print(f"  move {rnd} (slot {slot}): {r}; {len(keys)} writes acknowledged, {len(lost)} missing from the destination")
    if lost:
        print(f"    first missing: {[k.decode() for k in lost[:3]]}")
        bad += 1
if bad:
    print(f"FAIL (BUG-0297): {bad} of {ROUNDS} moves lost writes the source had acknowledged"); sys.exit(1)
EOF
python3 -I "$R/moves.py" $S $D "$ROUNDS" 6 || exit 1

echo "PASS: every write the source acknowledged during a slot move is on the"
echo "      destination after the cutover (BUG-0297)."
