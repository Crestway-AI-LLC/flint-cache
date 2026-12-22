#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0305: a pair of three failed over to a replica that was behind, and the
# acknowledged writes the other replica held were lost with the old master.
#
# Three seats: A the master, B behind a slow link, C keeping up. B comes before
# C in the inventory and by address, which is what used to pick it. Each time,
# writes are acknowledged until C holds them all and B holds few. Asserts:
#   - planned, and B is the only other member named: `flintctl failover`
#     refuses, and A is still the master
#   - planned, all three named: C is promoted and holds every write, and B
#     is told to follow it
#   - A killed under a controller: C is promoted and holds every write
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-fresh 6622 6623 6624 6625 6626
fleet_guard
BIN=./target/release
D=$FLINT_DRILL_ROOT/flint-fresh
A=6622; B=6623; C=6624; CP=6625; RELAY=6626
for b in flint-server flint-controlplane flint-controller flintctl; do
  [ -x "$BIN/$b" ] || { echo "FAIL: $BIN/$b not built (cargo build --release --features flint-server/rocks)"; exit 1; }
done
RPID=""; KPID=""
down() {
  [ -n "$KPID" ] && kill -9 "$KPID" 2>/dev/null; [ -n "$RPID" ] && kill -9 "$RPID" 2>/dev/null
  KPID=""; RPID=""
  fleet_kill server; fleet_kill controlplane
}
cleanup() { down; rm -rf "$D"; }
trap cleanup EXIT
down; sleep 0.3; rm -rf "$D"; mkdir -p "$D"

# The slow link: RELAY -> A, 200 KB/s from A to B.
cat > "$D/relay.py" <<'PY'
import socket, sys, threading, time
listen, to, rate = int(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3])
def pump(a, b, slow):
    try:
        while True:
            d = a.recv(8192)
            if not d: break
            b.sendall(d)
            if slow: time.sleep(len(d) / rate)
    except OSError: pass
    for x in (a, b):
        try: x.close()
        except OSError: pass
s = socket.socket(); s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.bind(("127.0.0.1", listen)); s.listen(16)
while True:
    c, _ = s.accept(); c.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 16384)
    u = socket.socket(); u.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 16384)
    try: u.connect(("127.0.0.1", to))
    except OSError: c.close(); continue
    for args in ((c, u, False), (u, c, True)):
        threading.Thread(target=pump, args=args, daemon=True).start()
PY
# load.py <port> <n>: SET k0..kn-1, print how many were acknowledged.
# load.py <port> <n> count: print how many of them the seat holds.
cat > "$D/load.py" <<'PY'
import socket, sys
port, n, count = int(sys.argv[1]), int(sys.argv[2]), len(sys.argv) > 3
s = socket.create_connection(("127.0.0.1", port), 10); s.settimeout(60); f = s.makefile("rb")
val, got, want = b"v" * 1000, 0, b":1" if count else b"+OK"
for i in range(0, n, 500):
    ks = [b"k%d" % k for k in range(i, min(i + 500, n))]
    s.sendall(b"".join((b"*2\r\n$6\r\nEXISTS\r\n$%d\r\n%s\r\n" % (len(k), k)) if count else
              (b"*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$1000\r\n%s\r\n" % (len(k), k, val)) for k in ks))
    got += sum(f.readline().strip() == want for _ in ks)
print(got)
PY

field() { valkey-cli -p "$1" FLINTINFO 2>/dev/null | tr -d '\r' | sed -n "s/^$2://p"; }
wait_field() { # wait_field <port> <field> <want> <what>: up to 20 s
  for _ in $(seq 1 200); do [ "$(field "$1" "$2")" = "$3" ] && return 0; sleep 0.1; done
  echo "FAIL: fixture — $4 (:$1 $2 is '$(field "$1" "$2")', want $3)"; tail -3 "$D"/*.log; exit 1
}
seat() { # seat <port> [upstream port]
  $BIN/flint-server --port "$1" --engine rocks --data-dir "$D/state/node-$1" \
    ${2:+--replica-of 127.0.0.1:$2} 2>>"$D/$1.log" &
}
inventory() { # inventory <file> <members>
  cat > "$1" <<INV
disposable on
statedir $D/state
bins $BIN
tls off
cp 127.0.0.1:$CP
pair $2
INV
}
N=20000
# up: the three seats, N writes acknowledged by A, all of them on C and few on B
up() {
  down; sleep 0.3; rm -rf "$D/state" "$D/cp"*; mkdir -p "$D/state/pids" "$D/state/logs"
  seat $A; fleet_wait_listen $A; wait_field $A role master "A never became master"
  python3 -I "$D/relay.py" $RELAY $A 200000 & RPID=$!
  fleet_wait_listen $RELAY
  seat $C $A; seat $B $RELAY
  wait_field $A live_replicas 2 "two live replicas"
  $BIN/flint-controlplane --port $CP --state "$D/cp" 2>>"$D/cp.log" &
  fleet_wait_listen $CP; fleet_wait_ping $CP
  cli_ok valkey-cli -p $CP CPADDPAIR 127.0.0.1:$A,127.0.0.1:$B,127.0.0.1:$C
}
load() {
  ACKED=$(python3 -I "$D/load.py" $A $N)
  [ "$ACKED" = "$N" ] || { echo "FAIL: fixture — $ACKED of $N writes acknowledged"; exit 1; }
  for _ in $(seq 1 200); do [ "$(valkey-cli -p $C DBSIZE)" = "$N" ] && break; sleep 0.1; done
  ONB=$(valkey-cli -p $B DBSIZE)
  [ "$(valkey-cli -p $C DBSIZE)" = "$N" ] && [ "$ONB" -lt $((N / 2)) ] \
    || { echo "FAIL: fixture — C holds $(valkey-cli -p $C DBSIZE) and B $ONB of $N; the link is not slow enough to show anything"; exit 1; }
  echo "  $N writes acknowledged: C holds all of them, B (slow link) $ONB"
}
promoted_c() { # promoted_c <how>
  for _ in $(seq 1 200); do
    [ "$(field $B role)" = master ] && { echo "FAIL (BUG-0305): $1 promoted B, which holds $(python3 -I "$D/load.py" $B $N count) of $N acknowledged writes"; exit 1; }
    [ "$(field $C role)" = master ] && break; sleep 0.1
  done
  [ "$(field $C role)" = master ] || { echo "FAIL: $1 promoted nobody"; tail -5 "$D"/*.log; exit 1; }
  HELD=$(python3 -I "$D/load.py" $C $N count)
  [ "$HELD" = "$N" ] || { echo "FAIL (BUG-0305): $1 lost $((N - HELD)) of $N acknowledged writes"; exit 1; }
  echo "  $1 promoted C, which holds all $HELD"
}

echo "== a planned failover whose only target is far behind"
up; load
inventory "$D/two.flint" "127.0.0.1:$A,127.0.0.1:$B"
if $BIN/flintctl -f "$D/two.flint" failover 127.0.0.1:$A > "$D/two.out" 2>&1; then
  echo "FAIL (BUG-0305): it handed over to B, which holds $(python3 -I "$D/load.py" $B $N count) of $N acknowledged writes"; exit 1
fi
grep -q "Nothing was demoted" "$D/two.out" || { echo "FAIL: it stopped for another reason:"; tail -5 "$D/two.out"; exit 1; }
[ "$(field $A role)" = master ] || { echo "FAIL: it refused, and A is no longer the master"; exit 1; }
echo "  refused, and A is still the master"

echo "== a planned failover with C to choose"
inventory "$D/three.flint" "127.0.0.1:$A,127.0.0.1:$B,127.0.0.1:$C"
$BIN/flintctl -f "$D/three.flint" failover 127.0.0.1:$A > "$D/three.out" 2>&1 &
FPID=$!
promoted_c "flintctl failover"
wait $FPID || { echo "FAIL: flintctl failover exited non-zero:"; tail -8 "$D/three.out"; exit 1; }
[ "$(field $B replica_of)" = "127.0.0.1:$C" ] \
  || { echo "FAIL (BUG-0305): the third member still follows $(field $B replica_of), not the new master"; exit 1; }
echo "  and B, which was behind, now follows C"

echo "== the master killed under a controller"
up
$BIN/flint-controller --nodes 127.0.0.1:$A,127.0.0.1:$B,127.0.0.1:$C --id fresh \
  --poll-ms 100 --confirm 3 2>>"$D/controller.log" & KPID=$!
sleep 1; load
pkill -9 -f "flint-server --port $A "
promoted_c "the controller"

echo "PASS: a pair of three fails over to the replica that holds the most, planned"
echo "      or not, and a planned one waits for no replica that is far behind (BUG-0305)."
