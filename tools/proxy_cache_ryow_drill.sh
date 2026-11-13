#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0289: the proxy's near-cache promises read-your-own-writes through one
# proxy (ADR-0005 D6): a write through it drops the key's entry. A GET that
# missed, read the backend BEFORE a write through the same proxy, and came back
# AFTER that write's invalidation, cached the old value, and the writer then
# read its own write as the value before it, for up to a TTL. Reads and writes
# travel on separate backend lanes (ADR-0029), so a GET's reply can come back
# after a later write's.
#
# A tenant opted into the cache; six connections GET one key in a loop while
# a writer, on its own connection, SETs it to a counter and GETs it back, for
# 15 s. Asserts:
#   - the cache answered GETs (the control: it was in play)
#   - the writer never read back a value older than the one it had just set
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-ryow- 6627 6628 6629
fleet_guard
fleet_kill proxy; fleet_kill server; fleet_kill controlplane; sleep 0.4
CPP=6627; SP=6628; PX=6629
D=$(mktemp -d $FLINT_DRILL_ROOT/flint-ryow-d.XXXXXX)
cleanup() {
  fleet_kill proxy; fleet_kill server; fleet_kill controlplane
  rm -rf "$D"
}
trap cleanup EXIT
for b in flint-server flint-proxy flint-controlplane; do
  [ -x ./target/release/$b ] || { echo "FAIL: ./target/release/$b not built"; exit 1; }
done

echo "== CP + master + proxy; tenant acme consents to the near-cache"
./target/release/flint-controlplane --port $CPP --state "$D/cp" 2>"${FLEET_SCOPE}cp.log" &
fleet_wait_ping $CPP
fleet_cp $CPP CPADDPROXY 127.0.0.1:$PX
fleet_cp $CPP CPADDPAIR 127.0.0.1:$SP
fleet_cp $CPP CPADDTENANT acme tok-acme acme 1
valkey-cli -p $CPP CPTENANTCACHE acme on >/dev/null || { echo "FAIL: CPTENANTCACHE"; exit 1; }
./target/release/flint-server --port $SP --engine rocks --data-dir "$D/m" 2>"${FLEET_SCOPE}server.log" &
fleet_wait_listen $SP
sleep 0.7
./target/release/flint-proxy --port $PX --control-plane 127.0.0.1:$CPP --advertise 127.0.0.1:$PX \
  2>"${FLEET_SCOPE}proxy.log" &
fleet_wait_listen $PX
sleep 1.5
valkey-cli -p $PX PROXYCACHE | tr -d '\r' | grep -q '^ttl_ms:[1-9]' || { echo "FAIL: the near-cache is off"; exit 1; }

echo "== 15 s: six readers GET k; the writer SETs k to a counter and GETs it back"
OUT=$(python3 - $PX tok-acme 15 6 <<'PY'
import socket, sys, threading, time
port, tok, secs, nread = int(sys.argv[1]), sys.argv[2], float(sys.argv[3]), int(sys.argv[4])
def conn():
    s = socket.create_connection(("127.0.0.1", port))
    f = s.makefile("rb")
    def call(*a):
        a = [x if isinstance(x, bytes) else str(x).encode() for x in a]
        s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in a))
        line = f.readline()
        if line[:1] == b"$":
            n = int(line[1:])
            return None if n < 0 else f.read(n + 2)[:n]
        return line.strip()
    assert call("AUTH", tok) == b"+OK", "AUTH"
    return call
stop = time.time() + secs
pad = b"x" * 200000   # a large value, so a GET's reply takes time to come back
def reader():
    c = conn()
    while time.time() < stop:
        c("GET", "k")
for _ in range(nread):
    threading.Thread(target=reader, daemon=True).start()
w = conn()
i = bad = worst = 0
while time.time() < stop:
    i += 1
    v = b"%010d" % i + pad
    assert w("SET", "k", v) == b"+OK", "SET"
    got = w("GET", "k")
    if got != v:
        bad += 1
        try:
            worst = max(worst, i - int(got[:10]))
        except (TypeError, ValueError):
            pass
print(i, bad, worst)
PY
)
read -r WRITES STALE WORST <<<"$OUT"
HITS=$(valkey-cli -p $PX PROXYCACHE | tr -d '\r' | sed -n 's/^hits_total://p')
echo "  $WRITES writes; cache hits $HITS; reads older than the writer's own write: $STALE (worst $WORST writes behind)"
[ "${WRITES:-0}" -gt 1000 ] 2>/dev/null || { echo "FAIL: the writer managed only '${WRITES:-}' writes"; exit 1; }
[ "${HITS:-0}" -gt 0 ] 2>/dev/null || { echo "FAIL: the cache answered no GET, so this run proved nothing"; exit 1; }
[ "$STALE" = 0 ] || { echo "FAIL (BUG-0289): $STALE times the writer read back a value older than the one it had just set"; exit 1; }

echo "PASS: through one proxy, a writer reads its own write while other clients' GETs fill the"
echo "      near-cache (BUG-0289)."
