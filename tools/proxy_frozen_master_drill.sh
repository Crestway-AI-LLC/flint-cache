#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0288: a client of the proxy waited out a frozen master even after its
# replica was promoted. A master that is frozen rather than dead (a stalled
# disk, a paused VM; SIGSTOP here) still completes the TCP handshake in its
# kernel, and the proxy's backend dial (connect plus the HELLO and FLINTNS
# handshake) had no budget: a worker dialing it waited as long as the freeze
# lasted, and every request that timed out on a live connection redialed. The
# controller promoted the replica 7 s into a 40 s freeze, and the client was
# answered `ERR backend unavailable (failover did not settle)` at 13 s, when the
# frozen node was killed.
#
# A controller-managed pair behind a proxy; the master SIGSTOPped with one
# client INCR in flight through the proxy, and thawed only after 30 s.
# Asserts:
#   - the controller promotes the replica during the freeze (the control: a
#     promotion the proxy can chase)
#   - the client is answered before the thaw, after the promotion, with the
#     incremented value
#   - the counter on the new master was incremented exactly once
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-frozen- 6619 6620 6621
fleet_guard
fleet_kill controller; fleet_kill proxy; fleet_kill server; sleep 0.4
P1=6619; P2=6620; PX=6621; FREEZE=30
D=$(mktemp -d $FLINT_DRILL_ROOT/flint-frozen-d.XXXXXX)
FROZEN=""
cleanup() {
  fleet_kill controller
  [ -n "$FROZEN" ] && kill -CONT "$FROZEN" 2>/dev/null
  fleet_kill proxy; fleet_kill server
  rm -rf "$D"
}
trap cleanup EXIT
for b in flint-server flint-proxy flint-controller; do
  [ -x ./target/release/$b ] || { echo "FAIL: ./target/release/$b not built"; exit 1; }
done

now() { python3 -c 'import time; print(time.time())'; }
since() { python3 -c "import sys; print(round(float(sys.argv[1]) - float(sys.argv[2]), 1))" "$(now)" "$1"; }
role_of() { valkey-cli -p $1 FLINTINFO 2>/dev/null | tr '\r' ' ' | grep -oE "role:[a-z]+"; }
master_port() { for p in $P1 $P2; do [ "$(role_of $p)" = "role:master" ] && { echo $p; return; }; done; }

echo "== a controller-managed pair (--slow-promote-ms 2000) behind a proxy"
./target/release/flint-controller --manage-slots "$P1:$D/1,$P2:$D/2" --id FROZEN \
  --poll-ms 150 --confirm 3 --slow-promote-ms 2000 --max-stale-ms 8000 \
  2>"${FLEET_SCOPE}controller.log" &
for _ in $(seq 1 150); do
  M=$(master_port)
  [ -n "$M" ] && [ "$(valkey-cli -p $M FLINTINFO 2>/dev/null | tr '\r' ' ' | grep -oE 'live_replicas:[0-9]+')" = "live_replicas:1" ] && break
  sleep 0.2
done
M=$(master_port); [ -n "$M" ] || { echo "FAIL: no master after bootstrap"; tail -5 "${FLEET_SCOPE}controller.log"; exit 1; }
O=$([ "$M" = "$P1" ] && echo $P2 || echo $P1)
MPID=$(lsof -nP -iTCP:$M -sTCP:LISTEN -t 2>/dev/null | head -1)
[ -n "$MPID" ] || { echo "FAIL: no pid listening on :$M"; exit 1; }
./target/release/flint-proxy --port $PX --pairs "127.0.0.1:$P1,127.0.0.1:$P2" 2>"${FLEET_SCOPE}proxy.log" &
fleet_wait_listen $PX; fleet_wait_ping $PX
[ "$(valkey-cli -p $PX SET c 0 | tr -d '\r')" = OK ] || { echo "FAIL: SET through the proxy"; exit 1; }
# The controller promotes only a pair it has OBSERVED converged ("no member was
# ever observed holding the lineage -- REFUSING" otherwise), and it logs nothing
# when it has: give it 2 s, some 13 polls, before the freeze.
sleep 2
echo "  master :$M, replica :$O"

echo "== the master frozen for ${FREEZE}s with one INCR in flight through the proxy"
T0=$(now)
kill -STOP "$MPID"; FROZEN=$MPID
( valkey-cli -p $PX INCR c 2>&1 | tr -d '\r' > "$D/reply"; since "$T0" > "$D/at" ) &
CLIENT=$!
PROMOTED=""
while :; do
  [ -z "$PROMOTED" ] && [ "$(role_of $O)" = "role:master" ] && PROMOTED=$(since "$T0")
  kill -0 $CLIENT 2>/dev/null || break
  [ "$(python3 -c "import sys; print(float(sys.argv[1]) >= $FREEZE)" "$(since "$T0")")" = True ] && break
  sleep 0.2
done
ANSWERED=$(kill -0 $CLIENT 2>/dev/null && echo no || echo yes)
kill -CONT "$MPID" 2>/dev/null; FROZEN=""
wait $CLIENT 2>/dev/null
REPLY=$(head -1 "$D/reply"); AT=$(cat "$D/at")
echo "  replica promoted at t+${PROMOTED:-never}s; the client was answered '$REPLY' at t+${AT}s"
[ -n "$PROMOTED" ] || { echo "FAIL: the controller never promoted the replica, so this run proved nothing"; tail -5 "${FLEET_SCOPE}controller.log"; exit 1; }
if [ "$ANSWERED" != yes ]; then
  echo "FAIL (BUG-0288): the client waited out the ${FREEZE}s freeze, though the replica was promoted at t+${PROMOTED}s"
  exit 1
fi
case "$REPLY" in
  1) ;;
  *) echo "FAIL (BUG-0288): the client was answered '$REPLY' at t+${AT}s, though the replica was promoted at t+${PROMOTED}s"; exit 1 ;;
esac
sleep 1
NM=$(master_port); C=$(valkey-cli -p ${NM:-$O} GET c | tr -d '\r')
[ "$C" = 1 ] || { echo "FAIL: the counter on the new master is '$C', not 1: the INCR was applied $C times"; exit 1; }
echo "  the counter on the new master :$NM is 1"

echo "PASS: a frozen master's proxy clients are served by its promoted replica, and an INCR in"
echo "      flight is applied once (BUG-0288)."
