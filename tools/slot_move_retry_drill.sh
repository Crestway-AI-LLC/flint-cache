#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0296: a slot move cut short left the rows it had imported on the
# destination, and a retry imported on top of them. A key the source deleted
# between the two attempts was in neither the retry's snapshot nor its tail,
# so it came back, with its old value, once the retry took the slot.
# Measured before the fix: 170,040 rows left by the failed attempt; the key
# deleted on the source (DEL answered 1) read `val-000000` on the destination
# after the retry's MIGRATEIN-OK.
#
# Asserts, on two standalone seats:
#   - the premise: the first attempt, its source killed mid-copy (the copy is
#     paced with --migrate-rate-bytes so the kill lands in it on any box),
#     fails and leaves the key on the destination
#   - after the source restarts and deletes the key, the retry completes,
#     the key stays deleted, and the destination holds exactly the source's
#     keys for the slot
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-moveretry- 6648 6649
fleet_guard
fleet_kill server; sleep 0.4
B=./target/release/flint-server
S=6648; D=6649
R=$(mktemp -d $FLINT_DRILL_ROOT/flint-moveretry-d.XXXXXX)
SPID=; DPID=
cleanup() { kill -9 $SPID $DPID 2>/dev/null; fleet_kill server; rm -rf "$R"; }
trap cleanup EXIT
[ -x "$B" ] || { echo "FAIL: $B not built (cargo build --release --features flint-server/rocks)"; exit 1; }
N=60000

# Up and past LOADING: a restarted seat answers PING while it still loads.
ready() { for _ in $(seq 1 300); do [ "$(valkey-cli -p "$1" EXISTS nokey 2>/dev/null)" = "0" ] && return 0; sleep 0.1; done; return 1; }
start_src() { $B --port $S --engine rocks --data-dir "$R/s" --migrate-rate-bytes 1000000 2>>"$R/s.log" & SPID=$!; }
start_src
$B --port $D --engine rocks --data-dir "$R/d" 2>"$R/d.log" & DPID=$!
ready $S && ready $D || { echo "FAIL: the seats did not start"; exit 1; }

SLOT=$(python3 -I -c '
def c(d):
 p=0x1021;x=0
 for b in d:
  x^=b<<8
  for _ in range(8): x=((x<<1)^p)&0xffff if x&0x8000 else (x<<1)&0xffff
 return x
print(c(b"mover")%16384)')
echo "== slot {mover}=$SLOT: $N keys on the source"
awk -v n=$N 'BEGIN{for(i=0;i<n;i++){k=sprintf("{mover}:key%06d",i);v=sprintf("val-%06d",i);printf "*3\r\n$3\r\nSET\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n",length(k),k,length(v),v}}' \
  | valkey-cli -p $S --pipe | tail -1

echo "== attempt 1: the source is killed part way through the copy"
valkey-cli -p $D FLINTMIGRATEIN "127.0.0.1:$S" "$SLOT" "127.0.0.1:$D" >"$R/a1" 2>&1 &
A1=$!
sleep 1.2
kill -9 $SPID; wait $SPID 2>/dev/null
wait $A1
echo "  attempt 1: $(cat "$R/a1")"
grep -q 'MIGRATEIN-OK' "$R/a1" && { echo "FAIL: attempt 1 completed before the kill, so it left nothing to test against; slow the copy"; exit 1; }
LEFT=$(valkey-cli -p $D DBSIZE)
K0=$(valkey-cli -p $D GET '{mover}:key000000')
echo "  the destination holds $LEFT of the slot's rows; key000000 -> '$K0'"
# The premise. Without a leftover, the retry below proves nothing.
[ "$K0" = "val-000000" ] && [ "$LEFT" -gt 0 ] && [ "$LEFT" -lt $N ] || {
  echo "FAIL: attempt 1 left no partial copy on the destination (DBSIZE $LEFT, key000000 '$K0')"; exit 1; }

echo "== the source restarts and deletes key000000"
start_src
ready $S || { echo "FAIL: the source did not restart"; exit 1; }
[ "$(valkey-cli -p $S DEL '{mover}:key000000')" = "1" ] || { echo "FAIL: the source did not hold key000000"; exit 1; }
WANT=$(valkey-cli -p $S DBSIZE)

echo "== attempt 2"
A2=$(valkey-cli -p $D FLINTMIGRATEIN "127.0.0.1:$S" "$SLOT" "127.0.0.1:$D" 2>&1)
echo "  attempt 2: $A2"
echo "$A2" | grep -q 'MIGRATEIN-OK.*cutover' || { echo "FAIL: the retry did not complete: $A2"; exit 1; }
GOT=$(valkey-cli -p $D GET '{mover}:key000000')
if [ -n "$GOT" ]; then
  echo "FAIL (BUG-0296): key000000, deleted on the source before the retry, reads '$GOT' on the destination after it"
  exit 1
fi
[ "$(valkey-cli -p $D GET '{mover}:key000001')" = "val-000001" ] || { echo "FAIL: key000001 is not on the destination"; exit 1; }
HAVE=$(valkey-cli -p $D DBSIZE)
[ "$HAVE" = "$WANT" ] || { echo "FAIL: the destination holds $HAVE keys, the source held $WANT"; exit 1; }
grep -q 'left from an earlier import.*BUG-0296' "$R/d.log" || { echo "FAIL: the destination did not log the rows it removed"; exit 1; }
echo "  key000000 stays deleted; the destination holds $HAVE keys, as the source did"
echo "  log: $(grep -m1 'left from an earlier import' "$R/d.log" | cut -c1-110)"

echo "PASS: a slot move retried after one cut short holds the source's keys and"
echo "      nothing the source deleted in between (BUG-0296)."
