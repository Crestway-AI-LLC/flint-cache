#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0298: the lag gates shed and slowed writes without a word in the log.
# writes_shed_lag and writes_delayed_soft counted them, but nothing said when
# an episode began or ended, how far behind the freshest replica was, or
# whether its acks had stopped. A 1.1 s ack pause on a playground master
# (ops OPS-0423) shed 6 writes and could not be traced.
#
# Asserts, on a master and its replica with the caps at 100/200 ms: while the
# replica is stopped for 0.8 s (inside the 2 s liveness window, so the lag
# gates, not the quorum gate, refuse), the master sheds writes and logs one
# "engaged" line naming the lag, the gap and the age of the replica's last
# ack; once lag has been below the caps for a second, the next write logs one
# "released" line whose shed count is the writes the gate refused.
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-laglog- 6653 6654
fleet_guard
fleet_kill server; sleep 0.4
B=./target/release/flint-server
M=6653; RP=6654
R=$(mktemp -d $FLINT_DRILL_ROOT/flint-laglog-d.XXXXXX)
RPID=
cleanup() { [ -n "$RPID" ] && kill -CONT "$RPID" 2>/dev/null; fleet_kill server; rm -rf "$R"; }
trap cleanup EXIT
[ -x "$B" ] || { echo "FAIL: $B not built (cargo build --release --features flint-server/rocks)"; exit 1; }

( "$B" --port $M --engine rocks --data-dir "$R/m" --lag-soft-ms 100 --lag-hard-ms 200 >"$R/m.log" 2>&1 & )
fleet_wait_listen $M
( "$B" --port $RP --engine rocks --data-dir "$R/r" --replica-of "127.0.0.1:$M" >"$R/r.log" 2>&1 & )
fleet_wait_listen $RP
RPID=$(pgrep -f "flint-server --port $RP( |\$)" | head -1)
[ -n "$RPID" ] || { echo "FAIL: no replica seat found on :$RP"; exit 1; }
C="valkey-cli -p $M"
for i in $(seq 1 50); do $C SET "seed:$i" v >/dev/null; done
for _ in $(seq 1 50); do
  [ "$($C FLINTINFO | tr -d '\r' | sed -n 's/^seq_lag://p')" = 0 ] && break; sleep 0.2
done
[ "$($C FLINTINFO | tr -d '\r' | sed -n 's/^seq_lag://p')" = 0 ] || { echo "FAIL: the replica did not catch up"; exit 1; }
grep -q 'write lag gate' "$R/m.log" && { echo "FAIL: a lag line before any lag: $(grep -m1 'write lag gate' "$R/m.log")"; exit 1; }
SHED0=$($C FLINTINFO | tr -d '\r' | sed -n 's/^writes_shed_lag://p')

echo "== the replica stops for 0.8 s while writes go on"
cat >"$R/w.py" <<'EOF'
import socket, sys, time
s = socket.create_connection(("127.0.0.1", int(sys.argv[1]))); f = s.makefile("rb")
end = time.time() + float(sys.argv[2]); n = ok = shed = 0
while time.time() < end:
    s.sendall(b"*3\r\n$3\r\nSET\r\n$6\r\nk%05d\r\n$1\r\nv\r\n" % (n % 100000)); n += 1
    r = f.readline()
    if r.startswith(b"+OK"): ok += 1
    elif b"THROTTLED" in r: shed += 1; time.sleep(0.005)
print(ok, shed)
EOF
python3 -I "$R/w.py" $M 2.0 >"$R/w.out" &
WP=$!
sleep 0.4
kill -STOP "$RPID"; sleep 0.8; kill -CONT "$RPID"
wait $WP
read -r OK SHED <"$R/w.out"
echo "  the writer saw $OK accepted, $SHED refused with THROTTLED"
[ "${SHED:-0}" -gt 0 ] || { echo "FAIL: nothing was shed, so the drill proves nothing; the stop did not raise lag past 200 ms"; exit 1; }

echo "== a write after a quiet second ends the episode"
sleep 1.3
$C SET after v >/dev/null
SHED1=$($C FLINTINFO | tr -d '\r' | sed -n 's/^writes_shed_lag://p')
ENG=$(grep -c 'write lag gate engaged' "$R/m.log")
REL=$(grep -c 'write lag gate released' "$R/m.log")
echo "  log: $(grep -m1 'write lag gate engaged' "$R/m.log" | cut -c1-230)"
echo "  log: $(grep -m1 'write lag gate released' "$R/m.log" | cut -c1-200)"
[ "$ENG" = 1 ] || { echo "FAIL: $ENG 'engaged' lines, want 1"; exit 1; }
[ "$REL" = 1 ] || { echo "FAIL: $REL 'released' lines, want 1"; exit 1; }
grep 'write lag gate engaged' "$R/m.log" | grep -Eq 'replication lag [0-9]+ ms .*gap [0-9]+ seqs, its last ack [0-9]+ ms ago' \
  || { echo "FAIL: the 'engaged' line lacks the lag, the gap or the ack age"; exit 1; }
LOGGED=$(sed -n 's/.*write lag gate released: .*, \([0-9]*\) writes shed,.*/\1/p' "$R/m.log")
[ "$LOGGED" = "$((SHED1 - SHED0))" ] || { echo "FAIL: the episode logged $LOGGED shed, writes_shed_lag rose by $((SHED1 - SHED0))"; exit 1; }
[ "$LOGGED" = "$SHED" ] || { echo "FAIL: the episode logged $LOGGED shed, the writer saw $SHED refused"; exit 1; }

echo "PASS: the lag gates log one line when they engage (lag, gap, last ack age)"
echo "      and one when they release, with the $SHED writes they shed (BUG-0298)."
