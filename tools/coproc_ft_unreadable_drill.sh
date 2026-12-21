#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0301: flint-vec's FT.* rebuild took a read that failed for a document
# that was not there. Restarted while its seat could not read one block of
# documents, it served an index without them as if it were whole: a search
# counted 1,932 of 2,000 with no error and no log line, and still did once the
# block was readable again.
#
# One rocks seat, a proxy, flint-vec --ft, 2,000 documents in one SST. Asserts:
#   - the control: rebuilt from the undamaged SST, a search counts all 2,000
#   - eight bytes of a data block overwritten: at least one document answers an
#     error (else this run proved nothing), and a search never answers a short
#     count: it answers -LOADING, and flint-vec's log names the failed read
#   - the SST put back: a search counts all 2,000, with no further restart
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-ftunr 6563 6564 6565
fleet_guard
B=./target/release/flint-server
PX=./target/release/flint-proxy
VEC=./target/release/flint-vec
D=$FLINT_DRILL_ROOT/flint-ftunr
COPROC_PID=""
stop_vec() { [ -n "$COPROC_PID" ] && { kill -9 "$COPROC_PID"; wait "$COPROC_PID"; } 2>/dev/null; COPROC_PID=""; }
cleanup() { stop_vec; fleet_kill server; fleet_kill proxy; rm -rf "$D"; }
trap cleanup EXIT
fleet_kill server; fleet_kill proxy; sleep 0.3
rm -rf "$D"; mkdir -p "$D"
S=6563; P=6564; V=6565; N=2000
for b in "$B" "$PX" "$VEC"; do [ -x "$b" ] || { echo "FAIL: $b not built"; exit 1; }; done

seat() { $B --port $S --engine rocks --data-dir "$D/db" 2>>"$D/s.log" & fleet_wait_listen $S; fleet_wait_ping $S; }
start_vec() { $VEC --port $V --ft 2>>"$D/vec.log" & COPROC_PID=$!; fleet_wait_listen $V; }
c() { valkey-cli -p $P -a tok --no-auth-warning "$@" 2>&1; }
# The count a search answers, waiting out -LOADING for up to $1 tenths of a
# second; prints the last answer.
count() {
  local r="" i
  for i in $(seq 1 "$1"); do
    r=$(c FT.SEARCH idx '@n:[0 100000]' NOCONTENT LIMIT 0 0 | head -1)
    case "$r" in *LOADING*) sleep 0.1 ;; *) break ;; esac
  done
  echo "$r"
}

echo "== $N documents, indexed, and flushed to one SST"
seat; start_vec
$PX --port $P --workers 2 --pairs "127.0.0.1:$S" --tenants "tok=ns" \
    --families "FT.=127.0.0.1:$V" --edge-advertise 127.0.0.1:$P 2>"$D/px.log" &
fleet_wait_listen $P
for _ in $(seq 1 50); do [ "$(c FT.CREATE idx ON HASH PREFIX 1 doc: SCHEMA n NUMERIC)" = OK ] && break; sleep 0.1; done
for i in $(seq 0 $((N - 1))); do echo "HSET doc:$i n $i pad $RANDOM$RANDOM$RANDOM$RANDOM$RANDOM$RANDOM"; done | c >/dev/null
for _ in 1 2; do fleet_kill server; sleep 0.3; seat; done
stop_vec; start_vec
got=$(count 100); echo "  the control, rebuilt from it: a search counts $got"
[ "$got" = $N ] || { echo "FAIL: the control counted $got of $N"; tail -3 "$D/vec.log"; exit 1; }

echo "== eight bytes of a data block overwritten, flint-vec restarted"
fleet_kill server; sleep 0.3
SST=$(ls -S "$D"/db/*.sst | head -1); cp "$SST" "$D/orig.sst"
printf '\377\377\377\377\377\377\377\377' \
  | dd of="$SST" bs=1 seek=$(($(wc -c <"$SST") / 2)) conv=notrunc 2>/dev/null
seat; stop_vec; : >"$D/vec.log"; start_vec
got=$(count 40); echo "  a search answers: $got"
bad=$(for i in $(seq 0 $((N - 1))); do echo "HGET doc:$i n"; done | c | grep -c 'read failed')
echo "  documents the seat cannot read: $bad"
[ "$bad" -ge 1 ] || { echo "FAIL: no document was damaged; this run proved nothing"; exit 1; }
case "$got" in
  *LOADING*) ;;
  *) echo "FAIL (BUG-0301): a search answered $got of $N from an index missing what it could not read"; exit 1 ;;
esac
line=$(grep 'read failed' "$D/vec.log" | head -1); echo "  log: $(cut -c1-150 <<<"$line")"
[ -n "$line" ] || { echo "FAIL (BUG-0301): flint-vec's log does not name the failed read"; exit 1; }

echo "== the SST put back as it was"
fleet_kill server; sleep 0.3; cp "$D/orig.sst" "$SST"; seat
got=$(count 100); echo "  a search counts $got"
[ "$got" = $N ] || { echo "FAIL (BUG-0301): with the block readable again a search counts $got of $N"; exit 1; }

echo "PASS: an FT index is not served without the documents its rebuild could"
echo "      not read, and is whole once they can be read (BUG-0301)."
