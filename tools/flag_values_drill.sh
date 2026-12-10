#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0290: a flag value flint-server could not parse was replaced by its
# default without a word. `--min-replicas-to-write one` started a master with
# min_replicas_to_write:0, which acknowledges writes no replica holds;
# `--wal-fsync-ms 50O` one with wal_fsync_ms:500. 25 flags were read that way.
# An unknown flag NAME has always been refused (`reject_unknown_flags`).
#
# Asserts, one start each:
#   - a malformed value for each of six flags ends the process with status 2,
#     and the log names the flag and the value
#   - BUG-0294: FLINT_BG_JOBS=six (an engine knob read from the environment)
#     ends the process with status 2, naming it
#   - the control: the same flags with valid values start, and FLINTINFO
#     reports the values given, not the defaults; FLINT_BG_JOBS=6 reaches
#     RocksDB's OPTIONS file
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-flags- 6637
fleet_guard
fleet_kill server; sleep 0.4
B=./target/release/flint-server
P=6637
D=$(mktemp -d $FLINT_DRILL_ROOT/flint-flags-d.XXXXXX)
cleanup() {
  fleet_kill server
  rm -rf "$D"
}
trap cleanup EXIT
[ -x "$B" ] || { echo "FAIL: $B not built (cargo build --release --features flint-server/rocks)"; exit 1; }

echo "== a malformed value refuses to start"
for spec in "--wal-fsync-ms 50O" "--min-replicas-to-write one" "--disk-min-free-pct ten" \
            "--lag-hard-ms 1s" "--max-value-bytes 1MB" "--port six"; do
  set -- $spec
  # The drill's own --port only where the case is not --port itself: a flag
  # given twice is read at its first occurrence.
  [ "$1" = --port ] || set -- "$@" --port $P
  rm -rf "$D/db"
  $B --engine rocks --data-dir "$D/db" "$@" >"$D/s.log" 2>&1 &
  SEAT=$!
  for _ in $(seq 1 100); do kill -0 $SEAT 2>/dev/null || break; sleep 0.1; done
  if kill -0 $SEAT 2>/dev/null; then
    f=$(echo "$1" | sed 's/^--//; s/-/_/g')
    echo "FAIL (BUG-0290): \`$spec\` started, with $(valkey-cli -p $P FLINTINFO 2>/dev/null | tr -d '\r' | grep -E "^${f}:" || echo "no ${f} field")"
    exit 1
  fi
  wait $SEAT; rc=$?
  [ "$rc" = 2 ] || { echo "FAIL: \`$spec\` exited $rc, not 2"; tail -2 "$D/s.log"; exit 1; }
  grep -qF -- "$1 $2" "$D/s.log" || { echo "FAIL: \`$spec\` exited 2 without naming the flag and value"; tail -2 "$D/s.log"; exit 1; }
  echo "  $spec: exit 2, $(grep -F -- "$1 $2" "$D/s.log" | head -1 | cut -c1-90)"
done

echo "== a malformed engine knob in the environment refuses to start (BUG-0294)"
rm -rf "$D/db"
FLINT_BG_JOBS=six $B --engine rocks --data-dir "$D/db" --port $P >"$D/s.log" 2>&1 &
SEAT=$!
for _ in $(seq 1 100); do kill -0 $SEAT 2>/dev/null || break; sleep 0.1; done
if kill -0 $SEAT 2>/dev/null; then
  echo "FAIL (BUG-0294): FLINT_BG_JOBS=six started, with RocksDB's $(grep -h 'max_background_jobs=' "$D"/db/OPTIONS-* 2>/dev/null | tr -d ' ' | head -1)"
  exit 1
fi
wait $SEAT; rc=$?
[ "$rc" = 2 ] || { echo "FAIL: FLINT_BG_JOBS=six exited $rc, not 2"; tail -2 "$D/s.log"; exit 1; }
grep -qF 'FLINT_BG_JOBS=six' "$D/s.log" || { echo "FAIL: FLINT_BG_JOBS=six exited 2 without naming it"; tail -2 "$D/s.log"; exit 1; }
echo "  FLINT_BG_JOBS=six: exit 2, $(grep -F 'FLINT_BG_JOBS=six' "$D/s.log" | head -1 | cut -c1-90)"

echo "== the control: the same flags and knob with valid values start, as given"
rm -rf "$D/db"
FLINT_BG_JOBS=6 $B --engine rocks --data-dir "$D/db" --port $P --wal-fsync-ms 250 --min-replicas-to-write 1 \
  --disk-min-free-pct 7 2>"$D/s.log" &
fleet_wait_listen $P; fleet_wait_ping $P
INFO=$(valkey-cli -p $P FLINTINFO | tr -d '\r')
for want in wal_fsync_ms:250 min_replicas_to_write:1; do
  printf '%s\n' "$INFO" | grep -qx "$want" || { echo "FAIL: FLINTINFO lacks $want: $(printf '%s\n' "$INFO" | grep -E "^${want%%:*}:")"; exit 1; }
done
echo "  wal_fsync_ms:250 min_replicas_to_write:1"
grep -hq 'max_background_jobs=6' "$D"/db/OPTIONS-* || { echo "FAIL: FLINT_BG_JOBS=6 did not reach RocksDB: $(grep -h 'max_background_jobs=' "$D"/db/OPTIONS-* | head -1)"; exit 1; }
echo "  RocksDB max_background_jobs=6"

echo "PASS: a flag value or engine knob that does not parse refuses to start, naming it,"
echo "      and a valid one is used as given (BUG-0290, BUG-0294)."
