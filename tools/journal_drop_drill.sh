#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0300: a journal event that did not land left no trace. The emitter
# swallowed every failure, and took a control plane's refusal (`ERR journal
# append: ..`) for a delivery, so a seat whose `Demoted` and `Promoted` went to
# a control plane that was down, or could not append, logged nothing and
# counted nothing, and the journal read as nothing having happened.
#
# One seat, demoted and promoted (two events) against three journals. Asserts:
#   - the control: a control plane that appends gets both events, and the
#     seat's FLINTINFO says journal_events_dropped:0
#   - a control plane that refuses the append (its journal path is a
#     directory): journal_events_dropped:2, and the seat's log names the
#     refusal
#   - no control plane at the address: journal_events_dropped:2, and the log
#     names the failed connection
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-jdrop 6527 6528
fleet_guard
B=./target/release/flint-server
CP=./target/release/flint-controlplane
D=$FLINT_DRILL_ROOT/flint-jdrop
fleet_kill server; fleet_kill controlplane; sleep 0.3
cleanup() {
  fleet_kill server; fleet_kill controlplane
  rm -rf "$D"
}
trap cleanup EXIT
rm -rf "$D"; mkdir -p "$D"
J=6527; P=6528
for b in "$B" "$CP"; do
  [ -x "$b" ] || { echo "FAIL: $b not built (cargo build --release --features flint-server/rocks)"; exit 1; }
done

dropped() { valkey-cli -p $P FLINTINFO 2>/dev/null | tr -d '\r' | sed -n 's/^journal_events_dropped://p'; }
cp_start() { # cp_start <state>
  $CP --port $J --state "$1" 2>>"$D/cp.log" &
  fleet_wait_listen $J; fleet_wait_ping $J
}
# seat <tag> <want-dropped>: start a seat journaling to $J, demote and promote
# it, and wait for its count to reach what is wanted (the emit is detached).
seat() {
  $B --port $P --engine rocks --data-dir "$D/s-$1" --journal 127.0.0.1:$J 2>"$D/s-$1.log" &
  fleet_wait_listen $P; fleet_wait_ping $P
  [ "$(valkey-cli -p $P FLINTDEMOTE 0 5 | tr -d '\r')" = "OK demoted at (0,5)" ] \
    && [ "$(valkey-cli -p $P FLINTPROMOTE 0 7 | tr -d '\r')" = "OK promoted at (0,7)" ] \
    || { echo "FAIL: could not demote and promote the seat"; tail -3 "$D/s-$1.log"; exit 1; }
  for _ in $(seq 1 50); do [ "$(dropped)" = "$2" ] && break; sleep 0.1; done
  sleep 0.5   # and stays there: no late drop
  GOT=$(dropped)
  [ -n "$GOT" ] || { echo "FAIL (BUG-0300): FLINTINFO has no journal_events_dropped"; exit 1; }
}

echo "== the control: a control plane that appends"
cp_start "$D/cp1"
seat ok 0
echo "  journal_events_dropped: $GOT"
[ "$GOT" = 0 ] || { echo "FAIL: $GOT events counted as dropped by a journal that took them"; exit 1; }
got=$(valkey-cli -p $J CPJOURNALREAD 50 | grep -oE '"kind":"(Demoted|Promoted)"' | tr '\n' ' ')
echo "  journaled: $got"
[ "$got" = '"kind":"Demoted" "kind":"Promoted" ' ] || { echo "FAIL: the control plane did not journal both events"; exit 1; }
fleet_kill server; fleet_kill controlplane; sleep 0.3

echo "== a control plane that refuses the append"
mkdir -p "$D/cp2.journal"   # the journal file's path is a directory
cp_start "$D/cp2"
seat refused 2
echo "  journal_events_dropped: $GOT"
[ "$GOT" = 2 ] || { echo "FAIL (BUG-0300): two refused events, $GOT counted"; exit 1; }
line=$(grep 'not delivered' "$D/s-refused.log" | head -1)
echo "  log: $(cut -c1-150 <<<"$line")"
grep -q 'refused: ERR journal append' <<<"$line" || { echo "FAIL (BUG-0300): the seat's log does not name the refusal"; exit 1; }
fleet_kill server; fleet_kill controlplane; sleep 0.3

echo "== no control plane at the address"
seat dark 2
echo "  journal_events_dropped: $GOT"
[ "$GOT" = 2 ] || { echo "FAIL (BUG-0300): two undeliverable events, $GOT counted"; exit 1; }
line=$(grep 'not delivered' "$D/s-dark.log" | head -1)
echo "  log: $(cut -c1-150 <<<"$line")"
grep -q 'could not connect' <<<"$line" || { echo "FAIL (BUG-0300): the seat's log does not name the failed connection"; exit 1; }

echo "PASS: a journal event that does not land is counted and said, not lost"
echo "      without a trace (BUG-0300)."
