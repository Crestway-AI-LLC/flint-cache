#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0299: flintctl read an inventory value it could not parse as if the line
# were absent. `min-replicas one`, `wal-fsync-ms 50O`, or a line copied with
# its description from self-hosting.md's tunables table, and `reload` said
# "reload complete (hot knobs pushed to the running fleet)" while the seat
# kept min_replicas_to_write:0 and wal_fsync_ms:500. 21 numeric keys were read
# that way, and six on/off keys as `val == "on"`, so `tls yes` was TLS off.
# flint-server refuses such a flag itself (BUG-0290); flintctl never sent it.
#
# Asserts:
#   - each malformed value makes flintctl exit 1 before it does anything,
#     naming the key and the value, and the seat's FLINTINFO is unchanged
#   - the control: valid values reach the seat through `reload`, as given
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
# 6517 and 6518 are never bound: they are the inventory's `cp` address and
# the address in the `controller` case. Declared anyway, as cert_rotate and
# config_drift declare their unreachable CP, so next-free-ports.sh does not
# hand them to another drill.
fleet_init $FLINT_DRILL_ROOT/flint-invvals- 6657 6517 6518
fleet_guard
fleet_kill server; sleep 0.4
B=./target/release/flint-server
CTL=./target/release/flintctl
P=6657
D=$(mktemp -d $FLINT_DRILL_ROOT/flint-invvals-d.XXXXXX)
cleanup() {
  fleet_kill server
  rm -rf "$D"
}
trap cleanup EXIT
for bin in "$B" "$CTL"; do
  [ -x "$bin" ] || { echo "FAIL: $bin not built (cargo build --release -p flint-server -p flint-ctl --features flint-server/rocks)"; exit 1; }
done

$B --engine rocks --data-dir "$D/db" --port $P 2>"$D/s.log" &
fleet_wait_listen $P; fleet_wait_ping $P
info() { valkey-cli -p $P FLINTINFO | tr -d '\r' | grep -E '^(min_replicas_to_write|wal_fsync_ms):' | tr '\n' ' '; }
BEFORE=$(info)
echo "  seat: $BEFORE"

# The inventory every case shares; `cp` is required and is never dialled by
# `reload` for a fleet with no proxy.
inv() {
  printf 'statedir %s\ndisposable on\ncp 127.0.0.1:6517\npair 127.0.0.1:%s\n%s\n' "$D/state" $P "$1" > "$D/inv"
}

echo "== a malformed value stops flintctl, naming the key and the value"
for spec in "min-replicas one" "wal-fsync-ms 50O" "lag-hard-ms 1s" \
            "min-replicas 1        node  HOT   min-replicas-to-write safety gate (default 0)" \
            "tls yes" "controller 127.0.0.1:6518"; do
  inv "$spec"
  out=$($CTL -f "$D/inv" reload 2>&1); rc=$?
  key=${spec%% *}
  if [ "$rc" = 0 ]; then
    echo "FAIL (BUG-0299): \`$spec\`: reload exited 0 ($(printf '%s\n' "$out" | tail -1)), seat: $(info)"
    exit 1
  fi
  [ "$rc" = 1 ] || { echo "FAIL: \`$spec\` exited $rc, not 1"; printf '%s\n' "$out" | tail -3; exit 1; }
  printf '%s\n' "$out" | grep -qF -- "\`$key " \
    || { echo "FAIL: \`$spec\` exited 1 without naming the key"; printf '%s\n' "$out" | tail -3; exit 1; }
  [ "$(info)" = "$BEFORE" ] || { echo "FAIL: \`$spec\` changed the seat: $(info)"; exit 1; }
  echo "  ${spec:0:40}: exit 1, $(printf '%s\n' "$out" | grep -F -- "\`$key " | head -1 | cut -c1-90)"
done

echo "== the control: valid values reach the seat through reload, as given"
inv "$(printf 'min-replicas 1\nwal-fsync-ms 250\ntls off')"
out=$($CTL -f "$D/inv" reload 2>&1) || { echo "FAIL: reload of valid values exited $?"; printf '%s\n' "$out" | tail -3; exit 1; }
for want in min_replicas_to_write:1 wal_fsync_ms:250; do
  valkey-cli -p $P FLINTINFO | tr -d '\r' | grep -qx "$want" || { echo "FAIL: FLINTINFO lacks $want: $(info)"; exit 1; }
done
echo "  seat: $(info)"

echo "PASS: an inventory value flintctl cannot read stops it, naming the key,"
echo "      and a valid one reaches the seat as given (BUG-0299)."
