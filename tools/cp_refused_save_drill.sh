#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# BUG-0302, BUG-0303, BUG-0304: what the single-node control plane does when
# its registry file cannot be written, comes back older, or cannot be read.
#
# One control plane, and a subscriber that watches it as a proxy does. Asserts:
#   - 0302: a change whose save is refused is refused outright: the subscriber
#     is pushed nothing, the registry reads as before, a retry is refused
#     again rather than answered OK, a refused fence leaves the lease where it
#     was, and the log says saves are failing. Once saves work, the same
#     change is taken.
#   - 0303: a control plane that restarts at a lower version than its proxy has
#     acknowledged still pushes the next change.
#   - 0304: a registry file with one damaged byte, or a damaged first byte,
#     stops the control plane, which leaves the file as it was. No file at all
#     is still a new control plane (the control).
#
# The save is refused by a directory standing where the temporary file goes,
# which stops root as well, unlike a file mode.
set -u
cd "$(dirname "$0")/.."
. "$(dirname "$0")/lib/fleet.sh"
fleet_init $FLINT_DRILL_ROOT/flint-cpsave 6566
fleet_guard
CP=./target/release/flint-controlplane
D=$FLINT_DRILL_ROOT/flint-cpsave
P=6566
fleet_kill controlplane; sleep 0.3
cleanup() { fleet_kill controlplane; rm -rf "$D"; }
trap cleanup EXIT
rm -rf "$D"; mkdir -p "$D"
[ -x "$CP" ] || { echo "FAIL: $CP not built (cargo build --release -p flint-controlplane)"; exit 1; }
S=$D/cp-state

cp_start() {
  $CP --port $P --state "$S" 2>>"$D/cp.log" &
  CPPID=$!
  fleet_wait_listen $P; fleet_wait_ping $P
}
cp_stop() { fleet_kill controlplane; wait "$CPPID" 2>/dev/null; }
c() { valkey-cli -p $P "$@" 2>&1 | tr -d '\r'; }
ok() { # ok <command...>: must be answered OK
  R=$(c "$@"); case "$R" in OK*) ;; *) echo "FAIL: $* answered: $R"; exit 1;; esac
}
refused() { # refused <command...>: must be answered with the failed save
  R=$(c "$@"); case "$R" in *persist:*) echo "  refused: $*";; *) echo "FAIL (BUG-0302): with saves failing, $* answered: ${R:-<nothing>}"; exit 1;; esac
}

# The subscriber: writes one line per snapshot, `<version> <tenants>`, and ACKs.
cat > "$D/watch.py" <<'PY'
import socket, sys
port, last, out = int(sys.argv[1]), sys.argv[2], open(sys.argv[3], "a", buffering=1)
s = socket.create_connection(("127.0.0.1", port), 5); s.settimeout(60); f = s.makefile("rb")
def send(a): s.sendall(b"*%d\r\n" % len(a) + b"".join(b"$%d\r\n%s\r\n" % (len(x), x) for x in (y.encode() for y in a)))
def rd():
    l = f.readline()
    if not l: raise EOFError
    k, v = l[:1], l[1:-2].decode()
    if k == b"$": return f.read(int(v) + 2)[:-2].decode()
    if k == b"*": return [rd() for _ in range(int(v))]
    return v
send(["CPWATCH", "p1:1", last])
try:
    while True:
        v = rd()
        if isinstance(v, list):
            out.write("%s [%s]\n" % (v[1], v[3])); send(["ACK", v[1]])
except (EOFError, OSError): pass
PY
pushes() { wc -l < "$D/$1" | tr -d ' '; }
wait_pushes() { # wait_pushes <file> <n>: up to 5 s for n snapshots
  for _ in $(seq 1 50); do [ "$(pushes "$1")" -ge "$2" ] && return 0; sleep 0.1; done; return 1
}

echo "== the control: no registry file is a new control plane, and its changes are pushed"
cp_start
ok CPADDPROXY p1:1; ok CPADDPAIR a:1,b:1; ok CPLEASE a:1
ok CPADDTENANT t1 tok1 ns1; ok CPADDTENANT t2 tok2 ns2
: > "$D/w1"; python3 -I "$D/watch.py" $P 0 "$D/w1" &
wait_pushes w1 1 || { echo "FAIL: the subscriber was never pushed a snapshot"; exit 1; }
N=$(pushes w1); ok CPADDTENANT t3 tok3 ns3
wait_pushes w1 $((N + 1)) || { echo "FAIL: a saved change was not pushed, so this drill could not see a refused one"; exit 1; }
echo "  a saved change reached the subscriber"

echo "== a change that cannot be saved (BUG-0302)"
cp "$S" "$D/before"; TENANTS=$(c CPTENANTS); N=$(pushes w1)
mkdir "$S.tmp"
refused CPDELTENANT t1; refused CPDELTENANT t1
refused CPADDPROXY p2:1; refused CPADDPROXY p2:1
refused CPROTATETOKEN t2 new2; refused CPFENCE b:1
sleep 1.5   # a watch looks every 500 ms
[ "$(pushes w1)" = "$N" ] || { echo "FAIL (BUG-0302): refused changes were pushed to the subscriber:"; tail -n +$((N + 1)) "$D/w1"; exit 1; }
[ "$(c CPTENANTS)" = "$TENANTS" ] || { echo "FAIL (BUG-0302): the registry shows a refused change"; exit 1; }
[ "$(c CPPROXIES)" = "p1:1" ] || { echo "FAIL (BUG-0302): the refused proxy is registered: $(c CPPROXIES)"; exit 1; }
[ "$(c CPLEASE a:1)" = OK ] || { echo "FAIL (BUG-0302): a refused fence took the lease from the serving master"; exit 1; }
cmp -s "$S" "$D/before" || { echo "FAIL: the registry file changed"; exit 1; }
grep -q "the registry could not be saved" "$D/cp.log" || { echo "FAIL (BUG-0302): nothing in the log says saves are failing"; exit 1; }
echo "  nothing pushed, nothing changed, and the log says so"
rmdir "$S.tmp"
ok CPDELTENANT t1
wait_pushes w1 $((N + 1)) || { echo "FAIL: the change was not pushed once saves worked"; exit 1; }
echo "  once saves work, the same change is taken and pushed"

echo "== a restart at a version the proxy is already past (BUG-0303)"
ACKED=$(tail -1 "$D/w1" | cut -d' ' -f1)
cp_stop
cp "$D/before" "$S"   # an older registry, as restored from a backup
cp_start
: > "$D/w2"; python3 -I "$D/watch.py" $P $((ACKED + 5)) "$D/w2" &
wait_pushes w2 1 || { echo "FAIL (BUG-0303): a proxy that had acknowledged version $((ACKED + 5)) was pushed nothing by a control plane at an older one"; exit 1; }
N=$(pushes w2); ok CPDELTENANT t2
wait_pushes w2 $((N + 1)) || { echo "FAIL (BUG-0303): a change answered OK was not pushed"; exit 1; }
echo "  the proxy is brought to the registry as it stands, and the next change reaches it"
TENANTS=$(c CPTENANTS)
case "$TENANTS" in *t3*) ;; *) echo "FAIL: fixture — the registry lists no t3: $TENANTS"; exit 1;; esac
cp_stop

echo "== a registry file that cannot be read (BUG-0304)"
cp "$S" "$D/good"
damage() { # damage <what> <offset>: 0xff there, then the control plane must not start
  cp "$D/good" "$S"
  printf '\377' | dd of="$S" bs=1 seek="$2" conv=notrunc 2>/dev/null
  cp "$S" "$D/damaged"; : > "$D/refuse.log"
  $CP --port $P --state "$S" 2>>"$D/refuse.log" &
  CPPID=$!
  for _ in $(seq 1 50); do kill -0 "$CPPID" 2>/dev/null || break; sleep 0.1; done
  if kill -0 "$CPPID" 2>/dev/null; then
    echo "FAIL (BUG-0304): $1, and the control plane is serving: tenants [$(c CPTENANTS)]"; exit 1
  fi
  wait "$CPPID" 2>/dev/null
  grep -q "Refusing to start" "$D/refuse.log" || { echo "FAIL: it stopped without saying why"; tail -3 "$D/refuse.log"; exit 1; }
  cmp -s "$S" "$D/damaged" || { echo "FAIL (BUG-0304): the damaged file was written over"; exit 1; }
  echo "  $1: it refuses to start, and leaves the file"
}
damage "one damaged byte" 100
damage "a damaged first byte" 0
cp "$D/good" "$S"; cp_start
[ "$(c CPTENANTS)" = "$TENANTS" ] || { echo "FAIL: the good file did not load again: $(c CPTENANTS)"; exit 1; }
echo "  the good file put back loads again"

echo "PASS: a change the control plane could not save is not made, a restart at"
echo "      an older version still reaches its proxies, and a damaged registry"
echo "      stops it (BUG-0302, BUG-0303, BUG-0304)."
