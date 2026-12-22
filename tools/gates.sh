#!/usr/bin/env bash
# SPDX-License-Identifier: Elastic-2.0
# The release gate, as a script instead of a checklist.
#
# docs/release-checklist.md has always LISTED these steps. That is not the
# same as having them: a list is retyped, and what gets retyped gets dropped.
# Every claim in this project that "the drills pass" has meant a shell
# one-liner reconstructed from memory, whose failures were summarised to one
# line and whose output was then thrown away — so a flake and a real bug
# looked identical, and telling them apart meant running everything again.
#
# So: the list lives here, the output is KEPT, and the exit status is the
# answer. `tools/gates.sh` before tagging; the checklist stays as the
# explanation of why each step exists.
#
# Usage: tools/gates.sh [stage ...]     (default: every stage but the opt-in msrv and docs)
#   check        fmt + clippy + tests, both feature configs
#   conformance  the compatibility oracle vs valkey, flint mem, flint rocks
#   drills       the core drills (the CORE list below is the count)
#   chaos        the two randomized chaos drills
#   docs         the 34 static assertions alone -- every grep, awk and python
#                scan over the tree, with no toolchain, no build and nothing
#                started. Seconds on a laptop. OPT-IN, and a no-op when asked
#                alongside another stage, which owns them as it always has.
#   msrv         does the workspace build at the rust-version Cargo.toml
#                declares? OPT-IN: valid as an argument, NOT in the default
#                set, because it installs a second toolchain and downloads a
#                separate dependency build. Run it when the declaration or the
#                dependency set changes.
#
# Logs land in $FLINT_GATE_LOGS (default $FLINT_DRILL_ROOT/flint-gates), one
# DIRECTORY PER RUN — <utc-stamp>-<short-sha>[-dirty]/<step>.log — kept whether
# the step passed or failed, and kept across the NEXT run. The newest 20 runs
# are retained; $FLINT_GATE_LOGS/latest points at the most recent.
#
# "Kept whether it passed or failed" was true within a run and false across
# runs until 2026-08-18: this was a flat directory the next run opened with
# `rm -rf`. See docs/bugs/0021 — telling a flake from a real bug IS a cross-run
# comparison, so the retention evaporated at exactly the moment it was needed.
#
# FLINT_DRILL_ROOT (default /tmp) is where every drill's scratch, seat logs
# and these gate logs live, and it is the volume the disk guard measures.
# Put drill I/O on another disk with:
#
#   FLINT_DRILL_ROOT=/Volumes/YourSSD/drillscratch tools/gates.sh
set -u

# STAGE ARGUMENTS, validated before anything else runs.
#
# This was one line — `STAGES="${*:-check conformance drills chaos}"`, with a
# `want()` that substring-matched against it — so an argument that was not a
# stage name matched nothing at all: every stage was skipped, FAILED stayed
# empty, and the script printed "GATES PASSED" and exited 0. `gates.sh --help`
# and `gates.sh drill` (the stage is `drills`) were both a green run of
# nothing, in under a second, and the singular/plural slip is the typo made at
# 1am. The release checklist names this script as the authority, so the answer
# it gave for an unrecognised argument was the most expensive one available.
#
# That is the failure this whole file was written against — a check that
# verifies nothing and reads as green — arriving through the argument channel.
# Found 2026-08-11 while adding bloom to CORE;
# docs/bugs/0009-unknown-stage-passes-the-gate.md is the write-up.
#
# So: fail closed on any unrecognised stage, and serve --help deliberately
# rather than through the same hole.
#
# Parsed BEFORE the `cd` (so $0 still resolves against the caller's directory)
# and before the log directory is cleared — `--help` should not delete the
# previous run's logs on its way to printing a usage block.
DEFAULT_STAGES="check conformance drills chaos"
# Valid as an argument, absent from the default run. `msrv` is here because it
# costs a toolchain download and a second dependency build for a question that
# only changes when the declaration or the dependency set does -- and because
# CI already runs it per push (.github/workflows/msrv.yml). This is the local
# and gate-box way to ask the same question, chiefly for the feature config
# that workflow does not cover.
# `docs` is here for a different reason from msrv: not because it is expensive
# but because it is a SUBSET, and putting a subset in the default run would mean
# asserting everything twice on every gate.
OPT_IN_STAGES="msrv docs"
ALL_STAGES="$DEFAULT_STAGES $OPT_IN_STAGES"
want() { case " ${STAGES} " in *" $1 "*) return 0 ;; *) return 1 ;; esac; }

# The header comment IS the usage text, printed out of the file itself. One
# copy, for the same reason the CORE list below has no second home.
usage() { awk '/^# Usage:/{u=1} u&&!/^#/{exit} u{sub(/^# ?/,""); print}' "$0"; }

for arg in "$@"; do
  case "$arg" in -h|--help) usage; exit 0 ;; esac
done
for arg in "$@"; do
  case " $ALL_STAGES " in
    *" $arg "*) ;;
    *)
      { echo "gates.sh: unrecognised stage: $arg"
        echo
        usage
        echo
        # Deliberately NOT the words of the verdict line: anything grepping
        # this output for the pass string must not match an explanation of
        # it. The same collision in the other direction (`^error` matching a
        # drill's "errors: 0") is recorded below.
        echo "Refusing to run. An unrecognised stage used to select no stage"
        echo "at all and still report the gate as green, which is worse than"
        echo "an error."
      } >&2
      exit 2 ;;
  esac
done
STAGES="${*:-$DEFAULT_STAGES}"

cd "$(dirname "$0")/.."

# ONE DIRECTORY PER RUN, not one file per step (docs/bugs/0021).
#
# This used to be a flat directory that the next run opened with `rm -rf`. So
# the retention this file was built to provide — "keep the output, a flake and
# a real bug look identical without it" — lasted exactly until the second run,
# which is the first moment the question can be asked. Worse than an
# overwrite: `rm -rf` also took the logs of steps the new run never reached,
# so re-running a subset erased evidence the subset had nothing to do with.
# It cost the failing log for BUG-0024 while that bug was being investigated.
#
# The run id carries the TREE as well as the time, because a log could not
# previously say which commit produced it, and two branches differing in one
# file was already enough to make identical line numbers disagree. A dirty
# tree says so — a bare sha for a tree with uncommitted changes names a
# commit that was never the thing under test.
_gate_tree_id() {
  local sha
  sha="$(git rev-parse --short HEAD 2>/dev/null)" || { echo "nogit"; return; }
  if [ -n "$(git status --porcelain 2>/dev/null)" ]; then
    echo "${sha}-dirty"
  else
    echo "$sha"
  fi
}

# Keep the newest N run directories. The id starts with a UTC timestamp, so a
# reverse sort BY NAME is a reverse sort by time and needs no stat(1). Bounded
# retention does not reintroduce the bug: the point is to survive the NEXT
# run, not to keep everything forever.
_gate_prune_runs() {
  local keep="$1" d n=0
  for d in $(ls -1 "$LOGS_ROOT" 2>/dev/null | sort -r); do
    [ -d "$LOGS_ROOT/$d" ] || continue
    [ "$d" = "latest" ] && continue
    n=$((n + 1))
    [ "$n" -le "$keep" ] && continue
    rm -rf "${LOGS_ROOT:?}/$d"
  done
}

# Refusing a drill outright throws a 25-minute run away over a collision that
# would have cleared on its own, so drills QUEUE here rather than fail:
# fleet_guard waits this long for a sibling's build to finish. Standalone
# drills keep the old behaviour (no wait) — the gate's choice, not the
# library's default. See BUG-0036.
#
# THE BUDGET IS PER DRILL, WHICH IS WHY IT IS SMALL. There are ~117 steps, so
# a generous per-drill budget multiplies: 900s each would let one long sibling
# sweep stall a gate for hours while every step waits its turn and times out
# in sequence. Two minutes absorbs the gap between cargo test binaries — the
# thing that actually interrupts a run — and a sweep longer than that is worth
# a human deciding to wait for, not 117 drills each discovering it alone.
export FLINT_DRILL_WAIT="${FLINT_DRILL_WAIT:-120}"

LOGS_ROOT="${FLINT_GATE_LOGS:-${FLINT_DRILL_ROOT:-/tmp}/flint-gates}"
mkdir -p "$LOGS_ROOT"
_gate_run_base="$(date -u +%Y%m%dT%H%M%SZ)-$(_gate_tree_id)"
GATE_RUN_ID="$_gate_run_base"
_gate_n=1
# Two runs inside one second collide on the id — gates_drill.sh does exactly
# that. Suffix rather than let the second run write into the first's directory.
while [ -e "$LOGS_ROOT/$GATE_RUN_ID" ]; do
  GATE_RUN_ID="$_gate_run_base.$_gate_n"; _gate_n=$((_gate_n + 1))
done
LOGS="$LOGS_ROOT/$GATE_RUN_ID"
mkdir -p "$LOGS"
ln -sfn "$GATE_RUN_ID" "$LOGS_ROOT/latest" 2>/dev/null || true
_gate_prune_runs 20

# Section 3 of the checklist, in its order. Adding a drill here is what puts
# it in the gate — there is no second list.
#
# AUDITED 2026-08-10. Until then this list held 48 of the 82 drills in
# tools/, and nothing recorded why the other 34 were absent — so "the gate is
# green" was a quieter claim than it sounded. All 34 were run: 31 passed, and
# they are now here. Two of them had been broken for weeks with nobody
# looking: lease_drill asserted a read behaviour the R1 stale-read fence
# changed on 2026-07-17 (fixed, 432a5d5), and the reply-assertion sweep found
# discarded writes throughout. A drill outside the gate rots, and rots
# silently.
# DRILLS THAT CANNOT SHARE THE BOX, and why this is a list rather than a fix.
#
# Everything else in CORE is isolated by construction: its own ports, its own
# scope directory, its own seats. These two are not, because the thing they
# ASSERT ON is global — free space on the runner's disk. disk_selffill fills a
# volume and requires the guard to refuse writes before the volume is full;
# disk_pressure requires a write to be ACCEPTED while space remains. Five
# concurrent RocksDB drills moving the free-space number underneath either one
# makes it read a value that is not about itself.
#
# Observed rather than theorised: both PASS serially and both PASS in one P=6
# run and FAIL in another — disk_pressure 4.3s/4.8s/FAIL, disk_selffill
# 23.7s/44.2s/FAIL. Intermittent in exactly the way a shared-resource
# assertion is, and no amount of waiting fixes it, unlike reseed's timing race.
#
# So they run ALONE, before the parallel batch. Costs ~30s of the ~12 minutes.
# evictable_pressure joins them for the same reason and one more. It asserts on
# free space (its own mounted image, but the image is a file on the runner's
# disk, and hdiutil/mkfs are heavy enough to move the number for anyone else
# reading it). And its subject is a TRIGGER that fires on a threshold: a drill
# whose whole premise is "the disk got full enough" cannot share a machine with
# five other drills writing to it. snapshot_pressure (BUG-0195) is the same
# shape: a small filesystem filled on purpose, asserted on its free space.
CORE_EXCLUSIVE="${FLINT_CORE_EXCLUSIVE:-disk_pressure disk_selffill evictable_pressure snapshot_pressure}"

CORE="${FLINT_CORE_ORDER:-kill_order bind_dial_sites seat_names restart repl kill_release failover proxy slot_migrate slot_map rebalance_execute expand_fill placed_tenant_rebalance subset_ratchet near_cache_cross_client
      bloom pubsub ns_escape coproc_cred coproc_channel coproc_family family_route family_route_cp coproc_forward coproc_budget coproc_exempt coproc_vec coproc_vec_tls coproc_vec_rebuild coproc_ft coproc_ft_unreadable
      tenant_quota token_rotation cert_reload_fleet controlplane_ha cp_kill_datapath
      decommission config_file federation_plumbing disk_pressure disk_selffill evictable_pressure snapshot_pressure ingest_saturation ctl_error
      client_compat proxy_registry reseed lag_cap lag_gate_log widowed_grace replica_starvation managed_slow_sync controller conn_cap
      promote_notice fleet_guard ctl_cpha upgrade anti_affinity attached_chaos
      async_flag async_writes txn_failure backup restore_ns backup_schedule
      backup_seat gc_sweep bigkey_delete keystat start_guard spawn_duplicate seat_log cold_start_roles
      build_stamp config_drift tenant_status proxy_conformance edge_roll
      cpha_roll admin_gated_proxy edge_ca_trust chaos_edge_tls
      cert_rotate control_tls controller_ha controller_managed controller_slow_master proxy_frozen_master proxy_cache_ryow flag_values inventory_values journal_drop accept_exhaustion controller_stall
      controller_multipair controlplane cp_growth cp_publish failover_bystander failover_churn failover_freshest handover_hold gates stall_evidence bug_state_markers adr_state_markers client_compat_fetch_reasons port_allocator internal_mtls json lease lease_after_repoint cp_restart_tenant_flags cp_refused_save
      fanout_timeout loaded_promote loading_visible m3_exit migrate_slots min_replicas node_tls proxy_backpressure
      proxy_cache proxy_tls read_under_stall replica_reads replica_stale_fence rw_isolation
      scan slot_cutover slot_cutover_recovery slot_move_retry slot_move_acked_writes slot_freeze_admitted slot_moved snapshot_restore
      tenant tenant_rebalance tenant_remove token_hash
      vital_thread fullsync_cutoff zombie_rejoin restore_cut backup_status cp_dead_core engine_write_fault engine_read_fault write_deadline fullsync_rate edge_reroute rewind_rejoin rewind_ack_space rewind_lower_space fullsync_ckpt_dir wal_headroom wal_budget evictable_ns evictable_agree min_replicas_survivable roll_shed proxy_chain
      walgap_quarantine three_member_repoint pipeline_nodelay batch_commit_failure build_read_failure cp_watch_idle reattach_node induced_ratchet collection_admission wal_window flintinfo_numeric host_verbs start_first_member_down verify_controller stream_groups_failover}"
CHAOS="chaos proxy_chaos chaos_unreadable hotkey_chaos"

# DELIBERATELY OUT, with the reason. An absence with no reason beside it is
# indistinguishable from an oversight, which is what the audit above had to
# spend an evening establishing.
#
#   backup_s3     needs a real bucket: exits 0 with "SKIP: set FLINT_S3_BUCKET".
#                 FLINT_GATE_STRICT=1 turns a SKIP into a FAIL, so adding it
#                 here would make the strict gate unrunnable without AWS.
#                 Run it by hand against a scratch bucket when touching the
#                 backup path.
#   fullsync_cap  FAILS on a fast host: "no replica was throttled — herd
#                 didn't overlap (raise the dataset size)". The drill cannot
#                 reliably create the condition it asserts on. Same family as
#                 the RPO/THROTTLED work — pressure, not scale. Fix before
#                 adding.
#   stop_sweep    STILL EXCLUDED, but the setup failure above is FIXED and the
#                 reason recorded here was wrong. It read: 'FAILS in setup:
#                 "fleet B did not start". It declares eight ports across two
#                 fleets, so a collision is the first thing to check.' It was
#                 not a collision. `$INVB` simply omitted `disposable on`, so
#                 flintctl REFUSED to bootstrap fleet B -- and the drill sent
#                 that refusal to /dev/null and ignored the exit status, so the
#                 only symptom anyone ever saw was the later assertion "fleet B
#                 did not start". One line of inventory, mis-diagnosed as a port
#                 problem for as long as this note has existed (BUG-0064).
#                 Both fleets now start (A=5 procs, B=5 procs) and the drill
#                 reaches its real test, where it fails differently:
#                 "FAIL: second start did not re-record pids". That is the
#                 symptom to work from now; it is a claim about `start` over a
#                 live fleet, not about setup.
#   stream_groups_rollback
#                 needs the previous release's flint-server, built from its
#                 tag: exits 0 with "SKIP: set FLINT_PREV_SERVER". A second
#                 full build per gate is not worth it for a check that matters
#                 only when how streams or groups are stored changes. Run it by
#                 hand then (ADR-0057; its header has the commands).
#   vec_filters_rollback
#                 needs the previous release's flint-vec, built from its tag:
#                 exits 0 with "SKIP: set FLINT_PREV_VEC". The same reason:
#                 it matters only when how a set's config row or VEC.SEARCH's
#                 options are read changes (ADR-0059; its header has the
#                 commands).

# THE LIST ABOVE IS NOW LOAD-BEARING, so it is a variable and not only prose.
# coproc_family and proxy_chain sat in tools/ registered nowhere for weeks:
# absent from CORE, absent from CHAOS, and absent from the block above whose
# own first line says an unexplained absence is indistinguishable from an
# oversight. The list was written to prevent exactly this and could not,
# because nothing checked that it was complete. A convention that depends on
# being remembered will be forgotten; assert_every_drill_accounted_for is what
# turns it into a check.
EXCLUDED="backup_s3 fullsync_cap stop_sweep stream_groups_rollback vec_filters_rollback"

# FLINT_GATE_STRICT=1 turns a SKIPPED drill into a FAILED one.
#
# Several drills exit 0 with a "SKIP:" line when a dependency is missing —
# client_compat without redis-py or node, disk_pressure without mkfs.ext4 or
# passwordless sudo. On a developer's laptop that is right: a macOS box has
# no mkfs.ext4 and should not fail the suite over it.
#
# In CI it is the opposite of right. CI is where "the gate is green" gets
# believed and merges get unblocked, and a drill that skipped is
# indistinguishable there from a drill that passed. A forgotten `pip install`
# would quietly delete client-compatibility coverage from every future run,
# and nothing would say so.
#
# So the environment that trusts the result is the environment that must
# refuse a skip.
FAILED=""
FAILED_LOGS=""
# Steps actually executed. A gate that ran nothing must not report a pass, and
# the argument validation above is only the hole we know about — this counts
# the work instead of trusting the dispatch, so a future refactor cannot
# reintroduce a green run of nothing by some other route.
RAN_STEPS=0
# Seats a drill left behind. The gate starts from a box with no Flint on it
# (assert_clean_box below), and every drill is supposed to clean up after
# itself, so anything alive after drill N came FROM drill N.
#
# Why this exists: on 2026-08-10 a single leaked seat turned into 24 reported
# failures. controlplane_drill passed, leaked its 6740 node — its cleanup
# matched `--port 673`, which covers 6730 and not 6740 — and every drill
# after it hit fleet_guard's refusal to run on a box holding Flint processes
# it does not own. fleet_guard was right; the gate's OUTPUT was the problem.
# It named 24 innocent drills and not the one that did it, which is the most
# expensive way for a suite to be wrong.
#
# So: attribute the leak to the drill that caused it, and clear it, so one
# leak costs one accurate failure rather than a cascade of false ones.
# Flint daemons running anywhere on this box. DELIBERATELY UNSCOPED — the
# scoping happens in _leaked_seats below, which needs to see everything in
# order to tell ours from someone else's.
_all_flint_seats() { pgrep -f 'target/release/flint-(server|proxy|controlplane|controller|agent)' 2>/dev/null; }

# Of those, the ones the NAMED DRILL could plausibly own (docs/bugs/0027).
#
# This used to be the unscoped list, and the caller kill -9'd it. So any Flint
# process on the box was attributed to whichever drill had just finished and
# destroyed — including another session's fleet. Measured on 2026-08-19: a
# peer's 4-seat TLS fleet on 7191-7194 was killed four times in one run, blamed
# on restart, ctl_error, proxy_tls and coproc_vec_rebuild, none of which had
# anything to do with it. fleet_guard had already refused those drills for the
# right reason, one layer down, and then this killed what it had declined to
# touch. tools/lib/fleet.sh exists because of exactly that harm — "anyone with
# a live Flint fleet on the same machine loses it" — and the gate reintroduced
# it above the abstraction written to prevent it.
#
# Ownership is decided the same way fleet.sh decides it: the drill's scope
# directory OR one of the ports it declares. Both are needed — a proxy started
# `--port 6666 --pairs ...` and a controller started `--pairs ... --id PX`
# carry no path at all, so a directory-only match would miss them.
# THE SCOPE DIRECTORY, NOT THE DRILL ROOT. The paragraph above already says
# ownership is "the drill's scope directory OR one of the ports it declares" --
# the code matched ${FLINT_DRILL_ROOT} instead, which is the parent of EVERY
# drill's scope. Serially that is only imprecise: one fleet is up, so the drill
# root and the drill's own scope select the same seats, and a stale orphan from
# an earlier drill gets misattributed to whoever finished last. Run two drills
# at once and it becomes destructive: every drill sees every sibling's seats as
# its own leak, and step() kill -9s them. That is the single hardest blocker to
# a parallel drills stage, and it was a comment describing a fix nobody wrote.
_leaked_seats() {  # <drill-name>
  local drill="tools/${1}_drill.sh" ports pid args scope scopes root
  root="${FLINT_DRILL_ROOT:-/tmp}"
  ports=$(grep -h '^fleet_init' "$drill" 2>/dev/null \
    | awk '{for (i = 3; i <= NF; i++) print $i}' | grep -E '^[0-9]+$' \
    | tr '\n' '|' | sed 's/|$//')
  # A drill may call fleet_init more than once; take every scope it declares.
  scopes=$(grep -h '^fleet_init' "$drill" 2>/dev/null | awk '{print $2}')
  for pid in $(_all_flint_seats); do
    args=$(ps -o args= -p "$pid" 2>/dev/null) || continue
    for scope in $scopes; do
      scope=${scope//\$\{FLINT_DRILL_ROOT\}/$root}
      scope=${scope//\$FLINT_DRILL_ROOT/$root}
      [ -n "$scope" ] || continue
      # Boundary, not substring: flint-cpha must not own flint-cpha-ctl.
      case "$args" in
        *"$scope"/*|*"$scope"|*"$scope "*) echo "$pid"; continue 2 ;;
      esac
    done
    [ -n "$ports" ] && echo "$args" | grep -qE "(^|[^0-9])($ports)([^0-9]|$)" && echo "$pid"
  done
}

# Flint daemons this drill cannot be shown to own. Reported, never killed.
#
# NOT "someone else's" — that is more than the check establishes. All that is
# known is that the argv carries neither this drill's scope directory nor a port
# it declares. Another session's fleet looks like that, and so does a drill that
# leaked a seat carrying neither marker. Reporting it as foreign would be the
# same confident attribution this whole check was just fixed for, pointed the
# other way.
#
# The sweep behind it stays GLOBAL on purpose (a peer's point). Scoping the KILL
# is what stops the damage; scoping the SEARCH as well would mean an absent
# report could equally mean "the box is clean" or "the check narrowed until it
# could not see". Global search, scoped kill: no report means no unaccounted
# Flint process anywhere on the machine.
_foreign_seats() {  # <drill-name>
  local mine; mine=$(_leaked_seats "$1" | tr '\n' ' ')
  local pid
  for pid in $(_all_flint_seats); do
    case " $mine " in *" $pid "*) ;; *) echo "$pid" ;; esac
  done
}


# MILLISECONDS, because integer seconds made two headline numbers wrong.
#
# `(%ss)` printed a floor, so a drill reading 1s was anywhere in [1,2) and one
# reading 0s could be 999ms. Ratios computed from that are worst exactly where
# they get quoted: a 10.67x speed-up claim on a 1.2s baseline is really
# 5.8x-11.5x, and one sub-second drill produced an 18x ratio by dividing by a
# floored zero. Absolute deltas survive truncation; ratios on short drills do
# not, and short drills are where contention shows up most.
#
# GNU date does this for free and is what CI runs. BSD date has no %N, so macOS
# pays one python3 spawn (~22ms) per timing call — two per drill, under 5s
# across the suite, and it buys back the only measurement the parallel work has
# been arguing over.
if date +%s%3N 2>/dev/null | grep -qE '^[0-9]{13}$'; then
  _now_ms() { date +%s%3N; }
else
  _now_ms() { python3 -c 'import time;print(int(time.time()*1000))'; }
fi

# FLINT_GATE_JOBS -- how many drills run at once.
#
# Default 1, which is byte-identical to the sequential gate this file has
# always run: same order, same step() calls, same accounting. Parallelism is
# opt-in because it is not free. Measured 2026-08-23 on a c7i.4xlarge, all 102
# CORE drills, same box: serial 1053s / 102 pass, P=4 326s / 98 pass -- 3.23x,
# and the four failures were all drills measuring the BOX where they meant
# their own fleet. Those are fixed (fleet_pids, _leaked_seats, fleet_guard peer
# detection); the knob stays opt-in until a parallel run has been green for a
# while, because the failure mode of getting this wrong is a gate that reports
# red for reasons that have nothing to do with the change under test.
#
# `auto` resolves to the core count. Prefer it to a literal: a number tuned on
# one machine is a machine-specific constant with no provenance, which is the
# same shape as the 2000ms disk-guard sample, the 0.4s respawn sleep and the
# 20s roll cooldown — each chosen where the thing it waited for was fast, each
# broken where it was not. `FLINT_GATE_JOBS=6` is right for a 4-vCPU runner,
# wrong on a 16-vCPU box, wrong again when the runner shape changes, and
# nothing here would notice.
#
# A literal is still allowed, because 6 on 4 vCPU was MEASURED (2.65x, three
# green runs) and `auto` would give 4, which was not. But every run now prints
# the core count and says when it is oversubscribed, so the trade is visible in
# the log rather than assumed — and a runner that silently changes shape shows
# up as a changed ratio instead of as unexplained flakiness.
# PERFORMANCE cores, not logical ones. On Apple silicon hw.ncpu counts
# efficiency cores that run a drill at roughly a third of the speed, so an M2
# reports 8 where only 4 are fast. Taking that number makes `auto` pick P=8,
# and — worse — makes the ratio line below compute 8/8 = 1.0 and stay SILENT,
# when the honest ratio against cores that can run a drill at speed is 2.0.
# That is beyond the 1.5 where saturation was already measured: the warning
# would go quiet exactly where oversubscription is worst.
#
# hw.perflevel0.logicalcpu is the P-core count and is absent on Linux and on
# Intel Macs, so the fallback chain covers every box we run on.
_gate_cores() {
  if sysctl -n hw.perflevel0.logicalcpu >/dev/null 2>&1; then
    sysctl -n hw.perflevel0.logicalcpu
  elif command -v nproc >/dev/null 2>&1; then nproc
  elif command -v sysctl >/dev/null 2>&1; then sysctl -n hw.ncpu 2>/dev/null || echo 1
  else echo 1; fi
}
GATE_JOBS="${FLINT_GATE_JOBS:-1}"
if [ "$GATE_JOBS" = "auto" ]; then
  GATE_JOBS=$(_gate_cores)
  echo "== FLINT_GATE_JOBS=auto -> $GATE_JOBS (core count)"
fi
case "$GATE_JOBS" in ''|*[!0-9]*) echo "FLINT_GATE_JOBS must be a positive integer or 'auto', got '$GATE_JOBS'"; exit 2 ;; esac
[ "$GATE_JOBS" -ge 1 ] || { echo "FLINT_GATE_JOBS must be >= 1, got $GATE_JOBS"; exit 2; }
if [ "$GATE_JOBS" -gt 1 ]; then
  _cores=$(_gate_cores)
  printf '== parallel: %s drills at a time on %s core(s) (%s drills/core)\n' \
    "$GATE_JOBS" "$_cores" \
    "$(awk -v j="$GATE_JOBS" -v c="$_cores" 'BEGIN{printf "%.2f", j/c}' 2>/dev/null || echo "?")"
  if [ "$GATE_JOBS" -gt "$_cores" ]; then
    echo "   OVERSUBSCRIBED. Measured cost of this on a 4-vCPU runner: +27% total"
    echo "   drill-time for 2.65x wall clock, and short drills inflating +27-34s."
    echo "   Per-drill DURATIONS are not measurements at this ratio — compare"
    echo "   timings against a JOBS=1 run, not against another oversubscribed one."
  fi
fi

# NO TWO DRILLS MAY DECLARE THE SAME PORT.
#
# Written after this bit twice in one afternoon. Both loaded_promote (6460/61)
# and loading_visible (6463/64) arrived from a branch that predated main giving
# 6460-6467 to proxy_chain, and both would have collided. A shared port is a
# startup failure in whichever drill loses the race, reported against the
# product rather than the clash — and serially it may not surface at all,
# because the drills have to overlap for it to bite.
#
# A drill declaring its OWN port twice is legal: controller_ha does, harmlessly,
# because ownership is not ambiguous.
# IS THIS A REAL CHECKOUT? gates_drill.sh forges a gates.sh into a bare
# directory holding nothing but tools/gates.sh — no tools/lib, no drills — to
# test argument dispatch without running the suite recursively. Every
# drill-scanning assertion is meaningless there, and the ones that predate this
# helper coped by accident: assert_no_duplicate_drill_ports sourced a
# drill-ports.sh that was not there, took `command not found` for an empty map,
# and passed. That is a check passing because it could not run, which is the
# defect these assertions exist to catch. Say it once, explicitly, and let the
# missing library be LOUD wherever drills actually are.
_have_drill_files() {
  set -- tools/*_drill.sh
  [ -f "$1" ]
}

assert_no_duplicate_drill_ports() {
  _have_drill_files || return 0
  . tools/lib/drill-ports.sh || {
    echo "GATES FAILED: tools/lib/drill-ports.sh is missing, but drill files are"
    echo "      present. The port checks would read an empty map and pass"
    echo "      without having examined anything."
    exit 1
  }
  local bad d decl used u map f b CHAOS_SPAN
  map=$(drill_declared_ports)
  # How many ports one --port-base claims. Read from the crate that defines the
  # contract; see the block-expansion comment below for why it is not copied.
  #
  # TRI-STATE, NOT A DEFAULT. If the constant cannot be read the honest answer
  # is "I could not look", and the two wrong ways to say that are both
  # available here: falling back to 8 would silently keep asserting against a
  # number the source may have changed, and skipping the expansion would report
  # every chaos drill as fully declared while it binds seven undeclared ports.
  # A gate that cannot read its own input fails.
  CHAOS_SPAN=$(sed -n 's/^pub const SPAN: u16 = \([0-9][0-9]*\);.*/\1/p' \
    crates/flint-chaos/src/cluster.rs 2>/dev/null | head -1)
  if [ -z "$CHAOS_SPAN" ]; then
    echo "GATES FAILED: cannot read SPAN from crates/flint-chaos/src/cluster.rs."
    echo "      --port-base claims SPAN ports and only the base is written in the"
    echo "      drill, so without this number the block expansion below would"
    echo "      pass every chaos drill without having checked it. If the constant"
    echo "      was renamed or moved, update this reader in the same commit."
    exit 1
  fi
  bad=$(printf '%s\n' "$map" | sort -n \
    | awk '{c[$1]=c[$1]" "$2} END {for (p in c) {n=split(c[p],a," "); if (n>1) print "    port "p" declared by"c[p]}}')
  if [ -n "$bad" ]; then
    echo "GATES FAILED: two drills declare the same port:"
    printf '%s\n' "$bad"
    echo "      A shared port is a startup failure in whichever drill loses,"
    echo "      reported as a product defect. tools/next-free-ports.sh N prints"
    echo "      a run of unclaimed ports."
    exit 1
  fi
  # AND EVERY PORT USED IN CODE MUST BE DECLARED.
  #
  # The declarations are not documentation: _fleet_ours identifies a drill's
  # pathless seats (a proxy is started with ports and no directory) by exactly
  # this list, and tools/next-free-ports.sh treats anything undeclared as
  # available. A drill using an undeclared port therefore owns a seat nothing
  # can attribute AND invites the next drill to be handed that port. True for
  # every drill as of 2026-08-24; this keeps it true.
  # The map is built ONCE. Calling drill_declared_ports per drill re-scanned
  # all 114 files each time -- ~13k scans, and 30s added to every gate run.
  # A check that taxes the gate that heavily is a check someone eventually
  # deletes, so its cost is part of whether it works.
  #
  # It was still being built TWICE — once above for the duplicate half and
  # again here — so the comment describing the fix outlived the fix. Reuse it.
  bad=""
  for f in tools/*_drill.sh tools/gates.sh; do
    case "$f" in
      *_drill.sh) d=$(basename "$f" _drill.sh) ;;
      # gates.sh is scanned for the same reason it is declared: its
      # conformance stage binds ports, so a port it uses and does not declare
      # is the same defect here as in any drill.
      *)          d=gates-conformance ;;
    esac
    decl=$(printf '%s\n' "$map" | awk -v d="$d" '$2==d {print $1}' | tr '\n' '|' | sed 's/|$//')
    [ -z "$decl" ] && continue
    # PORT SYNTAX, not "any four-digit number". The first version of this
    # matched every 6300-9999 literal and produced 22 hits, of which the real
    # ports were none: 8192 is a buffer size, 8000/8500 are timeouts, 9999 is a
    # slot. A check that cannot tell a port from a number that looks like one
    # reports the suite as broken and gets deleted, which is worse than not
    # having it.
    used=$(grep -v '^[[:space:]]*#' "$f" \
      | grep -oE '(--port|-p)[[:space:]]+[0-9]{4,5}|127\.0\.0\.1:[0-9]{4,5}' \
      | grep -oE '[0-9]{4,5}$' | sort -u)
    # `[-]-` AND NOT `\-\-`: a pattern starting with a literal dash looks like
    # an option to grep, and escaping the dash is the obvious fix. GNU grep
    # 3.8+ then warns `stray \ before -` once per invocation -- this loop runs
    # twice per drill, so it put 254 warning lines into every gate run, a
    # quarter of the output, reading as breakage in a passing gate. A bracket
    # expression stops the dash being read as an option without an escape, and
    # matches identically on both greps here.
    # AND THE PORTS NAMED IN ARGUMENTS THAT BIND, which the two forms above
    # cannot see. BUG-0086: controller_multipair spelled 6521 as `6521:$DIR`
    # inside --manage-pairs and nowhere else, so it was used, undeclared, and
    # invisible to every check in this file.
    #
    # WHY THESE TWO FLAG FAMILIES AND NOT A WIDER SCAN. A port literal is not
    # evidence of ownership -- the same bug measured six drills naming a port
    # they correctly do not declare (a freeze destination, a CP that must be
    # unreachable, a simulated peer's argv, two comments). What separates them
    # is not the spelling but the ARGUMENT: --manage-pairs/--manage-slots are
    # supervising flags. flint-controller parses their PORT:DIR specs into
    # Pair::managed (crates/flint-controller/src/main.rs), which spawns a
    # flint-server on each port and respawns it -- so those ports are bound by
    # this drill's own process tree, which is exactly what a declaration
    # claims. --pairs and --nodes take the same shape and build Pair::decision,
    # which only DIALS seats someone else runs; they stay unscanned, and that
    # is why fleet_guard's fake-peer 7788/7789 do not trip this.
    used="$used
$(grep -v '^[[:space:]]*#' "$f" \
      | grep -oE '[-]-manage-(pairs|slots)[[:space:]=]+"?[0-9][^"]*' \
      | tr ';,' '\n\n' | grep -oE '^[0-9]{4,5}:|[[:space:]="]+[0-9]{4,5}:' \
      | grep -oE '[0-9]{4,5}')"
    # A CHAOS BASE CLAIMS A BLOCK, NOT A PORT. --port-base N binds N+0 master,
    # N+1 replica, N+2 proxy and N+FIRST_POOL upward for replacement replicas.
    # Only N appears in the file, so a drill that declared just its base would
    # read as fully declared while binding seven more.
    #
    # SPAN IS READ FROM THE CRATE, never restated here. cluster.rs calls it "a
    # contract with the drills, so it lives here rather than being spelled out
    # in seven shell scripts" -- copying the 8 into the gate would make this
    # file the eighth place to keep in sync, which is the shape of defect
    # BUG-0086 is about.
    for b in $(grep -v '^[[:space:]]*#' "$f" | grep -oE '[-]-port-base[[:space:]=]+[0-9]{4,5}' | grep -oE '[0-9]{4,5}$'); do
      used="$used
$(seq "$b" $((b + CHAOS_SPAN - 1)))"
    done
    used=$(printf '%s\n' "$used" | grep -E '^[0-9]+$' | sort -u)
    for u in $used; do
      drill_is_dead_port "$u" && continue
      printf '%s\n' "$u" | grep -qE "^($decl)$" || bad="$bad
    $d uses $u in code but declares only: $(printf '%s' "$decl" | tr '|' ' ')"
    done
  done
  if [ -n "$bad" ]; then
    echo "GATES FAILED: a drill uses a port it never declared to fleet_init:$bad"
    echo "      fleet_init's port list is how _fleet_ours attributes seats that"
    echo "      carry no path, and how next-free-ports.sh knows what is taken."
    exit 1
  fi
}

# NO DRILL MAY CARRY A KILL PATTERN THAT REACHES ANOTHER DRILL.
#
# `pkill -9 -f "flint-server --port 67"` is a substring match, so it kills
# 6790, 6791 and 6792 as surely as 6700 — and those three belong to node_tls.
# Serially that is invisible: one fleet is up, and the only seats matching are
# the ones the drill meant. Run two drills at once and a truncated pattern is
# a remote SIGKILL aimed at whoever else is running, which lands as "seat died
# mid-drill" in a log that names no killer. It cost two rounds of elimination
# and a memory sampler to find, having twice been attributed to the OOM killer
# (peak memory: 792 MB of 15702 MB — it was never memory).
#
# The project had already found this twice, in controlplane_drill.sh and
# lease_drill.sh, and fixed it in those two files. A fix applied where the bug
# was SEEN and not where it LIVES is how the other twenty call sites survived.
# So: assert it, once, for every drill.
#
# Truncation is only a defect when the prefix reaches ANOTHER drill's declared
# ports; a drill sweeping its own range is a legitimate idiom and stays legal.
# EVERY DATA DIR THE SUITE CREATES MUST SIT UNDER A SCOPE ITS FILE DECLARES.
#
# The harness attributes a seat to a drill two ways: the scope prefix from
# `fleet_init`, or a port the same line declares. A seat matching neither is
# unattributable — `_foreign_seats` will report it and, correctly, refuse to
# kill it, because it cannot tell that seat from another session's fleet.
#
# Serially that costs nothing: nothing else is running to be confused. Under
# FLINT_GATE_JOBS>1 it is the difference between a green gate and a red one.
# failover declared `flint-failover` and created `flint-fo-{m,r}`, so its
# ZOMBIE — the one seat it starts outside fleet.sh's tracking — had no marker
# at all beyond a port, and died. 31m15s serial became 16m09s at P=3 the
# moment the two names agreed.
#
# Four more drills carried the same mismatch harmlessly, because every seat
# they start also carries a declared port. "Harmless today" is why this is a
# check and not a fixed list: the next drill to add an untracked seat under a
# name nobody declared reintroduces the bug, and would again present as one
# unrelated drill failing only in parallel.
assert_declared_scopes_cover_data_dirs() {
  local out rc
  out=$(python3 - <<'PY'
import glob, os, re, sys

# gates.sh IS SCANNED TOO. Its conformance stage mktemps a data dir under
# FLINT_DRILL_ROOT exactly as a drill does, and the tools/*_drill.sh glob was
# the only thing exempting it -- the same self-exemption
# assert_spawning_drills_declare_ports had to close in this file, for the same
# reason. A peer hit the identical shape from the other side: their duplicate
# -port check sourced a lib absent from the forged sandbox, built an empty map,
# and reported "no duplicates" on every run for as long as it existed. A scan's
# own coverage is the thing that has to be asserted, never assumed.
files = sorted(glob.glob("tools/*_drill.sh")) + ["tools/gates.sh"]

# TWO IDIOMS, which is why widening the glob was not a one-word edit. Every
# drill writes the literal `fleet_init $FLINT_DRILL_ROOT/flint-foo-` and
# mktemps `$FLINT_DRILL_ROOT/flint-foo-m.XXXXXX`, so a prefix test decides it.
# gates.sh instead declares `fleet_init "$CDIR"` -- the variable it just
# mktemped into. That is a STRONGER statement than any prefix, the declared
# scope IS the directory, but a prefix test reads it as the string `"$CDIR"`
# and calls it a violation. Resolving the variable is what makes the widened
# check true rather than merely louder.
#
# The template pattern also has to tolerate `${FLINT_DRILL_ROOT:-/tmp}`, which
# only gates.sh writes. Without that branch, adding gates.sh to the list scans
# it, matches nothing, and reports it clean -- a vacuous pass wearing the
# costume of new coverage, which is worse than the exemption it replaced.
MK   = re.compile(r'(?:([A-Za-z_][A-Za-z0-9_]*)=\$\()?'
                  r'mktemp -d "?\$\{?FLINT_DRILL_ROOT(?::-[^}]*)?\}?/([A-Za-z0-9_.-]+)')
INIT = re.compile(r'^[ \t]*fleet_init[ \t]+(\S+)', re.M)
VAR  = re.compile(r'^\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?$')

bad, seen_drills, seen_gates, ndrills = [], 0, 0, 0
for f in files:
    if not os.path.isfile(f):
        continue
    is_gates = os.path.basename(f) == "gates.sh"
    if not is_gates:
        ndrills += 1
    src = open(f, errors="replace").read()

    prefixes, varnames = [], set()
    for tok in INIT.findall(src):
        t = tok.strip('"').strip("'")
        m = VAR.match(t)
        if m:
            varnames.add(m.group(1))
        else:
            prefixes.append(t.rsplit("/", 1)[-1])
    if not prefixes and not varnames:
        continue

    for var, d in MK.findall(src):
        if is_gates:
            seen_gates += 1
        else:
            seen_drills += 1
        if var and var in varnames:
            continue
        if any(p and d.startswith(p) for p in prefixes):
            continue
        decl = " ".join(sorted(prefixes) + sorted("$" + v for v in varnames))
        bad.append("%s: creates '%s', declares %s" % (os.path.basename(f), d, decl))

# ARMED IN TWO INDEPENDENT PLACES, because one total is satisfiable by the
# wrong file. The moment gates.sh joined the list its own mktemp alone would
# hold any single count above zero forever, so a drill-side parser break would
# hide behind it: the guard would keep reporting "saw something" while seeing
# nothing that mattered. Splitting the counts is what keeps each side honest.
#
# gates_drill.sh forges a tree whose `step` is stubbed and runs a COPY of this
# script there -- it has to, since the gate runs that drill and an invocation
# reaching a real stage would run the suite from inside itself. That tree holds
# no *_drill.sh, so an empty drill-side scan is the correct answer there, not a
# broken parser. The first cut of this guard keyed on a bare zero and failed
# the forged run, turning the drill's own positive control red.
if ndrills and not seen_drills:
    print("the data-dir scan matched NOTHING across %d drills." % ndrills)
    print("  That is not a clean bill of health: the extractor is broken, or")
    print("  the mktemp idiom it keys on has changed. Fix the parser.")
    sys.exit(2)

# THE SECOND ANCHOR IS THE ONE THAT SURVIVES THE FORGED TREE. gates.sh's
# conformance stage mktemps exactly one dir under FLINT_DRILL_ROOT -- a fact
# about the very file this code lives in, so the scan can be held against a
# ground truth rather than against a count that only proves the loop ran. It is
# also the only arming that works where there are no drills at all, which is
# precisely the environment the guard above must stay silent in.
#
# If conformance legitimately stops creating one, this fires and the anchor is
# retired on purpose. That is the intent: a check whose own assumption has
# moved should demand a decision, not go quiet.
if os.path.isfile("tools/gates.sh") and not seen_gates:
    print("the scan found no FLINT_DRILL_ROOT data dir in tools/gates.sh,")
    print("  whose conformance stage creates one. Either the extractor broke,")
    print("  or conformance changed -- retire this anchor deliberately.")
    sys.exit(2)

if bad:
    for b in bad:
        print(b)
    sys.exit(1)
PY
  )
  rc=$?
  [ "$rc" = 0 ] && return 0
  if [ "$rc" = 2 ]; then
    echo "$out" | sed '1s/^/FAIL  /; 2,$s/^/      /'
    FAILED="$FAILED unscoped-data-dir-scan-empty"
    return 0
  fi
  echo "FAIL  data dir(s) outside every scope the file declares:"
  echo "$out" | sed 's/^/        /'
  echo "        The harness can only attribute a seat by its fleet_init scope"
  echo "        prefix or a declared port. One matching neither is invisible to"
  echo "        the leak check and unkillable by it — which is exactly how"
  echo "        failover's zombie broke the parallel gate (BUG-0047)."
  echo "        Widen the fleet_init scope, or name the dir under it."
  FAILED="$FAILED unscoped-data-dir"
}

assert_no_cross_drill_kill_patterns() {
  # NO DRILLS, NOTHING TO CHECK -- and this is the arm gates_drill.sh forges a
  # tree for: only tools/gates.sh, no tools/lib. Sourcing the library there is
  # a refusal about a tree that legitimately has no drills in it. Same guard
  # and same reason as assert_no_duplicate_drill_ports; see _have_drill_files.
  _have_drill_files || return 0
  local d pat owner port bad="" n_pat n_port
  # BOTH POPULATIONS FROM THE LIBRARY (BUG-0154). This rebuilt the port map
  # inline, and the copy had already drifted from `drill_declared_ports`: it was
  # unanchored, where the shared one anchors on `^fleet_init` after an
  # unanchored match once read a sibling check's own regex as a declaration of
  # 7001, and it did not scan gates.sh, whose conformance stage claims ports
  # exactly as a drill does. So this check was asking its question against a map
  # both looser and smaller than the one the duplicate check uses. The patterns
  # move into the library for the other half of the same bug: tools/
  # next-free-ports.sh could not see them, and suggested a port this check then
  # refused.
  . tools/lib/drill-ports.sh || {
    echo "GATES FAILED: tools/lib/drill-ports.sh is missing, so the cross-drill"
    echo "      kill-pattern check cannot read either population."
    exit 1
  }
  local portmap="$LOGS/.portmap" patmap="$LOGS/.patmap"
  drill_declared_ports > "$portmap"
  drill_kill_prefixes  > "$patmap"
  n_port=$(grep -c . "$portmap" || true)
  n_pat=$(grep -c . "$patmap" || true)
  # A COVERAGE REFUSAL, which every sibling check in this file has and this one
  # did not: a grep that stops matching certifies every drill by reading none of
  # them, and the result is indistinguishable from a clean tree.
  if [ "${n_port:-0}" -eq 0 ] || [ "${n_pat:-0}" -eq 0 ]; then
    echo "GATES FAILED: the cross-drill kill-pattern check examined ${n_pat:-0}"
    echo "      pattern(s) over ${n_port:-0} declared port(s). Zero of either means"
    echo "      the extractor stopped matching, not that the tree is clean."
    FAILED="$FAILED kill-cross-examined-nothing"
    return
  fi
  while read -r pat d; do
    while read -r port owner; do
      case "$port" in
        "$pat"*) [ "$owner" != "$d" ] && bad="$bad
    $d: pattern '--port $pat' also matches port $port, declared by $owner" ;;
      esac
    done < "$portmap"
  done < "$patmap"
  if [ -n "$bad" ]; then
    echo "GATES FAILED: a drill's kill pattern reaches another drill's ports:$bad"
    echo "      A truncated port in a pkill pattern is a substring match. It is"
    echo "      harmless while drills run one at a time and a remote SIGKILL the"
    echo "      moment they do not. Use fleet_kill (scoped to this drill's"
    echo "      fleet_init ports), or name the full port."
    exit 1
  fi
}

# A KILL PATTERN NAMES ITS OWN FLEET (BUG-0136).
#
# assert_no_cross_drill_kill_patterns above already refuses a pattern whose
# port is TRUNCATED, because "--port 757" is a substring match that reaches
# 7571. It reads only patterns that contain `--port`, and the defect that
# shipped contained no port at all:
#
#   pkill -9 -f "flint-controlplane --raft --node-id $LEADER "
#
# in THREE drills, each running a three-seat raft CP, each electing node 1. At
# 4-way parallelism every one of them killed the others' node 1. It was
# deterministic on the gate box and invisible for as long as the box ran the
# drills one at a time. Only cp_kill_datapath checked pkill's exit status, so
# only cp_kill_datapath ever said anything; the other two killed nothing,
# found the leader a peer's kill had elected, and PASSED.
#
# A check aimed at one shape of a defect, blind to the shape in front of it,
# is the thing this file exists to stop shipping. So: a pattern that names a
# flint component must also name something that belongs to THIS drill -- a
# port, or a path under FLINT_DRILL_ROOT. A pattern naming neither matches
# every fleet on the box.
assert_kill_patterns_name_their_own_fleet() {
  # NOT IN A FORGED TREE. gates_drill.sh runs a COPY of this script in a
  # directory holding nothing but tools/gates.sh, so "no patterns examined" is
  # the correct answer there and the coverage guard below would call it a
  # broken glob -- which is exactly what it did on its first real run, turning
  # the drill's own positive control red.
  _have_drill_files || return 0
  local out
  out=$(python3 - tools/*_drill.sh <<'KILLPY'
import os, re, sys

COMPONENT = re.compile(r'flint-(server|proxy|controlplane|controller|agent|vec)\b')
# A port lives in the pattern as the flag, as the controller's --nodes list, or
# as a variable whose NAME says port ($MPORT, $P1). Naming the port by
# variable is as scoped as naming it literally -- the drill declared it either
# way.
PORTISH = re.compile(r'--port\b|--nodes\b|\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?')
PORTVAR = re.compile(r'(PORT|^P[0-9]$)')
# ASSEMBLED, not spelled. This heredoc sits inside $( ), and bash 3.2 scans
# that body for quotes: an ODD number of apostrophes swallows the closing
# paren and the whole file stops parsing. Same reason the bug-citation check
# builds its backtick with chr(96).
_D, _S = chr(34), chr(39)
QUOTED = re.compile(_D + r'([^' + _D + r']*)' + _D + r'|' + _S + r'([^' + _S + r']*)' + _S)

bad, seen = [], 0
for path in sys.argv[1:]:
    try:
        lines = open(path, encoding='utf-8', errors='replace').read().split('\n')
    except OSError:
        continue
    # Variables in THIS file that derive from the drill scratch root. A pattern
    # mentioning one of them cannot reach another drill's fleet.
    scope = set(re.findall(r'^([A-Za-z_][A-Za-z0-9_]*)=\$\{?FLINT_DRILL_ROOT', "\n".join(lines), re.M))
    scope.add('FLEET_SCOPE')
    for i, line in enumerate(lines, 1):
        if line.lstrip().startswith('#') or 'pkill' not in line:
            continue
        quoted = [g for m in QUOTED.finditer(line) for g in m.groups() if g is not None]
        if not quoted:
            continue
        pat = quoted[-1]          # the pattern is the last quoted word on the line
        if not COMPONENT.search(pat):
            continue              # not a seat kill (fleet_guard's orphan marker)
        seen += 1
        ok = bool(re.search(r'--port\b|--nodes\b', pat))
        for v in re.findall(r'\$\{?([A-Za-z_][A-Za-z0-9_]*)\}?', pat):
            if PORTVAR.search(v) or v in scope:
                ok = True
        if not ok:
            bad.append("%s:%d\t%s" % (path, i, pat[:64]))
print("COVERAGE %d" % seen)
for b in bad:
    print(b)
KILLPY
) || { echo "FAIL  the kill-pattern scope check could not run"
       FAILED="$FAILED kill-scope-unrunnable"; return; }

  local cov
  cov=$(printf '%s\n' "$out" | sed -n 's/^COVERAGE //p')
  out=$(printf '%s\n' "$out" | grep -v '^COVERAGE ' || true)
  if [ "${cov:-0}" -eq 0 ]; then
    echo "FAIL  the kill-pattern scope check examined NO patterns -- a glob that"
    echo "        stopped matching reads exactly like a clean tree."
    FAILED="$FAILED kill-scope-examined-nothing"
    return
  fi
  if [ -n "$out" ]; then
    echo "FAIL  these kill patterns name a flint component but nothing that"
    echo "        belongs to the drill, so they match every fleet on the box:"
    printf '%s\n' "$out" | while IFS="$(printf '\t')" read -r loc pat; do
      echo "        $loc"
      echo "          \"$pat\""
    done
    echo "        Add a port the drill declares, or a path under its"
    echo "        FLINT_DRILL_ROOT scope. BUG-0136 is the write-up."
    FAILED="$FAILED kill-pattern-unscoped"
    return
  fi
  echo "  every kill pattern names its own fleet ($cov seat-kill pattern(s))"
}

run_core_drills() {
  local d rc secs
  if [ "$GATE_JOBS" -le 1 ]; then
    # THE SERIAL PATH IS DELIBERATELY UNCAPPED, and it is the one path
    # gates_drill.sh forges (it forces FLINT_GATE_JOBS=1 and stubs step), so
    # anything added here has to exist in a tree that holds only gates.sh.
    # It also does not need the cap: it reports each drill as it finishes, so
    # a hang is already attributable to the drill after the last PASS line.
    # BUG-0134 was about the parallel path, which reports nothing until the
    # whole batch returns.
    for d in $CORE; do step "$d" "drill-$d" bash "tools/${d}_drill.sh"; done
    return
  fi

  # ONE CAP, TWO CALLERS: the ALONE loop below through step(), and the
  # generated worker.sh. Sourced HERE rather than at the top of the file
  # because the forged tree above has no tools/lib -- and a missing cap must
  # refuse, not silently run uncapped.
  . tools/lib/drill-timeout.sh || {
    echo "GATES FAILED: tools/lib/drill-timeout.sh is missing, so drills would"
    echo "      run with no per-drill cap. BUG-0134: one hung drill then costs"
    echo "      the whole job with nothing reported. Refusing to run uncapped."
    exit 1
  }
  echo "  per-drill cap: ${FLINT_DRILL_TIMEOUT_S}s (FLINT_DRILL_TIMEOUT_S)"

  # PREBUILD, ONCE. Every drill runs its own cargo build. Several of those
  # against one target/ relink target/release/flint-server between differing
  # -p sets while a sibling fleet is mid-run, so a seat can be spawned from a
  # binary that is being replaced. Paying the build once up front makes each
  # drill's own build a no-op and closes that window.
  step "prebuild" "drill-prebuild" \
    cargo build --release -q --workspace --features flint-server/rocks,flint-backup/rocks

  # EXCLUSIVE FIRST, one at a time, through the same step() the serial path
  # uses so their accounting is identical. Filtered out of the parallel batch
  # below rather than merely ordered ahead of it — running them alone only
  # helps if nothing else is running.
  local par="" d_
  for d_ in $CORE; do
    case " $CORE_EXCLUSIVE " in
      *" $d_ "*) ;;
      *) par="$par $d_" ;;
    esac
  done
  local excl=""
  for d_ in $CORE_EXCLUSIVE; do
    case " $CORE " in *" $d_ "*) excl="$excl $d_" ;; esac
  done
  if [ -n "$excl" ]; then
    echo "  ==$(printf ' %s' $excl) run ALONE (they assert on shared disk state)"
    for d_ in $excl; do step "$d_" "drill-$d_" capped_drill "$d_"; done
  fi
  CORE="$par"
  echo "   $(printf '%s\n' $CORE | grep -c .) drills, $GATE_JOBS at a time"
  local res="$LOGS/.par"; rm -rf "$res"; mkdir -p "$res"
  # The worker is a FILE, not a function shipped through `xargs bash -c`:
  # that depends on quoting which breaks silently, and the breakage presents
  # as every drill failing at once.
  cat > "$res/worker.sh" <<'WORKER'
#!/usr/bin/env bash
if date +%s%3N 2>/dev/null | grep -qE '^[0-9]{13}$'; then
  _now_ms() { date +%s%3N; }
else
  _now_ms() { python3 -c 'import time;print(int(time.time()*1000))'; }
fi
# The same tools/lib/drill-timeout.sh gates.sh sourced: the cap a drill runs
# under must not depend on which of the two paths started it.
. tools/lib/drill-timeout.sh || {
  echo "worker: tools/lib/drill-timeout.sh is missing" >&2
  exit 125   # no .res written; the replay below reports the dead worker
}
d="$1"; log="$GATE_LOGS_DIR/drill-$d.log"; s=$(_now_ms)
capped_drill "$d" >"$log" 2>&1; rc=$?
printf '%s %s\n' "$rc" "$(( $(_now_ms) - s ))" > "$GATE_PAR_DIR/$d.res"
WORKER
  chmod +x "$res/worker.sh"

  export GATE_LOGS_DIR="$LOGS" GATE_PAR_DIR="$res"
  # Tells fleet_guard that another drill from THIS suite on the box is a peer,
  # not a foreign fleet. It still refuses a sibling PROJECT and still refuses
  # seats with no live peer lock behind them.
  export FLINT_DRILL_PARALLEL=1

  # MEMORY HIGH-WATER, SAMPLED WHILE IT MATTERS.
  #
  # Seats have twice been SIGKILLed mid-drill under parallelism with no
  # attributable killer: not a scope-prefix collision (checked, and fixed),
  # not a port collision (checked -- 442 declarations, all distinct), and not
  # the leak check (it runs after every drill has finished). The remaining
  # candidate is the kernel OOM killer, and "we think it was memory" is a
  # hypothesis, not a finding. So take the measurement during the window it
  # would happen in; the next occurrence then arrives with a number beside it
  # instead of another round of elimination. Silent on any host without
  # `free` -- an absent sampler must not look like a low reading.
  local memlog="$res/mem.peak"; echo 0 > "$memlog"
  ( while :; do
      _u=$(free -m 2>/dev/null | awk '/^Mem:/{print $3}')
      [ -n "$_u" ] && [ "$_u" -gt "$(cat "$memlog" 2>/dev/null || echo 0)" ] \
        && printf '%s\n' "$_u" > "$memlog"
      sleep 3
    done ) & local memwatch=$!

  printf '%s\n' $CORE | xargs -P "$GATE_JOBS" -n1 "$res/worker.sh"
  kill "$memwatch" 2>/dev/null
  unset FLINT_DRILL_PARALLEL GATE_LOGS_DIR GATE_PAR_DIR

  local peak total
  peak=$(cat "$memlog" 2>/dev/null || echo 0)
  total=$(free -m 2>/dev/null | awk '/^Mem:/{print $2}')
  if [ -n "$total" ] && [ "${peak:-0}" -gt 0 ]; then
    echo "   peak memory during the parallel drills: ${peak} MB of ${total} MB"
    if [ "$peak" -gt "$(( total * 85 / 100 ))" ]; then
      echo "   NOTE: that is within 15% of this box. A seat killed with no"
      echo "         attributable killer is then the OOM killer, not a harness"
      echo "         collision — lower FLINT_GATE_JOBS or use a larger box."
    fi
  fi
  # Direct evidence when the kernel log is readable; silent when it is not.
  dmesg 2>/dev/null | grep -iE 'killed process|out of memory' | tail -5 > "$res/oom.txt" 2>/dev/null || true
  if [ -s "$res/oom.txt" ]; then
    echo "   OOM killer fired during this run:"
    sed 's/^/     /' "$res/oom.txt"
  fi

  # REPLAY IN CORE ORDER, through the same step_report the serial path uses,
  # and AFTER every drill has finished -- which is also when the leak check is
  # most accurate, since nothing else is still legitimately holding seats.
  for d in $CORE; do
    if [ -f "$res/$d.res" ]; then
      read -r rc secs < "$res/$d.res"
    else
      # A worker that died without writing a result must not vanish from the
      # tally. An absent drill and a passing drill have to look different.
      rc=127; secs=0
      echo "FAIL: no result recorded for $d -- its worker died before writing one" >> "$LOGS/drill-$d.log"
    fi
    step_report "$d" "$LOGS/drill-$d.log" "${rc:-127}" "${secs:-0}"
  done
}

step() {  # step <name> <log-suffix> <command...>
  local name="$1" log="$LOGS/$2.log"; shift 2
  local start rc=0; start=$(_now_ms)
  "$@" >"$log" 2>&1 || rc=$?
  step_report "$name" "$log" "$rc" "$(( $(_now_ms) - start ))"
}

# THE VERDICT LIVES HERE, ONCE. step() runs one command and reports it; the
# parallel drills path runs many and reports each through this same function.
# A second reporter would drift from this one, and a gate whose serial and
# parallel modes disagree about what "failed" means is worse than having no
# parallel mode at all.
step_report() {  # step_report <name> <log> <exit-code> <elapsed-seconds>
  local name="$1" log="$2" rc="$3" ms="$4"
  # One decimal. Enough to stop a ratio being built on a floor, not so much
  # that a log line implies precision the clock does not have.
  local secs; secs=$(awk -v m="${ms:-0}" 'BEGIN{printf "%.1f", m/1000}')
  RAN_STEPS=$((RAN_STEPS + 1))
  if [ "$rc" = 0 ]; then
    # `SKIP:` and `SKIP (` are the two forms a drill uses to say "I did not
    # test this because a dependency was missing". Deliberately NOT plain
    # /SKIP/: attached_chaos prints "data plane SKIPPED (pass --probe ...)",
    # a known and documented limitation of that drill rather than a broken
    # environment, and failing every pull request over a pre-existing gap
    # would teach people to ignore this gate — the one outcome worse than
    # not having it.
    if [ -n "${FLINT_GATE_STRICT:-}" ] && grep -qE 'SKIP[: (]' "$log"; then
      printf 'FAIL  %-22s (%ss)  %s\n' "$name" "$secs" "$log"
      grep -m2 'SKIP' "$log" | sed 's/^/        /'
      echo "        skipped under FLINT_GATE_STRICT: install the dependency"
      echo "        or drop the drill from CORE deliberately, not by accident."
      FAILED="$FAILED $name(skipped)"
      return
    fi
    printf 'PASS  %-22s (%ss)\n' "$name" "$secs"
    # EVIDENCE SURVIVES A PASS. A drill may observe something worth keeping on
    # a run that still passes — controller_ha's bounded transient prints which
    # recovery path re-promoted the survivor, which is the exact line BUG-0042
    # has been waiting on since 08-22. But a passing run's logs die with the
    # gate box (the run.sh wrapper pulls logs only on FAILURE), so that
    # discriminator has plausibly printed on 16-vCPU runs all week into files
    # nobody kept. Any line a drill marks `EVIDENCE:` is surfaced here, into
    # the console stream the operator actually retains. Capped so a chatty
    # drill cannot turn the summary into a log.
    grep -m4 '^EVIDENCE:' "$log" 2>/dev/null | sed 's/^/        /'
  else
    printf 'FAIL  %-22s (%ss)  %s\n' "$name" "$secs" "$log"
    # The drill's OWN verdict first, then the looser patterns.
    #
    # This was one `grep -m1 -E '^(FAIL|error|REFUSING)'`, and `^error`
    # matched repl_drill's benign progress line "errors: 0, replies:
    # 50500". The gate therefore reported a passing statistic as the
    # diagnosis of a failure, and the actual FAIL line -- further down the
    # same file -- was never shown. Two runs were spent reading "errors: 0"
    # and wondering what was wrong with zero errors.
    #
    # A summary that can print a HEALTHY line as the reason for a failure
    # is worse than printing nothing, because it is read as the answer.
    # `^FAIL` is the drills' own contract (every one of them exits through
    # a `FAIL:` line); the rest are fallbacks for a drill that died before
    # reaching its own verdict.
    { grep -m1 -E '^FAIL' "$log" \
        || grep -m1 -E '^(REFUSING|thread .* panicked|error(\[|:))' "$log" \
        || tail -3 "$log"; } | sed 's/^/        /'
    FAILED="$FAILED $name"
    FAILED_LOGS="$FAILED_LOGS $log"
  fi

  # Leak check, on the PASS path as much as the FAIL path — the leak that
  # cost 24 false failures came from a drill that passed.
  #
  # DRILLS ONLY ($LEAKCHECK, set around the CORE/CHAOS loops). Not every step
  # is supposed to leave a clean box: the conformance stage starts its
  # servers in one step and RUNS AGAINST THEM in the four that follow, so a
  # blanket check reads that as a leak and kills the oracle the rest of the
  # stage needs. It did exactly that on 2026-08-10 — "conformance oracle
  # left 2 Flint processes running", then all four conformance steps failed
  # at 0s, a regression introduced by the fix for the previous cascade.
  #
  # "Every step must leave nothing behind" was an assumption, not a contract,
  # and it was wrong for the stage that happens to run first.
  local leaked; leaked=$([ -n "${LEAKCHECK:-}" ] && _leaked_seats "$name")
  local foreign; foreign=$([ -n "${LEAKCHECK:-}" ] && _foreign_seats "$name")
  if [ -n "$foreign" ]; then
    # NOT a failure and NOT killed. Someone else's fleet on a shared box is a
    # fact about the box, not a defect in this drill — and it is exactly what
    # this check used to destroy.
    echo "      note: $(echo "$foreign" | wc -l | tr -d ' ') Flint process(es) on this box are not attributable to $name"
    echo "            (no match on its scope dir or declared ports) — left running, not a failure."
    echo "            Another session's fleet looks like this; so would a leak carrying neither marker."
  fi
  if [ -n "$leaked" ]; then
    echo "      LEAKED: $name left $(echo "$leaked" | wc -l | tr -d ' ') Flint process(es) running"
    ps -o pid=,args= -p $(echo "$leaked" | tr '\n' ' ') 2>/dev/null \
      | sed 's/^/        /' | cut -c1-110
    echo "        Its cleanup does not cover every seat it starts. Prefer"
    echo "        fleet_kill (scoped to the drill's fleet_init ports) over a"
    echo "        hand-written pkill pattern, which goes stale silently."
    kill -9 $(echo "$leaked" | tr '\n' ' ') 2>/dev/null
    case " $FAILED " in
      *" $name "*) ;;
      *) FAILED="$FAILED $name(leaked)"; FAILED_LOGS="$FAILED_LOGS $log" ;;
    esac
  fi
}

# Dependency licences (deny.toml). Flint ships as binaries under a
# proprietary source-available licence, so a copyleft dependency would be a
# distribution problem, not a style one — and the day it arrives is the day
# nobody is looking at the dependency tree. The allow-list only protects
# anything if something runs it, which is what this step is for.
#
# Skips when cargo-deny is absent, like the other optional-dependency
# drills; FLINT_GATE_STRICT=1 promotes that skip to a failure, so CI and the
# gate box cannot quietly lose the check.
licence_check() {
  if ! command -v cargo-deny >/dev/null 2>&1; then
    echo "SKIP: cargo-deny not installed (cargo install --locked cargo-deny)"
    return 0
  fi
  cargo deny check licenses
}

# FREE DISK, checked before anything runs and named as the host problem it is.
#
# Every node starts a disk guard that sheds writes below `min-free 10% or 2 GiB`
# (#95). That guard is doing its job, but it does not distinguish "this cluster
# filled its disk" from "the laptop was already full" — so on a host below the
# threshold, drills fail as an application symptom. On 2026-08-09 the chaos
# drill died with
#
#     iter 12: writer saw no ack within 10000ms x2 of the kill
#
# and the cause was 2 MB: free space was 24,508,858,368 against a threshold of
# 24,510,719,590, and the node log said `disk guard: Ok -> Shed`. Eleven
# iterations had passed. Nothing in the gate's output pointed at the disk, so
# it read exactly like a replication regression on the eve of a release.
#
# A red gate has to name its own cause, or the next person spends an hour
# proving the product is fine. Refuse up front instead, and say the number.
# MEASURE THE VOLUME THE DRILLS ACTUALLY WRITE TO, which is the scratch root
# — not `.`. Those are the same filesystem in a plain checkout and DIFFERENT
# the moment either target/ or the scratch root is moved to another volume, a
# split this repo already has (target/ is commonly a symlink to an external
# SSD). Measuring `.` there reports the volume holding the source while every
# byte lands somewhere else: the guard would refuse on a full source disk the
# drills never touch, and — worse — pass while the volume they DO fill is
# nearly out. A guard that measures the wrong thing is not a weaker guard, it
# is a guard pointed away from the hazard.
_GATE_DISK_TARGET="${FLINT_DRILL_ROOT:-/tmp}"
mkdir -p "$_GATE_DISK_TARGET" 2>/dev/null || true
_gate_free_pct() { df -k "$_GATE_DISK_TARGET" | awk 'NR==2 {printf "%d", $4/$2*100}'; }
_GATE_FREE_PCT=$(_gate_free_pct)
if [ "${_GATE_FREE_PCT:-100}" -lt 12 ]; then
  echo "REFUSING TO RUN: only ${_GATE_FREE_PCT}% of this filesystem is free."
  echo
  echo "  Nodes shed writes below 10% (the disk guard), so drills would fail as"
  echo "  replication or ack timeouts with no mention of the disk. 12% is the"
  echo "  floor because a chaos run needs headroom of its own on top of the 10%."
  echo
  df -h "$_GATE_DISK_TARGET" | sed 's/^/  /'
  echo
  echo "  Free space and re-run, or set FLINT_GATE_SKIP_DISK=1 to override"
  echo "  (and read every failure with this in mind)."
  [ -n "${FLINT_GATE_SKIP_DISK:-}" ] || exit 2
  echo "  FLINT_GATE_SKIP_DISK=1 set — continuing anyway."
fi

# No drill may claim the DEFAULT cluster ports.
#
# fleet.sh decides ownership by scope directory OR port: a process on one of
# the drill's declared ports counts as the drill's own, so fleet_guard lets it
# through and fleet_kill sends it -9. That is right for a leaked seat and
# catastrophic for the real thing, because 7001/7002/7379/7500 is exactly what
# render-inventory.sh and the playground deploy. 7420 joined them with ops
# ADR-0050 step 5, which renders the vector co-processor there by default. Four public drills and one
# fleet drill claimed that block, which meant running the suite on a machine
# with a default-port cluster would kill it — silently, since the guard reads
# it as ours. That is the harm the guard exists to prevent, arriving through
# the port channel.
#
# Kept here rather than in fleet.sh because it is a property of the SET of
# drills, which no single drill can check about itself.
# THE BUG INDEX AND THE BUG FILES MUST AGREE, AND EVERY NUMBER IS ONE BUG.
#
# Ported from the private operator repo on 2026-09-02, where the same three defects were
# found, plus two this repo taught on the way in:
#
#   1. The table header carried TWO columns while 46 rows carried THREE. GFM
#      drops cells past the header count, so the detail column -- the part
#      worth reading -- rendered for nobody. 47 ragged rows.
#   2. NUMBER 0034 NAMED TWO FILES. One was indexed; the other had no title at
#      all, because it was never a standalone document -- both its commits are
#      titled BUG-0034 and it was a section of the same write-up. A duplicate
#      number is worse than a missing row: two documents answer to one
#      citation and a reader has no way to know they did not get the other.
#   3. A file with NO `# BUG-NNNN` heading is unciteable and, as 0034 showed,
#      invisible to a check that only asks whether the index mentions it.
#
# It fails when it cannot look, not only when it finds a gap: an unreadable
# README, or a bugs directory with no files, means this did not run. A matcher
# that finds nothing agrees with everything.
assert_induced_controls_have_not_regressed() {
  # ADR-0028 OBLIGATION 4, GIVEN A MECHANISM (OPS-0122).
  #
  # Obligation 4 -- a failure message must not name a cause the check has not
  # established -- was ACCEPTED 2026-09-04 with seven instances, and OPS-0121
  # was found the same day, live on both production boxes. Obligation 1 got
  # `FLINT_GATE_SUBJECT` and stopped recurring; obligation 4 got words.
  #
  # WHAT ACTUALLY CATCHES THIS CLASS is an induced-failure control: break the
  # thing on purpose and assert the message names what you broke. Every
  # instance fixed well this week has one -- BUG-0089 squatted a port,
  # BUG-0090 shrank a timeout to 1ms, OPS-0121 mutates the fixture's reason.
  #
  # SO THIS IS A RATCHET, NOT A RULE. It counts drills carrying such a control
  # and fails only when the count DROPS. That is deliberate:
  #
  #   - No exclusion list. BUG-0086 already recorded what those cost -- "a list
  #     saying these are fine is a second declaration to keep in sync with use"
  #     -- and a bare count has nothing to keep in sync.
  #   - It cannot redden a gate that is green today, including a peer session's.
  #     The only way to fail is to REMOVE a control, which is the thing worth
  #     refusing.
  #   - The matcher is deliberately loose. A loose matcher inflates the count,
  #     and an inflated FLOOR is the conservative error: it protects more than
  #     it should rather than less. A tight one would quietly permit deletions.
  local floor_file=tools/induced-control-floor.txt
  local n floor
  n=$(grep -lEi "positive control|induced|mutation control|deliberately break|squat" \
        tools/*_drill.sh 2>/dev/null | wc -l | tr -d ' ')
  local total
  total=$(ls tools/*_drill.sh 2>/dev/null | wc -l | tr -d ' ')

  # A MATCHER THAT FINDS NOTHING AGREES WITH EVERYTHING. If the glob missed
  # the corpus, this check did not run, and that is not a pass.
  if [ "$total" = 0 ]; then
    echo "FAIL  no tools/*_drill.sh found -- this check examined nothing."
    echo "        Either the drills moved or the glob is wrong; both are bugs"
    echo "        in this check, and neither is a green ratchet."
    FAILED="$FAILED induced-control-examined-nothing"
    return
  fi
  if [ ! -s "$floor_file" ]; then
    echo "FAIL  $floor_file is missing or empty -- the ratchet has no floor,"
    echo "        so it cannot tell a regression from a first run."
    FAILED="$FAILED induced-control-no-floor"
    return
  fi
  floor=$(tr -dc '0-9' < "$floor_file")

  if [ "$n" -lt "$floor" ]; then
    echo "FAIL  induced-failure controls dropped: $n of $total drills, floor $floor"
    echo "        A control was removed. These are what catch ADR-0028"
    echo "        obligation 4 -- a failure message naming a cause nobody"
    echo "        established -- and they are the only thing that ever has."
    echo "        Restore it, or lower $floor_file in the SAME commit and say"
    echo "        in the message which control went and why."
    FAILED="$FAILED induced-control-regressed"
    return
  fi
  if [ "$n" -gt "$floor" ]; then
    echo "NOTE  induced-failure controls: $n of $total drills (floor $floor)."
    echo "        The floor can be raised to $n -- do it in a commit, not here."
    echo "        This is a NOTE, not a failure: raising the bar must not redden"
    echo "        a gate for someone who merely added a drill."
  fi
}

assert_bug_titles_agree_with_status() {
  # A WRITE-UP'S TITLE IS WHAT THE INDEX SHOWS. docs/bugs/README.md renders the
  # H1's trailing marker, so a title that still says (OPEN) over a Status of
  # FIXED tells every reader of the index the opposite of the truth -- and it
  # is the cheapest possible drift, because closing a bug means editing the
  # Status line and the title is three words to the left.
  #
  # Found by sweeping: FOUR files had drifted -- 0012 and 0017 for fifteen
  # days, 0033 for fourteen, 0056 for nine. Each said (OPEN) above a Status
  # beginning FIXED. Nobody was misled into re-fixing one only because nobody
  # went looking; the index is the surface where that would happen.
  #
  # DELIBERATELY NARROW. The vocabulary in these files is rich and earned --
  # MITIGATED, SUBSUMED, RETRACTED, HALF SHIPPED, PARTIALLY CLOSED, GUARDED,
  # DECIDED AND APPLIED -- and a check that demanded the title restate the
  # Status exactly would fail on prose that is doing its job. So only the one
  # unambiguous contradiction is caught, in both directions:
  #
  #   title says OPEN (and nothing else)  over a Status that begins closed
  #   title says closed                   over a Status that begins OPEN
  #
  # Anything subtler is left alone on purpose. A check that fires on judgement
  # calls gets switched off, and then it catches nothing at all.
  local out
  out=$(python3 - <<'BTPY'
import glob, os, re, sys
# DONE AND BUILT ARE CLOSED (BUG-0180). The ops repo's index opens thirteen
# Status lines with DONE and two with BUILT, and neither word was in its copy
# of this list, so a row said OPEN for a month over a deployed fix (ops
# OPS-0324). This index uses neither today; the two repos share one
# convention, so they share one vocabulary. The same tuple is in the other bug
# check in this file; change both.
CLOSED = ("FIXED", "RESOLVED", "CLOSED", "SHIPPED", "RETRACTED", "SUBSUMED",
          "WONTFIX", "DONE", "BUILT")
bad = []
n = 0
compared = 0
total = 0
for f in sorted(glob.glob("docs/bugs/[0-9][0-9][0-9][0-9]-*.md")):
    total += 1
    head = open(f, encoding="utf-8", errors="replace").read()
    h1 = head.split("\n", 1)[0]
    m = re.search(r"\(([^)]*)\)\s*$", h1)
    if not m:
        continue
    n += 1
    marker = m.group(1).upper()
    sm = re.search(r"^\*{0,2}Status:?\*{0,2}\s*:?\s*(.{0,40})", head, re.M)
    if not sm:
        continue
    # The FIRST state word only: "MITIGATED ...; the gap is OPEN" is a
    # consistent Status, not a closed one, and must not read as either.
    # chr(96) rather than the character itself: this heredoc sits inside a
    # $( ), and bash goes looking for a matching backtick even in a QUOTED
    # heredoc there -- "unexpected EOF while looking for matching" on a line
    # that is Python, not shell.
    st = re.sub("[*_" + chr(96) + "]", "", sm.group(1)).strip().upper()
    first = re.split(r"[\s,;.·]+", st)[0] if st else ""
    title_open = "OPEN" in re.split(r"[^A-Z]+", marker) and not any(
        c in marker for c in CLOSED)
    title_closed = any(marker.split()[0].startswith(c) for c in CLOSED) if marker.split() else False
    compared += 1
    if title_open and first.startswith(CLOSED):
        bad.append((f, marker, st))
    elif title_closed and first == "OPEN":
        bad.append((f, marker, st))
# A glob that stops matching certifies every file by reading none of them.
if n == 0:
    print("NOFILES")
    sys.exit(0)
# And a file with no marker, or no Status line, is skipped -- correctly, since
# it has only one copy of the fact -- but a check that abstains silently reads
# exactly like one that examined everything. Say how many it actually held
# against each other.
print("COVERAGE %d %d" % (compared, total))
for f, marker, st in bad:
    print("%s\t(%s)\t%s" % (os.path.basename(f), marker, st[:60]))
BTPY
) || { echo "FAIL  the bug-title check could not run"; FAILED="$FAILED bug-titles-unrunnable"; return; }

  if [ "$out" = NOFILES ]; then
    echo "FAIL  the bug-title check matched NO write-ups -- it certified the"
    echo "        whole directory by reading none of it"
    FAILED="$FAILED bug-titles-examined-nothing"
    return
  fi
  local tcov
  tcov=$(printf '%s\n' "$out" | sed -n 's/^COVERAGE //p')
  out=$(printf '%s\n' "$out" | grep -v '^COVERAGE ' || true)
  if [ -n "$out" ]; then
    echo "FAIL  these write-ups contradict their own Status line in the title"
    echo "        the index renders:"
    printf '%s\n' "$out" | while IFS="$(printf '\t')" read -r f marker st; do
      echo "        $f"
      echo "          title $marker  vs  Status: $st"
    done
    FAILED="$FAILED bug-titles-contradict-status"
    return
  fi
  # shellcheck disable=SC2086
  set -- $tcov
  echo "  every bug title agrees with its own Status line \
($1 of $2 write-ups compared; the rest carry no title marker or no Status line)"
}

assert_bug_index_markers_agree_with_status() {
  # THE ROW IS WHAT A READER ACTS ON, and it is a SECOND copy of the state.
  # `assert_bug_titles_agree_with_status` holds each write-up's H1 against its
  # own Status line. It cannot see docs/bugs/README.md, where every row carries
  # its own marker -- so a row could say (OPEN) over a file that says FIXED and
  # nothing noticed.
  #
  # EIGHT of seventy marked rows had drifted when this was written: 0014, 0049,
  # 0051, 0052, 0053, 0056, 0061, 0065, every one saying OPEN over a Status
  # beginning FIXED or CLOSED, the oldest by ten days. The cost is not
  # hypothetical -- the session that added this check had already listed
  # BUG-0014 to Jeff as open work, having read it off this index the same
  # morning. That is the whole failure mode: the index exists so a number can
  # be read without opening the file, and a wrong row is worse than no row.
  #
  # 0056 is the one worth noticing. Its own Status records that its TITLE said
  # OPEN for nine days after the fix landed -- and the sweep that fixed the
  # title left this row saying OPEN too. A check aimed at one copy of a fact
  # does not reach the others.
  #
  # SAME NARROW RULE as the title check, deliberately: only the unambiguous
  # contradiction, in both directions. Markers here are richer than in a title
  # ("FIXED in code, UNCONFIRMED against a live recurrence" is a legitimate
  # row) and a check that fired on those would be switched off within a week.
  #
  # A THIRD RULE, ADDED 2026-09-05: a row with NO marker over a CLOSED Status.
  # The first version skipped those as "no second copy to disagree with", and
  # that was the gap -- an absent marker is not an absent claim. Everything
  # that scans this index classifies by substring (`undeployed.sh` does; so
  # does anyone grepping it), so a row with no state word reads as OPEN, and
  # over a Status of FIXED it misinforms exactly as loudly as a row that spells
  # OPEN out. FIFTEEN rows were in that state, three fixed within the previous
  # four days -- and BUG-0050 had already been reported to Jeff as open work an
  # hour before, read straight off this index by the session that then added
  # this rule.
  #
  # ONE DIRECTION ONLY. An unmarked row over an OPEN Status is honest: absence
  # reads as open and open is what it is. Requiring a word there would be
  # churn, and churn is how a check earns its way to being switched off.
  local out
  out=$(python3 - <<'BIMPY'
import glob, os, re, sys
# DONE AND BUILT ARE CLOSED (BUG-0180). The ops repo's index opens thirteen
# Status lines with DONE and two with BUILT, and neither word was in its copy
# of this list, so a row said OPEN for a month over a deployed fix (ops
# OPS-0324). This index uses neither today; the two repos share one
# convention, so they share one vocabulary. The same tuple is in the other bug
# check in this file; change both.
CLOSED = ("FIXED", "RESOLVED", "CLOSED", "SHIPPED", "RETRACTED", "SUBSUMED",
          "WONTFIX", "DONE", "BUILT")
try:
    idx = open("docs/bugs/README.md", encoding="utf-8", errors="replace").read()
except OSError:
    print("NOINDEX")
    sys.exit(0)


# The marker is the LAST parenthesised group whose first word is a state word.
# Rows put it at the end of the title cell OR the evidence cell -- both
# conventions are in use -- and both cells carry ordinary parentheses of their
# own, so position alone cannot find it and neither can vocabulary alone.
#
# A FUNCTION because the same grammar now reads two things: an index row, and a
# write-up's H1 for the files that carry their state there instead of on a
# Status line. One grammar, so a marker legible in one place is legible in the
# other.
# OPEN BY ITS WORD, NOT BY EQUALITY (BUG-0180). The closed words match by
# prefix, so "(FIXED; ...)" was a marker and "(OPEN, ...)" was not: BUG-0050's
# row ended "(OPEN, mechanism confirmed)" over a write-up that says FIXED, and
# the check read the row's earlier FIXED as its marker.
def is_open_word(w):
    return w.rstrip(";,.:") == "OPEN"


def state_marker(text):
    found = None
    for g in re.findall(r"\(([^)]*)\)", text):
        w = g.upper().split()
        if w and (is_open_word(w[0]) or any(w[0].startswith(c) for c in CLOSED)):
            found = g.upper()
    return found


marker_of = {}
for line in idx.split("\n"):
    m = re.match(r"\| (?:BUG-)?.?(\d{4})", line)
    if not m:
        continue
    # THE TITLE CELL WINS WHERE IT CARRIES A MARKER, because that is the one a
    # reader sees. Scanning the whole row takes the LAST state parenthetical,
    # and the evidence cell legitimately contains prose about earlier states --
    # so a stale marker in the title could be masked by a correct one further
    # right, and the row would pass while telling a reader the opposite.
    #
    # BUG-0101 was exactly that: title cell "(OPEN)" over a Status of CLOSED,
    # with "(CLOSED 2026-09-05 ...)" later in the evidence. The check read
    # CLOSED, agreed with the file, and passed; a session scanning this index
    # reported the bug to Jeff as open work on 2026-09-09.
    #
    # Falls back to the whole row when the title cell has none, which is the
    # common convention -- 0064, 0070 and 0071 keep both markers in the
    # evidence cell, and flagging those would be firing on prose.
    cells = line.split("|")
    title_cell = cells[2] if len(cells) > 2 else ""
    marker_of[m.group(1)] = state_marker(title_cell) or state_marker(line)

bad = []
unmarked_closed = []
compared = 0
via_title = 0
no_row = 0
no_row_marker = 0
no_claim = 0
total = 0
for f in sorted(glob.glob("docs/bugs/[0-9][0-9][0-9][0-9]-*.md")):
    total += 1
    key = os.path.basename(f)[:4]
    if key not in marker_of:
        no_row += 1                 # no row at all: nothing to hold it against
        continue
    row = marker_of[key]
    head = open(f, encoding="utf-8", errors="replace").read()
    sm = re.search(r"^\*{0,2}Status:?\*{0,2}\s*:?\s*(.{0,40})", head, re.M)
    # THE CLAIM IS NOT ALWAYS ON A `Status:` LINE. Twenty-one of the ninety-eight
    # write-ups put it in the H1 instead -- "BUG-0074 ... (FIXED 2026-08-29)" --
    # and carry no Status line at all. Those were skipped here AND by
    # `assert_bug_titles_agree_with_status`, which needs a Status line to hold a
    # title against. So for a fifth of this directory the title and the index
    # row were two copies of the state with NOTHING comparing them: the same gap
    # this check was added to close, one file convention over.
    #
    # Two had drifted, and neither was reachable before the fallback:
    #
    #   0070 -- title "FIXED and fleet-measured 2026-08-28" against a row whose
    #           last marker is "(OPEN -- nothing changed...)". That parenthetical
    #           is about the FIRST fix, which was built on the wrong mechanism
    #           and reverted; the same row then describes the sparse hint index
    #           that actually fixed it. The row is right and its marker is stale.
    #   0069 -- title "FIXED 2026-08-28" against a row whose FIXED is BOLD
    #           rather than parenthesised, so it carries no marker and reads as
    #           open.
    #
    # THE STATUS LINE STILL WINS where both exist: it is the maintained one, and
    # a title marker is a summary of it. The fallback only reaches files with no
    # Status line to prefer.
    if sm and sm.group(1).strip():
        # chr(96) rather than the character: this heredoc sits inside a $( ),
        # where bash looks for a matching backtick even in a QUOTED heredoc.
        claim = re.sub("[*_" + chr(96) + "]", "", sm.group(1)).strip()
        src = "Status"
    else:
        tm = state_marker(head.split("\n", 1)[0])
        if not tm:
            no_claim += 1           # no state claim in the file at all
            continue
        claim = tm
        src = "title"
        via_title += 1
    first = re.split(r"[\s,;.:·]+", claim.upper())[0]
    # AN ABSENT MARKER IS NOT AN ABSENT CLAIM, and skipping it here was the
    # gap. A row with no state word reads as OPEN to anyone scanning this index
    # -- so over a claim of FIXED the row says the opposite of the truth just as
    # loudly as a row that spells OPEN out. FIFTEEN were in that state when this
    # was added, three of them fixed within the previous four days, and one
    # (0050) had already been reported to Jeff as open work an hour earlier by
    # the same session that added this rule.
    #
    # ONLY IN THAT DIRECTION. An unmarked row over an OPEN claim is honest --
    # absence reads as open, and open is what it is -- so it stays unmarked
    # rather than being made to carry a word it does not need.
    if not row:
        if any(first.startswith(c) for c in CLOSED):
            unmarked_closed.append((os.path.basename(f), src, claim))
        else:
            no_row_marker += 1
        continue
    compared += 1
    st = claim.upper()
    words = row.split()
    if not words:
        continue
    if is_open_word(words[0]) and first.startswith(CLOSED):
        bad.append((os.path.basename(f), row, src, st))
    elif any(words[0].startswith(c) for c in CLOSED) and first == "OPEN":
        bad.append((os.path.basename(f), row, src, st))

# A scan that finds no markers certifies the index by reading none of it.
if compared == 0:
    print("NOMARKERS")
    sys.exit(0)
# SAY HOW MUCH WAS COMPARED, AND WHY THE REST WAS NOT. The earlier version
# derived the breakdown in shell as `marked - compared`, which is identically
# zero because those two counters were incremented on the same line -- so it
# reported "0 no Status line" while twenty-one files had none, and folded every
# other reason into "no index marker". A check that abstains silently reads
# exactly like one that examined everything; a check that MISREPORTS what it
# abstained on is worse, because the number looks like evidence.
print("COVERAGE %d %d %d %d %d %d"
      % (compared, total, via_title, no_row_marker, no_claim, no_row))
for f, row, src, st in bad:
    print("%s\t(%s)\t%s: %s" % (f, row[:70], src, st[:60]))
for f, src, st in unmarked_closed:
    print("%s\t(no marker on the row)\t%s: %s" % (f, src, st[:60]))
BIMPY
) || { echo "FAIL  the index-marker check could not run"; FAILED="$FAILED bug-index-markers-unrunnable"; return; }

  if [ "$out" = NOINDEX ] || [ "$out" = NOMARKERS ]; then
    echo "FAIL  the index-marker check found no marked rows -- it certified"
    echo "        docs/bugs/README.md by reading none of it"
    FAILED="$FAILED bug-index-markers-examined-nothing"
    return
  fi
  local cov
  cov=$(printf '%s\n' "$out" | sed -n 's/^COVERAGE //p')
  out=$(printf '%s\n' "$out" | grep -v '^COVERAGE ' || true)
  if [ -n "$out" ]; then
    # TWO SHAPES, NAMED APART. One row contradicts its write-up and another
    # says nothing over a write-up that is closed; calling both "contradicts"
    # would name a cause the check has not established for the second
    # (ADR-0028). The per-row line carries which.
    echo "FAIL  index row(s) that disagree with the write-up's own state:"
    printf '%s\n' "$out" | while IFS="$(printf '\t')" read -r f marker st; do
      echo "        $f"
      echo "          index $marker  vs  $st"
    done
    echo "        The row is what a reader acts on without opening the file,"
    echo "        and an ABSENT marker reads as OPEN to everything that scans"
    echo "        this index. Update it in the SAME commit that changes state."
    FAILED="$FAILED bug-index-markers-contradict-status"
    return
  fi
  # shellcheck disable=SC2086
  set -- $cov
  echo "  every bug index row agrees with its write-up's own state \
($1 of $2 compared, $3 of those against the H1 because the file has no Status \
line; skipped: $4 unmarked rows over an open write-up, $5 files that state \
nothing, $6 with no index row)"
}

assert_bug_index_agrees() {
  local idx=docs/bugs/README.md missing="" untitled="" dups b n h files=0
  if [ ! -s "$idx" ]; then
    echo "FAIL  $idx is missing or empty -- the bug index could not be read"
    echo "        This check did not run. That is not the same as passing."
    FAILED="$FAILED bug-index-unreadable"
    return
  fi
  for f in docs/bugs/[0-9][0-9][0-9][0-9]-*.md; do
    [ -e "$f" ] || continue
    files=$((files + 1))
    b=$(basename "$f"); n=${b%%-*}
    # Both key forms are legitimate here: early rows are keyed by filename,
    # later ones by number. Ask the question the index is FOR -- is this file
    # reachable -- not how it is spelled.
    grep -qE "^\| (BUG-$n|\`$b\`) \|" "$idx" || missing="$missing $n"
    h=$(head -1 "$f")
    case "$h" in
      "# BUG-$n"*) ;;
      *) untitled="$untitled $b" ;;
    esac
  done
  if [ "$files" -eq 0 ]; then
    echo "FAIL  no docs/bugs/NNNN-*.md files found -- this check examined nothing"
    echo "        Either the series moved or the glob is wrong; both are bugs in"
    echo "        this check, and neither is a green index."
    FAILED="$FAILED bug-index-examined-nothing"
    return
  fi
  dups=$(ls docs/bugs/[0-9][0-9][0-9][0-9]-*.md 2>/dev/null | xargs -n1 basename \
         | cut -c1-4 | sort | uniq -d | tr '\n' ' ')
  [ -n "$dups" ] && {
    echo "FAIL  bug number(s) naming more than one file: $dups"
    echo "        One citation, two documents, and no way for a reader to know"
    echo "        they did not get the other. Merge them or renumber."
    FAILED="$FAILED bug-number-dup"; }
  [ -n "$untitled" ] && {
    echo "FAIL  bug file(s) whose first line is not '# BUG-<its own number>':$untitled"
    echo "        An untitled write-up is uncitable, and invisible to a check"
    echo "        that only asks whether the index mentions it."
    FAILED="$FAILED bug-title"; }
  local ragged want
  ragged=$(awk -F'|' '
      !w && /^\| (Bug|File) \| / { w = NF-2; next }
      !w { next }
      /^\|[- ]*\|$/ { next }
      /^\| / { line=$0; gsub(/\\\|/,"",line); if (split(line,a,"|")-2 != w) printf " %d", NR }' "$idx")
  want=$(awk -F'|' '/^\| (Bug|File) \| /{print NF-2; exit}' "$idx")
  [ -n "$ragged" ] && {
    echo "FAIL  index row(s) whose cell count differs from the $want-column header:$ragged"
    echo "        GFM drops cells past the header, so those rows lose their"
    echo "        detail silently. Escape a literal pipe as \\| ."
    FAILED="$FAILED bug-index-ragged"; }
  local orphan
  orphan=$(grep -oE '^\| BUG-[0-9]{4} \|' "$idx" | grep -oE '[0-9]{4}' | sort -u \
           | while read -r q; do ls docs/bugs/"$q"-*.md >/dev/null 2>&1 || printf ' %s' "$q"; done)
  [ -n "$orphan" ] && {
    echo "FAIL  index row(s) naming a bug file that does not exist:$orphan"
    FAILED="$FAILED bug-index-orphan"; }
  [ -z "$missing" ] && return 0
  echo "FAIL  bug file(s) with no row in $idx:$missing"
  echo "        The index is how a number is read without opening the file."
  echo "        Add the row in the SAME commit as the write-up."
  FAILED="$FAILED unindexed-bugs"
}

assert_no_default_ports() {
  _have_drill_files || return 0
  . tools/lib/drill-ports.sh || {
    echo "GATES FAILED: tools/lib/drill-ports.sh is missing, but drill files are"
    echo "      present, so the default-port check would examine nothing."
    exit 1
  }
  local hits
  # THROUGH THE LIBRARY (BUG-0156). Its own scan anchored at column 0 and did
  # not join continuations, so an indented or wrapped `fleet_init 7001` -- the
  # one thing this check exists to forbid -- was invisible to it.
  hits=$(drill_fleet_init_lines | grep -E '[^0-9](7001|7002|7379|7500|7420)([^0-9]|$)' || true)
  [ -z "$hits" ] && return 0
  echo "FAIL  drills claim the default cluster ports (7001/7002/7379/7500/7420):"
  echo "$hits" | sed 's/^/        /'
  echo "        fleet_kill would -9 a real cluster on those ports and"
  echo "        fleet_guard would not object. Move the drill to a free block."
  FAILED="$FAILED default-ports"
}

# No two drills may claim the SAME port either.
#
# Ownership in fleet.sh is by scope directory OR port, so a shared port makes
# one drill adopt the other's leftovers: fleet_guard waves them through and
# fleet_kill sends them -9. In a serial suite the usual symptom is milder and
# more confusing — a seat from the previous drill that has not finished dying
# still holds the port, and the next drill's control plane times out waiting
# to bind.
#
# 23 collisions across 14 drill pairs were sitting here when this guard was
# written; the same defect in the fleet repo produced two spurious failures
# in two consecutive runs, each drill green in isolation, before anyone
# suspected the port map. A gate whose red means "unlucky ordering" is a gate
# people re-run instead of read.
#
# It also catches its author: the fleet copy of this check fired on a block
# picked by eyeballing adjacent numbers, within an hour of being added. That
# is the argument for a fail-closed list over careful intentions.
#
# There is no exemption any more, and that is the point. flint-chaos used to
# hardcode 6460/6470/7690, so drills driving it bound ports they could not
# declare — invisible to this check, which is how tenant_quota's control
# plane came to share 7690 with the chaos proxy unnoticed. The ports are a
# --port-base now, each chaos drill has its own block, and every port any
# drill binds is a port some drill declares.
# THE MIRROR OF THE OPS GATE'S CHECK, ON THE SIDE THAT INTRODUCES THE PROBLEM.
#
# The private ops repo has asserted this for a while; this repo did not, and
# the asymmetry has a cost: a drill added HERE can claim a port an ops drill
# already uses, pass this gate cleanly, and be pushed — with the collision only
# surfacing the next time someone happens to run an OPS gate. That happened on
# 2026-09-07: cp_kill_datapath took 6987, which quota_metering_drill.sh had,
# and it reached main before anything noticed.
#
# Running both suites on one machine, either can -9 the other's seats.
#
# SKIPS, LOUDLY, WITHOUT THE PRIVATE CHECKOUT. This repo is public and most
# clones will not have a sibling ops tree, so absence cannot be a failure — but
# it must not read as a pass either, because "no collisions" and "did not look"
# are the distinction this whole file exists to keep.
# EVERY DIAL CARRIES A BUDGET (BUG-0125).
#
# Three bugs in two days were one defect wearing different clothes: a caller
# states a reply budget with set_read_timeout, and the CONNECT in front of it
# is bounded by something else entirely -- flint-tls's CONNECT_BACKSTOP (3s, a
# ceiling on a blackholed peer) or, for connect_edge, nothing at all.
#
#   BUG-0122  the chaos client   3s dial vs single-digit-ms holds
#   BUG-0123  proxy discover_master   3s dial vs an 800ms reply
#   BUG-0124  controller observe()    3s dial x2 -> 19.8s worst detection
#
# Each was found by reading one function. The class is mechanical, so it is
# checked mechanically: a dial with no budget, sitting directly above a
# tighter reply timeout, is the shape. `_within` variants take a budget and
# are exempt by construction.
# A THREAD IN tools/ IS A DAEMON (BUG-0134).
#
# tenant_quota's isolation arm does `assert b"THROTTLED" not in b` while a
# load thread runs, and clears that thread's stop flag on the line AFTER the
# assertion. When the assertion fired on CI on 2026-09-12 the flag was never
# set; the thread was not a daemon, so CPython's shutdown joined it forever.
# The drill printed its traceback and hung. The job died at GitHub's
# 60-minute cap having reported nothing -- not for this drill, and not for the
# 129 that finished beside it, because the parallel batch only replays once
# xargs returns.
#
# A check whose FAILURE CANNOT BE REPORTED is the same defect as a check that
# cannot fail; this file already refuses four shapes of the latter. Two
# instances of this one shipped besides tenant_quota's: async_writes' sixteen
# storm threads and rw_isolation's, the second guarding an assertion written
# to fire.
#
# daemon=True is checked and not try/finally, because this is the property
# that makes the difference between a hang and a report, and it is the one a
# regex can see. It costs nothing where the thread is joined anyway: daemon
# governs interpreter SHUTDOWN, never join().
_gate_nondaemon_threads() {   # <files...> -> "path:line\tsource" per offender, then COVERAGE n
  python3 - "$@" <<'THREADPY'
import re, sys
THREAD = re.compile(r'threading\.Thread\s*\(')
DAEMON = re.compile(r'daemon\s*=\s*True')
seen = 0
for path in sys.argv[1:]:
    try:
        lines = open(path, encoding='utf-8', errors='replace').read().split('\n')
    except OSError:
        continue
    for i, line in enumerate(lines, 1):
        if THREAD.search(line):
            seen += 1
            if not DAEMON.search(line):
                print(f"{path}:{i}\t{line.strip()[:72]}")
print(f"COVERAGE {seen}")
THREADPY
}

assert_tools_threads_are_daemons() {
  _have_drill_files || return 0   # a forged tree has no tools/ to scan
  local probe out cov caught

  # POSITIVE AND NEGATIVE CONTROL, on a planted file. A detector that matched
  # nothing would certify the tree by reading none of it, and one that matched
  # everything would be deleted by the first person it lied to.
  probe=$(mktemp "${TMPDIR:-/tmp}/flint-thread-probe.XXXXXX") || {
    echo "FAIL  the daemon-thread check could not write its control file"
    FAILED="$FAILED daemon-thread-unrunnable"; return; }
  #
  # THE CONTROL LINES ARE ASSEMBLED, NOT WRITTEN. Spelled literally they are
  # matched by the very regex below -- this function lives in a file it scans,
  # and the first run of it reported ITSELF as the defect. Same trap, and the
  # same fix, as the license-header needle.
  printf 'x = threading.%s(target=f)\n' "Thread" > "$probe"
  caught=$(_gate_nondaemon_threads "$probe" | grep -c "^$probe:1")
  printf 'x = threading.%s(target=f, daemon=True)\n' "Thread" > "$probe"
  cov=$(_gate_nondaemon_threads "$probe" | grep -c "^$probe:1")
  rm -f "$probe"
  if [ "$caught" != 1 ] || [ "$cov" != 0 ]; then
    echo "FAIL  the daemon-thread check did not behave on its own controls"
    echo "        (planted non-daemon caught: $caught want 1; compliant"
    echo "        daemon flagged: $cov want 0). It cannot be trusted about"
    echo "        the tree until it is right about the two lines it was"
    echo "        handed."
    FAILED="$FAILED daemon-thread-controls"
    return
  fi

  out=$(_gate_nondaemon_threads tools/*.sh tools/lib/*.py tools/lib/*.sh) || {
    echo "FAIL  the daemon-thread check could not run"
    FAILED="$FAILED daemon-thread-unrunnable"; return; }
  cov=$(printf '%s\n' "$out" | sed -n 's/^COVERAGE //p')
  out=$(printf '%s\n' "$out" | grep -v '^COVERAGE ' || true)
  if [ "${cov:-0}" -eq 0 ]; then
    echo "FAIL  the daemon-thread check matched NO threads. A glob that stopped"
    echo "        matching reads exactly like a clean tree."
    FAILED="$FAILED daemon-thread-examined-nothing"
    return
  fi
  if [ -n "$out" ]; then
    echo "FAIL  these threads in tools/ are not daemons, so an exception on the"
    echo "        main thread hangs at interpreter shutdown instead of failing:"
    printf '%s\n' "$out" | while IFS="$(printf '\t')" read -r loc src; do
      echo "        $loc"
      echo "          $src"
    done
    echo "        Pass daemon=True. If the thread must be joined, join it --"
    echo "        daemon changes shutdown, not join. BUG-0134 is the write-up."
    FAILED="$FAILED nondaemon-thread"
    return
  fi
  echo "  every thread in tools/ is a daemon ($cov thread(s))"
}

assert_dials_are_bounded() {
  local out
  out=$(python3 - <<'DIALPY'
import re, glob, os, sys
DIAL = re.compile(r'flint_tls::(connect|connect_reloadable|connect_edge)\s*\(')
RT   = re.compile(r'set_(?:read|write)_timeout\(\s*Some\(\s*(?:std::time::)?Duration::from_(millis|secs)\((\d+)\)')
BARE = re.compile(r'(?<!\w)TcpStream::connect\s*\(')
# Coverage counts BOUNDED dials too -- DIAL deliberately does not match the
# _within forms (the '_' defeats the `\s*\(`), which is what kept the
# population shrinking as each site was fixed.
ANYDIAL = re.compile(r'flint_tls::(?:aio::)?connect(?:_reloadable|_edge)?(?:_within)?\s*\(')
BACKSTOP_MS = 3000
bad, scanned, dials = [], 0, 0
for path in sorted(glob.glob('crates/*/src/**/*.rs', recursive=True)):
    if path.startswith('crates/flint-tls/'):
        continue          # where the budgets are DEFINED
    scanned += 1
    lines = open(path, encoding='utf-8', errors='replace').read().split('\n')
    # Test modules dial loopback, where a connect cannot hang -- and they sit
    # at the bottom by convention, so the first #[cfg(test)] ends the region
    # this check is about. Bounded by a real marker, not by a line-distance
    # guess: the guess mis-skipped a live dial six lines under an unrelated
    # attribute while I was writing this.
    stop = next((n for n, x in enumerate(lines) if x.strip().startswith('#[cfg(test)]')), len(lines))
    for i, l in enumerate(lines[:stop]):
        code = l.split('//')[0] if not l.strip().startswith('//') else ''
        if not code.strip():
            continue          # a comment naming a dial is not a dial -- this
                              # check flagged its own fix's explanation first
        if ANYDIAL.search(code):
            dials += 1     # coverage counts EVERY dial, bounded or not --
                           # otherwise converting them all (the goal) empties
                           # the population and trips the no-dials guard below
        if '_within' in code:
            continue
        if BARE.search(code) and 'connect_timeout' not in code:
            # The wrapper may sit on this line (tokio::time::timeout(D, connect))
            # or on the one above it. Look at both; only the previous line was
            # checked at first, and that flagged the very fix this check exists
            # to bless.
            wrapped = 'timeout(' in code or 'timeout(' in lines[max(0, i - 1)]
            if not wrapped:
                bad.append((path, i+1, 'bare TcpStream::connect with no timeout', code.strip()[:58]))
            continue
        l = code
        if not DIAL.search(l):
            continue
        for j in range(i+1, min(i+8, stop)):
            m = RT.search(lines[j])
            if not m:
                continue
            ms = int(m.group(2)) * (1000 if m.group(1) == 'secs' else 1)
            if ms < BACKSTOP_MS:
                bad.append((path, i+1, f'reply bounded at {ms}ms, dial left on the {BACKSTOP_MS}ms backstop',
                            l.strip()[:58]))
            break
# A matcher that finds no dials certifies the tree by reading none of it.
# Counted across bounded AND unbounded dials, so this fires only when the
# matcher has genuinely stopped matching -- not when every dial is correct.
if dials == 0:
    print("NODIALS")
    sys.exit(0)
print("COVERAGE %d %d" % (dials, scanned))
for path, ln, why, src in bad:
    print("%s:%d\t%s\t%s" % (path, ln, why, src))
DIALPY
) || { echo "FAIL  the dial-budget check could not run"; FAILED="$FAILED dial-budget-unrunnable"; return; }

  if [ "$out" = NODIALS ]; then
    echo "FAIL  the dial-budget check matched NO dials -- it certified every"
    echo "        crate by reading none of them"
    FAILED="$FAILED dial-budget-examined-nothing"
    return
  fi
  local cov
  cov=$(printf '%s\n' "$out" | sed -n 's/^COVERAGE //p')
  out=$(printf '%s\n' "$out" | grep -v '^COVERAGE ' || true)
  if [ -n "$out" ]; then
    echo "FAIL  these dials are bounded by something other than their caller's"
    echo "        own budget (BUG-0122/0123/0124 were each one of these):"
    printf '%s\n' "$out" | while IFS="$(printf '\t')" read -r loc why src; do
      echo "        $loc"
      echo "          $why"
      echo "          $src"
    done
    echo "        Use flint_tls::connect_within / connect_reloadable_within /"
    echo "        connect_edge_within and pass the budget this call site has"
    echo "        already chosen for its reply."
    FAILED="$FAILED dial-without-budget"
    return
  fi
  # shellcheck disable=SC2086
  set -- $cov
  echo "  every dial carries a budget ($1 dial(s) across $2 source file(s))"
}

assert_cp_verbs_agree_across_paths() {
  # THE CONTROL PLANE HAS TWO DISPATCHERS, and the one most deployments run is
  # not the one the unit tests reach. `main.rs` serves the single-node control
  # plane by mutating `state::State` inline; `ha.rs` serves the Raft one by
  # proposing a `Mutation`, and `--raft` enters through `run_raft` ->
  # `ha::run_client`, which never touches `main.rs`'s dispatch at all. They
  # share the `Tenant` struct and nothing else.
  #
  # BUG-0148 was one verb: `CPMYSTATUS` -- ADR-0014 D3, the one command a
  # TENANT has to ask about itself -- dispatched in `main.rs` and absent from
  # `ha.rs`, whose match ends at `_ => ERR_UNKNOWN_CP_COMMAND`. Its siblings
  # CPMYUSAGE and CPMYCONFIG were in both, so it was a missed arm rather than
  # a decision, and `tenant_status_drill` covers D3 completely on ONE node
  # without --raft: every assertion it makes is true, about half the product.
  #
  # WHAT THIS CANNOT DO, said plainly because the number next door is the
  # reason: it compares verb TABLES, not behaviour. BUG-0146 is a verb present
  # in both arms where a fix landed in one -- six unit tests green, the product
  # unchanged -- and no textual check reaches that. This catches the arm
  # somebody forgot to ADD. Nothing here catches the arm somebody forgot to
  # UPDATE.
  local out
  out=$(python3 - <<'CPVPY'
import re, sys

def arms(path):
    try:
        s = open(path, encoding="utf-8", errors="replace").read()
    except OSError:
        return None
    # Match ARMS, not mentions: a leading-indent `b"CPX"` is the dispatch
    # form in both files. Doc comments and error strings name verbs too, and
    # counting those would have made the two sets agree by accident.
    return set(re.findall(r'^\s+b"(CP[A-Z]+)"', s, re.M))

m = arms("crates/flint-controlplane/src/main.rs")
h = arms("crates/flint-controlplane/src/ha.rs")
if m is None or h is None:
    print("UNREADABLE")
    sys.exit(0)
if not m or not h:
    # Either file restructured out from under the pattern. A check that finds
    # no arms certifies both dispatchers by reading neither.
    print("NOARMS %d %d" % (len(m), len(h)))
    sys.exit(0)
for v in sorted(m - h):
    print("single-node only\t%s" % v)
for v in sorted(h - m):
    print("raft only\t%s" % v)
print("COVERAGE %d %d" % (len(m), len(h)))
CPVPY
) || { echo "FAIL  the CP verb-parity check could not run"
       FAILED="$FAILED cp-verb-parity-unrunnable"; return; }

  case "$out" in
    UNREADABLE*)
      echo "FAIL  a control-plane dispatcher could not be read -- this check"
      echo "        examined nothing, which is not the same as passing"
      FAILED="$FAILED cp-verb-parity-unreadable"; return ;;
    NOARMS*)
      echo "FAIL  the verb-parity check matched NO dispatch arms ($out) --"
      echo "        it certified both control planes by reading neither"
      FAILED="$FAILED cp-verb-parity-examined-nothing"; return ;;
  esac
  local cov
  cov=$(printf '%s\n' "$out" | sed -n 's/^COVERAGE //p')
  out=$(printf '%s\n' "$out" | grep -v '^COVERAGE ' || true)
  if [ -n "$out" ]; then
    echo "FAIL  these control-plane verbs are dispatched by only ONE of the two"
    echo "        paths, so the fleets that run the other get ERR unknown command:"
    printf '%s\n' "$out" | while IFS="$(printf '\t')" read -r where verb; do
      echo "        $verb -- $where"
    done
    echo "        Add the missing arm. If a verb is deliberately one-sided, it"
    echo "        needs to be written down somewhere a reader will find it,"
    echo "        not left as a difference between two 1500-line files."
    FAILED="$FAILED cp-verb-one-sided"; return
  fi
  # shellcheck disable=SC2086
  set -- $cov
  echo "  both control-plane paths dispatch the same verbs ($1 single-node, $2 raft)"
}

# A PREMISE ABOUT ANOTHER REPO, PINNED TO THAT REPO.
#
# `_fleet_sibling_suite_running` decides whether a sibling project's fleet
# refuses ON SIGHT, and it decides it by reading a path that belongs to
# flint-kv: `${TMPDIR:-/tmp}/flint-kv-drill.lock`, which their `drill_lib.sh`
# takes with `mkdir` and reclaims when the holder is gone.
#
# NOTHING MADE THAT TRUE. It is a literal in our tree describing a literal in
# theirs. Rename or move it over there and `cat "$FLINT_SIBLING_LOCK/pid"`
# simply fails, the function returns 1, and the guard silently falls back to
# ppid alone -- which is the defect BUG-0155 is about, restored without a word.
#
# AND fleet_guard_drill CANNOT NOTICE. Case H2 overrides FLINT_SIBLING_LOCK
# with a fixture, and it MUST: creating or removing the real lock would corrupt
# a genuine flint-kv run sharing the box, which is the exact damage the guard
# exists to prevent. So every arm stays green while the premise underneath them
# is false. That is a check whose failure cannot be attributed -- the shape this
# suite has paid for repeatedly -- and the only place it can be caught is here,
# statically, against their tree.
#
# BOTH HALVES ARE CHECKED, because a constant that still matches is worth
# nothing if the mechanism behind it is gone. The path must agree AND
# drill_lib.sh must still take it with mkdir.
#
# SKIPS LOUDLY when no flint-kv checkout sits beside this one. The gate box
# syncs only this repo, so skipping is the COMMON case and must never read as a
# pass -- same shape, and the same reason, as assert_no_cross_repo_ports.
assert_verify_waits_out_registration() {
  # BUG-0159. `verify`'s controller check waits CONTROLLER_REGISTER_WINDOW for a
  # row to appear before calling the controller absent, and the controller
  # announces itself every REGISTER_EVERY. The two constants live in different
  # crates with nothing linking them: let the window fall to or under the
  # interval and `verify_after` reddens after every roll, on fleets that are
  # perfectly healthy -- the false alarm the window exists to prevent.
  #
  # Both numbers are READ. A grep that stops matching fails this check rather
  # than passing it, because "the constant is gone" and "the constants agree"
  # produce the same empty output otherwise.
  local win_line every_line win every
  win_line=$(grep -m1 'const CONTROLLER_REGISTER_WINDOW' crates/flint-ctl/src/main.rs 2>/dev/null)
  every_line=$(grep -m1 'const REGISTER_EVERY' crates/flint-controller/src/main.rs 2>/dev/null)
  win=$(printf '%s' "$win_line" | sed -n 's/.*from_secs(\([0-9][0-9]*\)).*/\1/p')
  every=$(printf '%s' "$every_line" | sed -n 's/.*from_secs(\([0-9][0-9]*\)).*/\1/p')
  if [ -z "$win" ] || [ -z "$every" ]; then
    echo "FAIL  the verify/controller registration budgets could not both be read:"
    echo "        flint-ctl CONTROLLER_REGISTER_WINDOW : ${win:-<not found>}"
    echo "        flint-controller REGISTER_EVERY      : ${every:-<not found>}"
    echo "        If either was renamed or removed, this check must be taught the"
    echo "        new name in the same commit -- an unreadable constant is not an"
    echo "        agreeing one."
    FAILED="$FAILED verify-register-window"
    return 0
  fi
  if [ "$win" -le "$every" ]; then
    echo "FAIL  verify waits ${win}s for a controller row while the controller"
    echo "        registers every ${every}s, so a control plane that restarted"
    echo "        can still know of no controller when the wait expires and"
    echo "        verify_after reddens a healthy roll (BUG-0159)."
    FAILED="$FAILED verify-register-window"
    return 0
  fi
  echo "  verify waits ${win}s for a controller row, past the controller's ${every}s registration tick"
}

assert_sibling_lock_path_is_pinned() {
  # RESOLVED FROM THE PRIMARY WORKTREE, not from `..`, and that is what makes
  # this check run at all. Every drill change here is made in a linked worktree
  # on the external SSD, where `../flint-kv/core` is nothing -- so a plain `..`
  # default would SKIP on the one machine that HAS a flint-kv checkout, and the
  # pin would be a check that never fires while reporting honestly every time.
  # `git rev-parse --git-common-dir` names the primary tree's .git whichever
  # worktree we are in; its grandparent is the directory the siblings share.
  local kv primary
  if [ -n "${FLINT_KV:-}" ]; then
    kv="$FLINT_KV"
  else
    kv="../flint-kv/core"
    if [ ! -f "$kv/tools/drill_lib.sh" ]; then
      # A FAILED `git` MUST NOT PRODUCE A PATH. Written as
      # `cd "$(git rev-parse --git-common-dir)/.."`, an empty substitution makes
      # that `cd "/.."`, which SUCCEEDS and returns `/` -- so a tree with no
      # .git at all yielded `//../flint-kv/core`, a plausible-looking directory
      # that can never exist. The gate box rsyncs the working tree without
      # .git, so it printed exactly that on the first run of this check. The
      # verdict was right (skip) and the reason it gave was fiction.
      local common=""
      common=$(git rev-parse --git-common-dir 2>/dev/null) || common=""
      if [ -n "$common" ] && [ -d "$common" ]; then
        primary=$(cd "$common/.." 2>/dev/null && pwd) || primary=""
        if [ -n "$primary" ] && [ "$primary" != "/" ]; then
          kv="$primary/../flint-kv/core"
        fi
      fi
    fi
  fi
  local theirs="$kv/tools/drill_lib.sh"
  if [ ! -f "$theirs" ]; then
    echo "  SKIP: no flint-kv checkout at $kv — the sibling lock path is NOT pinned"
    echo "        (expected on a gate box, which syncs only this repo; on a"
    echo "         machine with both checkouts this check does run)"
    return 0
  fi
  local ours_line ours their_line theirs_path
  ours_line=$(grep -m1 '^FLINT_SIBLING_LOCK=' tools/lib/fleet.sh 2>/dev/null)
  if [ -z "$ours_line" ]; then
    echo "FAIL  tools/lib/fleet.sh no longer defines FLINT_SIBLING_LOCK, so this"
    echo "        check compared nothing. If the sibling-lock mechanism was"
    echo "        removed, remove this assertion in the same commit."
    FAILED="$FAILED sibling-lock-unpinned"
    return 0
  fi
  their_line=$(grep -m1 '^DRILL_LOCK=' "$theirs" 2>/dev/null)
  if [ -z "$their_line" ]; then
    echo "FAIL  $theirs no longer defines DRILL_LOCK."
    echo "        _fleet_sibling_suite_running reads a lock that project has"
    echo "        stopped declaring, so it can only ever return 1 and the guard"
    echo "        is back to ppid alone (BUG-0155)."
    FAILED="$FAILED sibling-lock-unpinned"
    return 0
  fi
  # Our line carries the override wrapper; theirs does not. Compare the DEFAULT.
  ours=$(printf '%s\n' "$ours_line" \
    | sed -e 's/^FLINT_SIBLING_LOCK="\${FLINT_SIBLING_LOCK:-//' -e 's/}"$//')
  theirs_path=$(printf '%s\n' "$their_line" | sed -e 's/^DRILL_LOCK="//' -e 's/"$//')
  if [ "$ours" != "$theirs_path" ]; then
    echo "FAIL  the sibling lock this guard reads is not the one flint-kv takes:"
    echo "        fleet.sh default : $ours"
    echo "        their drill_lib  : $theirs_path"
    echo "        _fleet_sibling_suite_running would return 1 forever and the"
    echo "        sibling guard would silently revert to ppid alone, with every"
    echo "        arm of fleet_guard_drill still green (case H2 uses a fixture)."
    FAILED="$FAILED sibling-lock-unpinned"
    return 0
  fi
  if ! grep -q 'mkdir "\$DRILL_LOCK"' "$theirs" 2>/dev/null; then
    echo "FAIL  flint-kv still declares DRILL_LOCK but no longer takes it with"
    echo "        mkdir in $theirs."
    echo "        The path agreeing is not the premise -- a live run HOLDING it"
    echo "        is. If they moved to a different mechanism, this guard needs"
    echo "        to read that one instead of a file nobody writes."
    FAILED="$FAILED sibling-lock-unpinned"
    return 0
  fi
  echo "  the sibling lock this guard reads is the one flint-kv takes ($ours)"
}

# Where the ops checkout is, resolved the way assert_sibling_lock_path_is_pinned
# above already resolves flint-kv -- and for the reason its comment gives:
# every change here is made in a LINKED WORKTREE on the external SSD, where a
# plain `..` is nothing, so the bare default made this check skip on precisely
# the machines that have both repos. FLINT_OPS overrides; otherwise the primary
# worktree's parent, because `git rev-parse --git-common-dir` names the primary
# tree's .git whichever worktree we are in.
#
# A FAILED `git` MUST NOT PRODUCE A PATH, the same trap that function records:
# an empty substitution turns `cd "$(...)/.."` into `cd "/.."`, which SUCCEEDS
# and yields `/`.
_ops_checkout() {
  local ops common primary
  if [ -n "${FLINT_OPS:-}" ]; then
    printf '%s' "$FLINT_OPS"
    return 0
  fi
  ops="../flint-cache"
  if [ ! -d "$ops/tools" ]; then
    common=$(git rev-parse --git-common-dir 2>/dev/null) || common=""
    if [ -n "$common" ] && [ -d "$common" ]; then
      primary=$(cd "$common/.." 2>/dev/null && pwd) || primary=""
      if [ -n "$primary" ] && [ "$primary" != "/" ] && [ -d "$primary/../flint-cache/tools" ]; then
        ops="$primary/../flint-cache"
      fi
    fi
  fi
  printf '%s' "$ops"
}

# The ops drills AS OF ITS origin/main, materialised into a temp dir so the
# existing drill_declared_ports can read them unchanged.
#
# THE REF, NOT THE TREE, AND THE ORDER OF THESE TWO FIXES IS THE WHOLE POINT.
# Making the resolution work while still reading the tree is WORSE than the
# skip it replaces: measured 2026-09-20, the checkout the resolution finds is
# ~/dev/flint-cache at 1295 commits behind, and comparing against its TREE
# reports an overlap on 7461-7463 -- which is ops OPS-0271, fixed on
# 2026-09-19 by moving the fleet drill to 7485-7488. Against its origin/main
# the overlap is empty, and 0 ops drills on that ref claim 7461-3 today. So
# resolving without reading the ref would have turned a silent gap into a red
# public gate blaming the ops repo for a bug closed two days earlier.
#
# Prints the provenance on line 1 and the temp dir on line 2; the caller
# removes the dir.
_ops_drills_at_ref() {  # <ops-dir>
  local d=$1 t f
  t=$(mktemp -d) || { printf 'unreadable\n\n'; return 1; }
  local listed
  listed=$(git -C "$d" ls-tree -r --name-only origin/main tools/ 2>/dev/null | grep '_drill\.sh$')
  if [ -n "$listed" ]; then
    mkdir -p "$t/tools"
    # `while read`, not `for f in $listed`: the unquoted form depends on the
    # shell's word-splitting, and a probe of this function run under zsh
    # treated the whole newline-joined list as ONE filename and reported zero
    # ops ports. gates.sh is bash so the real path was fine, but a function
    # whose correctness depends on which shell sourced it is one measurement
    # away from a confident wrong answer.
    while IFS= read -r f; do
      [ -n "$f" ] || continue
      git -C "$d" show "origin/main:$f" > "$t/$f" 2>/dev/null
    done <<< "$listed"
    # $t/tools, NOT $t: drill_declared_ports takes the directory CONTAINING the
    # drills, and the tree branch below returns "$d/tools". Returning the temp
    # ROOT here made the two branches disagree, so the ref path compared against
    # an EMPTY set and reported "no port is claimed" every time -- a false pass
    # produced by the fix itself, caught by the coverage-kept control below.
    printf 'origin/main\n%s\n' "$t/tools"
    return 0
  fi
  rm -rf "$t"
  if [ -d "$d/tools" ]; then
    printf 'working-tree\n%s\n' "$d/tools"
    return 0
  fi
  printf 'unreadable\n\n'
  return 1
}

assert_no_cross_repo_ports() {
  local ops prov opsdir cleanup=""
  ops=$(_ops_checkout)
  if [ ! -d "$ops/tools" ]; then
    echo "  SKIP: no ops checkout at $ops — cross-repo port overlap NOT checked"
    return 0
  fi
  . tools/lib/drill-ports.sh || {
    echo "GATES FAILED: tools/lib/drill-ports.sh is missing, so the cross-repo"
    echo "      port check would compare two empty sets and pass."
    exit 1
  }
  # CONTROLS, because every arm of this check is an ABSENCE and BUG-0156
  # already had to widen it once for reading too little. A fixture ops repo
  # whose TREE claims a port this repo uses and whose origin/main does not --
  # which is the 7461-7463 situation exactly: ops OPS-0271 moved the fleet
  # drill to 7485-7488 on 2026-09-19, and a checkout 1295 commits behind still
  # shows the old claim.
  local cfx cport cprov cdir
  cport=$(drill_declared_ports | awk 'NR==1 {print $1}')
  cfx=$(mktemp -d) || {
    echo "FAIL  no temp dir for the cross-repo port control"
    FAILED="$FAILED cross-repo-ports-control"
    return 0
  }
  mkdir -p "$cfx/ops/tools"
  printf 'fleet_init a/b 65001\n' > "$cfx/ops/tools/fixture_drill.sh"
  if git -C "$cfx/ops" init -q 2>/dev/null \
     && git -C "$cfx/ops" add -A 2>/dev/null \
     && git -C "$cfx/ops" -c user.email=d@d.invalid -c user.name=d commit -qm fx 2>/dev/null \
     && git -C "$cfx/ops" update-ref refs/remotes/origin/main HEAD 2>/dev/null; then
    # the TREE now claims one of OUR ports; the ref still does not
    printf 'fleet_init a/b %s\n' "$cport" > "$cfx/ops/tools/fixture_drill.sh"
    cprov=$(_ops_drills_at_ref "$cfx/ops" | head -1)
    cdir=$(_ops_drills_at_ref "$cfx/ops" | sed -n 2p)
    if [ "$cprov" != origin/main ]; then
      echo "FAIL  the ops read did not prefer origin/main over the working tree"
      FAILED="$FAILED cross-repo-ports-control"; rm -rf "$cfx"; return 0
    fi
    if [ -n "$(comm -12 <(drill_declared_ports | awk '{print $1}' | sort -u) \
                        <(drill_declared_ports "$cdir" | awk '{print $1}' | sort -u))" ]; then
      echo "FAIL  a port claimed only in the ops WORKING TREE was reported as a"
      echo "        collision -- that is the 7461-7463 shape, where a checkout"
      echo "        1295 commits behind still shows a claim OPS-0271 removed"
      FAILED="$FAILED cross-repo-ports-control"; rm -rf "$(dirname "$cdir")" "$cfx"; return 0
    fi
    rm -rf "$(dirname "$cdir")"
    # COVERAGE KEPT: the same port ON THE REF must still be found.
    git -C "$cfx/ops" add -A >/dev/null 2>&1
    git -C "$cfx/ops" -c user.email=d@d.invalid -c user.name=d commit -qm collide >/dev/null 2>&1
    git -C "$cfx/ops" update-ref refs/remotes/origin/main HEAD 2>/dev/null
    cdir=$(_ops_drills_at_ref "$cfx/ops" | sed -n 2p)
    if [ -z "$(comm -12 <(drill_declared_ports | awk '{print $1}' | sort -u) \
                        <(drill_declared_ports "$cdir" | awk '{print $1}' | sort -u))" ]; then
      echo "FAIL  a port claimed on the ops ref was NOT reported -- the fix"
      echo "        traded the stale-tree false alarm for no coverage at all"
      FAILED="$FAILED cross-repo-ports-control"; rm -rf "$(dirname "$cdir")" "$cfx"; return 0
    fi
    rm -rf "$(dirname "$cdir")"
    echo "  control: the ops ref is read, not its tree, and a real overlap is still found"
  else
    echo "  note: no usable git for the cross-repo port control, so it did not run"
  fi
  rm -rf "$cfx"

  local at
  at=$(_ops_drills_at_ref "$ops")
  prov=$(printf '%s\n' "$at" | head -1)
  opsdir=$(printf '%s\n' "$at" | sed -n 2p)
  if [ "$prov" = unreadable ] || [ -z "$opsdir" ]; then
    echo "  SKIP: $ops has no readable tools/*_drill.sh — cross-repo port overlap NOT checked"
    return 0
  fi
  # the dir returned is <temp>/tools, so the thing to remove is its parent
  [ "$prov" = origin/main ] && cleanup="$(dirname "$opsdir")"
  local shared
  # THE LIBRARY ON BOTH SIDES (BUG-0156). The scan here saw neither repo's
  # continuation-wrapped or indented declarations, and neither harness's own
  # conformance ports -- this repo's 6388-6390 were never compared against ops
  # at all.
  shared=$(comm -12 \
    <(drill_declared_ports | awk '{print $1}' | sort -u) \
    <(drill_declared_ports "$opsdir" | awk '{print $1}' | sort -u))
  if [ -z "$shared" ]; then
    echo "  no port is claimed by both this repo's drills and the ops repo's ($ops, $prov)"
    [ -n "$cleanup" ] && rm -rf "$cleanup"
    return 0
  fi
  echo "FAIL  this repo's drills claim port(s) an ops drill already uses:"
  local p
  for p in $shared; do
    echo "        $p: $( { drill_declared_ports; drill_declared_ports "$opsdir"; } \
      | awk -v p="$p" '$1==p {printf "%s ", $2}')"
  done
  echo "        Pick a port free in BOTH repos. Checking only this one is how"
  echo "        6987 reached main (2026-09-07)."
  FAILED="$FAILED cross-repo-ports"
}

assert_no_port_overlap() {
  _have_drill_files || return 0
  . tools/lib/drill-ports.sh || {
    echo "GATES FAILED: tools/lib/drill-ports.sh is missing, but drill files are"
    echo "      present, so the port-overlap check would examine nothing."
    exit 1
  }
  local dupes p
  # THROUGH THE LIBRARY (BUG-0156). Its own scan was blind to the harness's
  # conformance ports and to indented or wrapped declarations: 535 against the
  # library's 538.
  #
  # THIS IS NOW PROVABLY REDUNDANT with assert_no_duplicate_drill_ports, which
  # asks the same question on the same map and names the drills rather than the
  # files. Left in place rather than deleted: removing a gate assertion is a
  # call for whoever owns the suite, and two checks that read one function can
  # no longer disagree, which was the defect.
  dupes=$(drill_declared_ports | awk '{print $1}' | sort -n | uniq -d)
  [ -z "$dupes" ] && return 0
  echo "FAIL  two or more drills declare the same port(s):"
  for p in $dupes; do
    echo "        $p: $(drill_declared_ports | awk -v p="$p" '$1==p {printf "%s ", $2}')"
  done
  echo "        fleet_guard reads the other drill's seats as this drill's own."
  echo "        Give each drill a disjoint block."
  FAILED="$FAILED port-overlap"
}

# Ports are only HALF of ownership. _fleet_ours takes a pid if the ps line
# contains the scope dir OR a declared port, so two drills sharing a scope dir
# can select each other's seats even with disjoint port blocks — and each
# rm -rf's that dir at start. assert_no_port_overlap checks the ports and was
# read as covering ownership; it never looked at $2. coproc_cred and
# coproc_family both claimed $FLINT_DRILL_ROOT/flint-coproc for months,
# benign only because the gate runs drills sequentially. Found by a peer
# session reading this file for a different reason, which is the second time
# today the check that was missing was the one nobody thought to write.
assert_no_scope_overlap() {
  _have_drill_files || return 0
  . tools/lib/drill-ports.sh || {
    echo "GATES FAILED: tools/lib/drill-ports.sh is missing, but drill files are"
    echo "      present, so the scope-overlap check would examine nothing."
    exit 1
  }
  local dupes d
  # THROUGH THE LIBRARY (BUG-0156), for the same reason as the ports half: an
  # indented or continuation-wrapped declaration was invisible to the scan here.
  dupes=$(drill_declared_scopes | awk '{print $1}' | sort | uniq -d)
  [ -z "$dupes" ] && return 0
  echo "FAIL  two or more drills declare the same scope dir:"
  for d in $dupes; do
    echo "        $d: $(drill_declared_scopes | awk -v s="$d" '$1==s {printf "%s ", $2}')"
  done
  echo "        scope is the other half of _fleet_ours's ownership test, so each"
  echo "        drill can select the other's seats and rm -rf its state."
  echo "        Give each drill its own directory."
  FAILED="$FAILED scope-overlap"
}

# AN ARGUMENT LIST HAS TWO ENDS. flint-server has no parser: it scans
# env::args() once per flag it cares about, so ANY other token is ignored in
# silence. That is how `--help` came to start a node on the default port and
# `--version` hung a box with a 30-minute TTL (docs/bugs/0034).
#
# The tempting fix is to refuse unrecognised arguments. It was written, and it
# hung the gate twice: slot_map and restore_ns each start a seat with
# `--advertise`, a PROXY flag flint-server has never read, so a silent no-op
# became exit 2 and a drill waited forever for a seat that would never bind.
# The accepted set had been enumerated from the CALLEE, correctly and
# exhaustively — and that proves nothing about what the CALLERS send.
#
# So this asserts the property instead of assuming it: every flag a drill hands
# flint-server must be one flint-server reads. Keep that true and rejection
# becomes safe BY CONSTRUCTION rather than by an enumeration someone has to
# re-run whenever a flag is added.
#
# ON THE ANCHOR, because the discarded method is the part worth copying:
# matching the literal `flint-server` finds nine false positives from
# `cargo build --bin flint-server` lines and MISSES the real ones, because
# drills spawn through `$B`. `--data-dir` is the anchor that works — no cargo
# line and no AWS call carries one — and it is paired with the binary variable
# so a flint-backup line cannot drift in later.
assert_server_flags_are_read() {
  local read_flags passed bad f
  # CALLEE: arg("--x"), flag("--x") and flag::<T>("--x") (BUG-0290), plus the
  # flags compared directly before the listener.
  read_flags=$( {
      grep -oE '(arg|flag|flag::<[A-Za-z0-9_]+>)\("--[a-z0-9-]+"\)' crates/flint-server/src/main.rs \
        | sed 's/^[^(]*("//; s/")//'
      grep -oE 'a == "--?[a-zA-Z0-9-]+"' crates/flint-server/src/main.rs \
        | sed 's/a == "//; s/"//'
    } | sort -u )
  if [ -z "$read_flags" ]; then
    echo "FAIL  could not read flint-server's accepted flags — this check cannot answer"
    FAILED="$FAILED server-flags"
    return 0
  fi
  # CALLERS: shell lines that spawn a flint-server, doubly anchored.
  passed=$( grep -hE '(\$B|\$BIN|/flint-server)' tools/*_drill.sh tools/lib/*.sh 2>/dev/null \
    | grep -- '--data-dir' \
    | grep -oE ' --[a-z0-9-]+' | tr -d ' ' | sort -u )
  # Symmetric to the read_flags guard. If the anchor stops matching — the glob
  # moves, a drill renames $B — `passed` empties, `bad` empties with it, and the
  # check reports success having examined nothing. Empty is not clean here: the
  # drills always spawn a server with at least --port and --data-dir.
  if [ -z "$passed" ]; then
    echo "FAIL  found no flint-server spawn lines in tools/ — this check cannot answer"
    FAILED="$FAILED server-flags"
    return 0
  fi
  bad=$( comm -23 <(printf '%s\n' "$passed") <(printf '%s\n' "$read_flags") )
  [ -z "$bad" ] && return 0
  echo "FAIL  a drill passes flint-server a flag it does not read:"
  # Blame the LINE, not the file. A first version listed every file containing
  # the flag anywhere, which named eighteen drills for one offender because
  # `--advertise` is legitimate on proxy spawns in most of them. A check that
  # fires correctly and accuses the wrong file is the leak-attribution bug
  # again, and it wastes exactly the time it was meant to save.
  for f in $bad; do
    grep -nE '(\$B|\$BIN|/flint-server)' tools/*_drill.sh tools/lib/*.sh 2>/dev/null \
      | grep -- '--data-dir' | grep -- " $f" \
      | cut -d: -f1,2 | sed "s/^/        $f at /"
  done
  echo "        flint-server IGNORES these, so they do nothing today — and they are"
  echo "        exactly what makes refusing unknown arguments unsafe. Delete them."
  FAILED="$FAILED server-flags"
}

# A drill that STARTS seats but never calls fleet_init declares nothing to
# assert_no_port_overlap above — which then passes because it had nothing to
# check, the same defect one level up. restart_drill.sh sat in that blind spot
# from the day it was written (docs/bugs/0020): its port lived in
# `PORT="${2:-6410}"`, invisible to a parser that reads fleet_init lines, and
# its teardown was a bare `pkill -f` that owned nothing — so a full gate
# reported `restart(leaked)` while the drill's own assertions all passed.
#
# The rule is NOT "every drill declares ports". gates_drill.sh exercises
# gates.sh itself and starts no seats, so it has nothing to declare and a
# blanket rule would need an allowlist, which is how a check starts drifting
# from what it means. The rule is that a drill which starts something must say
# what it owns.
# gates.sh IS CHECKED TOO, because it was the one file that broke this rule
# while being exempt from it. Its conformance stage started three seats and
# declared nothing, and the glob above is the only reason the check stayed
# quiet — the harness wrote the rule and excluded itself. The fleet_init match
# tolerates leading whitespace so a declaration inside an `if` block counts;
# every drill's is unindented, so nothing about them changes.
# THE GATE MUST BE EXECUTABLE, because CI runs it as `tools/gates.sh` and not
# as `bash tools/gates.sh`. Losing the mode bit is a silent, total failure: the
# runner exits 126 in under a minute, before a single stage, and every leg goes
# red at once with nothing in the log resembling a test result.
#
# It is invisible locally for the same reason it is easy to cause. Every local
# invocation in this repo -- this drill, gates_drill.sh's forged copy, the
# habit of typing `bash tools/gates.sh` to skip a shebang question -- supplies
# the interpreter and so never consults the bit. A rewrite-in-place that
# replaces the file rather than editing it (awk into a temp, then mv) drops the
# mode, passes every local check, and fails only on the runner.
#
# Checking it from inside the script cannot help CI, which already failed to
# start. It is for the machine where the damage is done: `bash tools/gates.sh`
# still runs here, reaches this line, and refuses before the push.
# A FIXED NAME IS SHARED THE MOMENT TWO FILES SPELL IT THE SAME, and unlike
# ports or declared scopes nothing was reading the names drills actually use.
#
# assert_no_scope_overlap compares the scope each drill DECLARES to fleet_init.
# coproc_cred and coproc_family had been found sharing one and the declaration
# was fixed -- coproc_family became flint-coproc-family. The two lines below it
# still read STATE=$FLINT_DRILL_ROOT/flint-coproc and INV=.../flint-coproc.flint,
# coproc_cred's dir and inventory, which coproc_family rm -rf's at start and
# again from its EXIT trap. Disjoint ports, disjoint declarations, same
# directory: every existing check passed.
#
# It could not bite while coproc_family sat in neither CORE nor CHAOS and never
# ran. Promoting it to CORE and running the suite in parallel turned a dormant
# name collision into one drill deleting a live peer's state mid-run, reported
# against coproc_cred -- the drill that lost the race, not the one that caused
# it.
#
# ONLY FIXED NAMES. A mktemp template ending in XXXXXX cannot collide however
# many drills share the spelling, because mktemp resolves each to a distinct
# directory; flagging those would be noise. Sibling names under one stem --
# flint-foo-state beside flint-foo.flint -- are the house convention and stay
# legal, because this asks whether two DIFFERENT files claim one name, not
# whether a name sits under the drill's declared prefix.
assert_no_used_path_overlap() {
  local out
  out=$(python3 - <<'PY2'
import glob, os, re, sys
from collections import defaultdict

BARE = re.compile(r'[A-Za-z_][A-Za-z0-9_]*=\$\{?FLINT_DRILL_ROOT\}?/([A-Za-z0-9_.-]+)')
owners = defaultdict(set)
files = sorted(glob.glob("tools/*_drill.sh"))
for f in files:
    for name in BARE.findall(open(f, errors="replace").read()):
        if name.endswith("XXXXXX"):
            continue
        owners[name].add(os.path.basename(f))

# ARMED. No bare name anywhere means the idiom changed or the pattern rotted,
# and an empty map would report "no collisions" forever -- the exact way a
# duplicate-port check in this suite passed vacuously for as long as it existed.
if files and not owners:
    print("ARMED: no $FLINT_DRILL_ROOT/<name> assignment found in any of the")
    print("  %d drills. The pattern is broken, not the tree clean." % len(files))
    sys.exit(2)

bad = {n: v for n, v in owners.items() if len(v) > 1}
for n in sorted(bad):
    print("%s: %s" % (n, " ".join(sorted(bad[n]))))
sys.exit(1 if bad else 0)
PY2
  )
  case $? in
    0) return 0 ;;
    2) echo "$out" | sed '1s/^/FAIL  /; 2,$s/^/      /'
       FAILED="$FAILED used-path-scan-empty"; return 0 ;;
  esac
  echo "FAIL  two or more drills name the same path under FLINT_DRILL_ROOT:"
  echo "$out" | sed 's/^/        /'
  echo "        A fixed name is shared state. Serially that is invisible; in"
  echo "        parallel one drill rm -rf's the other's directory mid-run, and"
  echo "        the failure is reported against whichever lost the race."
  echo "        Give each drill a name derived from its own declared scope."
  FAILED="$FAILED used-path-overlap"
}

assert_gate_is_executable() {
  # ASK GIT, NOT THE FILESYSTEM. The bit that matters is the one that gets
  # pushed: a working tree can be +x while the index still records 100644, and
  # that is the version the runner checks out. It also makes the check inert
  # exactly where it should be -- gates_drill.sh forges a tree that is not a
  # git repo and writes its gates.sh copy with an awk redirect, so an on-disk
  # test would fail that copy for a mode the drill never intended to set, and
  # turn the drill's own positive control red. git ls-files answers nothing
  # there, and nothing is the right answer.
  local mode
  mode=$(git ls-files -s tools/gates.sh 2>/dev/null | awk '{print $1}')
  [ -z "$mode" ] && return 0
  [ "$mode" = "100755" ] && return 0
  echo "FAIL  git records tools/gates.sh as $mode, not 100755."
  echo "        CI invokes it as \`tools/gates.sh\`, so this is exit 126 on every"
  echo "        leg, in under a minute, with no stage output to read. Restore it:"
  echo "          chmod +x tools/gates.sh && git update-index --chmod=+x tools/gates.sh"
  FAILED="$FAILED gate-not-executable"
}

assert_license_headers_are_this_repos() {
  # This repo is Elastic-2.0 and says so per file. The SIBLING ops repo is
  # private and reserves everything; its header is the "Copyright ... All
  # rights re-served" line spelled out in NEEDLE below. Pasting a file or a
  # header across the two is easy and silent: four files carried the ops form
  # here (BUG-0091), one of them added by the same session that found it.
  #
  # THE NEEDLE IS ASSEMBLED, NOT WRITTEN. Spelled literally, this function
  # matches ITSELF and the check fails on gates.sh forever -- which is exactly
  # what happened on the first run of it. Same trap as
  # plain_process_exit_stays_out_of_the_running_paths, which says it best: a
  # source-reading test is inside the source it reads, and that is not a detail
  # it can afford to forget.
  #
  # The cost is not cosmetic. A reader who takes per-file headers at face value
  # is told those files grant nothing, in a public tree whose whole premise is
  # that they do.
  #
  # ASK GIT, not the filesystem, for the same reason assert_gate_is_executable
  # does: the tracked bytes are what gets published, and a forged tree with no
  # index answers nothing, which is the right answer there.
  local bad needle
  needle="All rights re""served"
  # Excluded, with the reason: Snowball's BSD-3-Clause notices, vendored with
  # its stemmer (ADR-0063). The licence requires its copyright lines kept
  # with the source, and they carry the phrase.
  bad=$(git grep -l -F "$needle" -- tools crates \
    ':!crates/flint-vec/src/snowball/COPYING' \
    ':!crates/flint-vec/src/snowball/COPYING-data' 2>/dev/null || true)
  [ -z "$bad" ] && return 0
  echo "FAIL  these tracked files carry the OPS repo's license header:"
  printf '        %s\n' $bad
  echo "        This repo declares Elastic-2.0 per file. Replace the line with"
  echo "          # SPDX-License-Identifier: Elastic-2.0"
  echo "        If a file genuinely must reserve rights (vendored code, say),"
  echo "        exclude it here WITH the reason -- an unexplained exception is"
  echo "        indistinguishable from the paste this check exists to catch."
  FAILED="$FAILED license-header"
}

assert_spawning_drills_declare_ports() {
  local bad="" f
  for f in tools/*_drill.sh tools/gates.sh; do
    [ -f "$f" ] || continue
    grep -qE '^[[:space:]]*fleet_init ' "$f" && continue
    grep -qE 'target/release/flint-|flintctl' "$f" || continue
    bad="$bad $f"
  done
  [ -z "$bad" ] && return 0
  echo "FAIL  a drill starts Flint processes but declares no ports:"
  for f in $bad; do echo "        $f"; done
  echo "        With no fleet_init line the port-overlap preflight cannot see it,"
  echo "        and its cleanup is scoped to nothing it owns. Add fleet_init with"
  echo "        the drill's own scope and a LITERAL port block."
  FAILED="$FAILED undeclared-ports"
}

# EVERY DRILL FILE MUST BE ACCOUNTED FOR, and every listed name must exist.
#
# The failure this prevents is silence, not noise. coproc_family and
# proxy_chain sat in tools/ for weeks in neither CORE, CHAOS nor the
# exclusions block — so nothing ran them, nothing reported them, and the only
# visible trace was proxy_chain's 6460-6467 being honoured by the port
# allocator on behalf of a drill that never executes. A drill that is never
# run is worse than a deleted one: it looks like coverage.
#
# The other direction matters too. A name listed with no file behind it makes
# CORE claim coverage the tree cannot deliver, and the runner skips it without
# comment.
#
# FLATTENED BEFORE MATCHING, and this is the whole trap. CORE is a multi-line
# string, and `case " $CORE " in *" $name "*)` cannot see a name whose next
# character is a newline — the first version of this check reported sixteen
# perfectly-registered drills as unlisted, one per line of CORE. A hand-check
# had passed it only because the hand-check piped CORE through `tr` first and
# so tested different code than shipped. Hence the positive control below,
# against a SYNTHETIC list with a name at the end of a line: a real drill name
# would pass for the wrong reason the day someone reorders CORE.
# BUG-0056. The gate runs ~130 shell scripts, its own libraries and itself,
# and asserted that none of them PARSE. A syntax error in a rarely-taken branch
# surfaces as a confusing runtime failure at the end of a long gate, on a box
# about to terminate.
#
# The same class cost real money in the ops repo the same day: gate-box/run.sh
# generated a remote script that failed to parse, so nothing ran — including
# the line that records the exit status — and the caller rendered the missing
# status as "the run may still be going". The most alarming outcome produced
# the most reassuring message (ops field-notes §3).
#
# Runs FIRST in the check stage: it is under a second, and a script that does
# not parse can break the asserts that follow it.
# Emit one line per heredoc SHELL payload found in the given files:
#   <extracted-file>\t<source-file>\t<line the heredoc opens on>
# Used by assert_scripts_parse; see the reasoning there.
_gate_heredoc_payloads() {
  local out_dir="$1"; shift
  python3 - "$out_dir" "$@" <<'HDPY'
import os, re, sys
outdir, files = sys.argv[1], sys.argv[2:]
OPEN = re.compile(r"<<-?\s*(['\"]?)([A-Za-z_][A-Za-z0-9_]*)\1")
FEEDS_SHELL = re.compile(r"\b(?:ba)?sh\s+-s\b|>\s*[^\s|;&<>]*\.sh\b")
SHEBANG = re.compile(r"^#!.*\b(bash|sh|zsh)\b")
n = 0
seen = set()
for path in files:
    # The caller lists tools/gates.sh explicitly as well as via tools/*.sh, on
    # purpose -- a glob that stops matching must not silently drop it. Dedupe
    # here so the defensive listing does not double the reported count.
    real = os.path.realpath(path)
    if real in seen:
        continue
    seen.add(real)
    try:
        lines = open(path, encoding="utf-8", errors="replace").read().split("\n")
    except OSError:
        continue
    i = 0
    while i < len(lines):
        m = OPEN.search(lines[i])
        if m:
            delim = m.group(2)
            body, j = [], i + 1
            while j < len(lines) and lines[j].strip() != delim:
                body.append(lines[j]); j += 1
            if j < len(lines):
                first = next((b for b in body if b.strip()), "")
                if FEEDS_SHELL.search(lines[i]) or SHEBANG.match(first.strip()):
                    n += 1
                    text = "\n".join(body) + "\n"
                    # An UNQUOTED delimiter means the shell resolves these four
                    # escapes before the payload runs, so the raw text is not
                    # the text that executes. $VAR is deliberately left alone:
                    # it parses as a word either way.
                    if not m.group(1):
                        text = re.sub(r"\\([$`\\])", r"\1", text)
                        text = text.replace("\\\n", "")
                    out = os.path.join(outdir, "hd%d.sh" % n)
                    with open(out, "w") as f:
                        f.write(text)
                    print("%s\t%s\t%d" % (out, path, i + 1))
                i = j
        i += 1
HDPY
}

assert_scripts_parse() {
  local f n=0 bad="" probe

  # POSITIVE CONTROL, and it is not ceremony: this check's entire validator is
  # one external command. If `bash -n` were a no-op here — wrong interpreter,
  # a shell that does not implement -n, a PATH surprise — it would certify all
  # ~130 files silently. So prove it can reject something first.
  probe=$(mktemp "${TMPDIR:-/tmp}/gateparse.XXXXXX") || {
    echo "GATES FAILED: cannot create a temp file for the parse control"; exit 1; }
  printf 'if true; then
' > "$probe"          # unterminated `if`
  if bash -n "$probe" 2>/dev/null; then
    rm -f "$probe"
    echo "GATES FAILED: bash -n ACCEPTED a file with an unterminated 'if'."
    echo "      The parse check cannot fail, so it would certify anything."
    exit 1
  fi
  rm -f "$probe"

  for f in tools/*.sh tools/lib/*.sh tools/gates.sh; do
    [ -f "$f" ] || continue
    n=$((n + 1))
    bash -n "$f" 2>/dev/null || bad="$bad $f"
  done

  # A glob that stops matching reports "checked nothing, found nothing wrong",
  # which is indistinguishable from a pass. Same trap the drill-registration
  # assert guards, stated the same way.
  [ "$n" -gt 0 ] || {
    echo "GATES FAILED: the parse check matched NO files. A directory rename or"
    echo "      a cd that did not happen certifies the whole tree by examining"
    echo "      none of it. Refusing to report a verdict."
    exit 1
  }

  if [ -n "$bad" ]; then
    echo "GATES FAILED: these shell scripts do not parse:"
    for f in $bad; do
      echo "      $f"
      bash -n "$f" 2>&1 | head -2 | sed 's/^/        /'
    done
    exit 1
  fi
  echo "  $n shell scripts parse"

  # AND THE PAYLOADS THE LOOP ABOVE CANNOT SEE.
  #
  # `bash -n` does not parse heredoc bodies -- they are data to the enclosing
  # script, and a file whose heredoc payload is malformed passes cleanly.
  # Verified rather than assumed: a script containing `bash -s <<'"'"'R'"'"'` with an
  # unterminated `if` inside is ACCEPTED by `bash -n`, and the same payload
  # written to its own file is rejected.
  #
  # That is not a corner. It is exactly the incident this whole check was
  # written for: ops `packaging/aws/gate-box/run.sh` generated a REMOTE script
  # that failed to parse, so nothing ran -- including the line that records the
  # exit status -- and the caller rendered the silence as "the run may still be
  # going". The file-level pass would have certified that script.
  #
  # SHELL BY USE, never by a list. A payload is treated as shell when the line
  # opening it feeds one (`bash -s`, or a redirect into a path ending .sh) or
  # when the payload declares itself with a shebang. A list of "heredocs that
  # are shell" would be a second declaration to keep in sync with the first
  # (BUG-0086).
  #
  # UNQUOTED HEREDOCS ARE TEMPLATES. With `<<EOF` the shell resolves \$ \` \\
  # and backslash-newline before the payload runs, so the raw text is not the
  # text that executes -- parsing it raw reports syntax errors that do not
  # exist. Those four escapes are emulated and nothing else; `$VAR` is left
  # alone because it parses as a word either way. Found by doing it: two of
  # ops's 55 payloads failed this way before the escapes were handled,
  # and shipping that would have taught everyone to ignore the check.
  local hd_dir hd_n=0 hd_bad="" hd_out hd_src hd_ln
  hd_dir=$(mktemp -d "${TMPDIR:-/tmp}/gatehd.XXXXXX") || {
    echo "GATES FAILED: cannot create a temp dir for the heredoc parse check"; exit 1; }

  # POSITIVE CONTROL FOR THE EXTRACTOR, not just for bash -n. An extractor
  # that finds NOTHING certifies every payload in the tree by examining none
  # of them, and reports it as a pass. So plant one that must be found AND
  # rejected before believing a clean sweep of the real ones.
  mkdir -p "$hd_dir/probe"
  # A single quote needs no escaping inside double quotes; the `'"'"'` idiom
  # is for the other direction and here it produced the delimiter `"R"`, which
  # never matched the closing R -- so the extractor found nothing and the
  # control reported the tree uncheckable. Caught by the control failing.
  printf '%s\n' "ssh host bash -s <<'R'" "if true; then" "R" > "$hd_dir/probe/p.sh"
  if ! bash -n "$hd_dir/probe/p.sh" 2>/dev/null; then
    rm -rf "$hd_dir"
    echo "GATES FAILED: bash -n REJECTED a file whose only fault is inside a"
    echo "      heredoc. The blind spot this check exists for is not present,"
    echo "      so the check is testing something other than what it claims."
    exit 1
  fi
  local hd_probe_caught=no
  _gate_heredoc_payloads "$hd_dir/probe" "$hd_dir/probe/p.sh" > "$hd_dir/probe.tsv"
  while IFS="$(printf '\t')" read -r hd_out hd_src hd_ln; do
    [ -n "$hd_out" ] || continue
    bash -n "$hd_out" 2>/dev/null || hd_probe_caught=yes
  done < "$hd_dir/probe.tsv"
  if [ "$hd_probe_caught" != yes ]; then
    rm -rf "$hd_dir"
    echo "GATES FAILED: the planted broken heredoc payload was not caught."
    echo "      Either the extractor found nothing or the parse accepted it;"
    echo "      both certify the tree by examining none of it."
    exit 1
  fi

  _gate_heredoc_payloads "$hd_dir" \
      $(ls tools/*.sh tools/lib/*.sh tools/gates.sh 2>/dev/null) \
      $(find packaging -name '*.sh' 2>/dev/null) > "$hd_dir/list.tsv"
  while IFS="$(printf '\t')" read -r hd_out hd_src hd_ln; do
    [ -n "$hd_out" ] || continue
    hd_n=$((hd_n + 1))
    bash -n "$hd_out" 2>/dev/null || hd_bad="$hd_bad $hd_src:$hd_ln"
  done < "$hd_dir/list.tsv"

  if [ -n "$hd_bad" ]; then
    echo "GATES FAILED: these heredoc shell payloads do not parse:"
    for f in $hd_bad; do echo "      $f"; done
    rm -rf "$hd_dir"
    exit 1
  fi
  rm -rf "$hd_dir"
  echo "  $hd_n heredoc shell payloads parse"
}

assert_every_drill_accounted_for() {
  local flat name f missing="" orphan=""
  # Nothing to say about a tree with no drills in it; see _have_drill_files.
  # Abstaining is not the same as passing, so it is stated rather than silent.
  _have_drill_files || { echo "  (no drill files in this tree — registration check abstains)"; return 0; }
  flat=" $(printf '%s %s %s' "$CORE" "$CHAOS" "$EXCLUDED" | tr '\n' ' ') "

  # POSITIVE CONTROL: prove the matcher can see a name that ends a line.
  local probe
  probe=" $(printf 'alpha beta\ngamma delta' | tr '\n' ' ') "
  case "$probe" in
    *" beta "*) : ;;
    *) echo "GATES FAILED: assert_every_drill_accounted_for's matcher cannot see"
       echo "      a name at the end of a line — the check would report every"
       echo "      such drill as unregistered. Refusing to report a verdict."
       exit 1 ;;
  esac
  case "$probe" in
    *" epsilon "*)
       echo "GATES FAILED: assert_every_drill_accounted_for's matcher matched a"
       echo "      name that is not in the list. Refusing to report a verdict."
       exit 1 ;;
  esac

  for f in tools/*_drill.sh; do
    [ -f "$f" ] || continue
    name=$(basename "$f" _drill.sh)
    case "$flat" in *" $name "*) : ;; *) missing="$missing $name" ;; esac
  done
  for name in $flat; do
    [ -f "tools/${name}_drill.sh" ] || orphan="$orphan $name"
  done

  if [ -n "$missing" ]; then
    echo "GATES FAILED: drill file(s) in neither CORE, CHAOS nor EXCLUDED:$missing"
    echo "      Nothing runs them and nothing says why. Add to CORE if they"
    echo "      pass, or to EXCLUDED with the reason — an absence with no"
    echo "      reason beside it is indistinguishable from an oversight."
    exit 1
  fi
  if [ -n "$orphan" ]; then
    echo "GATES FAILED: listed name(s) with no drill file:$orphan"
    echo "      CORE claims coverage the tree cannot deliver, and the runner"
    echo "      skips the name without comment."
    exit 1
  fi
}

# docs/bugs/0025: `recover_migrations` completes a slot flip onto a destination
# that may hold nothing, purging the source — measured acked-write loss. It is
# gated on a non-empty --recover-nodes list, and the ONLY reason it never fires
# in a real fleet is that flintctl does not pass one. That is load-bearing
# absence: it reads as an oversight, someone "fixes" it, and a latent data-loss
# path goes live with no test failing (the recovery drill asserts the source
# redirects and never reads a key from the destination).
#
# This check is deliberately narrow. It is not "recovery must stay off forever"
# — it is "recovery must not be switched on by editing one argv list while the
# reconcile still infers ownership from an absent record instead of observing
# it". Whoever makes the reconcile observe should delete this check in the same
# commit, and the bug write-up says so too.
assert_recovery_stays_off_until_it_observes() {
  # COMMENTS EXCLUDED, and that is not a detail. The doc comment above
  # controller_args names the flag in order to warn about it, so a naive grep
  # matches the warning as readily as the violation and fires on a clean tree —
  # caught here by running the negative control before the positive one.
  local hit
  hit=$(grep -n -- '--recover-nodes' crates/flint-ctl/src/main.rs 2>/dev/null \
    | grep -v ':[[:space:]]*//')
  [ -z "$hit" ] && return 0
  echo "FAIL  flintctl now passes --recover-nodes to the controller:"
  echo "$hit" | sed 's/^/        /'
  echo "        That switches on recover_migrations, which completes a slot flip"
  echo "        from an INFERENCE (the destination's Importing record is absent)"
  echo "        that an aborted import writes just as readily as a completed one."
  echo "        The source then purges every row of the slot. See"
  echo "        docs/bugs/0025-recovery-completes-a-flip-onto-a-destination-that-never-imported.md"
  FAILED="$FAILED recovery-enabled-on-an-inference"
}

# #182: the lease TTL had four homes — flintctl's DEFAULT_LEASE_TTL_MS, the
# AWS chaos/soak fleet's inventory, and two drills — and when ADR-0018 moved
# it from 3000 to 5000 only flintctl followed. Nothing failed; every chaos run
# afterwards was quietly measured on a fleet fenced tighter than any
# customer's. An inventory that OMITS lease-ttl-ms inherits the constant, so
# omitting it is the correct thing to write and a literal is a copy that will
# go stale in silence. A drill deliberately testing a TTL passes a VARIABLE
# (`lease-ttl-ms $LEASE`) — the number is then that drill's own subject rather
# than a duplicate of the product default, and this check leaves it alone.
# BUG-0039's remaining half, as a stage rather than only a CI job.
#
# `rust-version` in Cargo.toml is a claim about what a self-hoster needs, and
# it was FALSE for five months: 1.85 was declared while hdrhistogram, time and
# validit all required 1.88, so cargo refused at RESOLUTION and our own code
# was never compiled. `.github/workflows/msrv.yml` closed that on 2026-08-20
# and corrected the declaration to 1.88.
#
# WHAT THAT WORKFLOW DOES NOT COVER is the feature config a self-hoster
# actually builds. It runs `cargo check --workspace --all-targets` with default
# features; the durable engine is behind `rocks`, and a rocks-only path using a
# newer API would pass CI and fail the person the declaration is FOR.
#
# THE DECLARATION IS READ, NEVER RESTATED. A version written here would be a
# second claim that drifts from the first, which is the bug this exists to
# close -- so raising or lowering `rust-version` changes what is verified,
# automatically and in one place.
msrv_declared() {
  sed -n 's/^rust-version[[:space:]]*=[[:space:]]*"\([0-9.]*\)".*/\1/p' Cargo.toml | head -1
}

# Runs INSIDE step(), so its stdout is the log step_report scans -- which is
# how the `SKIP:` below reaches FLINT_GATE_STRICT.
msrv_at_the_declaration() {
  local v got reported
  v=$(msrv_declared)
  if [ -z "$v" ]; then
    echo "Cargo.toml declares no rust-version, so there is no claim to verify."
    echo "That is not a pass: the declaration is what a self-hoster reads."
    return 1
  fi
  echo "Cargo.toml declares rust-version = $v"
  if ! command -v rustup >/dev/null 2>&1; then
    echo "SKIP: rustup is not installed, so the declared toolchain ($v) cannot be"
    echo "  selected -- rust-toolchain.toml pins this directory to a different one"
    echo "  and only rustup can override that. A distro or Homebrew rustc can"
    echo "  build the tree, but it cannot answer THIS question, and answering it"
    echo "  with the wrong compiler is worse than not answering it."
    echo "  Exits 0 as a SKIP; FLINT_GATE_STRICT=1 turns that into a FAIL, and"
    echo "  the gate box has rustup, so it never reaches this line."
    return 0
  fi
  rustup toolchain install "$v" --profile minimal >/dev/null 2>&1 || true

  # THE CONTROL, and it is not decoration. rust-toolchain.toml pins this
  # directory, RUSTUP_TOOLCHAIN is the one override that outranks it, and a
  # silently ineffective override would run both checks below on the PINNED
  # compiler and pass -- certifying a claim about 1.88 by compiling with 1.98.
  got=$(RUSTUP_TOOLCHAIN="$v" rustc --version 2>&1) || {
    echo "could not run rustc under RUSTUP_TOOLCHAIN=$v: $got"
    return 1
  }
  reported=${got#rustc }
  reported=${reported%% *}
  case "$reported" in
    "$v" | "$v".*) echo "compiling with: $got" ;;
    *)
      echo "asked for $v and got $reported ($got)."
      echo "The override did not take, so anything below would be a claim about"
      echo "$v proven by compiling with $reported. Refusing to report on it."
      return 1
      ;;
  esac

  # EVIDENCE: lines survive a PASS. step_report lifts them into the console
  # stream, and this stage's whole product is its finding -- run.sh pulls the
  # log only on FAILURE, so on a green run the answer would otherwise die with
  # the box. The first attempt at this stage passed on the gate box and left
  # nothing behind but the word PASS.
  echo "EVIDENCE: msrv rustc = $got (declared $v)"

  local t0 t1
  echo "== cargo check --workspace --all-targets (default features)"
  t0=$(date +%s)
  RUSTUP_TOOLCHAIN="$v" cargo check --workspace --all-targets || return 1
  t1=$(date +%s)
  echo "EVIDENCE: msrv default features OK at $v ($((t1 - t0))s)"

  echo "== cargo check --workspace --all-targets --features rocks"
  t0=$(date +%s)
  # A wrong feature spec is a cargo ERROR here, not a silent skip, so reaching
  # the line below means these features were really applied.
  #
  # THIS LEG IS FAST, AND THAT IS EXPECTED. It reads ~2s against ~150s for the
  # first, which looks exactly like a leg that did not run -- the reason the
  # elapsed time is printed at all. `flint-bench` depends on `rocksdb`
  # UNCONDITIONALLY, so `librocksdb-sys` is already in the default graph and
  # its C++ is compiled by the leg above; this one is the incremental re-check
  # of the code the `rocks` feature gates, which is the part that can use a
  # newer API. Checked with `cargo tree -i librocksdb-sys` in both configs.
  # If it ever reads ~0s AND the first leg does too, neither ran.
  RUSTUP_TOOLCHAIN="$v" cargo check --workspace --all-targets \
    --features flint-server/rocks,flint-backup/rocks || return 1
  t1=$(date +%s)
  echo "EVIDENCE: msrv rocks features OK at $v ($((t1 - t0))s)"
  echo "the workspace builds at $v in both feature configs"
}

# The MSRV is stated in more than one place, and only one of them is true.
#
# BUG-0039 corrected `rust-version` from 1.85 to 1.88 on 2026-08-20 after  msrv-history
# measuring that three dependencies refuse below 1.88. FIVE other places kept
# saying 1.85 for two weeks: README.md, docs/self-hosting.md, the quickstart's  msrv-history
# own version gate, the devcontainer workflow's, and msrv.yml's header. Two of
# those are CHECKS -- they would have waved a 1.86 toolchain through into a
# cargo resolution error naming three crates and not the cause, which is the
# confusing failure the declaration exists to prevent.
#
# The two checks now READ the declaration. Prose has to write a number, so this
# holds the numbers together.
#
# THE OPT-OUT IS ON THE LINE, not in a list here. A file whose subject is the
# history of this number legitimately quotes the old one; `msrv-history` on
# that line says so where a reader of the line can see it. A list of exempt
# FILES would be a second declaration to keep in sync with use, which is
# BUG-0086's finding and this check's own subject one level up.
assert_doc_inventories_are_runnable() {
  # A DOCUMENTED INVENTORY THAT REFUSES IS WORSE THAN AN UNDOCUMENTED ONE.
  #
  # docs/self-hosting.md's two-pair example places every seat on 10.0.x.x and,
  # until 2026-09-05, declared no `ssh-user`. Copied verbatim it does not start
  # a cluster; it prints
  #
  #   inventory places a seat on 10.0.1.10, which is not this machine, but
  #   declares no `ssh-user` -- flintctl cannot start or stop a process it has
  #   no way to reach
  #
  # The refusal is correct and is not the defect. The defect is that the guide
  # taught a shape the tool rejects, so the first thing a self-hoster following
  # it gets is a refusal the guide never mentions. Found by running the example
  # rather than reading it.
  #
  # STATIC ON PURPOSE. Running these would spawn seats for any example using
  # 127.0.0.1, so this parses instead: a block is an inventory if it has a
  # `statedir` or `pair` line, a host is REMOTE if it is a dotted quad that is
  # not loopback (so `HOST:P` placeholders and 127.0.0.1 examples are skipped,
  # which is why the rule is "looks like an address" rather than "is not
  # local"), and a block with any remote host must declare `ssh-user`.
  local out
  out=$(python3 - <<'DOCINV'
import glob, re, sys
FILES = ["README.md"] + sorted(glob.glob("docs/**/*.md", recursive=True))
ADDR_KEYS = ("cp", "pair", "proxy", "agent")
HOST_KEYS = ("proxy-host", "controller-host", "zone")
ipv4 = re.compile(r"^\d{1,3}(\.\d{1,3}){3}$")


def fenced(text):
    # chr(96)*3, NOT the literal fence: this heredoc sits inside a $( ), where
    # bash hunts a matching backtick even in a QUOTED heredoc. Three of them
    # here took the whole file out with "unexpected EOF while looking for
    # matching backtick" -- the same trap this file already documents twice,
    # walked into a third time.
    FENCE = chr(96) * 3
    out, cur, inb = [], [], False
    for ln in text.split("\n"):
        if ln.strip().startswith(FENCE):
            if inb:
                out.append(cur)
                cur = []
            inb = not inb
            continue
        if inb:
            cur.append(ln)
    return out


examined = multi = 0
bad = []
for f in FILES:
    try:
        t = open(f, encoding="utf-8", errors="replace").read()
    except OSError:
        continue
    for b in fenced(t):
        live = [l.split("#")[0].strip() for l in b]
        keys = [l.split(" ")[0] for l in live if l]
        if not ({"statedir", "pair"} & set(keys)):
            continue
        examined += 1
        remote = set()
        for l in live:
            if not l:
                continue
            k, _, v = l.partition(" ")
            v = v.strip()
            if k in ADDR_KEYS:
                for a in v.split(","):
                    h = a.rsplit(":", 1)[0].strip()
                    if ipv4.match(h) and not h.startswith("127.") and h != "0.0.0.0":
                        remote.add(h)
            elif k in HOST_KEYS:
                h = v.split(" ")[0]
                if ipv4.match(h) and not h.startswith("127."):
                    remote.add(h)
        # RULE 2, BUG-0107: a wildcard BIND is not an address of any machine,
        # and with no proxy-host the dial target is the bind address verbatim.
        # flintctl then validates the edge cert against the name "0.0.0.0",
        # which is not among its SANs, and bootstrap dies claiming the proxy
        # never answered. Checked on EVERY inventory block, not only the
        # multi-host ones -- the single-box case is precisely the one that can
        # omit proxy-host and reach it.
        wild = [l for l in live
                if l.split(" ")[0] == "proxy"
                and l.partition(" ")[2].strip().rsplit(":", 1)[0].strip()
                in ("0.0.0.0", "[::]", "::")]
        if wild and not ({"proxy-host", "proxy-advertise"} & set(keys)):
            bad.append("%s\t%s (wildcard proxy, no proxy-host)"
                       % (f, wild[0].strip()))
        # RULE 3, BUG-0071 / BUG-0074: after a failover the live replicas are
        # `members - 2`, and `verify` refuses a `min-replicas` above that unless
        # told --allow-blocking-min-replicas. self-hosting.md's example paired
        # `min-replicas 1` with two-member pairs -- a shape the tool rejects, and
        # on a fleet a write outage at every failover. Checked on every block.
        mr = [l.partition(" ")[2].strip() for l in live
              if l.split(" ")[0] == "min-replicas"]
        if mr and mr[-1].isdigit() and int(mr[-1]) > 0:
            n = int(mr[-1])
            for l in live:
                if l.split(" ")[0] != "pair":
                    continue
                m = len([a for a in l.partition(" ")[2].split(",") if a.strip()])
                if n > m - 2:
                    bad.append("%s\tmin-replicas %d with a %d-member pair "
                               "(verify refuses above members - 2)" % (f, n, m))
                    break
        if not remote:
            continue
        multi += 1
        if "ssh-user" not in keys:
            bad.append("%s\t%s" % (f, " ".join(sorted(remote)[:3])))
print("COVERAGE %d %d" % (examined, multi))
for b in bad:
    print(b)
DOCINV
) || { echo "FAIL  the doc-inventory check could not run"; FAILED="$FAILED doc-inventories-unrunnable"; return; }

  local cov
  cov=$(printf '%s\n' "$out" | sed -n 's/^COVERAGE //p')
  out=$(printf '%s\n' "$out" | grep -v '^COVERAGE ' || true)
  # shellcheck disable=SC2086
  set -- $cov
  # ZERO MULTI-HOST BLOCKS IS A FINDING, not a pass. This guards ONE example
  # today (1 of 6 inventory blocks), so it is one edit away from certifying the
  # directory by examining nothing -- and the edit that would do it is somebody
  # simplifying the multi-host example away, which is exactly when a reader
  # loses the only worked deployment across machines.
  if [ "${2:-0}" -eq 0 ]; then
    echo "FAIL  no multi-host inventory example found in README.md or docs/."
    echo "        This check exists because the one there was not runnable, and"
    echo "        with none left it passes by reading nothing. If the example"
    echo "        was deliberately removed, remove this check in the same commit."
    FAILED="$FAILED doc-inventories-examined-nothing"
    return
  fi
  if [ -n "$out" ]; then
    echo "FAIL  documented inventor(ies) that flintctl would REFUSE:"
    printf '%s\n' "$out" | while IFS="$(printf '\t')" read -r f hosts; do
      echo "        $f — $hosts"
    done
    echo "        Copied verbatim, an inventory missing \`ssh-user\` prints"
    echo "        \"places a seat on <host>, which is not this machine\"; one"
    echo "        with a wildcard proxy and no \`proxy-host\` dies at bootstrap"
    echo "        with \"proxy 0.0.0.0:P never answered PROXYSTATS\" — which is"
    echo "        a certificate rejection, not a dead proxy (BUG-0107); and one"
    echo "        with \`min-replicas\` above \`members - 2\` is refused by"
    echo "        \`verify\`, since no failover could satisfy it (BUG-0074)."
    echo "        See the Placement section of docs/self-hosting.md."
    FAILED="$FAILED doc-inventories-refuse"
    return
  fi
  echo "  every documented multi-host inventory declares its placement keys \
($2 of $1 inventory blocks place a seat off this machine)"
}

assert_adr_index_markers_agree_with_status() {
  # AN ADR'S STATE HAS THE SAME TWO COPIES A BUG'S DOES, and until 2026-10-15
  # nothing held them against each other. Three had drifted (BUG-0262): 0020
  # and 0021 said PROPOSED while `apool.rs` described what each had *removed*,
  # and 0027 said `proposed` while ITS OWN ROW here said `implemented`. A
  # session surveying unbuilt core work was about to report all three to Jeff
  # as designs awaiting his decision -- the same cost `gates.sh` already
  # records for BUG-0014 and BUG-0050, read off the bug index.
  #
  # ONLY THE ROW-VS-FILE CONTRADICTION, in the two unambiguous directions.
  # That catches 0027's shape and NOT 0020/0021's, where both copies agreed
  # and both were wrong. What found those was the PAST TENSE IN THE CODE
  # ("ADR-0020 removed"), whose vocabulary is open-ended; BUG-0262 leaves it
  # as a design question rather than a grep, so it is not here.
  #
  # NO THIRD RULE FOR AN ABSENT MARKER, and the reason is measured rather than
  # assumed: 8 of 35 rows carry a state parenthetical, so requiring one would
  # fire on 27. An unmarked BUG row reads as OPEN because everything scanning
  # that index classifies by substring; an unmarked ADR row reads as "see the
  # file", which is honest. The bug check's third rule does not transfer.
  local out
  out=$(python3 - <<'AIMPY'
import glob, re, sys

# REOPENED is in neither list on purpose: it is a real state that contradicts
# neither, so a row carrying it stays silent rather than being forced.
PROPOSED = ("PROPOSED",)
SETTLED = ("ACCEPTED", "DECIDED", "IMPLEMENTED", "BUILT", "DONE",
           "SUPERSEDED", "REJECTED", "WITHDRAWN")


def classify(word):
    w = word.upper().rstrip(";,.:")
    if any(w.startswith(p) for p in PROPOSED):
        return "proposed"
    if any(w.startswith(c) for c in SETTLED):
        return "settled"
    return None


def state_marker(text):
    # THE MARKER IS THE TRAILING PARENTHETICAL, the one closing the cell.
    # "Last state parenthetical anywhere in the row" was the first rule here
    # and it produced a FALSE POSITIVE on its first run: ADR-0029's cell says
    # "**ACCEPTED 2026-09-06** (proposed the same day)", prose about an earlier
    # state, and the rule read it as the row's claim. That is the trap the bug
    # index check documents -- a correct marker masked by history further
    # right -- which it solves by preferring the title cell. This index has
    # two columns and no separate title cell, so that fix does not transfer.
    #
    # Measured instead: all eleven rows carrying a state word end with it,
    # immediately before the closing pipe. A parenthetical anywhere else is
    # prose, so it is not read.
    m = re.search(r"\(([^()]*)\)\s*\|\s*$", text)
    if not m:
        return None
    w = m.group(1).split()
    return w[0] if w and classify(w[0]) else None


try:
    idx = open("docs/adr/README.md", encoding="utf-8", errors="replace").read()
except OSError:
    print("NOINDEX")
    sys.exit(0)

bad = []
rows = 0
compared = 0
for line in idx.split("\n"):
    m = re.match(r"\|\s*\[(\d{4})\]", line)
    if not m:
        continue
    rows += 1
    num = m.group(1)
    marker = state_marker(line)
    if not marker:
        continue
    files = glob.glob("docs/adr/%s-*.md" % num)
    if not files:
        bad.append("%s: an index row with no write-up" % num)
        continue
    body = open(files[0], encoding="utf-8", errors="replace").read()
    sm = re.search(r"^\**Status:?\**[: ]*\**\s*([A-Za-z]+)", body, re.M)
    if not sm:
        continue
    row_state, file_state = classify(marker), classify(sm.group(1))
    if not row_state or not file_state:
        continue
    compared += 1
    if row_state != file_state:
        bad.append("%s: row says %r (%s) and its Status says %r (%s)"
                   % (num, marker, row_state, sm.group(1), file_state))

if bad:
    print("DISAGREE")
    for b in bad:
        print("  " + b)
else:
    print("OK %d rows, %d with a state marker held against the file" % (rows, compared))
AIMPY
)
  case "$out" in
    NOINDEX*) fail "docs/adr/README.md is unreadable -- a check that cannot read its input has not run" ;;
    DISAGREE*) echo "$out"; fail "an ADR index row contradicts its own Status line (BUG-0262)" ;;
    OK*) echo "  every ADR index marker agrees with its write-up's Status line (${out#OK })" ;;
    *) fail "the ADR marker check printed something unrecognised: $out" ;;
  esac
}

assert_msrv_is_stated_once() {
  local out
  out=$(python3 - <<'MSRVPY'
import os, re, sys
try:
    decl = re.search(
        r'^rust-version\s*=\s*"([0-9.]+)"',
        open("Cargo.toml", encoding="utf-8", errors="replace").read(), re.M)
except OSError:
    print("NOCARGO"); sys.exit(0)
if not decl:
    print("NODECL"); sys.exit(0)
want = decl.group(1)
# WALKED, NOT `git ls-files`. The gate box rsyncs the working tree WITHOUT
# .git -- only the ops tree is re-inited there, for roll_lease's fixture -- so
# asking git returned zero files and this check read nothing. Caught by its own
# floor rather than by passing quietly, which is the only reason it is a note
# here and not a check that certified the tree for a week.
SKIP_DIRS = {".git", "target", "node_modules", ".venv", "__pycache__", "dist",
             ".claude"}
files = []
for root, dirs, names in os.walk("."):
    # A NESTED CHECKOUT IS NOT THIS TREE (2026-09-09). A git worktree marks
    # itself with a `.git` ENTRY -- a FILE holding a gitdir: line, not a
    # directory -- and this walk descended into one: `.claude/worktrees/<name>`,
    # another session's checkout, untracked, excluded via .git/info/exclude, and
    # pinned at a commit whose declared MSRV predates this one. Six files that
    # are not this repository's failed a release gate.
    #
    # This is the cost of the change above, not an argument against it: asking
    # git read nothing on the gate box, and a filesystem walk cannot honour an
    # exclude git is not there to apply. So the walk has to recognise a nested
    # checkout itself, which is one `.git` test per directory.
    #
    # AND THE `.git` TEST ALONE IS NOT ENOUGH ON THE GATE BOX, which is why
    # `.claude` is in SKIP_DIRS above. The box's rsync runs
    # `--exclude target --exclude .git`, and a bare rsync pattern matches a path
    # COMPONENT at any depth -- so the nested worktree arrives with the very
    # marker that identifies it stripped. The first version of this fix passed
    # here and failed there for exactly that reason. `.claude` holds no tracked
    # file in either repository; it is agent scratch, and nothing in it is this
    # tree.
    dirs[:] = [d for d in dirs
               if d not in SKIP_DIRS
               and not os.path.exists(os.path.join(root, d, ".git"))]
    for n in names:
        # `.git` is a FILE in a worktree (it holds a gitdir: line), so the
        # directory filter above does not catch it there.
        if n in SKIP_DIRS:
            continue
        files.append(os.path.join(root, n)[2:])
pat = re.compile(
    r"(?:Rust|rustc|rust-version|MSRV)[^0-9\n]{0,24}([0-9]+\.[0-9]+)(?:\.[0-9]+)?")
bad = []
scanned = 0
for f in files:
    # Write-ups quote the versions they are about; that is what they are for.
    if f.startswith("docs/bugs/"):
        continue
    try:
        if os.path.getsize(f) > 1 << 20:
            continue
        raw = open(f, "rb").read()
    except (OSError, IsADirectoryError):
        continue
    # The standard binary test, and it has to be here now that the file list
    # comes from the filesystem rather than from git's index.
    if b"\0" in raw[:4096]:
        continue
    lines = raw.decode("utf-8", "replace").split("\n")
    scanned += 1
    for i, line in enumerate(lines, 1):
        if "msrv-history" in line:
            continue
        for m in pat.finditer(line):
            if m.group(1) != want:
                bad.append((f, i, m.group(0).strip()[:56]))
# A file list that comes back empty certifies the tree by reading none of it.
if scanned < 100:
    print("NOFILES %d" % scanned); sys.exit(0)
print("WANT %s %d" % (want, scanned))
for f, i, hit in bad:
    print("%s:%d\t%s" % (f, i, hit))
MSRVPY
) || { echo "FAIL  the msrv-consistency check could not run"; FAILED="$FAILED msrv-stated-once-unrunnable"; return; }

  case "$out" in
    NOCARGO*|NODECL*)
      echo "FAIL  no rust-version to check the tree against ($out)"
      FAILED="$FAILED msrv-undeclared"; return ;;
    NOFILES*)
      echo "FAIL  the msrv-consistency check read almost nothing ($out)"
      FAILED="$FAILED msrv-stated-once-examined-nothing"; return ;;
  esac
  # NOT `want`: gates.sh has a dispatch helper of that name, and a local
  # shadowing it reads as a call. BUG-0097 taught the drill's scanner to
  # ignore a declaration, so this is naming rather than a constraint.
  local declared scanned rest
  declared=$(printf '%s\n' "$out" | sed -n 's/^WANT \([^ ]*\) .*/\1/p')
  scanned=$(printf '%s\n' "$out" | sed -n 's/^WANT [^ ]* \(.*\)/\1/p')
  rest=$(printf '%s\n' "$out" | grep -v '^WANT ' || true)
  if [ -n "$rest" ]; then
    echo "FAIL  Rust version(s) that disagree with Cargo.toml's rust-version = $declared:"
    printf '%s\n' "$rest" | while IFS="$(printf '\t')" read -r where hit; do
      echo "        $where  $hit"
    done
    echo "        Two of these used to be CHECKS, and a stale one lets a"
    echo "        too-old toolchain through into an error that names three"
    echo "        dependencies instead of the cause (BUG-0039). Read the"
    echo "        declaration where you can; where prose must write a number,"
    echo "        write this one. A line that quotes an OLD version on purpose"
    echo "        says so with \`msrv-history\` on the line itself."
    FAILED="$FAILED msrv-stated-once"
    return
  fi
  echo "  every Rust version claim agrees with rust-version = $declared ($scanned files read)"
}

report_toolchain_vs_pin() {
  # NOT a pass/fail check - a third state, said out loud.
  #
  # On 2026-08-20 local clippy was green on three commits CI rejected. Both
  # were correct: the lints ship in 1.98 and this laptop runs 1.96, so the
  # local gate could not fail on them - not "did not", COULD NOT. The green
  # was real and meant nothing about CI, and nothing on screen said so.
  #
  # So this prints the comparison rather than judging it. A mismatch is not an
  # error - the pin exists for CI and the release box, and a contributor
  # without rustup is fine - it is a fact that changes what a green clippy
  # below is evidence OF.
  local pinned have
  pinned=$(sed -n 's/^channel[[:space:]]*=[[:space:]]*"\(.*\)"/\1/p' rust-toolchain.toml 2>/dev/null)
  have=$(rustc --version 2>/dev/null | awk '{print $2}')
  [ -z "$pinned" ] && return 0
  if [ "$pinned" = "$have" ]; then
    echo "  toolchain ${have} matches the pin"
    return 0
  fi
  echo "  NOTE  toolchain ${have:-unknown} does NOT match the pinned ${pinned}."
  echo "        clippy below is this toolchain's opinion, not CI's. A lint added"
  echo "        or widened between the two fires there and cannot fire here, so"
  echo "        a green clippy is not evidence that CI will pass."
  echo "        docs/bugs/0039-ci-floats-on-stable-so-a-rust-release-reds-the-repo.md"
}

assert_every_dispatched_command_is_gated() {
  # docs/command-support.md opens by telling customers that every supported
  # command is gated by the conformance oracle. Nothing checked that sentence,
  # and on 2026-09-05 it was false for six commands -- PEXPIREAT and
  # PEXPIRETIME among them, which differ from their gated second-granularity
  # twins by ONE argument: the unit multiplier. Both were swapped to 1000 as
  # an experiment and the full corpus passed 105/105, as did all 105
  # flint-server unit tests. A 1000x error in an expiry deadline was invisible
  # to everything this repo runs.
  #
  # What this check establishes is narrow and worth stating exactly: a command
  # the dispatcher answers is named by no corpus step. It does NOT establish
  # that the command is untested -- a drill may well cover it -- and the
  # failure text says so, because a check that overstates gets muted.
  local out
  out=$(python3 - <<'CMDGATEPY'
import re, sys

DISPATCH = "crates/flint-server/src/commands.rs"
CORPUS = "crates/flint-conformance/src/main.rs"
try:
    src = open(DISPATCH, encoding="utf-8", errors="replace").read().splitlines()
    corpus_raw = open(CORPUS, encoding="utf-8", errors="replace").read()
except OSError:
    print("NOFILE")
    sys.exit(0)

# Anchor on the dispatcher's match SUBJECT, which is what separates a command
# arm from an option arm: options are matched against args[i], commands
# against the verb. Anchoring on indentation alone read `b"COUNT"` -- a SCAN
# option -- as a command the first time this was written.
anchor = None
for i, line in enumerate(src):
    if line.strip() == "match name_upper.as_slice() {":
        anchor = i
        break
if anchor is None:
    print("NOANCHOR")
    sys.exit(0)

anchor_indent = len(src[anchor]) - len(src[anchor].lstrip())
indent = anchor_indent + 4
arm = re.compile(r'^ {%d}(\| )?b"' % indent)
cont = re.compile(r"^ {%d}\| " % indent)
# THE DISPATCH MATCH ENDS WHERE IT CLOSES, at the anchor's own indentation.
# The scan used to run to the end of the file, so any later method with its
# own `b"..."` arms at the same depth read as dispatched commands: ADR-0050's
# `SCRIPT LOAD | FLUSH | KILL` subcommands were reported as ungated commands.
close = " " * anchor_indent + "}"
dispatched, buf = set(), []
for line in src[anchor + 1 :]:
    if line.rstrip() == close:
        break
    if arm.match(line) or (buf and cont.match(line)):
        buf.append(line)
        if "=>" in line:
            dispatched.update(re.findall(r'b"([A-Z][A-Z0-9.]*)"', " ".join(buf)))
            buf = []
    else:
        buf = []

# Newline-blind: rustfmt wraps a long step across lines, so a per-line regex
# under-reports and would invent gaps that are not there.
exercised = set(
    re.findall(
        r'\bsd?\(\s*&\[\s*b"([A-Z][A-Z0-9.]*)"',
        corpus_raw.replace("\n", " "),
    )
)

if not dispatched or not exercised:
    print("EMPTY %d %d" % (len(dispatched), len(exercised)))
    sys.exit(0)
print("COUNT %d %d" % (len(dispatched), len(exercised)))
for name in sorted(dispatched - exercised):
    print(name)
CMDGATEPY
  )
  case "$out" in
    NOFILE)
      echo "FAIL  could not read the dispatcher or the corpus, so nothing was"
      echo "        compared. This is not a pass."
      FAILED="$FAILED command-gating-unreadable"; return ;;
    NOANCHOR)
      echo "FAIL  the dispatcher's \`match name_upper.as_slice()\` is gone, so"
      echo "        this check read no commands at all. If the dispatch was"
      echo "        restructured, re-aim the anchor -- do not delete the check,"
      echo "        which is the only thing holding up the promise made in the"
      echo "        first sentence of docs/command-support.md."
      FAILED="$FAILED command-gating-anchor-missing"; return ;;
    EMPTY*)
      echo "FAIL  one side of the comparison came back empty ($out), so the"
      echo "        agreement below would have been between two nothings."
      FAILED="$FAILED command-gating-examined-nothing"; return ;;
  esac
  local counts ungated
  counts=$(printf '%s\n' "$out" | sed -n 's/^COUNT \(.*\)/\1/p')
  ungated=$(printf '%s\n' "$out" | grep -v '^COUNT ' || true)
  if [ -n "$ungated" ]; then
    echo "FAIL  dispatched by flint-server, named by no conformance case:"
    printf '%s\n' "$ungated" | while read -r c; do echo "        $c"; done
    echo "        docs/command-support.md opens by promising these are gated"
    echo "        by the oracle, so either write the case or change what the"
    echo "        matrix claims. A command with no case can be wrong in a way"
    echo "        no run here disagrees with: PEXPIREAT and PEXPIRETIME were"
    echo "        both silently off by 1000x against a green corpus."
    echo "        A command with no ORACLE -- ours diverges on purpose, or"
    echo "        Valkey has no counterpart -- still gets a case; put it in a"
    echo "        family \`flint_only\` names, which is what that list is for."
    FAILED="$FAILED command-gating"
    return
  fi
  echo "  every dispatched command has a conformance case (${counts% *} dispatched, ${counts#* } exercised)"
}

assert_every_write_command_is_retry_classified() {
  # docs/retry-safety.md tells clients which commands survive a blind retry.
  # It is a correctness contract -- the LPOP row is the difference between a
  # retry and silent data loss -- and on 2026-09-06 it classified 25 of the 62
  # commands the server calls writes. The 37 it omitted included SPOP,
  # ZPOPMIN, ZPOPMAX, LTRIM, ZREMRANGEBYRANK and counted LREM, every one of
  # which destroys an extra element on retry: the exact hazard the page names
  # for LPOP, in commands a reader would find absent and assume were fine.
  #
  # What this establishes is PRESENCE, not correctness. A command filed in the
  # wrong table still passes; nothing but review catches that. It stops the
  # page falling behind the server, which is how it got 37 behind.
  local out
  out=$(python3 - <<'RETRYPY'
import re, sys

CLASSIFIER = "crates/flint-commands/src/lib.rs"
DOC = "docs/retry-safety.md"
try:
    src = open(CLASSIFIER, encoding="utf-8", errors="replace").read()
    doc = open(DOC, encoding="utf-8", errors="replace").read()
except OSError:
    print("NOFILE")
    sys.exit(0)

# The authority on "is this a write" is the function both planes already
# share, not a list kept here -- a second list would be the thing that drifts.
marker = "pub fn is_write_command"
if marker not in src:
    print("NOANCHOR")
    sys.exit(0)
body = src.split(marker, 1)[1]
end = body.find("\n}\n")
if end == -1:
    print("NOANCHOR")
    sys.exit(0)
writes = set(re.findall(r'b"([A-Z][A-Z0-9.]*)"', body[:end]))

# Any backticked mention in the doc counts: the tables name some commands
# inside a longer form -- SET ... NX, LREM key 0 m -- and demanding a bare
# token would fail on the rows that are most carefully written.
#
# chr(96) rather than the character: bash tokenises a backtick as old-style
# command substitution while scanning the $( ) around this heredoc, even
# though the delimiter is quoted, and the file stops parsing.
named = set(re.findall(chr(96) + r"([A-Z][A-Z0-9.]*)", doc))

if not writes or not named:
    print("EMPTY %d %d" % (len(writes), len(named)))
    sys.exit(0)
print("COUNT %d" % len(writes))
for name in sorted(writes - named):
    print(name)
RETRYPY
  )
  case "$out" in
    NOFILE)
      echo "FAIL  could not read the write classifier or retry-safety.md, so"
      echo "        nothing was compared. This is not a pass."
      FAILED="$FAILED retry-classified-unreadable"; return ;;
    NOANCHOR)
      echo "FAIL  flint_commands::is_write_command is gone or reshaped, so this"
      echo "        check read no commands at all. Re-aim it at whatever now"
      echo "        decides that a command is a write -- do not delete it: it"
      echo "        is what keeps docs/retry-safety.md from falling behind."
      FAILED="$FAILED retry-classified-anchor-missing"; return ;;
    EMPTY*)
      echo "FAIL  one side came back empty ($out); the agreement below would"
      echo "        have been between two nothings."
      FAILED="$FAILED retry-classified-examined-nothing"; return ;;
  esac
  local count unclassified
  count=$(printf '%s\n' "$out" | sed -n 's/^COUNT \(.*\)/\1/p')
  unclassified=$(printf '%s\n' "$out" | grep -v '^COUNT ' || true)
  if [ -n "$unclassified" ]; then
    echo "FAIL  writes with no row in docs/retry-safety.md:"
    printf '%s\n' "$unclassified" | while read -r c; do echo "        $c"; done
    echo "        That page is what a client reads to decide whether re-sending"
    echo "        a command after an ambiguous failure is safe. A write missing"
    echo "        from it reads as 'not listed, so presumably fine' -- which is"
    echo "        how SPOP sat unlisted beside LPOP while sharing its hazard."
    echo "        Decide which table it belongs in. The rule is in the page:"
    echo "        naming WHAT to change is safe, naming WHERE / HOW MANY /"
    echo "        HOW MUCH is not."
    FAILED="$FAILED retry-classified"
    return
  fi
  echo "  every write command is classified in retry-safety.md ($count writes)"
}

assert_guides_only_name_documented_commands() {
  # docs/command-support.md tells readers, in its own words, that it is the
  # list to consult when deciding whether Flint implements something. On
  # 2026-09-06 four operating guides told operators and tenants to run
  # commands it did not mention -- FLINTNSBYTES, FLINTCONFIG, PROXYSTATS,
  # PROXYLATENCY, PROXYHOTKEYS -- and the matrix went further than silence on
  # one of them: it said "there is no substitute for CONFIG" while
  # FLINTCONFIG hot-sets ten tunables and two other pages said so. An
  # operator who believed the matrix would take a RESTART to change a value
  # that needs none (BUG-0108).
  #
  # Every docs/*.md is classified below, and the check fails if one is in
  # neither list. That is the difference between this and an exclusion list:
  # a new document cannot be quietly uncovered, it has to be called a guide
  # or called internals by someone.
  local out
  out=$(python3 - <<'GUIDESPY'
import glob, os, re, sys

# Docs written for someone who will RUN what they read.
GUIDES = {
    "README.md", "release-checklist.md", "release-signing.md",
    "retry-safety.md", "security.md", "self-hosting.md", "slo.md",
    "space-reclaim.md", "tenant-guide.md", "vectors.md",
}
# Docs that describe MECHANISM. They name control-plane verbs -- CPLEASE,
# FLINTDEMOTE, FLINTSLOTSTATS -- to explain how the system works, not to tell
# anyone to send them, and a client command matrix is right not to list them.
# error-handling-review.md names commands as review subjects, for reviewers
# reading code, not as anything to send.
INTERNALS = {"architecture.md", "capacity-model.md", "error-handling-review.md",
             "failover.md"}
MATRIX = "command-support.md"

present = {os.path.basename(f) for f in glob.glob("docs/*.md")}
if not present:
    print("NODOCS")
    sys.exit(0)
unclassified = sorted(present - GUIDES - INTERNALS - {MATRIX})
if unclassified:
    print("UNCLASSIFIED " + " ".join(unclassified))
    sys.exit(0)
missing_files = sorted((GUIDES | INTERNALS) - present)
if missing_files:
    print("GONE " + " ".join(missing_files))
    sys.exit(0)

# Positive rule for "this token is a command": the server or the proxy
# matches on it. Nothing else distinguishes SCAN the command from SCAN the
# English word, and a doc-only heuristic invents findings.
src = ""
for f in sorted(glob.glob("crates/flint-server/src/*.rs")) + sorted(
    glob.glob("crates/flint-proxy/src/*.rs")
):
    src += open(f, encoding="utf-8", errors="replace").read()
dispatched = set(re.findall(r'b"([A-Z][A-Z0-9.]{1,})"', src))
try:
    matrix = open("docs/" + MATRIX, encoding="utf-8", errors="replace").read()
except OSError:
    print("NOMATRIX")
    sys.exit(0)
if not dispatched or not matrix:
    print("EMPTY %d %d" % (len(dispatched), len(matrix)))
    sys.exit(0)

rows = []
for name in sorted(GUIDES):
    text = open("docs/" + name, encoding="utf-8", errors="replace").read()
    named = set(re.findall(chr(96) + r"([A-Z][A-Z0-9.]{1,})", text))
    for c in sorted((named & dispatched) - {m for m in named if m in matrix}):
        rows.append("%s\t%s" % (name, c))
print("COUNT %d %d" % (len(GUIDES), len(dispatched)))
for r in rows:
    print(r)
GUIDESPY
  )
  case "$out" in
    NODOCS|NOMATRIX)
      echo "FAIL  docs/ or the command matrix could not be read, so nothing was"
      echo "        compared. This is not a pass."
      FAILED="$FAILED guides-commands-unreadable"; return ;;
    UNCLASSIFIED*)
      echo "FAIL  docs/*.md not classified as a guide or as internals:"
      printf '        %s\n' "${out#UNCLASSIFIED }"
      echo "        Add it to GUIDES if a reader is meant to RUN what it names,"
      echo "        or to INTERNALS if it describes mechanism. The lists exist"
      echo "        so a new page cannot be silently uncovered."
      FAILED="$FAILED guides-commands-unclassified"; return ;;
    GONE*)
      echo "FAIL  classified but missing from docs/: ${out#GONE }"
      echo "        A renamed page drops out of this check without saying so,"
      echo "        so the rename has to update the list."
      FAILED="$FAILED guides-commands-stale-list"; return ;;
    EMPTY*)
      echo "FAIL  one side came back empty ($out); nothing was compared."
      FAILED="$FAILED guides-commands-examined-nothing"; return ;;
  esac
  local counts rows
  counts=$(printf '%s\n' "$out" | sed -n 's/^COUNT \(.*\)/\1/p')
  rows=$(printf '%s\n' "$out" | grep -v '^COUNT ' || true)
  if [ -n "$rows" ]; then
    echo "FAIL  a guide names a command docs/command-support.md does not:"
    printf '%s\n' "$rows" | while IFS="$(printf '\t')" read -r where cmd; do
      echo "        $where  $cmd"
    done
    echo "        That page says it is the list to consult when deciding"
    echo "        whether Flint implements something, so a command a guide"
    echo "        tells you to run and the matrix omits makes one of the two"
    echo "        wrong. Add it to the matrix -- the operator-command table is"
    echo "        there for the ones outside the Redis-compatible surface."
    FAILED="$FAILED guides-commands"
    return
  fi
  echo "  every command the guides name is in the matrix (${counts% *} guides, ${counts#* } dispatched tokens)"
}

assert_docs_only_cite_drills_that_run() {
  # docs/architecture.md ends with "Every claim above has a runnable proof in
  # `tools/`" and then names nine drills. docs/slo.md and the README name more.
  # A drill that is renamed, or dropped from a registry, turns those sentences
  # false without touching them -- and the reader who checks is exactly the
  # sceptical one the section is written for.
  #
  # Two conditions, because either alone is satisfiable while the claim is
  # false: the file must EXIST, and it must be in a list the gate runs. A
  # drill nobody runs is not a proof of anything.
  local out
  out=$(python3 - <<'CITEPY'
import glob, os, re, sys

try:
    gates = open("tools/gates.sh", encoding="utf-8", errors="replace").read()
except OSError:
    print("NOGATES")
    sys.exit(0)

# The registries the gate iterates. Named individually rather than scraped,
# so a new list has to be added here on purpose -- the same reason the guide
# classification is explicit.
# CORE wraps its list in `${FLINT_CORE_ORDER:-...}` and spans several lines,
# so take everything between the quotes and strip the expansion syntax rather
# than trying to match around it. A regex that stopped at the first `}` read
# the list as empty and reported every citation in the tree as unregistered --
# including three this same session had just confirmed by hand.
registered = set()
for var in ("CORE", "CHAOS"):
    m = re.search(r'^%s="(.*?)"' % var, gates, re.M | re.S)
    if not m:
        continue
    body = m.group(1).replace("${FLINT_CORE_ORDER:-", " ").replace("}", " ")
    registered.update(w for w in body.split() if w and "$" not in w)
if not registered:
    print("NOREGISTRY")
    sys.exit(0)

cited = {}
for doc in sorted(glob.glob("docs/*.md")) + ["README.md"]:
    try:
        text = open(doc, encoding="utf-8", errors="replace").read()
    except OSError:
        continue
    for name in re.findall(chr(96) + r"([a-z0-9_]+)_drill\.sh" + chr(96), text):
        cited.setdefault(name, set()).add(os.path.basename(doc))

if not cited:
    print("NOCITES")
    sys.exit(0)
print("COUNT %d" % len(cited))
for name, where in sorted(cited.items()):
    why = []
    if not os.path.exists("tools/%s_drill.sh" % name):
        why.append("no such file")
    elif name not in registered:
        why.append("not in CORE or CHAOS, so the gate never runs it")
    if why:
        print("%s\t%s\t%s" % (name, ",".join(sorted(where)), "; ".join(why)))
CITEPY
  )
  case "$out" in
    NOGATES|NOREGISTRY)
      echo "FAIL  could not read the drill registries, so no citation was"
      echo "        checked. This is not a pass."
      FAILED="$FAILED doc-drill-cites-unreadable"; return ;;
    NOCITES)
      echo "FAIL  no drill citation found in any doc. architecture.md names"
      echo "        nine; finding none means the scan broke, not that the"
      echo "        docs stopped citing proofs."
      FAILED="$FAILED doc-drill-cites-examined-nothing"; return ;;
  esac
  local count rows
  count=$(printf '%s\n' "$out" | sed -n 's/^COUNT \(.*\)/\1/p')
  rows=$(printf '%s\n' "$out" | grep -v '^COUNT ' || true)
  if [ -n "$rows" ]; then
    echo "FAIL  a doc cites a drill the gate does not run:"
    printf '%s\n' "$rows" | while IFS="$(printf '\t')" read -r name where why; do
      echo "        ${name}_drill.sh  (cited by $where)  -- $why"
    done
    echo "        architecture.md offers these as the PROOF of the claims"
    echo "        above them. A named drill that does not exist, or that no"
    echo "        stage runs, makes that sentence false for the one reader"
    echo "        who goes and checks. Re-aim the citation or re-register the"
    echo "        drill; do not delete the sentence."
    FAILED="$FAILED doc-drill-cites"
    return
  fi
  echo "  every drill cited by a doc exists and is registered ($count cited)"
}

assert_lease_ttl_single_source() {
  local bad
  bad=$(grep -rn 'lease-ttl-ms[[:space:]][[:space:]]*[0-9]' tools/ 2>/dev/null \
    | grep -v ':[[:space:]]*#')
  [ -z "$bad" ] && return 0
  echo "FAIL  a literal lease-ttl-ms value is hardcoded outside flintctl:"
  echo "$bad" | sed 's/^/        /'
  echo "        DEFAULT_LEASE_TTL_MS (crates/flint-ctl/src/main.rs) is the only"
  echo "        home for this number. Omit the key to inherit it, or pass a"
  echo "        variable if the drill is deliberately testing another TTL."
  FAILED="$FAILED lease-ttl-copy"
}

# The loader warm must cover every binary flintctl can spawn (docs/bugs/0011).
#
# WHY A CHECK AND NOT JUST A LONGER LIST. macOS validates a freshly built
# binary's code signature on first exec, and that validation is SERIALIZED
# system-wide: measured at ~195 ms per binary, strictly additive, so K cold
# seats starting at once cost K x 195 ms and the last one waits for all of
# them. At K=32 the worst single exec was 5.7 s against a 10 s seat budget.
# `fleet_init` pays that once, outside any budget -- but only for the binaries
# it names, and it named four of seven for no reason other than that those four
# existed when it was written. A seat type added later inherits the original
# bug silently, which is the same shape as the mitigation that 8 drills of 111
# remembered to call.
# A bootstrap that fails must say WHY (docs/bugs/0064).
#
# Twenty-three drills sent `flintctl bootstrap` to /dev/null. Nine then
# reported a bare "FAIL: bootstrap"; the other fourteen did not check the exit
# status at all, so a failed bootstrap ran on into the assertions below it and
# surfaced as whichever one tripped first -- `cold_start_roles` announcing
# "no replication after bootstrap", a product claim, for what was really
# "bootstrap failed and the reason went to /dev/null".
#
# It is the largest cluster of gate reds and it was the least diagnosable: two
# drills that DID capture the output named the cause on sight (a replica still
# `loading` when verify ran). The output exists; only the redirect was hiding
# it.
assert_bootstrap_failures_say_why() {
  local drills bad n
  drills=$(ls tools/*_drill.sh 2>/dev/null | wc -l | tr -d " ")
  # TRI-STATE: zero drills means this scan examined nothing, which is not the
  # same as finding nothing wrong.
  if [ "${drills:-0}" -eq 0 ]; then
    echo "FAIL  no tools/*_drill.sh found -- this check examined nothing"
    FAILED="$FAILED bootstrap-detail-unreadable"
    return 0
  fi
  bad=$(grep -n "bootstrap >/dev/null" tools/*_drill.sh 2>/dev/null)
  [ -z "$bad" ] && return 0
  n=$(printf "%s\n" "$bad" | grep -c .)
  echo "FAIL  $n drill line(s) discard bootstrap output, so a failure cannot say why:"
  printf "%s\n" "$bad" | sed "s/^/        /"
  echo "        Capture it and report it, as the other drills do:"
  echo "          \$CTL -f \"\$INV\" bootstrap >\"\$D-boot.log\" 2>&1 || {"
  echo "            echo \"FAIL: bootstrap\"; tail -25 \"\$D-boot.log\"; exit 1; }"
  echo "        A bare failure here is the gate's least diagnosable red."
  FAILED="$FAILED bootstrap-detail"
}

assert_pipe_output_is_kept() {
  local drills bad n
  drills=$(ls tools/*_drill.sh 2>/dev/null | wc -l | tr -d " ")
  # TRI-STATE, the same as its neighbour: zero drills means this scan examined
  # nothing, which is not the same as finding nothing wrong.
  if [ "${drills:-0}" -eq 0 ]; then
    echo "FAIL  no tools/*_drill.sh found -- this check examined nothing"
    FAILED="$FAILED pipe-detail-unreadable"
    return 0
  fi
  # BOTH streams, not one. `>/dev/null` alone still leaves stderr, where a
  # refused connection lands; discarding both is what made a rejected write and
  # a wrong read arrive as the same empty string (BUG-0147).
  #
  # COMMENTS EXCLUDED, and that is not a detail. BUG-0147's own fix quotes the
  # broken form in a comment explaining what it replaced -- so a matcher that
  # cannot tell code from prose refuses the very commit that fixed the bug,
  # which is OPS-0232's lesson about a guard firing where it cannot matter.
  bad=$(grep -n -- "--pipe[^|]*>/dev/null 2>&1" tools/*_drill.sh 2>/dev/null \
        | grep -vE ":[0-9]+:[[:space:]]*#")
  [ -z "$bad" ] && return 0
  n=$(printf "%s\n" "$bad" | grep -c .)
  echo "FAIL  $n drill line(s) discard --pipe output, so a refusal cannot say why:"
  printf "%s\n" "$bad" | sed "s/^/        /"
  echo "        valkey-cli --pipe reports 'errors: N' and the errors themselves."
  echo "        For a SEED, route it through fleet_load_resp in tools/lib/fleet.sh,"
  echo "        which is what BUG-0147's fix did across ten drills. For a"
  echo "        background writer, redirect to a log the drill's own control"
  echo "        reads, so 'is --pipe keeping up?' can be answered."
  echo "        Without it, 'the write was refused' and 'the write landed and the"
  echo "        read is wrong' are the same message, and they are opposite"
  echo "        investigations."
  FAILED="$FAILED pipe-detail"
}

assert_warm_covers_fleet_binaries() {
  local declared warmed missing b nd nw
  # `index()` rather than a /\];/ range: an escaped bracket is a regex escape
  # gawk warns about and BSD awk does not, and a warning per gate run is how
  # the duplicate-port check came to print 254 lines of noise (BUG-0086).
  declared=$(awk '/const FLEET_BINARIES/{f=1}
                  f{print; if (index($0, "];") == 1) exit}' \
    crates/flint-ctl/src/main.rs 2>/dev/null \
    | grep -oE '"flint-[a-z]+"' | tr -d '"' | sort -u)
  warmed=$(awk '/^fleet_init\(\)/,/^}/' tools/lib/fleet.sh 2>/dev/null \
    | grep -v '^[[:space:]]*#' | sed -n '/fleet_warm/,$p' \
    | grep -oE 'flint-[a-z]+' | sort -u)
  nd=$(printf '%s' "$declared" | grep -c . ); nw=$(printf '%s' "$warmed" | grep -c . )
  # TRI-STATE. An empty read is "could not look", never "nothing is missing" --
  # either file could be renamed or restructured and both greps would then
  # agree with everything. Zero on either side is a FAILURE, not a pass.
  if [ "$nd" -eq 0 ] || [ "$nw" -eq 0 ]; then
    echo "FAIL  could not read the two lists this check compares:"
    echo "        FLEET_BINARIES  (crates/flint-ctl/src/main.rs): $nd name(s)"
    echo "        fleet_warm      (tools/lib/fleet.sh):           $nw name(s)"
    echo "        A zero here means the check examined nothing, which is not"
    echo "        the same as finding nothing wrong (docs/bugs/0011)."
    FAILED="$FAILED warm-list-unreadable"
    return 0
  fi
  missing=""
  for b in $declared; do
    printf '%s\n' "$warmed" | grep -qx "$b" || missing="$missing $b"
  done
  [ -z "$missing" ] && return 0
  echo "FAIL  fleet_init warms only part of what flintctl spawns, missing:$missing"
  echo "        FLEET_BINARIES (crates/flint-ctl/src/main.rs) is the list of"
  echo "        binaries flintctl starts. Any of them can be a seat inside a"
  echo "        10-15 s startup budget, and an unwarmed one pays serialized"
  echo "        code-signature validation there instead of in fleet_init."
  echo "        Add it to the fleet_warm call; fleet_warm skips absent files."
  FAILED="$FAILED warm-list-incomplete"
}

if want msrv; then
  echo "== msrv: the workspace at the rust-version Cargo.toml declares"
  step "msrv (declared)" msrv msrv_at_the_declaration
fi

# THE STATIC ASSERTIONS, GROUPED SO A THIRD CALLER CAN HAVE THEM.
#
# Every one of these is a grep, an awk or a python scan over the tree: no
# toolchain, no build, nothing started. `check` has always run the first group
# and `drills` the second, and asking them meant asking for a stage that also
# compiles the workspace or runs 139 drills. On 2026-09-15 that cost two gate
# cycles on a box for answers worth seconds -- a ragged row in the bug index,
# and a port the allocator suggested that the kill-pattern check refuses. The
# ops repo has had a `docs` stage for weeks and its own note says the same
# thing: twenty seconds, no box, no toolchain, run it before every push.
#
# GROUPED, NOT MOVED. Each stage still calls exactly what it called before, in
# the same place, so a `check` run and a `drills` run are unchanged; `docs` is a
# third caller of the same two lists rather than a fourth copy of them.
document_assertions() {
  assert_no_default_ports
  assert_induced_controls_have_not_regressed
  assert_bug_index_agrees
  assert_bug_titles_agree_with_status
  assert_bug_index_markers_agree_with_status
  assert_adr_index_markers_agree_with_status
  assert_msrv_is_stated_once
  assert_doc_inventories_are_runnable
  assert_no_port_overlap
  assert_no_cross_repo_ports
  assert_sibling_lock_path_is_pinned
  assert_verify_waits_out_registration
  assert_dials_are_bounded
  assert_cp_verbs_agree_across_paths
  assert_tools_threads_are_daemons
  assert_scripts_parse
  assert_no_scope_overlap
  assert_server_flags_are_read
  assert_spawning_drills_declare_ports
  assert_recovery_stays_off_until_it_observes
  assert_lease_ttl_single_source
  assert_every_dispatched_command_is_gated
  assert_every_write_command_is_retry_classified
  assert_guides_only_name_documented_commands
  assert_docs_only_cite_drills_that_run
  assert_warm_covers_fleet_binaries
  assert_bootstrap_failures_say_why
  assert_pipe_output_is_kept
}

# The second group: what `drills` asserts about drill SOURCE before it starts
# anything. Static for the same reason the first group is --
# `assert_drill_builds_keep_rocks` pipes literal cargo COMMAND LINES into its
# own matcher rather than running one, which is worth saying because a grep for
# "cargo" in this function says otherwise.
drill_source_assertions() {
  assert_drill_builds_keep_rocks
  assert_drill_build_is_checked
  assert_no_continuation_splice
  assert_no_cross_drill_kill_patterns
  assert_kill_patterns_name_their_own_fleet
  assert_no_duplicate_drill_ports
  assert_every_drill_accounted_for
  assert_declared_scopes_cover_data_dirs
  assert_gate_is_executable
  assert_license_headers_are_this_repos
  assert_no_used_path_overlap
}

if want check; then
  echo "== gates: fmt, clippy, rustdoc, tests (both feature configs)"
  document_assertions
  report_toolchain_vs_pin
  step "fmt" fmt cargo fmt --all --check
  step "clippy (mem)" clippy-mem \
    cargo clippy --workspace --all-targets --keep-going -- -D warnings
  step "clippy (rocks)" clippy-rocks \
    cargo clippy --workspace --all-targets --features flint-server/rocks,flint-backup/rocks --keep-going -- -D warnings
  # BUG-0158: NOTHING RAN RUSTDOC, so 108 errors accumulated where no check
  # was looking. The dominant cause was house style -- `CPADDPROXY <addr>` in a
  # `//!` header is an unclosed HTML tag to rustdoc, `pairs[i]` an intra-doc
  # link -- which is exactly the kind of debt that only appears when someone
  # finally runs the command. `--keep-going` is not optional here: without it
  # cargo stops scheduling after the first failing crate and reports a handful,
  # which is how the original count was under-read as 99.
  # TWO LEGS, for the same reason clippy and test have two (BUG-0168). This
  # was ONE step without the rocks features until 2026-09-19, and nineteen
  # rustdoc errors sat behind it on a green main -- every one of them in
  # cfg(feature = "rocks") code, which this step was not compiling. A check
  # that covers a subset reads exactly like a check that covers everything,
  # and this one had been green for months while the surface it omitted
  # accumulated a broken intra-doc link and eighteen doc comments whose
  # <placeholder> prose rustdoc reads as unclosed HTML.
  #
  # The mem leg is not redundant: cfg(not(feature = "rocks")) items exist and
  # a rocks-only run would stop covering them, which is this bug inverted.
  step "doc (mem)" doc-mem \
    env RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --keep-going
  step "doc (rocks)" doc-rocks \
    env RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --keep-going \
    --features flint-server/rocks,flint-backup/rocks
  step "test (mem)" test-mem cargo test --workspace
  step "test (rocks)" test-rocks cargo test --workspace --features flint-server/rocks,flint-backup/rocks
  step "licences" licences licence_check
fi

if want conformance || want drills || want chaos; then
  echo "== building the release binaries the drills run"
  step "build" build \
    cargo build --release --workspace --features flint-server/rocks,flint-backup/rocks
  # Execute the freshly linked flint-server ONCE, before any drill times it.
  #
  # Not superstition: the first exec of a just-written binary pays for
  # signature validation and a cold page cache, and drills that start a
  # server and then sleep a FIXED interval are racing exactly that. The
  # first suite run after a build failed five drills that then passed
  # individually and on every rerun — the shape of a bug hunted in the
  # product when it lived in the harness.
  #
  # This is a mitigation, not the cure. The cure is for every drill to wait
  # for readiness instead of sleeping; most already do, and the ones that do
  # not are tracked separately. Only flint-server is warmed here because
  # only flint-server has a flag that prints and exits — the other binaries
  # would BOOT on an unrecognised argument and bind their default ports,
  # which is worse than the problem being solved.
  ./target/release/flint-server --build-version >/dev/null 2>&1 || true
fi

if want conformance; then
  echo "== conformance: valkey (oracle), flint mem, flint rocks"
  CDIR=$(mktemp -d "${FLINT_DRILL_ROOT:-/tmp}/flint-gate-conf.XXXXXX")
  # DECLARE THE PORTS BEFORE BINDING THEM. This block is the one part of the
  # harness that started seats without telling fleet_init, which is exactly
  # what assert_spawning_drills_declare_ports refuses in a drill -- and that
  # check scans tools/*_drill.sh, so gates.sh was excluded from its own rule
  # by the glob. Sequential ordering hid it: conformance finishes before
  # the drills stage, so its overlap with edge_reroute (6398-6401) and
  # fullsync_rate (6395, 6397) could not fire. It became reachable the day the
  # drills stage went parallel.
  . tools/lib/fleet.sh
  fleet_init "$CDIR" 6390 6389 6388
  fleet_guard
  # Each target starts inside its own subshell so THIS shell never owns it as
  # a job: a shell that owns a background job announces how it died, and
  # "Killed: 9" lines interleaved with the results make a clean gate look
  # like something went wrong.
  #
  # The subshell also costs us $! in this shell, so each one records its own
  # child's pid. Teardown needs it: stopping by PORT stops whatever answers on
  # that port, which is not necessarily what we started.
  ( valkey-server --port 6390 --save '' --appendonly no --daemonize no \
      >"$LOGS/valkey.log" 2>&1 & echo $! >"$CDIR/oracle.pid" )
  # --streams: the corpus creates streams (ADR-0052 D6). --chunked-strings:
  # its large strings are stored in chunks (ADR-0056 D4). --stream-groups:
  # it creates consumer groups (ADR-0057).
  ( ./target/release/flint-server --port 6389 --engine mem --streams --chunked-strings \
      --stream-groups \
      >"$LOGS/conf-mem.log" 2>&1 & echo $! >"$CDIR/mem.pid" )
  ( ./target/release/flint-server --port 6388 --engine rocks --data-dir "$CDIR/rocks" \
      --streams --chunked-strings --stream-groups \
      >"$LOGS/conf-rocks.log" 2>&1 & echo $! >"$CDIR/rocks.pid" )
  for p in 6390 6389 6388; do
    for _ in $(seq 1 100); do
      fleet_ready "$p" && break
      sleep 0.1
    done
  done
  # The corpus passes whether a seat stores large strings in chunks or not,
  # so ask each seat: it says so at startup when the switch took (ADR-0056).
  step "conformance mem seat chunks" conf-mem-chunked \
    grep -q '^chunked-strings: on' "$LOGS/conf-mem.log"
  step "conformance rocks seat chunks" conf-rocks-chunked \
    grep -q '^chunked-strings: on' "$LOGS/conf-rocks.log"
  step "conformance oracle" conf-oracle \
    ./target/release/flint-conformance --target 127.0.0.1:6390 --reference
  step "conformance mem" conf-mem-run \
    ./target/release/flint-conformance --target 127.0.0.1:6389
  step "conformance rocks" conf-rocks-run \
    ./target/release/flint-conformance --target 127.0.0.1:6388
  # RESP3, which until now was never gated at all — and it is the dialect
  # redis-py 8 and node-redis negotiate BY DEFAULT, so the protocol most
  # clients actually speak had less coverage than the one they don't.
  #
  # The oracle run is the load-bearing one: RESP3 is not a re-spelling of
  # RESP2 (one null instead of two, maps instead of flat arrays, doubles
  # instead of bulk strings), so the corpus's RESP3 expectations are a claim
  # about real Redis behaviour that only a real Redis can settle. Green here
  # means the folding in `Client::normalize` matches Valkey, and only then
  # does a green Flint run mean anything.
  step "conformance oracle (RESP3)" conf-oracle3 \
    ./target/release/flint-conformance --target 127.0.0.1:6390 --reference --proto 3
  step "conformance mem (RESP3)" conf-mem3-run \
    ./target/release/flint-conformance --target 127.0.0.1:6389 --proto 3
  step "conformance rocks (RESP3)" conf-rocks3-run \
    ./target/release/flint-conformance --target 127.0.0.1:6388 --proto 3
  grep -h '^overall:' "$LOGS"/conf-*-run.log "$LOGS"/conf-oracle.log \
    "$LOGS"/conf-oracle3.log 2>/dev/null | sed 's/^/      /'
  # STOP WHAT WE STARTED, NOT WHAT ANSWERS. `valkey-cli -p P SHUTDOWN` is a
  # broadcast wearing the clothes of a cleanup: it stops whichever process
  # holds P. A neighbouring harness in this repo does the same thing to 6399
  # -- and FLUSHALLs it besides -- so the two teardowns can stop each other's
  # seats. The collision that leaves the process UP is the expensive one: an
  # emptied replica presents as lost acknowledged data, and gets investigated
  # through replication rather than through the harness.
  #
  # So speak to the port ONLY while our own pid still holds it. If our pid is
  # gone, whatever is answering there belongs to somebody else.
  conf_stop() {   # conf_stop <port> <pidfile> <valkey|flint>
    #
    # The KIND is passed, not inferred from the port. Inferring it means a
    # literal port number in a case arm, which stops matching the day the
    # block moves — and it moved once already today, 6397-6399 to 6388-6390.
    # A caller that knows what it started says so.
    local _p _t
    _p=$(cat "$2" 2>/dev/null)
    case "$_p" in ''|*[!0-9]*) return 0 ;; esac
    kill -0 "$_p" 2>/dev/null || return 0
    # SHUTDOWN only reaches the VALKEY oracle: flint-server does not implement
    # it, so sending it there is an error swallowed by the redirect — a no-op
    # that reads as a graceful close and then costs the full 5 s wait below
    # before the SIGKILL that actually does the work. TERM is what flint-server
    # answers to, and it closes rocks cleanly.
    case "$3" in
      valkey) valkey-cli -p "$1" SHUTDOWN NOSAVE >/dev/null 2>&1 ;;
      *)      kill -TERM "$_p" 2>/dev/null ;;
    esac
    _t=$(( $(date +%s) + 5 ))
    while kill -0 "$_p" 2>/dev/null; do
      [ "$(date +%s)" -ge "$_t" ] && { kill -9 "$_p" 2>/dev/null; break; }
      sleep 0.05
    done
  }
  conf_stop 6390 "$CDIR/oracle.pid" valkey
  conf_stop 6389 "$CDIR/mem.pid" flint
  conf_stop 6388 "$CDIR/rocks.pid" flint
  # Belt and braces: SHUTDOWN is a request, and a wedged process would
  # otherwise be inherited by the drills as a foreign fleet. Scoped to this
  # block's own fleet, which fleet_init declared at the top.
  fleet_kill server
  rm -rf "$CDIR"
fi

# Every drill SHARES ./target/release, so a drill that rebuilds flint-server
# WITHOUT `--features flint-server/rocks` replaces the rocks binary with a
# mem-only one. The next drill starts `--engine rocks`, the server prints
# "unknown --engine" and exits, and that drill reports "nothing listening
# after 30s" — pointing at a component that is perfectly fine.
#
# Cost of learning this: on 2026-08-11 one new drill silently took out the
# next three, and the failures read as a proxy bug.
#
# Checked STATICALLY, before anything runs. A runtime probe is not an option:
# `flint-server --engine rocks` ignores `--help` and BOOTS, so asking the
# binary what it supports means starting a server (and writing a data dir)
# after every drill. Reading the scripts is free, deterministic, and names
# the file to fix instead of the drill that tripped over it.
# Every drill that builds must CHECK the build (docs/bugs/0028).
#
# Drills declare `set -u`, not `set -e`, so an unguarded `cargo build` that
# fails does not stop the drill — it carries on against whatever is already in
# target/release. Under the gate that is masked, because the gate builds the
# workspace in its own step first and the drill's rebuild is a no-op. Run by
# hand it is not masked: the drill tests a stale binary, or one from the other
# feature config, and says nothing about which.
#
# That masking is how 35569c8 survived. tenant_remove_drill.sh had a fleet_warm
# call spliced into its build's continuation, so cargo ran with fleet_warm as an
# argument and the remainder ran as a command. Both failed, both silently, and
# the drill passed for months because it only ever ran under the gate.
#
# 27 of 53 drills already guarded, in one verbatim idiom, before this check
# existed — so it went in with 26 mechanical edits and no design argument. Half
# a convention is worse than none: a single unguarded drill among 52 guarded
# ones is a visible omission, 26 of 53 is a coin flip that looks like a standard.
#
# THE ORDERING IS PART OF THE CHECK. `set -e` only guards a build that comes
# after it. Crediting it wherever it appears in the file is the rule this was
# first written with, and it happened not to bite — one drill sets -e below its
# build, and that build carries its own inline guard. "There are none today" is
# not "the rule is right".
assert_no_continuation_splice() {
  local bad
  bad=$(python3 - "$@" <<'PY'
import glob, io, re, sys

# A new command begins here, rather than an argument continuing.
STARTS_COMMAND = re.compile(r'^\s*(fleet_[a-z_]+|step|assert_[a-z_]+|cd|export|trap|source)\b')
# The previous line ends in an operator or opens a group, so a command on the
# next line is correct.
OPERATOR_END = re.compile(r'(\|\||&&|\||;|\{|\(|\bthen|\bdo|\belse)\s*\\$')

def quotes_open(chunk):
    # Cheap and deliberately conservative: an odd count of either quote in
    # the recent window means we are probably inside a multi-line string, so
    # skip rather than risk a false positive on an ssh heredoc-ish payload.
    return chunk.count('"') % 2 == 1 or chunk.count("'") % 2 == 1

hits = []
for f in sorted(set(glob.glob('tools/*.sh') + glob.glob('tools/lib/*.sh')
                    + glob.glob('packaging/**/*.sh', recursive=True))):
    lines = io.open(f, encoding='utf-8', errors='replace').read().splitlines()
    for i, line in enumerate(lines[:-1]):
        s = line.rstrip()
        if not s.endswith('\\') or s.lstrip().startswith('#'):
            continue
        if OPERATOR_END.search(s):
            continue
        if quotes_open('\n'.join(lines[max(0, i - 3):i + 1])):
            continue
        if STARTS_COMMAND.match(lines[i + 1]):
            # Print what MATCHED, not what we expect to be there. The public
            # repo's build-guard census nearly shipped a wrong number because
            # its evidence line was chosen separately from its verdict.
            hits.append(f"{f}:{i+2}\n      continued: {s.strip()[:72]}\n      spliced:   {lines[i+1].strip()[:72]}")
print("\n".join(hits))
PY
)
  [ -z "$bad" ] && return 0
  echo "GATES FAILED: a command is spliced into a backslash continuation:"
  printf '    %s\n' "$bad"
  echo "  The line above it swallows this one as an argument, and the line"
  echo "  BELOW it then runs as a command. Both halves fail silently: the"
  echo "  spliced call never happens, and the drill can still pass if"
  echo "  something else already did its work (the gate pre-builds, which is"
  echo "  how 35569c8 survived in tenant_remove_drill.sh)."
  echo "  Fix: move the spliced line above or below the whole continuation."
  exit 1
}

assert_drill_build_is_checked() {
  local bad
  bad=$(python3 - <<'PY_INNER'
import glob, re
bad = []
for f in sorted(glob.glob("tools/*_drill.sh")):
    lines = open(f, errors="replace").read().split("\n")
    e = next((i for i, l in enumerate(lines) if re.match(r'set -\S*e', l.strip())), None)
    b = next((i for i, l in enumerate(lines) if l.strip().startswith("cargo build")), None)
    if b is None:
        continue
    last = b
    while last < len(lines) - 1 and lines[last].rstrip().endswith("\\"):
        last += 1
    stmt = " ".join(l.rstrip().rstrip("\\") for l in lines[b:last + 1])
    if (e is not None and e < b) or "||" in stmt or "&&" in stmt:
        continue
    bad.append(f"{f}:{b+1}\n      {lines[b].strip()[:78]}")
print("\n".join(bad))
PY_INNER
)
  [ -z "$bad" ] && return 0
  echo "GATES FAILED: drill(s) run cargo build without checking it:"
  printf '    %s\n' "$bad"
  echo "  set -u does not stop a failed build, so the drill continues against"
  echo "  whatever is already in target/release. Under the gate that is hidden"
  echo "  by the pre-build step; run by hand it silently tests a stale binary."
  echo "  Add the idiom the other drills use:"
  echo "      cargo build ... || { echo \"FAIL: build\"; exit 1; }"
  exit 1
}

# The predicate, factored out of the loop so it can be PROVED rather than
# trusted. This check reports nothing when it is working and nothing when it is
# broken, and it has been broken before: a stray edit once routed its input
# through df's output, so it could not flag anything and said nothing for two
# days. A guard whose silence is indistinguishable from its success is not a
# guard.
_drill_drops_rocks() {   # joined drill text on stdin; rc 0 = rebuilds without rocks
  grep 'cargo build.*-p flint-server' | grep -qv 'rocks'
}

assert_drill_builds_keep_rocks() {
  local bad=""
  # POSITIVE CONTROL, both directions, before scanning anything.
  printf '%s\n' 'cargo build --release -q -p flint-server' | _drill_drops_rocks || {
    echo "GATES FAILED: assert_drill_builds_keep_rocks did not flag a build line"
    echo "      that plainly drops rocks. The check is broken; its silence on"
    echo "      the real drills would mean nothing. Refusing to report."
    exit 1
  }
  printf '%s\n' 'cargo build --release -q -p flint-server --features flint-server/rocks' \
    | _drill_drops_rocks && {
    echo "GATES FAILED: assert_drill_builds_keep_rocks flagged a build line that"
    echo "      DOES keep rocks. The check is broken in the other direction and"
    echo "      would fail healthy drills. Refusing to report."
    exit 1
  }
  for f in tools/*_drill.sh; do
    # An unmatched glob arrives here as the literal pattern; see
    # _have_drill_files for why that state is reachable at all.
    [ -f "$f" ] || continue
    # Strip whole-line comments BEFORE matching, then join backslash
    # continuations — most of these build lines wrap. Without the strip,
    # a comment that merely quotes a build command is flagged as one
    # (this check's own first version flagged the drill whose comment
    # explains the rule).
    local joined
    joined=$(grep -v '^[[:space:]]*#' "$f" | sed -e :a -e '/\\$/N; s/\\\n//; ta')
    # `--features rocks` and `--features flint-server/rocks` are equivalent
    # when -p flint-server is the selected package, and drills use both.
    # The rule is simply: if it rebuilds flint-server, it must say rocks.
    printf '%s\n' "$joined" | _drill_drops_rocks && bad="$bad $f"
  done
  [ -z "$bad" ] && return 0
  echo "GATES FAILED: drill(s) rebuild flint-server WITHOUT flint-server/rocks:"
  for f in $bad; do echo "    $f"; done
  echo "  That downgrades ./target/release/flint-server to a mem-only build,"
  echo "  and every later drill using --engine rocks then reports"
  echo "  'nothing listening'. Add to the build line:"
  echo "      --features flint-server/rocks"
  exit 1
}

if want docs; then
  echo "== document and source assertions (no toolchain, no build)"
  # EVERY assert_* IN THIS FILE MUST ALREADY BE DEFINED HERE.
  #
  # The first version of this stage sat above three of the definitions. bash
  # ran those three as `command not found`, which sets $? and leaves FAILED
  # empty -- so it printed DOCUMENT GATES PASSED having silently skipped them.
  # A check that cannot fail, produced while adding a faster way to run the
  # checks. Moving the block lower fixes today and not the next assertion
  # somebody defines below it, so the position is asserted rather than trusted.
  _undef=$(grep -oE '^assert_[a-z_]+\(\)' "$0" | tr -d '()' | sort -u \
    | while read -r _fn; do declare -F "$_fn" >/dev/null 2>&1 || printf ' %s' "$_fn"; done)
  if [ -n "$_undef" ]; then
    echo "GATES FAILED: assertion(s) not yet defined where the docs stage runs:$_undef"
    echo "      They would run as 'command not found', leave FAILED empty, and"
    echo "      be reported as a pass. Move this block below their definitions."
    exit 1
  fi
  document_assertions
  drill_source_assertions
  # ASKED ALONE, this is the whole run and it ends here -- before the
  # RAN_STEPS guard below, which is right to refuse a stage list that executed
  # no steps and wrong about this one.
  #
  # ASKED ALONGSIDE ANYTHING ELSE the block just runs and falls through, and
  # `check` repeats its half: noise rather than a wrong answer. The test is for
  # `docs` EXACTLY and not `want docs`, because a combination that silently
  # skipped the real gate would be worse than having no stage at all.
  if [ "$STAGES" = "docs" ]; then
    if [ -n "$FAILED" ]; then
      echo "DOCUMENT GATES FAILED:$FAILED"
      exit 1
    fi
    echo "DOCUMENT GATES PASSED"
    exit 0
  fi
fi

if want drills; then
  echo "== core drills"
  # BOTH HALVES OF "UNATTRIBUTABLE SEAT" are in here, from opposite ends. The
  # harness attributes a seat by its fleet_init scope prefix OR by a declared
  # port, so a seat is invisible to the leak check when it matches neither. The
  # port side and the dir side were written a day apart by different people;
  # the zombie that broke the parallel gate had neither marker, which is why
  # one of them alone would not have caught it.
  drill_source_assertions
  LEAKCHECK=1
  run_core_drills
  LEAKCHECK=
fi

if want chaos; then
  echo "== chaos drills (randomized; the honesty step)"
  LEAKCHECK=1
  for d in $CHAOS; do step "$d" "chaos-$d" bash "tools/${d}_drill.sh"; done
  LEAKCHECK=
fi

# ADR-0028: A VERDICT MUST NAME WHAT IT EXAMINED.
#
# "GATES PASSED — 137 steps" is a claim with no subject. It is true of whatever
# tree happened to be here, and a log pasted into a message, a PR or a release
# note carries no way to tell which that was. On 2026-09-01 a gate was started
# against a worktree days stale while main sat clean; the run was caught only
# because run.sh prints the tree on line 1, and the person reading knew which
# path was correct. That is a detector working where an invariant did not.
#
# The gate cannot read this itself: it executes on a box against an rsync'd
# copy with no .git (the log directory is literally suffixed `-nogit`). So the
# subject is DECLARED by the caller, which is the one that resolved it.
#
# UNDECLARED is printed, not omitted. A verdict with no subject should look
# incomplete rather than clean -- if the line silently degraded to the old text
# nobody would ever notice the declaration had stopped arriving.
GATE_SUBJECT="${FLINT_GATE_SUBJECT:-UNDECLARED (caller passed no FLINT_GATE_SUBJECT)}"

echo
if [ -n "$FAILED" ]; then
  echo "GATES FAILED:$FAILED"
  # THE COUNT, ON THE FAILURE PATH TOO (OPS-0257). This line printed the
  # subject and not $RAN_STEPS, while the PASSED banner below carries both --
  # so the gate ledger, which parses the count out of the verdict, recorded
  # null for every failing run in this lane: 28 of the 34 FAIL rows on record.
  # The committed row could not separate "died at bring-up" from "145 of 146
  # steps passed and one drill went red", and those call for opposite
  # responses. RAN_STEPS is already in scope; only the printing was missing.
  echo "  after $RAN_STEPS steps, subject: $GATE_SUBJECT"
  echo "  logs: $LOGS"
  # DUMP THE FAILING LOGS INLINE (docs/bugs/0021).
  #
  # The one-line summary above names the log and stops. Locally that is a path
  # you can open; in CI it is a path inside an artifact, and reading a red gate
  # then requires knowing artifacts exist and downloading one. That extra step
  # is where someone concludes the evidence is gone — it is how "CI never
  # captures the drill log" got written down as a fact and committed to two
  # repos, when gate.yml had been uploading them all along.
  #
  # Tail, not the whole file: a chaos log runs to tens of thousands of lines
  # and the artifact still holds every one of them. The failure is at the end.
  for _fl in $FAILED_LOGS; do
    [ -f "$_fl" ] || continue
    echo
    echo "  ---- $_fl (last 200 lines; the full log is in the run directory) ----"
    tail -200 "$_fl" | sed 's/^/  | /'
  done
  exit 1
fi
if [ "$RAN_STEPS" -eq 0 ]; then
  echo "GATES DID NOT RUN: stages '$STAGES' executed no steps."
  echo
  echo "  This is not a pass. Every stage runs at least one step, so reaching"
  echo "  here means the dispatch above selected nothing — the shape of the"
  echo "  unknown-stage bug this guard exists to keep closed. Fix gates.sh."
  exit 2
fi
echo "GATES PASSED — $RAN_STEPS steps, subject: $GATE_SUBJECT"
echo "  logs kept in $LOGS (also $LOGS_ROOT/latest)"
