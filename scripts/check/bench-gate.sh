#!/usr/bin/env bash
# Throughput regression gate: this tree ("new") against a previous release ("old", default the tag
# 0.10.0, `GK_BENCH_BASE=<rev>` for another). Fails (exit 1) if the median throughput of any load
# is more than GK_BENCH_MAX_REGRESSION % (default 3) below the old one.
#
#   scripts/check/bench-gate.sh                       # build, then measure under /tmp/test.lock
#   GK_BENCH_ROUNDS=7 GK_BENCH_LOADS="reqresp-c2000 tpc-echo" scripts/check/bench-gate.sh
#
# Env: GK_BENCH_BASE (rev, default 0.10.0), GK_BENCH_ROUNDS (default 5, fewer than 3 refuses to
# judge), GK_BENCH_MAX_REGRESSION (percent, default 3), GK_BENCH_LOADS (subset of the loads below),
# GK_BENCH_QUIET (max busy % of the whole machine before a run, default 25) and
# GK_BENCH_QUIET_WAIT (seconds to wait for it, default 60; then the run goes ahead, counted as busy).
# The lock keeps tests away, not builds: other work on the machine shows as busy runs and spread.
# Exit: 0 pass, 1 a regression, 2 could not judge (build or run failure, too few rounds, nothing ran).
#
# Loads (throughput = frames/s; the server always on CPU 2, the client on CPUs 3,4 or 4,6):
#   reqresp-c8      example reqresp --conns 8 --sizes 4k,16k,64k (default --path pipe, ring defaults)
#   reqresp-c2000   example reqresp --conns 2000 --sizes 4k
#   smallframes     example smallframes --conns 2000 (4 KiB frames, depth 2, client CPUs 4,6)
#   tpc-echo        example thread_per_core --cores 2 (echo server), driven by the bench/xversion
#                   client with 64 connections of 70-byte frames (the echo is the 70-byte reply)
#   xv-server-c8    bench/xversion `server` (portable loop), client --conns 8 --sizes 4k,16k,64k
#   xv-server-c2000 bench/xversion `server`, client --conns 2000 --sizes 4k
#   xv-best-c2000   bench/xversion `best` (fork's recommended server), --conns 2000 --sizes 4k
# CLI: the three examples take the same flags in 0.10.0 and in this tree; only flags both accept are
# used (reqresp: --cpu --client-cpus --conns --sizes --warmup --duration; smallframes: the same with
# --conns; thread_per_core: --cores --port --secs). A load whose example (or `best`) does not exist
# in the base is SKIPPED with a warning (not a pass). The bench/xversion sources and its client are
# taken from this tree for both sides; only the engine differs.
#
# Method: both versions are built first (no lock): the base as a git worktree in
# target/xversion/gate-<rev> (setup.sh's approach), examples with their own CARGO_TARGET_DIR per
# side, the xversion server crates in target/xversion/gate-b-{old,new}, the client in
# target/xversion/gate-client. Then, holding /tmp/test.lock for the whole measurement, each round
# runs every load once per side, old and new alternating (old first in odd rounds, new first in
# even ones). Verdict per load on the medians; min/max are printed so a noisy run is visible.
# Result lines: `BENCH <load> old=<n> new=<n> delta=<pct>` (stdout).
set -uo pipefail
export LC_ALL=C   # awk/printf decimals with a dot
. "$(dirname "$0")/../lib/common.sh"
cd "$GK_ROOT" || exit 2
gk_need cargo "install rustup + stable toolchain" || exit 2
gk_need ss "iproute2" || exit 2

BASE="${GK_BENCH_BASE:-0.10.0}"
ROUNDS="${GK_BENCH_ROUNDS:-5}"
MAXREG="${GK_BENCH_MAX_REGRESSION:-3}"
ALL_LOADS="reqresp-c8 reqresp-c2000 smallframes tpc-echo xv-server-c8 xv-server-c2000 xv-best-c2000"
LOADS="${GK_BENCH_LOADS:-$ALL_LOADS}"
OUT="$GK_ROOT/target/xversion"
XV="$GK_ROOT/bench/xversion"

if ! [ "$ROUNDS" -ge 3 ] 2>/dev/null; then
  gk_fail "GK_BENCH_ROUNDS=$ROUNDS: at least 3 rounds are needed to judge"; exit 2
fi
for l in $LOADS; do
  case " $ALL_LOADS " in *" $l "*) ;; *) gk_fail "unknown load '$l' (known: $ALL_LOADS)"; exit 2 ;; esac
done
base_sha="$(git rev-parse --verify -q "$BASE^{commit}")" || { gk_fail "GK_BENCH_BASE=$BASE: no such rev"; exit 2; }
WT="$OUT/gate-$(printf '%s' "$BASE" | tr -c 'A-Za-z0-9._-' '_')"

# ---------------------------------------------------------------------------- build
gk_step "bench-gate: build old=$BASE (${base_sha:0:9}) and new=this tree"
mkdir -p "$OUT"
if [ ! -d "$WT" ]; then
  git worktree add -f --detach "$WT" "$base_sha" >&2 || { gk_fail "git worktree add $WT"; exit 2; }
elif [ "$(git -C "$WT" rev-parse HEAD)" != "$base_sha" ]; then
  git -C "$WT" checkout -q --detach "$base_sha" || { gk_fail "checkout $base_sha in $WT"; exit 2; }
fi
tree_of() { [ "$1" = old ] && echo "$WT" || echo "$GK_ROOT"; }

declare -A SKIP=()   # load -> reason
has_example() { [ -f "$1/monoio/examples/$2.rs" ] || [ -f "$1/monoio/examples/$2/main.rs" ]; }
build_example() { # <side> <example>
  local t; t="$(tree_of "$1")"
  (cd "$t" && CARGO_TARGET_DIR="$OUT/gate-ex-$1" cargo build -q --release -p adaptif-gatotkaca-monoio --example "$2")
}
for ex in reqresp smallframes thread_per_core; do
  case "$ex" in reqresp) ls="reqresp-c8 reqresp-c2000" ;; smallframes) ls=smallframes ;; *) ls=tpc-echo ;; esac
  want=0; for l in $ls; do case " $LOADS " in *" $l "*) want=1 ;; esac; done
  [ $want = 1 ] || continue
  if ! has_example "$WT" "$ex"; then
    for l in $ls; do SKIP[$l]="example $ex absent in $BASE"; done; continue
  fi
  for side in old new; do build_example "$side" "$ex" || { gk_fail "build of example $ex ($side)"; exit 2; }; done
done

xv_crate() { # <side>: the bench/xversion server crate against that side's engine
  local d="$OUT/gate-b-$1" t pkg; t="$(tree_of "$1")"
  pkg="$(sed -n 's/^name *= *"\(.*\)"/\1/p' "$t/monoio/Cargo.toml" | head -n1)"
  mkdir -p "$d"
  cat > "$d/Cargo.toml" <<TOML
[package]
name = "xbench"
version = "0.1.0"
edition = "2021"
[workspace]
[[bin]]
name = "server"
path = "$XV/src/server.rs"
[[bin]]
name = "best"
path = "$XV/src/best.rs"
[dependencies]
monoio = { package = "$pkg", path = "$t/monoio" }
libc = "0.2"
TOML
}
need_xv=0; for l in $LOADS; do case "$l" in xv-*|tpc-echo) need_xv=1 ;; esac; done
if [ $need_xv = 1 ]; then
  for side in old new; do
    xv_crate "$side"
    (cd "$OUT/gate-b-$side" && CARGO_TARGET_DIR="$OUT/gate-b-$side/t" cargo build -q --release --bin server) \
      || { gk_fail "build of bench/xversion server ($side)"; exit 2; }
    if ! (cd "$OUT/gate-b-$side" && CARGO_TARGET_DIR="$OUT/gate-b-$side/t" cargo build -q --release --bin best); then
      [ "$side" = old ] || { gk_fail "build of bench/xversion best (new)"; exit 2; }
      SKIP[xv-best-c2000]="bench/xversion best does not build against $BASE"
    fi
  done
  mkdir -p "$OUT/gate-client"
  cat > "$OUT/gate-client/Cargo.toml" <<TOML
[package]
name = "xclient"
version = "0.1.0"
edition = "2021"
[workspace]
[[bin]]
name = "client"
path = "$XV/client/main.rs"
[dependencies]
monoio = { package = "adaptif-gatotkaca-monoio", path = "$GK_ROOT/monoio" }
[profile.release]
panic = "abort"
TOML
  (cd "$OUT/gate-client" && cargo build -q --release) || { gk_fail "build of bench/xversion client"; exit 2; }
fi
CLIENT="$OUT/gate-client/target/release/client"
gk_ok "built"

# ---------------------------------------------------------------------------- measure
PORT=$((7200 + RANDOM % 1000))
SRV_PID=
free_port() {
  PORT=$((PORT + 1)); [ $PORT -lt 9000 ] || PORT=7200
  while ss -Htan "( sport = :$PORT or dport = :$PORT )" | grep -q .; do PORT=$((PORT + 1)); done
}
wait_listen() { local _; for _ in $(seq 1 200); do ss -Hltn "sport = :$1" | grep -q . && return 0; sleep 0.05; done; return 1; }
stop_server() { [ -n "$SRV_PID" ] && { kill "$SRV_PID" 2>/dev/null; wait "$SRV_PID" 2>/dev/null; }; SRV_PID=; }

# Wait until the machine is quiet (busy % over 1 s of all CPUs <= GK_BENCH_QUIET); 1 if it never was.
QUIET="${GK_BENCH_QUIET:-25}" QUIET_WAIT="${GK_BENCH_QUIET_WAIT:-60}" BUSY_RUNS=0
busy_pct() {
  local a b; a=($(head -n1 /proc/stat)); sleep 1; b=($(head -n1 /proc/stat))
  awk -v t0="$(( a[1]+a[2]+a[3]+a[4]+a[5]+a[6]+a[7]+a[8] ))" -v i0="$(( a[4]+a[5] ))" \
      -v t1="$(( b[1]+b[2]+b[3]+b[4]+b[5]+b[6]+b[7]+b[8] ))" -v i1="$(( b[4]+b[5] ))" \
      'BEGIN { d = t1 - t0; printf "%d\n", (d > 0 ? 100 * (d - (i1 - i0)) / d : 0) }'
}
wait_quiet() {
  local end=$(( $(date +%s) + QUIET_WAIT )) b
  while :; do
    b="$(busy_pct)"; [ "$b" -le "$QUIET" ] && return 0
    [ "$(date +%s)" -lt "$end" ] || { gk_warn "machine still ${b}% busy after ${QUIET_WAIT} s: running anyway"; return 1; }
  done
}

# Server process (on $PORT, picked by free_port before the call) + xversion client; prints frames/s.
client_run() { # <conns> <sizes> <server cmd...>
  local conns="$1" sizes="$2"; shift 2
  "$@" > /dev/null 2>&1 &
  SRV_PID=$!
  wait_listen $PORT || { stop_server; return 0; }
  sleep 0.1
  local o
  # A client that fails (exit status) counts as a failed run even if it printed numbers.
  if o="$(timeout 60 "$CLIENT" --client-cpus 3,4 --conns "$conns" --sizes "$sizes" --port $PORT \
      --warmup 1 --duration 4 2>&1)"; then
    sed -n 's/^CLIENT .*frames_per_s=\([0-9]*\).*/\1/p' <<<"$o" | head -n1
  fi
  stop_server
}

# One run of <load> on <side>: prints "<frames/s> [<user instr/frame>]" or nothing on failure.
run_one() { # <side> <load>
  local side="$1" ex="$OUT/gate-ex-$1/release/examples" xb="$OUT/gate-b-$1/t/release" o
  case "$2" in
    reqresp-c8|reqresp-c2000)
      local c=8 s=4k,16k,64k; [ "$2" = reqresp-c2000 ] && { c=2000; s=4k; }
      # A failed run (exit status) prints nothing, whatever it wrote before failing.
      o="$(timeout 120 "$ex/reqresp" --cpu 2 --client-cpus 3,4 --conns $c --sizes $s --warmup 2 --duration 6 2>&1)" || return 0
      o="$(grep '^RESULT ' <<<"$o")"
      [ -n "$o" ] || return 0
      printf '%s %s\n' "$(sed -n 's/.* frames_per_s=\([0-9]*\).*/\1/p' <<<"$o")" \
        "$(sed -n 's/.* user_instr_per_frame=\([0-9.]*\).*/\1/p' <<<"$o")" ;;
    smallframes)
      o="$(timeout 120 "$ex/smallframes" --cpu 2 --client-cpus 4,6 --conns 2000 --warmup 2 --duration 6 2>&1)" || return 0
      printf '%s %s\n' "$(sed -n 's/^frames\/s \([0-9]*\).*/\1/p' <<<"$o")" \
        "$(sed -n 's/.*user instructions \([0-9.]*\).*/\1/p' <<<"$o")" ;;
    tpc-echo)
      client_run 64 70 "$ex/thread_per_core" --cores 2 --port $PORT --secs 120 ;;
    xv-server-c8) client_run 8 4k,16k,64k "$xb/server" --cpus 2 --port $PORT --for 120 ;;
    xv-server-c2000) client_run 2000 4k "$xb/server" --cpus 2 --port $PORT --for 120 ;;
    xv-best-c2000) client_run 2000 4k "$xb/best" --cpus 2 --port $PORT --for 120 ;;
  esac
}
declare -A V=() I=()   # "<load> <side>" -> space-separated values per round
measure() {
  local r l side order line n ins
  ulimit -n 65536 2>/dev/null
  for r in $(seq 1 "$ROUNDS"); do
    order="old new"; [ $((r % 2)) = 0 ] && order="new old"
    for l in $LOADS; do
      [ -z "${SKIP[$l]:-}" ] || continue
      for side in $order; do
        wait_quiet || BUSY_RUNS=$((BUSY_RUNS + 1))
        case "$l" in tpc-echo|xv-*) free_port ;; esac
        line="$(run_one "$side" "$l")"
        n="${line%% *}"; ins=""; [ "$line" != "$n" ] && ins="${line#* }"
        [[ "$n" =~ ^[0-9]+$ ]] || n=ERR
        V["$l $side"]+="$n "; I["$l $side"]+="${ins:-na} "
        gk_info "round $r/$ROUNDS $l $side: $n frames/s${ins:+ (user instr/frame $ins)}"
      done
    done
  done
}
gk_step "bench-gate: $ROUNDS rounds, loads: $LOADS (under $GK_LOCK_FILE)"
started=$(date +%s)
GK_LOCK_OWNER="${GK_LOCK_OWNER:-bench-gate.sh@$(whoami)}" gk_with_lock "bench-gate ($BASE vs this tree)" measure || exit 2
gk_info "measured in $(( $(date +%s) - started )) s"
[ "$BUSY_RUNS" = 0 ] || gk_warn "$BUSY_RUNS runs started on a busy machine (> $QUIET % busy): check the spread"

# ---------------------------------------------------------------------------- verdict
stats() { tr ' ' '\n' | grep -E '^[0-9.]+$' | sort -g | awk '{a[NR]=$1} END {
  if (NR == 0) { print "na na na"; exit }
  m = (NR % 2) ? a[(NR+1)/2] : (a[NR/2] + a[NR/2+1]) / 2; printf "%.0f %.0f %.0f\n", m, a[1], a[NR] }'; }
rc=0; judged=0
printf '\n%-16s %10s %10s %8s  %-8s %s\n' load old new delta verdict "spread old / new (min-max)"
for l in $LOADS; do
  if [ -n "${SKIP[$l]:-}" ]; then
    printf '%-16s %10s %10s %8s  %-8s %s\n' "$l" - - - SKIP "${SKIP[$l]}"
    gk_warn "$l skipped: ${SKIP[$l]}"; continue
  fi
  if grep -q ERR <<<"${V[$l old]} ${V[$l new]}"; then
    printf '%-16s %10s %10s %8s  %-8s %s\n' "$l" - - - ERROR "a run failed: old ${V[$l old]}/ new ${V[$l new]}"
    rc=2; continue
  fi
  read -r om omin omax <<<"$(stats <<<"${V[$l old]}")"
  read -r nm nmin nmax <<<"$(stats <<<"${V[$l new]}")"
  if ! [ "$om" -gt 0 ] 2>/dev/null || ! [ "$nm" -gt 0 ] 2>/dev/null; then
    printf '%-16s %10s %10s %8s  %-8s %s\n' "$l" "$om" "$nm" - ERROR "no throughput measured"
    rc=2; continue
  fi
  judged=$((judged + 1))
  d="$(awk -v o="$om" -v n="$nm" 'BEGIN { printf "%+.2f", (n - o) / o * 100 }')"
  verdict=ok
  if awk -v d="$d" -v m="$MAXREG" 'BEGIN { exit !(d < -m) }'; then verdict=FAIL; [ $rc = 2 ] || rc=1; fi
  printf '%-16s %10s %10s %7s%%  %-8s %s-%s / %s-%s\n' "$l" "$om" "$nm" "$d" "$verdict" "$omin" "$omax" "$nmin" "$nmax"
  echo "BENCH $l old=$om new=$nm delta=$d"
  if grep -qE '[1-9]' <<<"${I[$l old]}${I[$l new]}"; then   # perf counters (0 or na when not allowed)
    read -r oi _ _ <<<"$(stats <<<"${I[$l old]}")"; read -r ni _ _ <<<"$(stats <<<"${I[$l new]}")"
    echo "INFO $l user_instr_per_frame old=$oi new=$ni"
  fi
done
if [ $rc = 0 ] && [ $judged = 0 ]; then rc=2; gk_fail "bench gate: nothing was measured (every load skipped)"; fi
case $rc in
  0) gk_ok "bench gate: no load regressed more than $MAXREG % against $BASE" ;;
  1) gk_fail "bench gate: throughput regression > $MAXREG % against $BASE" ;;
  *) gk_fail "bench gate: could not judge (a run failed)" ;;
esac
exit $rc
