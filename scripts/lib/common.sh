# shellcheck shell=bash
# Shared helpers for scripts/check.sh, scripts/check/*.sh and scripts/zc-check.sh.
# Source it; do not execute it.

GK_SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
GK_ROOT="${GK_ROOT:-$(cd "$GK_SCRIPTS_DIR/.." && pwd)}"
export GK_SCRIPTS_DIR GK_ROOT

# cargo is often not on PATH in non-login shells (agents, ssh).
case ":$PATH:" in *":$HOME/.cargo/bin:"*) ;; *) PATH="$HOME/.cargo/bin:$PATH" ;; esac
export PATH

# Per-repo settings (features, forbidden crates, ...).
# shellcheck source=../check/config.sh
. "$GK_SCRIPTS_DIR/check/config.sh"

if [ -t 2 ]; then _R=$'\033[31m'; _G=$'\033[32m'; _Y=$'\033[33m'; _B=$'\033[1m'; _N=$'\033[0m'; else _R=; _G=; _Y=; _B=; _N=; fi
gk_info() { printf '%s\n' "$*" >&2; }
gk_step() { printf '\n%s== %s%s\n' "$_B" "$*" "$_N" >&2; }
gk_ok()   { printf '%sok%s   %s\n' "$_G" "$_N" "$*" >&2; }
gk_warn() { printf '%swarn%s %s\n' "$_Y" "$_N" "$*" >&2; }
gk_fail() { printf '%sFAIL%s %s\n' "$_R" "$_N" "$*" >&2; }

gk_need() { command -v "$1" >/dev/null 2>&1 || { gk_fail "missing tool: $1 ($2)"; return 1; }; }

# ---------------------------------------------------------------------------
# Kernel prerequisites: Linux >= 6.13, io_uring usable, kTLS (`tls` ULP) usable.
# ---------------------------------------------------------------------------
GK_MIN_KERNEL="${GK_MIN_KERNEL:-6.13}"

gk_kernel_ok() {
  local k; k="$(uname -r | sed 's/[^0-9.].*//')"
  if [ "$(printf '%s\n%s\n' "$GK_MIN_KERNEL" "$k" | sort -V | head -n1)" != "$GK_MIN_KERNEL" ]; then
    gk_fail "kernel $k < $GK_MIN_KERNEL"; return 1
  fi
  gk_ok "kernel $(uname -r) >= $GK_MIN_KERNEL"
}

gk_iouring_ok() {
  local v; v="$(cat /proc/sys/kernel/io_uring_disabled 2>/dev/null || echo 0)"
  if [ "$v" = 2 ]; then gk_fail "io_uring disabled (kernel.io_uring_disabled=2)"; return 1; fi
  if [ "$v" = 1 ]; then gk_warn "kernel.io_uring_disabled=1: only io_uring_group members can use it"; fi
  gk_ok "io_uring enabled"
}

# Setting the TCP_ULP "tls" on a connected loopback socket also auto-loads the module
# (alias tcp-ulp-tls), so this is a real probe, not just a module-list lookup.
gk_ktls_ok() {
  if ! command -v python3 >/dev/null 2>&1; then
    if grep -q '^tls ' /proc/modules 2>/dev/null || [ -e /proc/net/tls_stat ]; then
      gk_ok "kTLS: tls module loaded (python3 absent, probe skipped)"; return 0
    fi
    gk_fail "kTLS: tls module not loaded and python3 is absent for the probe (sudo modprobe tls)"; return 1
  fi
  if python3 -I - <<'PY'
import socket, sys
srv = socket.socket(); srv.bind(("127.0.0.1", 0)); srv.listen(1)
cli = socket.create_connection(srv.getsockname()); acc, _ = srv.accept()
try:
    cli.setsockopt(socket.IPPROTO_TCP, 31, b"tls")  # TCP_ULP
except OSError as e:
    sys.stderr.write("TCP_ULP tls: %s\n" % e); sys.exit(1)
PY
  then gk_ok "kTLS: TCP_ULP \"tls\" usable"; else gk_fail "kTLS unavailable (sudo modprobe tls)"; return 1; fi
}

# GK_ALLOW_NO_KTLS=1 downgrades a missing `tls` module to a warning (the kTLS tests then fail or
# skip themselves). For development on a machine without the module only: not valid for a merge.
gk_kernel_requirements() {
  local rc=0
  gk_kernel_ok || rc=1
  gk_iouring_ok || rc=1
  if ! gk_ktls_ok; then
    if [ "${GK_ALLOW_NO_KTLS:-0}" = 1 ]; then gk_warn "GK_ALLOW_NO_KTLS=1: continuing without kTLS (NOT valid for a merge)"; else rc=1; fi
  fi
  return $rc
}

# ---------------------------------------------------------------------------
# Test lock (/tmp/test.lock, protocol in PROJECT_MANAGEMENT/AGENTS.md).
# If the caller already holds it (the harness's `with-test-lock` wrapper is an ancestor
# process), do not take it again: that would deadlock on ourselves.
# ---------------------------------------------------------------------------
GK_LOCK_FILE="${GK_LOCK_FILE:-/tmp/test.lock}"
GK_LOCK_TAKEN=0

_gk_lock_field() { sed -n "s/^$1=//p" "$GK_LOCK_FILE" 2>/dev/null | head -n1; }

_gk_is_ancestor() { # $1 pid: is it $$ or one of its ancestors?
  local p=$$ target="$1"
  while [ -n "$p" ] && [ "$p" -gt 1 ]; do
    [ "$p" = "$target" ] && return 0
    p="$(awk '{print $4}' "/proc/$p/stat" 2>/dev/null)"
  done
  return 1
}

gk_lock_release() {
  if [ "$GK_LOCK_TAKEN" = 1 ]; then
    if [ "$(_gk_lock_field pid)" = "$$" ]; then rm -f "$GK_LOCK_FILE"; fi
    GK_LOCK_TAKEN=0
  fi
}

_gk_pid_ok() { case "$1" in ''|*[!0-9]*) return 1;; *) return 0;; esac; }

# true when the lock file is older than GK_LOCK_GRACE seconds (default 5)
_gk_lock_old() {
  local m; m="$(stat -c %Y "$GK_LOCK_FILE" 2>/dev/null)" || return 1
  [ $(( $(date +%s) - m )) -gt "${GK_LOCK_GRACE:-5}" ]
}

# Remove a lock whose owner (pid $1, same host) is dead, without a check-then-rm race: the file is
# first renamed (atomic) to a private name, and only deleted if it still names the dead pid we saw.
# If we grabbed a fresh lock instead (someone replaced the stale one meanwhile), it is put back with
# ln, which fails rather than overwrite a newer lock. Serialised between check.sh instances by flock.
_gk_remove_stale() {
  local seen="$1" tmp="$GK_LOCK_FILE.stale.$$"
  (
    command -v flock >/dev/null 2>&1 && flock 9
    [ "$(_gk_lock_field pid)" = "$seen" ] || exit 0   # already replaced: not stale any more
    # a pid-less lock (empty or unparsable, e.g. left by a full disk) is only stale once it is a few seconds old
    if ! _gk_pid_ok "$seen" && ! _gk_lock_old; then exit 0; fi
    mv "$GK_LOCK_FILE" "$tmp" 2>/dev/null || exit 0
    if [ "$(sed -n 's/^pid=//p' "$tmp" | head -n1)" != "$seen" ]; then ln "$tmp" "$GK_LOCK_FILE" 2>/dev/null; fi
    rm -f "$tmp"
  ) 9>>"$GK_LOCK_FILE.guard"
}

# gk_lock_acquire <owner> <command description>; waits while a live process holds it.
gk_lock_acquire() {
  local owner="${1:-check.sh}" cmd="${2:-}" host pid
  host="$(hostname)"
  while :; do
    if [ -e "$GK_LOCK_FILE" ]; then
      pid="$(_gk_lock_field pid)"
      if [ -n "$pid" ] && [ "$(_gk_lock_field host)" = "$host" ] && _gk_is_ancestor "$pid"; then
        gk_info "test lock already held by our caller (pid $pid)"; return 0
      fi
      if _gk_pid_ok "$pid" && [ "$(_gk_lock_field host)" = "$host" ] && ! kill -0 "$pid" 2>/dev/null; then
        gk_warn "removing stale test lock (pid $pid gone)"; _gk_remove_stale "$pid"
      elif ! _gk_pid_ok "$pid" && _gk_lock_old; then
        gk_warn "removing stale test lock (no valid pid in it)"; _gk_remove_stale "$pid"
      else
        gk_info "[test-lock] held by $(_gk_lock_field owner) (pid $pid, since $(_gk_lock_field started)); waiting..."
        sleep 5; continue
      fi
    fi
    # Created under the same flock as the stale removal, so a removal never meets a fresh lock.
    # Written to a temp file and linked into place (ln fails if the lock exists), so a full disk can
    # never leave a partial lock. rc 1 = somebody else holds it (retry); rc 2 = cannot write: fail loudly.
    local rc=0
    if ! : >> "$GK_LOCK_FILE.guard" 2>/dev/null; then
      printf "ERROR: cannot write the test lock %s (disk full or not writable?)\n" "$GK_LOCK_FILE" >&2; return 1
    fi
    ( if command -v flock >/dev/null 2>&1; then flock 9 || exit 2; fi
      t="$GK_LOCK_FILE.new.$$"
      if ! { printf 'owner=%s\nhost=%s\npid=%s\nstarted=%s\ncommand=%s\n' \
               "$owner" "$host" "$$" "$(date -Is)" "$cmd" > "$t" && [ -s "$t" ]; } 2>/dev/null; then
        rm -f "$t"; exit 2
      fi
      if ln "$t" "$GK_LOCK_FILE" 2>/dev/null; then rm -f "$t"; exit 0; fi
      rm -f "$t"; [ -e "$GK_LOCK_FILE" ] && exit 1; exit 2 ) 9>>"$GK_LOCK_FILE.guard" 2>/dev/null || rc=$?
    case $rc in
      0) GK_LOCK_TAKEN=1; trap gk_lock_release EXIT; trap 'gk_lock_release; exit 130' INT TERM; return 0;;
      1) ;;
      *) printf "ERROR: cannot write the test lock %s (disk full or not writable?)\n" "$GK_LOCK_FILE" >&2
         return 1;;
    esac
  done
}

# Run a command under the test lock.
gk_with_lock() { # <description> <cmd...>
  local desc="$1"; shift
  gk_lock_acquire "${GK_LOCK_OWNER:-check.sh@$(whoami)}" "$desc" || return 1
  local rc=0; "$@" || rc=$?
  gk_lock_release
  return $rc
}
