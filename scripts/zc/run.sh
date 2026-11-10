# shellcheck shell=bash
# Helpers to run a server under strace for the zero-copy cases. Source it.

ZC_STRACE_SYSCALLS="${ZC_STRACE_SYSCALLS:-read,recvfrom,recvmsg,write,writev,pwritev,pwritev2,send,sendto,sendmsg,sendmmsg,setsockopt,accept,accept4,io_uring_enter,io_uring_register}"

# zc_trace <outdir> <command...>: run the command under strace (-ff: one file per thread).
# Prints nothing; the trace is <outdir>/trace.<tid>. The command's exit status is returned.
zc_trace() {
  local out="$1"; shift
  mkdir -p "$out"
  strace -ff -yy -s 8 -o "$out/trace" -e "trace=$ZC_STRACE_SYSCALLS" -- "$@"
}

# zc_wait_port <port> [timeout_s=10]: wait until something listens on 127.0.0.1:<port>.
zc_wait_port() {
  local i
  for ((i = 0; i < ${2:-10} * 10; i++)); do
    (exec 3<>"/dev/tcp/127.0.0.1/$1") 2>/dev/null && return 0
    sleep 0.1
  done
  return 1
}

# zc_free_port: print a currently free TCP port on loopback.
zc_free_port() { python3 -I -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1])'; }

# zc_serve_and_fetch <outdir> <port> <server-cmd> <url>
# Starts `<server-cmd>` (a shell command; ZC_PORT is exported) under strace for ZC_SERVER_LIFETIME
# seconds (default 6), waits for the port, fetches <url> with curl ($ZC_CURL_ARGS), waits for the
# server to end and leaves the merged trace in <outdir>/all.txt.
zc_serve_and_fetch() {
  local out="$1" port="$2" cmd="$3" url="$4" spid rc=0
  # Own session: `timeout` stops only the server's top process; children it left behind would keep
  # `strace -ff` (and us) waiting, so the whole session is SIGKILLed when we are done.
  mkdir -p "$out"
  ZC_PORT="$port" setsid strace -ff -yy -s 8 -o "$out/trace" -e "trace=$ZC_STRACE_SYSCALLS" -- \
    timeout "${ZC_SERVER_LIFETIME:-6}" bash -c "$cmd" >"$out.server.log" 2>&1 &
  spid=$!
  if ! zc_wait_port "$port" 10; then
    echo "server did not listen on $port (log: $out.server.log)" >&2
    zc_reap "$out" "$spid"; return 1
  fi
  # shellcheck disable=SC2086
  curl -sS --max-time 10 ${ZC_CURL_ARGS:-} -o /dev/null "$url" || rc=$?
  zc_reap "$out" "$spid"
  zc_merge "$out" > "$out/all.txt"
  [ $rc = 0 ] || echo "client failed (curl rc=$rc)" >&2
  return $rc
}

# zc_reap <outdir> <strace-pid>: wait (bounded: ZC_SERVER_LIFETIME + 3 s) for the traced server to end;
# then SIGKILL everything left: the session, every pid strace recorded in <outdir>/trace.<pid> (this
# also finds children that called setsid or ignore SIGTERM) and strace itself, and reap it.
zc_reap() {
  local out="$1" spid="$2" i f p
  for ((i = 0; i < (${ZC_SERVER_LIFETIME:-6} + 3) * 10; i++)); do
    kill -0 "$spid" 2>/dev/null || break
    sleep 0.1
  done
  zc_kill_session "$spid"
  for f in "$out"/trace.*; do
    p="${f##*.}"; case "$p" in ''|*[!0-9]*) continue ;; esac
    kill -KILL "$p" 2>/dev/null || true
  done
  kill -KILL "$spid" 2>/dev/null || true
  wait "$spid" 2>/dev/null || true
}

# zc_kill_session <sid>: SIGKILL every process still in the session started by setsid (pid = sid).
zc_kill_session() { pkill -KILL -s "$1" 2>/dev/null || true; }

# zc_build_example <dir> <cargo-args...>: build an example binary for a case (run in <dir>, relative to
# GK_ROOT); prints nothing on success, the cargo output on failure.
zc_build_example() {
  local dir="$1" log; shift
  log="$(cd "$GK_ROOT/$dir" && cargo build "$@" 2>&1)" || { printf '%s\n' "$log" | tail -n 30 >&2; return 1; }
}
