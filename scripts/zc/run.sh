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
  ZC_PORT="$port" zc_trace "$out" timeout "${ZC_SERVER_LIFETIME:-6}" bash -c "$cmd" >"$out.server.log" 2>&1 &
  spid=$!
  zc_wait_port "$port" 10 || { echo "server did not listen on $port (log: $out.server.log)" >&2; wait "$spid"; return 1; }
  # shellcheck disable=SC2086
  curl -sS --max-time 10 ${ZC_CURL_ARGS:-} -o /dev/null "$url" || rc=$?
  wait "$spid" 2>/dev/null
  zc_merge "$out" > "$out/all.txt"
  [ $rc = 0 ] || echo "client failed (curl rc=$rc)" >&2
  return $rc
}
