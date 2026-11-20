# shellcheck shell=bash
# Zero-copy proof assertions over strace output. Source it; do not execute it.
#
# Traces come from `strace -ff -yy -s 8 -o <dir>/trace -e trace=...` (see zc_trace in run.sh):
# -yy annotates fds as 4<TCP:[local->peer]>, -ff gives one file per thread so no
# "<unfinished ...>" lines. Every function takes a trace *file* (use zc_merge for a directory)
# and prints one explanatory line to stderr; return 0 = assertion holds.
#
# "Server-side connection socket" = an fd whose local port is the server port:
#   4<TCP:[127.0.0.1:8080->127.0.0.1:41234]>
# The listener (<TCP:[127.0.0.1:8080]>) and client sockets (peer port 8080) do not match.

_zc_conn_re() { printf '^([0-9]+ +)?[a-z0-9_]+\\([0-9]+<TCP:\\[[^ ]*:%s->' "$1"; }

zc_merge() { cat "$1"/trace.* 2>/dev/null; }   # <dir> -> all threads on stdout

# zc_assert_vectored <trace> <port> [min_iov=2] [min_calls=1]
# Data leaves a connection socket with writev/pwritev/sendmsg carrying >= min_iov iovecs at least
# min_calls times (e.g. an HTTP/1 head + body flush is ONE writev with 2+ iovecs).
zc_assert_vectored() {
  local n
  n="$(grep -E "$(_zc_conn_re "$2")" "$1" | awk -v min="${3:-2}" '
    /^([0-9]+ +)?(writev|pwritev|pwritev2)\(/ { if (match($0, /, [0-9]+\) += [0-9]+/)) {
        s = substr($0, RSTART + 2, RLENGTH - 2); split(s, a, /\)/); if (a[1] + 0 >= min && $0 ~ /= [1-9]/) c++ } next }
    /^([0-9]+ +)?(sendmsg|sendmmsg)\(/ { if (match($0, /msg_iovlen=[0-9]+/)) {
        v = substr($0, RSTART + 11, RLENGTH - 11); if (v + 0 >= min && $0 ~ /= [1-9]/) c++ } }
    END { print c + 0 }')"
  if [ "$n" -ge "${4:-1}" ]; then echo "vectored: $n writev/sendmsg call(s) with >= ${3:-2} iovecs on port $2" >&2; return 0; fi
  echo "NOT vectored: only $n writev/sendmsg call(s) with >= ${3:-2} iovecs on port $2 (want >= ${4:-1})" >&2; return 1
}

# zc_assert_no_flatten <trace> <port> <threshold_bytes>
# No plain write/send/sendto/pwrite64 of >= threshold bytes on a connection socket (that would
# mean head and body were copied into one buffer before the syscall).
zc_assert_no_flatten() {
  local bad
  bad="$(grep -E "$(_zc_conn_re "$2")" "$1" | awk -v thr="$3" '
    /^([0-9]+ +)?(write|send|sendto|pwrite64)\(/ { if (match($0, /\) += [0-9]+/)) {
        r = substr($0, RSTART + 4, RLENGTH - 4); if (r + 0 >= thr) print $0 } }')"
  if [ -z "$bad" ]; then echo "no flatten: no single write/send >= $3 bytes on port $2" >&2; return 0; fi
  echo "FLATTENED: single write/send >= $3 bytes on port $2:" >&2; printf '%s\n' "$bad" | head -n 5 | cut -c1-200 >&2; return 1
}

# zc_assert_plain_bytes_below <trace> <port> <max_bytes>
# Fewer than max_bytes left the connection socket through plain (strace-visible) write syscalls,
# summed over write/send/sendto/pwrite64/writev/pwritev/sendmsg results. With io_uring SEND_ZC the
# body is invisible to strace, so a large body must NOT show up here.
zc_assert_plain_bytes_below() {
  local n
  n="$(grep -E "$(_zc_conn_re "$2")" "$1" | awk '
    /^([0-9]+ +)?(write|send|sendto|pwrite64|writev|pwritev|pwritev2|sendmsg)\(/ {
      if (match($0, /\) += [0-9]+/)) t += substr($0, RSTART + 4, RLENGTH - 4) + 0 }
    END { print t + 0 }')"
  if [ "$n" -lt "$3" ]; then echo "plain bytes: $n on port $2 (< $3)" >&2; return 0; fi
  echo "plain bytes: $n on port $2, want < $3 (the body went out through plain writes)" >&2; return 1
}

# zc_assert_ktls <trace> [dir=tx|rx|both]
# kTLS was enabled: TCP_ULP "tls" accepted, and the TLS_TX / TLS_RX crypto_info set with SOL_TLS.
zc_assert_ktls() {
  local dir="${2:-both}" rc=0
  grep -Eq 'setsockopt\([0-9]+(<[^ ]*>)?, SOL_TCP, TCP_ULP, "tls", [0-9]+\) += 0' "$1" \
    || { echo "kTLS: no successful setsockopt(TCP_ULP, \"tls\")" >&2; rc=1; }
  if [ "$dir" != rx ]; then grep -Eq 'setsockopt\([0-9]+(<[^ ]*>)?, SOL_TLS, TLS_TX, .*\) += 0' "$1" \
    || { echo "kTLS: no successful setsockopt(SOL_TLS, TLS_TX)" >&2; rc=1; }; fi
  if [ "$dir" != tx ]; then grep -Eq 'setsockopt\([0-9]+(<[^ ]*>)?, SOL_TLS, TLS_RX, .*\) += 0' "$1" \
    || { echo "kTLS: no successful setsockopt(SOL_TLS, TLS_RX)" >&2; rc=1; }; fi
  [ $rc = 0 ] && echo "kTLS: TCP_ULP tls + SOL_TLS ($dir) present" >&2
  return $rc
}

# zc_assert_msg_zerocopy <trace> [min_sends=1]
# Readiness-mode zero-copy send: SO_ZEROCOPY enabled and >= min_sends send/sendmsg with
# MSG_ZEROCOPY that did not fail.
zc_assert_msg_zerocopy() {
  local n
  grep -Eq 'setsockopt\([0-9]+(<[^ ]*>)?, SOL_SOCKET, SO_ZEROCOPY, \[1\], [0-9]+\) += 0' "$1" \
    || { echo "zerocopy: no setsockopt(SO_ZEROCOPY, 1)" >&2; return 1; }
  n="$(grep -E '^([0-9]+ +)?(send|sendto|sendmsg|sendmmsg)\(' "$1" | grep -Ec 'MSG_ZEROCOPY.*\) += [0-9]')"
  if [ "$n" -ge "${2:-1}" ]; then echo "zerocopy: $n send(s) with MSG_ZEROCOPY" >&2; return 0; fi
  echo "zerocopy: only $n send(s) with MSG_ZEROCOPY (want >= ${2:-1})" >&2; return 1
}

# zc_assert_uring_send_zc <uring-trace> [min=1]
# io_uring IORING_OP_SEND_ZC / SENDMSG_ZC submissions. strace cannot see SQEs (only
# io_uring_enter), so this reads a tracepoint log: `sudo perf trace -e io_uring:io_uring_submit_req`
# or a bpftrace/ftrace dump of the same event. Needs root/CAP_PERFMON; best-effort until the first
# SEND_ZC code path exists (the log format of the opcode field is the one thing to verify then).
zc_assert_uring_send_zc() {
  local n; n="$(grep -Ec 'IORING_OP_SEND(MSG)?_ZC|opcode[ =:]+"?(SEND(MSG)?_ZC|4[78])\b|op_str=SEND(MSG)?_ZC' "$1")"
  if [ "$n" -ge "${2:-1}" ]; then echo "send_zc: $n io_uring SEND_ZC/SENDMSG_ZC submission(s)" >&2; return 0; fi
  echo "send_zc: $n io_uring SEND_ZC/SENDMSG_ZC submission(s) (want >= ${2:-1})" >&2; return 1
}

# zc_assert_counter <file> <name> <op: eq|le|ge> <value>
# Copy/allocation/op counters printed by the server or test binary as `ZC <name>=<n>` lines
# (e.g. `ZC body_copies=0`, `ZC send_zc_ops=12`). The expected values per protocol are in
# PROJECT_MANAGEMENT/projects/salvo-zc/recon/CURRENT-STATE.md section 5.
zc_assert_counter() {
  local v; v="$(sed -n "s/^ZC $2=\([0-9][0-9]*\)\$/\1/p" "$1" | tail -n1)"
  if [ -z "$v" ]; then echo "counter $2: not reported" >&2; return 1; fi
  case "$3" in
    eq) [ "$v" -eq "$4" ] ;; le) [ "$v" -le "$4" ] ;; ge) [ "$v" -ge "$4" ] ;;
    *) echo "zc_assert_counter: bad op $3" >&2; return 2 ;;
  esac && { echo "counter $2=$v ($3 $4)" >&2; return 0; }
  echo "counter $2=$v violates ($3 $4)" >&2; return 1
}
