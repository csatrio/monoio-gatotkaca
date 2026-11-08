#!/bin/bash
# Runs the cross-version request/response benchmark built by setup.sh.
#
#   VARIANTS="base:server old:server new:server new:best" bench/xversion/run.sh <rounds> [loads]
#
# A variant is <version>:<server binary>: `server` is the portable loop (plain accept,
# read_exact + write_all, the version's default runtime), `best` the fork's recommended
# server (fork versions only). A load is <conns>|<sizes> (default "8|4k,16k,64k 2000|4k").
# Variants are interleaved within each round. Server on CPU 2, client on CPUs 3 and 4,
# 1 s warmup, 4 s window; one line per run.
#
# Two things this guards against (both hung or broke earlier runs):
# - the ephemeral port range may cover the listen ports (it is 1024-65535 on some hosts), so
#   a port still used by any socket, a client's TIME_WAIT included, is skipped;
# - the server must listen before the client connects: wait for the socket, don't sleep.
# The client aborts on any failure instead of waiting at its start barrier.
OUT=$(cd "$(dirname "$0")/../.." && pwd)/target/xversion
ulimit -n 65536 2>/dev/null
rounds=${1:-3}; shift
loads=${@:-"8|4k,16k,64k 2000|4k"}
port=$((7200 + RANDOM % 1000))
for load in $loads; do
  conns=${load%%|*}; sizes=${load##*|}
  for round in $(seq 1 "$rounds"); do
    for var in ${VARIANTS:-base:server old:server new:server}; do
      v=${var%%:*}; bin=${var##*:}
      port=$((port+1))
      while ss -Htan "( sport = :$port or dport = :$port )" | grep -q .; do port=$((port+1)); done
      "$OUT/b-$v/t-plain/release/$bin" --cpus 2 --port $port --for 120 > /dev/null 2>&1 &
      sp=$!
      for _ in $(seq 1 200); do ss -Hltn "sport = :$port" | grep -q . && break; sleep 0.05; done
      sleep 0.1
      out=$(timeout 60 "$OUT/client/target/release/client" --client-cpus 3,4 --conns "$conns" \
        --sizes "$sizes" --port $port --warmup 1 --duration 4 2>&1 | grep -E "CLIENT|panick" | head -2)
      kill $sp; wait $sp 2>/dev/null
      echo "conns=$conns round=$round v=$var $out"
    done
  done
done
