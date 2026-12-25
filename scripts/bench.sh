#!/usr/bin/env bash
# Reproduces the throughput and latency figures in README.md.
#
#   scripts/bench.sh                          one node, then three nodes, fsync on
#   CASTOR_BENCH_DIR=/mnt/ssd scripts/bench.sh
#
# Every node keeps its log in a fresh directory created under CASTOR_BENCH_DIR (default: target/),
# so all nodes share one disk. Use a directory on a real disk: on tmpfs fsync is free and the
# numbers mean nothing. Needs redis-benchmark and redis-cli on the PATH.
set -euo pipefail
cd "$(dirname "$0")/.."

BASE=${CASTOR_BENCH_PORT:-21400}
PARENT=${CASTOR_BENCH_DIR:-target}
CLIENTS=${CLIENTS:-50}
WRITES=${WRITES:-20000}
READS=${READS:-100000}
SERIAL=${SERIAL:-3000}

cargo build --release --quiet
BIN=$PWD/target/release/castor
mkdir -p "$PARENT"
DIR=$(mktemp -d "$PARENT/castor-bench.XXXXXX")
"$BIN" keygen --out "$DIR/key" 2>/dev/null

PIDS=()
stop_nodes() {
  local p
  for p in "${PIDS[@]:-}"; do if [ -n "$p" ]; then kill "$p" 2>/dev/null || true; fi; done
  for p in "${PIDS[@]:-}"; do if [ -n "$p" ]; then wait "$p" 2>/dev/null || true; fi; done
  PIDS=()
}
cleanup() {
  stop_nodes
  rm -r -- "$DIR"
}
trap cleanup EXIT

find_leader() { # nodes
  local i port
  for ((i = 1; i <= $1; i++)); do
    port=$((BASE + 2 * i - 2))
    if redis-cli -p "$port" INFO 2>/dev/null | grep -q 'raft_role:leader'; then
      echo "$port"
      return 0
    fi
  done
  return 1
}

start_cluster() { # nodes
  local n=$1 args=() i t
  for ((i = 1; i <= n; i++)); do
    args+=(--node "$i=127.0.0.1:$((BASE + 2 * i - 2)),127.0.0.1:$((BASE + 2 * i - 1))")
  done
  for ((i = 1; i <= n; i++)); do
    "$BIN" serve --id "$i" "${args[@]}" --data-dir "$DIR/n$n-$i" --key-file "$DIR/key" 2>"$DIR/n$n-$i.log" &
    PIDS+=($!)
  done
  for t in $(seq 1 100); do
    if LEADER_PORT=$(find_leader "$n"); then return 0; fi
    sleep 0.1
  done
  echo "no leader elected" >&2
  exit 1
}

# run LABEL NODES COMMAND REQUESTS CLIENTS PIPELINE
run() {
  local label=$1 nodes=$2 cmd=$3 reqs=$4 clients=$5 pipe=$6
  redis-benchmark -h 127.0.0.1 -p "$LEADER_PORT" -t "$cmd" -n "$reqs" -c "$clients" -P "$pipe" -d 16 -r 100000 --csv 2>/dev/null |
    tr -d '"' |
    awk -F, -v label="$label" -v nodes="$nodes" -v c="$clients" -v p="$pipe" '
      $2 + 0 > 0 { printf "| %-26s | %5s | %7s | %8s | %11.0f | %7.2f | %7.2f | %7.2f |\n", label, nodes, c, p, $2, $3, $5, $7 }' || {
    echo "$label on $nodes nodes: the benchmark tool stopped early; it does so when the leader changes" >&2
    exit 1
  }
}

echo "machine: $(uname -sr), $(nproc) hardware threads, load average $(cut -d' ' -f1-3 /proc/loadavg)"
echo "log directory: $PARENT on $(df --output=fstype "$DIR" | tail -1 | tr -d ' ')"
echo "benchmark tool: $(redis-benchmark --version)"
start_ns=$(date +%s%N)
dd if=/dev/zero of="$DIR/probe" bs=4k count=200 oflag=dsync status=none
end_ns=$(date +%s%N)
echo "synchronous 4 KiB write on this disk: $(((end_ns - start_ns) / 200000)) us each"
rm -f -- "$DIR/probe"
echo
echo "| scenario                   | nodes | clients | pipeline | requests/s  | avg ms  | p50 ms  | p99 ms  |"
echo "|----------------------------|-------|---------|----------|-------------|---------|---------|---------|"

for n in 1 3; do
  start_cluster "$n"
  run "SET, fsync before ack" "$n" set "$WRITES" "$CLIENTS" 1
  run "SET, one client" "$n" set "$SERIAL" 1 1
  run "SET, pipelined" "$n" set "$WRITES" "$CLIENTS" 16
  run "INCR" "$n" incr "$WRITES" "$CLIENTS" 1
  run "GET, ReadIndex per batch" "$n" get "$READS" "$CLIENTS" 1
  stop_nodes
done

if [ "${SKIP_FAILOVER:-0}" != 1 ]; then
  echo
  echo "leader SIGKILL under load, three processes (milliseconds until the first write succeeds):"
  CASTOR_FAILOVER_RUNS=${FAILOVER_RUNS:-5} cargo test --release --quiet --test cluster killing -- --nocapture 2>&1 |
    grep -E '^failover times' || {
    echo "failover test failed" >&2
    exit 1
  }
fi
