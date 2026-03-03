#!/usr/bin/env bash
#
# run_cluster.sh - Multi-node KV-store cluster testing
#
# Usage:
#   ./scripts/run_cluster.sh local  [num_instances]     # Local multi-instance
#   ./scripts/run_cluster.sh deploy <nodes_file>        # Deploy to remote machines
#   ./scripts/run_cluster.sh bench  <nodes_file>        # Benchmark remote cluster
#   ./scripts/run_cluster.sh stop   <nodes_file>        # Stop remote cluster
#
# nodes_file format (one per line):
#   user@host
#
set -euo pipefail

BASE_PORT=6380
BINARY_DIR="$(cd "$(dirname "$0")/.." && pwd)"
BINARY="$BINARY_DIR/kv-server"
BENCH="$BINARY_DIR/kv-bench"

# ═════════════════════════════════════════════════════════
#  Local: run N instances on different ports
# ═════════════════════════════════════════════════════════
local_cluster() {
    local n=${1:-3}
    echo "=== Starting $n local instances ==="

    pids=()
    for i in $(seq 0 $((n - 1))); do
        port=$((BASE_PORT + i))
        echo "  Starting instance $i on port $port ..."
        "$BINARY" -p "$port" -w 2 -m 64 &
        pids+=($!)
    done
    sleep 0.5

    echo ""
    echo "=== Running benchmarks against all instances ==="
    for i in $(seq 0 $((n - 1))); do
        port=$((BASE_PORT + i))
        echo ""
        echo "--- Benchmarking port $port ---"
        "$BENCH" -p "$port" -n 200000 -c 20 -P 16 || true
    done

    echo ""
    echo "=== Stopping all instances ==="
    for pid in "${pids[@]}"; do
        kill "$pid" 2>/dev/null || true
    done
    wait 2>/dev/null || true
    echo "Done."
}

# ═════════════════════════════════════════════════════════
#  Remote: deploy binary to CloudLabs / Ubuntu nodes
# ═════════════════════════════════════════════════════════
deploy_remote() {
    local nodes_file="$1"
    echo "=== Building for Linux (cross-compile or native) ==="

    # If on Mac, show cross-compile instructions
    if [[ "$(uname)" == "Darwin" ]]; then
        echo "  NOTE: Cross-compiling for Linux from macOS."
        echo "  If you have a Linux cross-compiler:"
        echo "    CC=x86_64-linux-musl-gcc make clean all"
        echo ""
        echo "  Otherwise, the deploy will compile on each remote node."
    fi

    while IFS= read -r node || [[ -n "$node" ]]; do
        [[ -z "$node" || "$node" == \#* ]] && continue
        echo ""
        echo "--- Deploying to $node ---"
        # Copy source files
        ssh "$node" "mkdir -p ~/kv-store/src ~/kv-store/tools"
        scp "$BINARY_DIR/src/server.c"      "$node:~/kv-store/src/"
        scp "$BINARY_DIR/tools/benchmark.c" "$node:~/kv-store/tools/"
        scp "$BINARY_DIR/Makefile"          "$node:~/kv-store/"
        # Build on remote
        ssh "$node" "cd ~/kv-store && make clean all"
        echo "  Deployed and built on $node"
    done < "$nodes_file"
    echo ""
    echo "=== Deployment complete ==="
}

# ═════════════════════════════════════════════════════════
#  Remote: start servers on all nodes
# ═════════════════════════════════════════════════════════
start_remote() {
    local nodes_file="$1"
    echo "=== Starting servers on remote nodes ==="

    while IFS= read -r node || [[ -n "$node" ]]; do
        [[ -z "$node" || "$node" == \#* ]] && continue
        echo "  Starting on $node ..."
        ssh "$node" "cd ~/kv-store && nohup ./kv-server -p $BASE_PORT -w 4 -m 512 > /tmp/kv-server.log 2>&1 &"
    done < "$nodes_file"
    sleep 1
    echo "=== All servers started ==="
}

# ═════════════════════════════════════════════════════════
#  Remote: benchmark all nodes
# ═════════════════════════════════════════════════════════
bench_remote() {
    local nodes_file="$1"
    local total_n=${2:-1000000}
    local conns=${3:-50}

    echo "=== Benchmarking remote cluster ==="
    echo "    Requests per node: $total_n"
    echo "    Connections:       $conns"
    echo ""

    while IFS= read -r node || [[ -n "$node" ]]; do
        [[ -z "$node" || "$node" == \#* ]] && continue
        # Extract host (strip user@)
        host="${node##*@}"
        echo "--- $host ---"
        "$BENCH" -h "$host" -p "$BASE_PORT" -n "$total_n" -c "$conns" -P 16 || true
        echo ""
    done < "$nodes_file"
}

# ═════════════════════════════════════════════════════════
#  Remote: stop all servers
# ═════════════════════════════════════════════════════════
stop_remote() {
    local nodes_file="$1"
    echo "=== Stopping servers on remote nodes ==="
    while IFS= read -r node || [[ -n "$node" ]]; do
        [[ -z "$node" || "$node" == \#* ]] && continue
        echo "  Stopping on $node ..."
        ssh "$node" "pkill -f kv-server || true"
    done < "$nodes_file"
    echo "=== All servers stopped ==="
}

# ═════════════════════════════════════════════════════════
#  Main dispatch
# ═════════════════════════════════════════════════════════
case "${1:-help}" in
    local)
        local_cluster "${2:-3}"
        ;;
    deploy)
        [[ -z "${2:-}" ]] && { echo "Usage: $0 deploy <nodes_file>"; exit 1; }
        deploy_remote "$2"
        start_remote "$2"
        ;;
    bench)
        [[ -z "${2:-}" ]] && { echo "Usage: $0 bench <nodes_file> [requests] [conns]"; exit 1; }
        bench_remote "$2" "${3:-1000000}" "${4:-50}"
        ;;
    stop)
        [[ -z "${2:-}" ]] && { echo "Usage: $0 stop <nodes_file>"; exit 1; }
        stop_remote "$2"
        ;;
    *)
        echo "Usage: $0 {local|deploy|bench|stop} [args...]"
        echo ""
        echo "  local  [N]            Start N local instances and benchmark"
        echo "  deploy <nodes_file>   Deploy + start on remote machines"
        echo "  bench  <nodes_file>   Benchmark remote cluster"
        echo "  stop   <nodes_file>   Stop remote servers"
        echo ""
        echo "nodes_file: one 'user@host' per line"
        exit 1
        ;;
esac
