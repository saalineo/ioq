#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

SIZE="${SIZE:-64}"
CONNS="${CONNS:-512}"
DURATION="${DURATION:-4}"
WARMUP="${WARMUP:-1}"
SQ_ENTRIES="${SQ_ENTRIES:-1024}"
NUM_CHUNKS="${NUM_CHUNKS:-1024}"

NCPU="$(nproc)"
HALF=$((NCPU / 2))
if [[ "$HALF" -lt 1 ]]; then
    HALF=1
fi
CLIENT_START="$HALF"
CLIENT_END=$((NCPU - 1))
if [[ "$CLIENT_END" -lt "$CLIENT_START" ]]; then
    CLIENT_CPUS="0"
    CLIENT_THREADS=1
else
    CLIENT_CPUS="${CLIENT_START}-${CLIENT_END}"
    CLIENT_THREADS=$((CLIENT_END - CLIENT_START + 1))
fi

echo "=== Building benchmarks (nproc=${NCPU}, server_cores=0-$((HALF - 1)), client_cores=${CLIENT_CPUS}) ==="
mkdir -p build
pixi run bash scripts/build_mojo.sh bench/mojo_echo_server.mojo build/mojo_echo_server
pixi run bash scripts/build_mojo.sh bench/mojo_multi_echo_server.mojo build/mojo_multi_echo_server
pixi run bash scripts/build_mojo.sh bench/bench_msg_ring_rtt.mojo build/bench_msg_ring_rtt
cc -O3 -Wall -Wextra -Werror bench/c_echo_server.c build/libioq_shim.a $(pkg-config --libs liburing-ffi) -lpthread -o build/c_echo_server
cc -O3 -Wall -Wextra -Werror bench/echo_bench.c -lpthread -o build/echo_bench

run_echo_case() {
    local label="$1"
    local port="$2"
    shift 2

    echo "--- $label (conns=${CONNS}, threads=${CLIENT_THREADS}, client_cpus=${CLIENT_CPUS}, size=${SIZE}B, dur=${DURATION}s) ---"
    "$@" > "/tmp/${label}.log" 2>&1 &
    local spid=$!
    local waited=0
    while ! grep -q "listening on" "/tmp/${label}.log" 2>/dev/null; do
        if ! kill -0 "$spid" 2>/dev/null; then
            echo "[SKIP/ERR] $label failed to start:"
            cat "/tmp/${label}.log"
            return 0
        fi
        sleep 0.05
        waited=$((waited + 1))
        if [[ "$waited" -ge 100 ]]; then
            echo "[ERR] $label timed out waiting to listen:"
            cat "/tmp/${label}.log"
            kill -INT "$spid" 2>/dev/null || true
            wait "$spid" 2>/dev/null || true
            return 0
        fi
    done

    taskset -c "$CLIENT_CPUS" ./build/echo_bench \
        --host 127.0.0.1 \
        --port "$port" \
        --conns "$CONNS" \
        --threads "$CLIENT_THREADS" \
        --size "$SIZE" \
        --duration "$DURATION" \
        --warmup "$WARMUP" || echo "[ERR] echo_bench failed for $label"

    kill -INT "$spid" 2>/dev/null || true
    wait "$spid" 2>/dev/null || true
    cat "/tmp/${label}.log"
    echo
}

echo
echo "=== 1. Single-Shard Baselines (core 0) ==="
run_echo_case "C_liburing_1core" 17100 taskset -c 0 ./build/c_echo_server 17100 "$SQ_ENTRIES" "$NUM_CHUNKS"
run_echo_case "Mojo_ioq_1core" 17101 taskset -c 0 ./build/mojo_echo_server 17101 "$SQ_ENTRIES" "$NUM_CHUNKS"

echo "=== 2. Multi-Shard ioq Scaling (1 .. ${HALF} pinned cores) ==="
CORE_COUNTS=()
c=1
while [[ "$c" -le "$HALF" ]]; do
    CORE_COUNTS+=("$c")
    c=$((c * 2))
done
if [[ "${CORE_COUNTS[$((${#CORE_COUNTS[@]} - 1))]}" -ne "$HALF" ]]; then
    CORE_COUNTS+=("$HALF")
fi

port=17110
for shards in "${CORE_COUNTS[@]}"; do
    run_echo_case "Mojo_ioq_multi_${shards}cores" "$port" \
        ./build/mojo_multi_echo_server "$shards" "$port" "$SQ_ENTRIES" "$NUM_CHUNKS" 0
    port=$((port + 1))
done

echo "=== 3. Cross-Shard MSG_RING Round-Trip Latency (cores 0,1) ==="
./build/bench_msg_ring_rtt 1000 10000 0 1
