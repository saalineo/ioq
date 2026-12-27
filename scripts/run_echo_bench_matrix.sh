#!/usr/bin/env bash
set -euo pipefail

SIZE=64
DURATION=4
WARMUP=1
CLK_TCK=$(getconf CLK_TCK)

read_proc_ticks() {
    local pid="$1"
    awk '{print $14, $15}' "/proc/${pid}/stat"
}

run_one() {
    local label="$1"
    local server_bin="$2"
    local port="$3"
    local conns="$4"

    taskset -c 2 "$server_bin" "$port" 1024 1024 > "/tmp/${label}_${conns}.log" 2>&1 &
    local spid=$!
    sleep 0.35

    if ! kill -0 "$spid" 2>/dev/null; then
        echo "$label ($conns conns) failed to start:"
        cat "/tmp/${label}_${conns}.log"
        exit 1
    fi

    read -r u1 s1 < <(read_proc_ticks "$spid")
    local t1_ns
    t1_ns=$(date +%s%N)

    local cli_out
    cli_out=$(taskset -c 4 ./build/echo_bench --host 127.0.0.1 --port "$port" --conns "$conns" --size "$SIZE" --duration "$DURATION" --warmup "$WARMUP")

    local t2_ns
    t2_ns=$(date +%s%N)
    read -r u2 s2 < <(read_proc_ticks "$spid")

    kill -INT "$spid" 2>/dev/null || true
    wait "$spid" 2>/dev/null || true

    local srv_stats
    srv_stats=$(awk -v u1="$u1" -v s1="$s1" -v u2="$u2" -v s2="$s2" -v t1="$t1_ns" -v t2="$t2_ns" -v hz="$CLK_TCK" '
        BEGIN {
            wall = (t2 - t1) / 1e9;
            usr = (u2 - u1) / hz;
            sys = (s2 - s1) / hz;
            pct = 100.0 * (usr + sys) / wall;
            printf "srv_cpu=%.1f%% (usr=%.2fs sys=%.2fs wall=%.2fs)", pct, usr, sys, wall;
        }
    ')

    echo "[$label] $cli_out | $srv_stats"
}

echo "=== Matrix Benchmark (server=CPU2, client=CPU4, size=${SIZE}B, warmup=${WARMUP}s, dur=${DURATION}s) ==="
port=17100
for conns in 64 128 256 512; do
    port=$((port + 1))
    run_one "C_liburing" ./build/c_echo_server "$port" "$conns"
done
echo
for conns in 64 128 256 512; do
    port=$((port + 1))
    run_one "Mojo_ioq" ./build/mojo_echo_server "$port" "$conns"
done
