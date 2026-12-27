#!/usr/bin/env bash
set -euo pipefail

PORT_C=17001
PORT_MOJO=17002
SIZE=64
DURATION=4
WARMUP=1

run_suite() {
    local label="$1"
    local server_bin="$2"
    local port="$3"

    echo "=== $label (server=CPU2, client=CPU4, size=${SIZE}B, warmup=${WARMUP}s, dur=${DURATION}s) ==="
    taskset -c 2 "$server_bin" "$port" 1024 1024 > "/tmp/${label}.log" 2>&1 &
    local spid=$!
    sleep 0.4

    if ! kill -0 "$spid" 2>/dev/null; then
        echo "$label failed to start:"
        cat "/tmp/${label}.log"
        exit 1
    fi

    for conns in 1 64 512; do
        taskset -c 4 ./build/echo_bench --host 127.0.0.1 --port "$port" --conns "$conns" --size "$SIZE" --duration "$DURATION" --warmup "$WARMUP"
    done

    kill -INT "$spid" 2>/dev/null || true
    wait "$spid" 2>/dev/null || true
    cat "/tmp/${label}.log"
    echo
}

run_suite "C_liburing" ./build/c_echo_server "$PORT_C"
run_suite "Mojo_ioq" ./build/mojo_echo_server "$PORT_MOJO"
