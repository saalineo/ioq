#!/usr/bin/env bash
set -euo pipefail

SIZE="$1"
OUT_LOG="$2"
DURATION=10
WARMUP=1
CLK_TCK=$(getconf CLK_TCK)

read_proc_ticks() {
    awk '{print $14, $15}' "/proc/${1}/stat"
}

run_one() {
    local label="$1"
    local server_bin="$2"
    local port="$3"
    local conns="$4"
    local size="$5"
    local round="$6"

    taskset -c 2 "$server_bin" "$port" 1024 1024 > "/tmp/ab_${label}_${size}_${conns}_${round}.log" 2>&1 &
    local spid=$!
    sleep 0.35

    read -r u1 s1 < <(read_proc_ticks "$spid")
    local f1 ct1 pt1
    f1=$(cat /sys/devices/system/cpu/cpu2/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)
    ct1=$(cat /sys/devices/system/cpu/cpu2/thermal_throttle/core_throttle_count 2>/dev/null || echo 0)
    pt1=$(cat /sys/devices/system/cpu/cpu2/thermal_throttle/package_throttle_count 2>/dev/null || echo 0)
    local t1_ns
    t1_ns=$(date +%s%N)

    local cli_out
    cli_out=$(taskset -c 0,1,3,4,5 ./build/echo_bench --host 127.0.0.1 --port "$port" --conns "$conns" --threads 4 --size "$size" --duration "$DURATION" --warmup "$WARMUP")

    local t2_ns
    t2_ns=$(date +%s%N)
    local f2 ct2 pt2
    f2=$(cat /sys/devices/system/cpu/cpu2/cpufreq/scaling_cur_freq 2>/dev/null || echo 0)
    ct2=$(cat /sys/devices/system/cpu/cpu2/thermal_throttle/core_throttle_count 2>/dev/null || echo 0)
    pt2=$(cat /sys/devices/system/cpu/cpu2/thermal_throttle/package_throttle_count 2>/dev/null || echo 0)
    read -r u2 s2 < <(read_proc_ticks "$spid")

    kill -INT "$spid" 2>/dev/null || true
    wait "$spid" 2>/dev/null || true

    local reqs
    reqs=$(echo "$cli_out" | sed -n 's/.*reqs=\([0-9]*\).*/\1/p')
    local srv_stats
    srv_stats=$(awk -v u1="$u1" -v s1="$s1" -v u2="$u2" -v s2="$s2" -v t1="$t1_ns" -v t2="$t2_ns" -v hz="$CLK_TCK" -v reqs="$reqs" '
        BEGIN {
            wall = (t2 - t1) / 1e9;
            usr = (u2 - u1) / hz;
            sys = (s2 - s1) / hz;
            printf "usr_req=%.3f sys_req=%.3f", (usr*1e6)/reqs, (sys*1e6)/reqs;
        }
    ')
    local d_ct=$((ct2 - ct1))
    local d_pt=$((pt2 - pt1))
    echo "size=$size conns=$conns round=$round label=$label $cli_out $srv_stats freq_khz=${f1}->${f2} d_core_throt=$d_ct d_pkg_throt=$d_pt" >> "$OUT_LOG"
}

: > "$OUT_LOG"
port=19000
for conns in 64 512; do
    for round in 1 2 3 4 5 6 7 8 9 10; do
        mod=$((round % 3))
        if [[ $mod -eq 1 ]]; then
            order=("C:./build/c_echo_server" "OLD:./build/mojo_echo_server_old" "NEW:./build/mojo_echo_server_new")
        elif [[ $mod -eq 2 ]]; then
            order=("OLD:./build/mojo_echo_server_old" "NEW:./build/mojo_echo_server_new" "C:./build/c_echo_server")
        else
            order=("NEW:./build/mojo_echo_server_new" "C:./build/c_echo_server" "OLD:./build/mojo_echo_server_old")
        fi
        for item in "${order[@]}"; do
            label="${item%%:*}"
            bin="${item#*:}"
            port=$((port + 1))
            run_one "$label" "$bin" "$port" "$conns" "$SIZE" "$round"
        done
    done
done
