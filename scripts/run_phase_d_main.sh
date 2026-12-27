#!/usr/bin/env bash
set -euo pipefail

SIZE=64
DURATION=10
WARMUP=1
CLK_TCK=$(getconf CLK_TCK)

read_proc_ticks() {
    awk '{print $14, $15}' "/proc/${1}/stat"
}

read_cpu_stat() {
    grep -E '^cpu[0-9]+' /proc/stat
}

run_one() {
    local label="$1"
    local server_bin="$2"
    local port="$3"
    local conns="$4"
    local iter="$5"

    taskset -c 2 "$server_bin" "$port" 1024 1024 > "/tmp/pd_${label}_${conns}_${iter}.log" 2>&1 &
    local spid=$!
    sleep 0.35

    read -r u1 s1 < <(read_proc_ticks "$spid")
    local cstat1
    cstat1=$(read_cpu_stat)
    local t1_ns
    t1_ns=$(date +%s%N)

    local cli_out
    cli_out=$(taskset -c 4 ./build/echo_bench --host 127.0.0.1 --port "$port" --conns "$conns" --size "$SIZE" --duration "$DURATION" --warmup "$WARMUP")

    local t2_ns
    t2_ns=$(date +%s%N)
    local cstat2
    cstat2=$(read_cpu_stat)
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
            pct = 100.0 * (usr + sys) / wall;
            usr_us = (usr * 1e6) / reqs;
            sys_us = (sys * 1e6) / reqs;
            printf "srv_cpu=%.1f%% (usr=%.2fs sys=%.2fs usr/req=%.3fus sys/req=%.3fus)", pct, usr, sys, usr_us, sys_us;
        }
    ')

    local core_stats
    core_stats=$(awk '
        NR==FNR {
            c=$1; u[c]=$2; n[c]=$3; s[c]=$4; id[c]=$5; iw[c]=$6; irq[c]=$7; sirq[c]=$8;
            tot1[c]=$2+$3+$4+$5+$6+$7+$8;
            next;
        }
        {
            c=$1;
            du=$2-u[c]; dn=$3-n[c]; ds=$4-s[c]; did=$5-id[c]; diw=$6-iw[c]; dirq=$7-irq[c]; dsirq=$8-sirq[c];
            dt = ($2+$3+$4+$5+$6+$7+$8) - tot1[c];
            if (dt > 0 && (c == "cpu2" || c == "cpu4")) {
                printf "%s(usr=%.1f%% sys=%.1f%% tot=%.1f%%) ", c, 100.0*(du+dn)/dt, 100.0*(ds+dirq+dsirq)/dt, 100.0*(dt-did-diw)/dt;
            }
        }
    ' <(echo "$cstat1") <(echo "$cstat2"))

    echo "run=$iter [$label] $cli_out | $srv_stats | cores: $core_stats"
}

port=17400
for conns in 64 128 256 512; do
    echo "=== Phase D Main: Conns=$conns (5 alternating runs, 10s each) ==="
    for iter in 1 2 3 4 5; do
        port=$((port + 1))
        run_one "C_liburing" ./build/c_echo_server "$port" "$conns" "$iter"
        port=$((port + 1))
        run_one "Mojo_ioq" ./build/mojo_echo_server "$port" "$conns" "$iter"
    done
    echo
done
