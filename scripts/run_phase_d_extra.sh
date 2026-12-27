#!/usr/bin/env bash
set -euo pipefail

CLK_TCK=$(getconf CLK_TCK)

read_proc_ticks() {
    awk '{print $14, $15}' "/proc/${1}/stat"
}

read_rss_kb() {
    awk '/VmRSS:/ {print $2}' "/proc/${1}/status"
}

echo "=== Phase D Leak Check: 10,000 churn then 512 conns (10s) without restart ==="
taskset -c 2 ./build/mojo_echo_server 17501 1024 1024 > /tmp/pd_leak.log 2>&1 &
spid=$!
sleep 0.35
rss_before=$(read_rss_kb "$spid")
taskset -c 4 ./build/churn_client 127.0.0.1 17501 10000
rss_after_churn=$(read_rss_kb "$spid")

read -r u1 s1 < <(read_proc_ticks "$spid")
t1_ns=$(date +%s%N)
cli_out=$(taskset -c 4 ./build/echo_bench --host 127.0.0.1 --port 17501 --conns 512 --size 64 --duration 10 --warmup 1)
t2_ns=$(date +%s%N)
read -r u2 s2 < <(read_proc_ticks "$spid")
rss_after_512=$(read_rss_kb "$spid")

kill -INT "$spid" 2>/dev/null || true
wait "$spid" 2>/dev/null || true

reqs=$(echo "$cli_out" | sed -n 's/.*reqs=\([0-9]*\).*/\1/p')
srv_stats=$(awk -v u1="$u1" -v s1="$s1" -v u2="$u2" -v s2="$s2" -v t1="$t1_ns" -v t2="$t2_ns" -v hz="$CLK_TCK" -v reqs="$reqs" '
    BEGIN {
        wall = (t2 - t1) / 1e9;
        usr = (u2 - u1) / hz;
        sys = (s2 - s1) / hz;
        printf "srv_cpu=%.1f%% (usr=%.2fs sys=%.2fs usr/req=%.3fus sys/req=%.3fus)", 100.0*(usr+sys)/wall, usr, sys, (usr*1e6)/reqs, (sys*1e6)/reqs;
    }
')
echo "[LeakCheck Mojo_ioq] $cli_out | $srv_stats | rss_kb: before=${rss_before} after_churn=${rss_after_churn} after_512=${rss_after_512}"
echo

echo "=== Phase D Payload Check: 4 KB & 16 KB at 64 & 512 conns (10s each) ==="
port=17510
for size in 4096 16384; do
    for conns in 64 512; do
        for pair in "C_liburing:./build/c_echo_server" "Mojo_ioq:./build/mojo_echo_server"; do
            label="${pair%%:*}"
            bin="${pair#*:}"
            port=$((port + 1))
            taskset -c 2 "$bin" "$port" 1024 1024 > "/tmp/pd_pay_${label}_${size}_${conns}.log" 2>&1 &
            spid=$!
            sleep 0.35
            read -r u1 s1 < <(read_proc_ticks "$spid")
            t1_ns=$(date +%s%N)
            cli_out=$(taskset -c 4 ./build/echo_bench --host 127.0.0.1 --port "$port" --conns "$conns" --size "$size" --duration 10 --warmup 1)
            t2_ns=$(date +%s%N)
            read -r u2 s2 < <(read_proc_ticks "$spid")
            kill -INT "$spid" 2>/dev/null || true
            wait "$spid" 2>/dev/null || true

            reqs=$(echo "$cli_out" | sed -n 's/.*reqs=\([0-9]*\).*/\1/p')
            srv_stats=$(awk -v u1="$u1" -v s1="$s1" -v u2="$u2" -v s2="$s2" -v t1="$t1_ns" -v t2="$t2_ns" -v hz="$CLK_TCK" -v reqs="$reqs" '
                BEGIN {
                    wall = (t2 - t1) / 1e9;
                    usr = (u2 - u1) / hz;
                    sys = (s2 - s1) / hz;
                    printf "srv_cpu=%.1f%% (usr=%.2fs sys=%.2fs usr/req=%.3fus sys/req=%.3fus)", 100.0*(usr+sys)/wall, usr, sys, (usr*1e6)/reqs, (sys*1e6)/reqs;
                }
            ')
            echo "[$label] $cli_out | $srv_stats"
        done
    done
done
