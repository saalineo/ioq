#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

MODE="full"
if [[ "${1:-}" == "--30m-only" ]]; then
    MODE="30m-only"
elif [[ "${1:-}" == "--24h-only" ]]; then
    MODE="24h-only"
elif [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
    cat <<'EOF'
Usage: ./scripts/run_m2_soak.sh [--30m-only | --24h-only]

Default (no flags):
  1. Builds build/stress_server from tests/stress_server.mojo
  2. Runs the 30-minute soak test (live logs -> terminal + build/stress_m2_30m.log)
  3. On pass, launches the 24-hour soak test in the background (build/stress_m2_24h.log)

Options:
  --30m-only   Build and run only the 30-minute soak test
  --24h-only   Build and launch only the 24-hour soak test in the background
EOF
    exit 0
fi

mkdir -p build

echo "[1/3] Building build/stress_server..."
if command -v pixi >/dev/null 2>&1 && [[ -f "$ROOT_DIR/pixi.toml" ]]; then
    pixi run bash scripts/build_mojo.sh tests/stress_server.mojo build/stress_server
else
    bash scripts/build_mojo.sh tests/stress_server.mojo build/stress_server
fi

run_30m_soak() {
    echo "[2/3] Running 30-minute soak test (1800s, quiesce every 60s)..."
    echo "      Log: build/stress_m2_30m.log"
    python3 -u tests/stress_m2.py \
        --server-bin build/stress_server \
        --duration 1800 \
        --quiesce-interval 60 \
        --concurrency 16 \
        2>&1 | tee build/stress_m2_30m.log

    local rc=${PIPESTATUS[0]}
    if [[ $rc -ne 0 ]]; then
        echo "[FAIL] 30-minute soak exited with code $rc. Check build/stress_m2_30m.log" >&2
        exit "$rc"
    fi

    if ! grep -q "SHUTDOWN clean=True" build/stress_m2_30m.log || ! grep -q "^\[PASS\] stress_m2 completed" build/stress_m2_30m.log; then
        echo "[FAIL] 30-minute soak did not report clean shutdown + PASS. Check build/stress_m2_30m.log" >&2
        exit 1
    fi

    echo "[OK] 30-minute soak passed cleanly."
}

launch_24h_soak() {
    echo "[3/3] Launching 24-hour soak test (86400s, quiesce every 300s) in background..."
    nohup python3 -u tests/stress_m2.py \
        --server-bin build/stress_server \
        --duration 86400 \
        --quiesce-interval 300 \
        --concurrency 16 \
        > build/stress_m2_24h.log 2>&1 &

    local pid=$!
    echo "$pid" > build/stress_m2_24h.pid
    echo "[OK] 24-hour soak started in background (PID: $pid)"
    echo "     Watch logs : tail -f build/stress_m2_24h.log"
    echo "     Check alive: ps -p $pid"
    echo "     Stop early : kill $pid"
}

case "$MODE" in
    full)
        run_30m_soak
        launch_24h_soak
        ;;
    30m-only)
        run_30m_soak
        ;;
    24h-only)
        launch_24h_soak
        ;;
esac
