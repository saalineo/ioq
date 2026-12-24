#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p build

# Build C baseline
cc -O3 -Wall -Wextra -Werror bench/m0_c_baseline.c $(pkg-config --libs liburing-ffi) -o build/m0_c_baseline

# Build Mojo liburing-ffi benchmark using pixi's Mojo 1.3+ if available
if command -v mojo >/dev/null 2>&1 && mojo --version 2>/dev/null | grep -qE '^Mojo 1\.[3-9]|^Mojo [2-9]'; then
    bash scripts/build_mojo.sh bench/m0_mojo_liburing.mojo build/m0_mojo_liburing
elif command -v pixi >/dev/null 2>&1; then
    pixi run bash scripts/build_mojo.sh bench/m0_mojo_liburing.mojo build/m0_mojo_liburing
else
    bash scripts/build_mojo.sh bench/m0_mojo_liburing.mojo build/m0_mojo_liburing
fi

echo "=== C Baseline ==="
./build/m0_c_baseline
echo
echo "=== Mojo liburing-ffi ==="
./build/m0_mojo_liburing
