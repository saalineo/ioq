#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

if [[ -n "${MOJO:-}" ]]; then
    MOJO_CMD=("$MOJO")
elif command -v mojo >/dev/null 2>&1 && mojo --version 2>/dev/null | grep -qE '^Mojo 1\.[3-9]|^Mojo [2-9]'; then
    MOJO_CMD=("mojo")
elif command -v pixi >/dev/null 2>&1 && [[ -f "$ROOT_DIR/pixi.toml" ]]; then
    MOJO_CMD=("pixi" "run" "mojo")
elif command -v mojo >/dev/null 2>&1; then
    MOJO_CMD=("mojo")
else
    echo "Error: mojo compiler not found (tried PATH and pixi)." >&2
    exit 1
fi

TMP_DIR="$(mktemp -d "${TMPDIR:-/tmp}/ioq_compile_fail.XXXXXX")"
trap 'rm -rf "$TMP_DIR"' EXIT

cd "$ROOT_DIR"

echo "Using compiler: $("${MOJO_CMD[@]}" --version)"

# 1. Positive control: valid ownership test must compile and pass.
POS_TEST="$ROOT_DIR/tests/test_ownership.mojo"
if [[ -f "$POS_TEST" ]]; then
    POS_BIN="$TMP_DIR/test_ownership"
    if ! "${MOJO_CMD[@]}" build -I "$ROOT_DIR" "$POS_TEST" -o "$POS_BIN" >"$TMP_DIR/pos.log" 2>&1; then
        echo "[FAIL] positive_control failed to compile:" >&2
        cat "$TMP_DIR/pos.log" >&2
        exit 1
    fi
    if ! "$POS_BIN" >>"$TMP_DIR/pos.log" 2>&1; then
        echo "[FAIL] positive_control failed at runtime:" >&2
        cat "$TMP_DIR/pos.log" >&2
        exit 1
    fi
    echo "[PASS] positive_control: $(tail -n 1 "$TMP_DIR/pos.log")"
fi

# 2. Negative compile-fail suite: every snippet must fail `mojo build` with non-zero exit code.
TOTAL=0
FAILURES=0

shopt -s nullglob
TEST_FILES=("$ROOT_DIR"/tests/compile_fail/*.mojo)
shopt -u nullglob

if [[ ${#TEST_FILES[@]} -eq 0 ]]; then
    echo "Error: no compile-fail test files found in tests/compile_fail/*.mojo" >&2
    exit 1
fi

for src in "${TEST_FILES[@]}"; do
    TOTAL=$((TOTAL + 1))
    name="$(basename "$src" .mojo)"
    obj="$TMP_DIR/${name}.o"
    log="$TMP_DIR/${name}.log"

    set +e
    "${MOJO_CMD[@]}" build -I "$ROOT_DIR" --emit object "$src" -o "$obj" >"$log" 2>&1
    rc=$?
    set -e

    if [[ $rc -eq 0 ]]; then
        echo "[FAIL] $name: unexpectedly compiled (exit code 0)"
        FAILURES=$((FAILURES + 1))
        continue
    fi

    if grep -qiE "unable to locate module|no module named" "$log"; then
        echo "[FAIL] $name: failed due to module import error instead of ownership/lifetime check:"
        cat "$log"
        FAILURES=$((FAILURES + 1))
        continue
    fi

    err_line="$(grep -m1 "error:" "$log" || head -n 1 "$log")"
    echo "[PASS] $name (exit=$rc): $err_line"
done

echo
echo "Summary: $((TOTAL - FAILURES))/$TOTAL compile-fail tests rejected as expected"

if [[ $FAILURES -ne 0 ]]; then
    exit 1
fi
