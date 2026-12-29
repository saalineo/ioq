#!/usr/bin/env python3
"""Crash-consistency (SIGKILL after sync(FULL)) and short-deadline shutdown tests."""

from pathlib import Path
import os
import signal
import subprocess
import sys
import tempfile

ROOT = Path(__file__).resolve().parent.parent
BIN = ROOT / "build" / "test_uring_file_and_crash"


def ensure_binary() -> None:
    if BIN.exists():
        return
    subprocess.run(
        [
            "pixi",
            "run",
            "bash",
            "scripts/build_mojo.sh",
            "tests/test_uring_file_and_crash.mojo",
            str(BIN),
        ],
        cwd=ROOT,
        check=True,
    )


def test_crash_sigkill_durability() -> None:
    with tempfile.NamedTemporaryFile(prefix="ioq_crash_", delete=False) as tf:
        path = Path(tf.name)

    try:
        proc = subprocess.Popen(
            [str(BIN), "--child-crash", str(path)],
            cwd=ROOT,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        assert proc.stdout is not None
        line = proc.stdout.readline().strip()
        if line.startswith("SKIP_RESTRICTED"):
            proc.wait(timeout=5)
            print(f"[SKIP] Crash/durability SIGKILL test skipped in restricted env: {line}")
            return

        if line != "SYNCED 4096":
            stderr = proc.stderr.read() if proc.stderr else ""
            proc.kill()
            proc.wait()
            raise AssertionError(
                f"Expected 'SYNCED 4096', got {line!r} (stderr={stderr!r})"
            )

        os.kill(proc.pid, signal.SIGKILL)
        rc = proc.wait(timeout=5)
        assert rc == -signal.SIGKILL, f"Expected SIGKILL (-9), got {rc}"

        data = path.read_bytes()
        assert len(data) == 4096, f"Expected 4096 bytes after SIGKILL, got {len(data)}"
        for rec in range(16):
            base = rec * 256
            assert data[base] == 0xA5, f"Record {rec} magic mismatch"
            assert data[base + 1] == rec, f"Record {rec} index mismatch"
            for j in range(2, 256):
                expected = (rec * 31 + j * 7 + 3) & 0xFF
                assert data[base + j] == expected, (
                    f"Record {rec} byte {j}: expected {expected}, got {data[base + j]}"
                )
        print("[PASS] Crash/durability: write -> sync(FULL) -> SIGKILL -> 4096B prefix intact")
    finally:
        path.unlink(missing_ok=True)


def test_shutdown_deadline_clean_exit() -> None:
    proc = subprocess.run(
        [str(BIN), "--child-shutdown"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=10,
    )
    out = proc.stdout.strip()
    if out.startswith("SKIP_RESTRICTED"):
        print(f"[SKIP] UringBackend shutdown deadline test skipped in restricted env: {out}")
        return
    assert proc.returncode == 0, (
        f"Expected clean exit 0, got {proc.returncode}\n"
        f"stdout={proc.stdout!r}\nstderr={proc.stderr!r}"
    )
    assert "SHUTDOWN_OK" in out, f"Expected SHUTDOWN_OK, got {out!r}"
    print("[PASS] UringBackend slow I/O + short shutdown deadline exits cleanly without unmap")


def main() -> int:
    ensure_binary()
    test_crash_sigkill_durability()
    test_shutdown_deadline_clean_exit()
    return 0


if __name__ == "__main__":
    sys.exit(main())
