#!/usr/bin/env python3
"""Verify runtime abort invariants for SimBackend capacity and recv-chunk guards."""

from __future__ import annotations

import pathlib
import subprocess
import sys
import tempfile


ROOT = pathlib.Path(__file__).resolve().parent.parent

CASES: list[tuple[str, str, str]] = [
    (
        "sim_backend_accept_exhausted",
        "capacity exhausted",
        """\
from src.ioq import SimBackend

def main():
    var sim = SimBackend(capacity=1)
    _ = sim.accept(Int32(3))
    _ = sim.accept(Int32(4))
""",
    ),
    (
        "sim_backend_receive_stream_exhausted",
        "capacity exhausted",
        """\
from src.ioq import SimBackend

def main():
    var sim = SimBackend(capacity=1)
    _ = sim.sync(Int32(3))
    _ = sim.receive_stream(Int32(4))
""",
    ),
    (
        "sim_backend_send_exhausted",
        "capacity exhausted",
        """\
from src.ioq import Lease, SimBackend

def main():
    var sim = SimBackend(capacity=1, num_leases=2, lease_size=64)
    _ = sim.close(Int32(3))
    var l = sim.acquire_lease()^._unsafe_take_element()
    _ = sim.send(Int32(4), l^, UInt32(16))
""",
    ),
    (
        "sim_backend_read_exhausted",
        "capacity exhausted",
        """\
from src.ioq import Lease, SimBackend

def main():
    var sim = SimBackend(capacity=1, num_leases=2, lease_size=64)
    _ = sim.sync(Int32(3))
    var l = sim.acquire_lease()^._unsafe_take_element()
    _ = sim.read(Int32(4), l^, UInt32(16), UInt64(0))
""",
    ),
    (
        "sim_backend_write_exhausted",
        "capacity exhausted",
        """\
from src.ioq import Lease, SimBackend

def main():
    var sim = SimBackend(capacity=1, num_leases=2, lease_size=64)
    _ = sim.sync(Int32(3))
    var l = sim.acquire_lease()^._unsafe_take_element()
    _ = sim.write(Int32(4), l^, UInt32(16), UInt64(0))
""",
    ),
    (
        "sim_backend_sync_exhausted",
        "capacity exhausted",
        """\
from src.ioq import SimBackend

def main():
    var sim = SimBackend(capacity=1)
    _ = sim.accept(Int32(3))
    _ = sim.sync(Int32(4))
""",
    ),
    (
        "sim_backend_close_exhausted",
        "capacity exhausted",
        """\
from src.ioq import SimBackend

def main():
    var sim = SimBackend(capacity=1)
    _ = sim.accept(Int32(3))
    _ = sim.close(Int32(4))
""",
    ),
    (
        "sim_backend_stale_chunk_after_wait_reclaim",
        "RecvRingTracker.take_chunk",
        """\
from src.ioq import Event, SimBackend

def main():
    var sim = SimBackend(
        capacity=4,
        num_recv_chunks=2,
        recv_chunk_size=64,
        seed=UInt64(9),
        max_delay=2,
        max_recv_chunks=4,
    )
    var chunk_ev: Optional[Event] = None
    for _ in range(10):
        _ = sim.receive_stream(Int32(5))
        var evs = List[Event]()
        _ = sim.wait(evs, min_events=1, max_events=16)
        for i in range(len(evs)):
            if Bool(evs[i].buf_id) and not evs[i].is_err():
                chunk_ev = evs[i].copy()
                break
        if Bool(chunk_ev):
            break
    var dummy = List[Event]()
    _ = sim.wait(dummy, min_events=0, max_events=16)
    var ch = sim.take_chunk(chunk_ev.unsafe_value())
    sim.return_chunk(ch^)
""",
    ),
    (
        "sim_backend_rejects_after_begin_shutdown",
        "rejected: shutting down",
        """\
from src.ioq import SimBackend

def main():
    var sim = SimBackend(capacity=4)
    sim.begin_shutdown()
    _ = sim.sync(Int32(3))
""",
    ),
]


def main() -> int:
    failures = 0
    with tempfile.TemporaryDirectory() as tmpdir:
        tmp = pathlib.Path(tmpdir)
        for name, expected_msg, code in CASES:
            src = tmp / f"{name}.mojo"
            src.write_text(code, encoding="utf-8")
            proc = subprocess.run(
                ["pixi", "run", "mojo", "-I", str(ROOT), str(src)],
                cwd=ROOT,
                capture_output=True,
                text=True,
            )
            combined = proc.stdout + "\n" + proc.stderr
            if proc.returncode == 0:
                print(f"[FAIL] {name}: unexpectedly exited 0")
                failures += 1
            elif expected_msg not in combined:
                print(
                    f"[FAIL] {name}: exited {proc.returncode}, "
                    f"expected {expected_msg!r} in output:\n{combined}"
                )
                failures += 1
            else:
                print(f"[PASS] {name} aborted as expected ({expected_msg})")

    if failures:
        return 1
    print(f"All {len(CASES)} SimBackend abort-guard cases passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
