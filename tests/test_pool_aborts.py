#!/usr/bin/env python3
"""Verify runtime abort invariants for LeasePool and RecvRingTracker."""

from __future__ import annotations

import pathlib
import subprocess
import sys
import tempfile


ROOT = pathlib.Path(__file__).resolve().parent.parent

CASES: list[tuple[str, str, str]] = [
    (
        "lease_pool_double_release",
        "LeasePool.release",
        """\
from src.ioq import Lease, LeasePool

def _take(var opt: Optional[Lease]) -> Lease:
    return opt^._unsafe_take_element()

def main():
    var pool = LeasePool(2, 64)
    var l = _take(pool.acquire())
    var l_dup = Lease(l.index, l.capacity, l.generation)
    pool.release(l^)
    pool.release(l_dup^)
    pool^.close()
""",
    ),
    (
        "lease_pool_stale_generation_release",
        "generation mismatch",
        """\
from src.ioq import Lease, LeasePool

def _take(var opt: Optional[Lease]) -> Lease:
    return opt^._unsafe_take_element()

def main():
    var pool = LeasePool(1, 64)
    var l1 = _take(pool.acquire())
    var l1_stale = Lease(l1.index, l1.capacity, l1.generation)
    pool.release(l1^)
    var l2 = _take(pool.acquire())
    pool.release(l1_stale^)
    pool.release(l2^)
    pool^.close()
""",
    ),
    (
        "recv_deliver_non_idle",
        "is not Idle",
        """\
from src.ioq import OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    _ = tracker.deliver_event(UInt16(0), OpToken(1), Int32(16))
    _ = tracker.deliver_event(UInt16(0), OpToken(2), Int32(16))
    tracker^.close()
""",
    ),
    (
        "recv_deliver_while_taken",
        "is not Idle",
        """\
from src.ioq import OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var ev = tracker.deliver_event(UInt16(0), OpToken(1), Int32(16))
    var c = tracker.take_chunk(ev)
    _ = tracker.deliver_event(UInt16(0), OpToken(2), Int32(16))
    tracker.return_chunk(c^)
    tracker^.close()
""",
    ),
    (
        "recv_take_chunk_missing_buf_id",
        "no buf_id",
        """\
from src.ioq import Event, OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var ev = Event(OpToken(1), Int32(16))
    var c = tracker.take_chunk(ev)
    tracker.return_chunk(c^)
    tracker^.close()
""",
    ),
    (
        "recv_take_chunk_negative_res",
        "negative event result",
        """\
from src.ioq import Event, OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var ev = tracker.deliver_event(UInt16(0), OpToken(1), Int32(-5))
    var c = tracker.take_chunk(ev)
    tracker.return_chunk(c^)
    tracker^.close()
""",
    ),
    (
        "recv_take_chunk_error_event",
        "error event",
        """\
from src.ioq import OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var ev = tracker.deliver_event(UInt16(0), OpToken(1), Int32(0))
    ev.err = Int32(-104)
    var c = tracker.take_chunk(ev)
    tracker.return_chunk(c^)
    tracker^.close()
""",
    ),
    (
        "recv_take_chunk_after_reclaim",
        "is not Pending",
        """\
from src.ioq import OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var ev = tracker.deliver_event(UInt16(0), OpToken(1), Int32(16))
    _ = tracker.reclaim_untaken()
    var c = tracker.take_chunk(ev)
    tracker.return_chunk(c^)
    tracker^.close()
""",
    ),
    (
        "recv_take_chunk_stale_generation_after_redeliver",
        "stale chunk_generation",
        """\
from src.ioq import OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var stale_ev = tracker.deliver_event(UInt16(0), OpToken(1), Int32(16))
    _ = tracker.reclaim_untaken()
    _ = tracker.deliver_event(UInt16(0), OpToken(2), Int32(32))
    var c = tracker.take_chunk(stale_ev)
    tracker.return_chunk(c^)
    tracker^.close()
""",
    ),
    (
        "recv_take_chunk_double_take",
        "is not Pending",
        """\
from src.ioq import OpToken, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var ev = tracker.deliver_event(UInt16(0), OpToken(1), Int32(16))
    var c1 = tracker.take_chunk(ev)
    var c2 = tracker.take_chunk(ev)
    tracker.return_chunk(c1^)
    tracker.return_chunk(c2^)
    tracker^.close()
""",
    ),
    (
        "recv_return_chunk_not_taken",
        "is not Taken",
        """\
from src.ioq import RecvChunk, RecvRingTracker

def main():
    var tracker = RecvRingTracker(2)
    var fake = RecvChunk(UInt16(0), 16, 0, UInt32(0))
    tracker.return_chunk(fake^)
    tracker^.close()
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
            combined = proc.stdout + proc.stderr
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
    print(f"All {len(CASES)} abort-guard cases passed.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
