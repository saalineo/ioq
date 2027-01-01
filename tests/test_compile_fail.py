#!/usr/bin/env python3
"""Automated compile-fail test suite for ioq linear types and origin_of borrows.

Verifies that Mojo 1.3.0 rejects:
1. Implicitly dropping `Lease` or `RecvChunk` (`not Deinitable`)
2. Double-consuming or using `Lease` / `RecvChunk` after explicit consumption
3. Copying `Lease` or `RecvChunk` (non-`Copyable`)
4. Using `Span[UInt8, origin_of(self, handle)]` after `RecvChunk` release or `BufferHandle` close
5. Mutating through an immutable `Span` or returning a `Span` escaping local owners

Also runs a positive control snippet through `mojo build --emit object` to ensure
the test harness itself is properly configured.
"""

from __future__ import annotations

import dataclasses
import pathlib
import subprocess
import sys
import tempfile


ROOT = pathlib.Path(__file__).resolve().parent.parent


@dataclasses.dataclass
class Case:
    name: str
    should_compile: bool
    expected_error_substrings: tuple[str, ...]
    body: str


PREAMBLE = """\
from bench.m0_proto.ring import BufferHandle, Lease, RecvChunk
"""


CASES: list[Case] = [
    Case(
        name="positive_control",
        should_compile=True,
        expected_error_substrings=(),
        body="""\
def ok() raises:
    var handle = BufferHandle(4096)
    var lease = Lease(1, 0)
    var bspan = lease.borrow_span(handle)
    _ = len(bspan)
    var chunk = lease^.complete(64)
    var span = chunk.as_span(handle)
    _ = len(span)
    chunk^.release()
    handle^.close()

def main() raises:
    ok()
""",
    ),
    Case(
        name="lease_abandoned_end_of_scope",
        should_compile=False,
        expected_error_substrings=("not conform to 'Deinitable'",),
        body="""\
def main():
    var lease = Lease(1, 0)
    _ = lease.user_data
""",
    ),
    Case(
        name="lease_abandoned_early_return",
        should_compile=False,
        expected_error_substrings=("not conform to 'Deinitable'",),
        body="""\
def f(flag: Bool) -> Int:
    var lease = Lease(1, 0)
    if flag:
        return -1
    lease^.release()
    return 0

def main():
    _ = f(True)
""",
    ),
    Case(
        name="lease_use_after_release",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main():
    var lease = Lease(42, 0)
    lease^.release()
    print(lease.user_data)
""",
    ),
    Case(
        name="lease_double_release",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main():
    var lease = Lease(42, 0)
    lease^.release()
    lease^.release()
""",
    ),
    Case(
        name="lease_copy_rejected",
        should_compile=False,
        expected_error_substrings=("cannot be implicitly copied",),
        body="""\
def main():
    var a = Lease(1, 0)
    var b = a
    a^.release()
    b^.release()
""",
    ),
    Case(
        name="recv_chunk_abandoned",
        should_compile=False,
        expected_error_substrings=("not conform to 'Deinitable'",),
        body="""\
def main():
    var chunk = RecvChunk(0, 128)
    _ = chunk.length
""",
    ),
    Case(
        name="recv_chunk_use_after_release",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main():
    var chunk = RecvChunk(0, 128)
    chunk^.release()
    print(chunk.length)
""",
    ),
    Case(
        name="recv_chunk_copy_rejected",
        should_compile=False,
        expected_error_substrings=("cannot be implicitly copied",),
        body="""\
def main():
    var a = RecvChunk(0, 128)
    var b = a
    a^.release()
    b^.release()
""",
    ),
    Case(
        name="span_outlives_recv_chunk",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main() raises:
    var handle = BufferHandle(4096)
    var chunk = RecvChunk(0, 64)
    var span = chunk.as_span(handle)
    chunk^.release()
    print(len(span))
    handle^.close()
""",
    ),
    Case(
        name="span_outlives_buffer_handle",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main() raises:
    var handle = BufferHandle(4096)
    var chunk = RecvChunk(0, 64)
    var span = chunk.as_span(handle)
    handle^.close()
    print(len(span))
    chunk^.release()
""",
    ),
    Case(
        name="span_immutable_mutation_rejected",
        should_compile=False,
        expected_error_substrings=("must be mutable",),
        body="""\
def main() raises:
    var handle = BufferHandle(4096)
    var chunk = RecvChunk(0, 64)
    var span = chunk.as_span(handle)
    span[0] = 0xAA
    chunk^.release()
    handle^.close()
""",
    ),
    Case(
        name="mut_span_outlives_recv_chunk",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main() raises:
    var handle = BufferHandle(4096)
    var chunk = RecvChunk(0, 64)
    var span = chunk.as_mut_span(handle)
    chunk^.release()
    span[0] = 0xBB
    handle^.close()
""",
    ),
    Case(
        name="span_cannot_escape_into_outer_origin",
        should_compile=False,
        expected_error_substrings=("origin_of", "inner_chunk", "outer_chunk"),
        body="""\
def test_escape(cond: Bool) raises:
    var outer = BufferHandle(4096)
    var outer_chunk = RecvChunk(0, 64)
    var outer_span = outer_chunk.as_span(outer)
    if cond:
        var inner = BufferHandle(4096)
        var inner_chunk = RecvChunk(1, 64)
        outer_span = inner_chunk.as_span(inner)
        inner_chunk^.release()
        inner^.close()
    _ = len(outer_span)
    outer_chunk^.release()
    outer^.close()

def main() raises:
    test_escape(True)
""",
    ),
    Case(
        name="lease_borrow_span_outlives_lease",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main() raises:
    var handle = BufferHandle(4096)
    var lease = Lease(1, 0)
    var span = lease.borrow_span(handle)
    lease^.release()
    print(len(span))
    handle^.close()
""",
    ),
    Case(
        name="lease_borrow_span_outlives_handle",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
def main() raises:
    var handle = BufferHandle(4096)
    var lease = Lease(1, 0)
    var span = lease.borrow_span(handle)
    handle^.close()
    print(len(span))
    lease^.release()
""",
    ),
    Case(
        name="recv_chunk_use_after_send",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
from src.ioq import OpKind, SimBackend

def main() raises:
    var sim = SimBackend(capacity=8, num_leases=4, lease_size=256, num_recv_chunks=4, recv_chunk_size=256, seed=1)
    var tok = sim.receive_stream(1)
    var ev = sim._recv.deliver_event(UInt16(0), tok, Int32(16), UInt32(0), OpKind.RECV_MULTISHOT)
    var chunk = sim.take_chunk(ev)
    _ = sim.send_chunk(1, chunk^, UInt32(16), UInt32(0))
    _ = chunk.length
""",
    ),
    Case(
        name="recv_chunk_return_after_send",
        should_compile=False,
        expected_error_substrings=("uninitialized",),
        body="""\
from src.ioq import OpKind, SimBackend

def main() raises:
    var sim = SimBackend(capacity=8, num_leases=4, lease_size=256, num_recv_chunks=4, recv_chunk_size=256, seed=1)
    var tok = sim.receive_stream(1)
    var ev = sim._recv.deliver_event(UInt16(0), tok, Int32(16), UInt32(0), OpKind.RECV_MULTISHOT)
    var chunk = sim.take_chunk(ev)
    _ = sim.send_chunk(1, chunk^, UInt32(16), UInt32(0))
    sim.return_chunk(chunk^)
""",
    ),
]


def run_case(case: Case, tmpdir: pathlib.Path) -> tuple[bool, str]:
    src = tmpdir / f"{case.name}.mojo"
    obj = tmpdir / f"{case.name}.o"
    src.write_text(PREAMBLE + "\n" + case.body, encoding="utf-8")

    proc = subprocess.run(
        [
            "mojo",
            "build",
            "-I",
            str(ROOT),
            "--emit",
            "object",
            str(src),
            "-o",
            str(obj),
        ],
        cwd=str(ROOT),
        capture_output=True,
        text=True,
    )

    combined = (proc.stdout + "\n" + proc.stderr).strip()
    if case.should_compile:
        if proc.returncode != 0:
            return False, f"Expected compile success, got rc={proc.returncode}:\n{combined}"
        return True, "compiled cleanly"

    if proc.returncode == 0:
        return False, "Expected compile failure, but compilation succeeded!"

    lowered = combined.lower()
    missing = [s for s in case.expected_error_substrings if s.lower() not in lowered]
    if missing:
        return (
            False,
            f"Compiled failed as expected, but missing error substring(s) {missing}.\nOutput:\n{combined}",
        )
    first_err = next(
        (line for line in combined.splitlines() if "error:" in line),
        combined.splitlines()[0] if combined else "",
    )
    return True, first_err


def main() -> int:
    failures = 0
    with tempfile.TemporaryDirectory(prefix="ioq_compile_fail_") as td:
        tmpdir = pathlib.Path(td)
        for case in CASES:
            ok, detail = run_case(case, tmpdir)
            tag = "PASS" if ok else "FAIL"
            print(f"[{tag}] {case.name}: {detail}")
            if not ok:
                failures += 1

    print(f"\nSummary: {len(CASES) - failures}/{len(CASES)} compile-fail tests passed")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
