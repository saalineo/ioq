from std.ffi import c_int, external_call
from std.memory import OpaquePointer
from std.sys import argv
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Event,
    FileIoOutcome,
    FileTransfer,
    OK,
    SyncMode,
    UringBackend,
    read_all,
    write_all,
)


def _contains(haystack: String, needle: String) -> Bool:
    return Bool(haystack.find(needle))


def _make_pipe() raises -> Tuple[c_int, c_int]:
    var fds = List[c_int](length=2, fill=c_int(-1))
    var rc = external_call["pipe", c_int](fds.unsafe_ptr())
    assert_equal(rc, c_int(0))
    return Tuple(fds[0], fds[1])


def _set_nonblock(fd: c_int) raises:
    var flags = external_call["fcntl", c_int](fd, c_int(3), c_int(0))
    assert_true(flags >= 0)
    var rc = external_call["fcntl", c_int](
        fd, c_int(4), c_int(Int(flags) | 0x800)
    )
    assert_equal(rc, c_int(0))


def _write_raw(fd: c_int, mut data: List[UInt8], offset: Int, count: Int) raises:
    var ptr = OpaquePointer[ImmAnyOrigin](
        unsafe_from_address=Int(data.unsafe_ptr().unsafe_offset(offset))
    )
    var n = external_call["write", Int64](fd, ptr, UInt64(count))
    assert_equal(Int(n), count)


def _read_raw(fd: c_int, mut data: List[UInt8], offset: Int, count: Int) raises -> Int:
    var ptr = OpaquePointer[MutAnyOrigin](
        unsafe_from_address=Int(data.unsafe_ptr().unsafe_offset(offset))
    )
    var n = external_call["read", Int64](fd, ptr, UInt64(count))
    return Int(n)


def test_uring_pipe_short_read() raises:
    try:
        var ub = UringBackend(
            sq_entries=64,
            op_capacity=32,
            num_leases=4,
            lease_size=4096,
        )
        var (rfd, wfd) = _make_pipe()
        var payload = List[UInt8](length=512, fill=UInt8(0))
        for i in range(512):
            payload[i] = UInt8((i * 11 + 3) & 0xFF)

        var lease = ub.acquire_lease()._unsafe_take_element()
        var xfer = FileTransfer(Int32(rfd), seekable=False)
        _ = xfer.start_read(ub, lease^, UInt32(512), UInt64(0))

        # Feed 3 chunks: 100, 150, 262 bytes -> forces 2 short reads + resubmits.
        var chunks = [100, 150, 262]
        var fed = 0
        var events = List[Event]()
        var outcome = FileIoOutcome(False, False, False, 0, 0, 0, OK)

        for c in range(len(chunks)):
            _write_raw(wfd, payload, fed, chunks[c])
            fed += chunks[c]
            while True:
                events.clear()
                _ = ub.wait(events, UInt64(1_000_000_000), 16)
                var got = False
                for i in range(len(events)):
                    var ev = events[i].copy()
                    if xfer.token and ev.token == xfer.token.unsafe_value():
                        outcome = xfer.on_cqe(ub, ev)
                        got = True
                if got:
                    break

        var ret_l = xfer.take_lease(ub)
        var span = ub.lease_bytes(ret_l)
        var ok = True
        for i in range(512):
            if span[i] != payload[i]:
                ok = False
        ub.release_lease(ret_l^)

        _ = external_call["close", c_int](rfd)
        _ = external_call["close", c_int](wfd)

        assert_true(outcome.completed)
        assert_false(outcome.eof)
        assert_equal(outcome.error, OK)
        assert_equal(outcome.total_transferred, 512)
        assert_equal(outcome.resubmits, 2)
        assert_true(ok)
        assert_equal(ub._leases.in_use_count(), 0)
        assert_true(ub.shutdown(UInt64(100_000_000)))
        ub^.close()
        print("[PASS] UringBackend pipe short-read loop advances buf_offset without losing Lease")
    except err:
        var msg = String(err)
        assert_true(_contains(msg, "kernel >= 6.1"))
        print("[SKIP] UringBackend pipe short-read (restricted env):", msg)


def test_uring_pipe_short_write() raises:
    try:
        var ub = UringBackend(
            sq_entries=64,
            op_capacity=32,
            num_leases=4,
            lease_size=8192,
        )
        var (rfd, wfd) = _make_pipe()
        _set_nonblock(rfd)
        _set_nonblock(wfd)
        # Set pipe capacity to 8192 bytes (2 pages) so a 4096-byte prefill leaves
        # 1 free page (EPOLLOUT ready) while forcing a 6144-byte write to short-write.
        var pipe_sz = external_call["fcntl", c_int](wfd, c_int(1031), c_int(8192))
        assert_equal(Int(pipe_sz), 8192)

        var prefill = List[UInt8](length=4096, fill=UInt8(0xAA))
        _write_raw(wfd, prefill, 0, 4096)

        var lease = ub.acquire_lease()._unsafe_take_element()
        var w_span = ub.lease_bytes(lease)
        for i in range(6144):
            w_span[i] = UInt8((i * 7 + 13) & 0xFF)

        var xfer = FileTransfer(Int32(wfd), seekable=False)
        _ = xfer.start_write(ub, lease^, UInt32(6144), UInt64(0))

        # First wait: kernel writes 4096 bytes (short write) and resubmits 2048 bytes.
        var events = List[Event]()
        var outcome = FileIoOutcome(False, False, False, 0, 0, 0, OK)
        while True:
            events.clear()
            _ = ub.wait(events, UInt64(1_000_000_000), 16)
            var got = False
            for i in range(len(events)):
                var ev = events[i].copy()
                if xfer.token and ev.token == xfer.token.unsafe_value():
                    outcome = xfer.on_cqe(ub, ev)
                    got = True
            if got:
                break

        # Drain the 4096 prefill bytes + written bytes, then drive until done.
        var drained = List[UInt8](length=4096 + 6144, fill=UInt8(0))
        var total_drained = 0
        while not outcome.completed:
            var chunk = List[UInt8](length=4096, fill=UInt8(0))
            var n = _read_raw(rfd, chunk, 0, 4096)
            if n > 0:
                for k in range(n):
                    if total_drained < len(drained):
                        drained[total_drained] = chunk[k]
                    total_drained += 1

            events.clear()
            _ = ub.wait(events, UInt64(10_000_000), 16)
            for i in range(len(events)):
                var ev = events[i].copy()
                if xfer.token and ev.token == xfer.token.unsafe_value():
                    outcome = xfer.on_cqe(ub, ev)

        # Drain any remaining bytes from pipe after write completion.
        while total_drained < 4096 + 6144:
            var chunk = List[UInt8](length=4096, fill=UInt8(0))
            var n = _read_raw(rfd, chunk, 0, 4096)
            if n <= 0:
                break
            for k in range(n):
                if total_drained < len(drained):
                    drained[total_drained] = chunk[k]
                total_drained += 1

        var ret_l = xfer.take_lease(ub)
        ub.release_lease(ret_l^)
        _ = external_call["close", c_int](rfd)
        _ = external_call["close", c_int](wfd)

        assert_true(outcome.completed)
        assert_equal(outcome.error, OK)
        assert_equal(outcome.total_transferred, 6144)
        assert_true(outcome.resubmits >= 1)
        assert_equal(total_drained, 4096 + 6144)
        for i in range(6144):
            assert_equal(drained[4096 + i], UInt8((i * 7 + 13) & 0xFF))
        assert_equal(ub._leases.in_use_count(), 0)
        assert_true(ub.shutdown(UInt64(100_000_000)))
        ub^.close()
        print("[PASS] UringBackend pipe short-write loop advances buf_offset without losing Lease")
    except err:
        var msg = String(err)
        assert_true(_contains(msg, "kernel >= 6.1"))
        print("[SKIP] UringBackend pipe short-write (restricted env):", msg)


def test_uring_large_unaligned_file_offset() raises:
    try:
        var ub = UringBackend(
            sq_entries=64,
            op_capacity=32,
            num_leases=4,
            lease_size=4096,
        )
        var path = String("/tmp/ioq_test_unaligned_offset.bin\0")
        var path_c = path.unsafe_ptr()
        var fd = external_call["open", c_int](
            path_c, c_int(0x242), c_int(0o644)
        )
        assert_true(fd >= 0)

        var unaligned_off = UInt64(1024 * 1024 + 13)
        var wl = ub.acquire_lease()._unsafe_take_element()
        var ws = ub.lease_bytes(wl)
        for i in range(1024):
            ws[i] = UInt8((i * 29 + 7) & 0xFF)

        var w_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
        var ret_w = write_all(
            ub, Int32(fd), wl^, UInt32(1024), unaligned_off, w_out
        )
        ub.release_lease(ret_w^)
        assert_true(w_out.completed)
        assert_equal(w_out.error, OK)
        assert_equal(w_out.total_transferred, 1024)

        var rl = ub.acquire_lease()._unsafe_take_element()
        var r_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
        var ret_r = read_all(
            ub, Int32(fd), rl^, UInt32(1024), unaligned_off, r_out
        )
        var rs = ub.lease_bytes(ret_r)
        var ok = True
        for i in range(1024):
            if rs[i] != UInt8((i * 29 + 7) & 0xFF):
                ok = False
        ub.release_lease(ret_r^)

        _ = external_call["close", c_int](fd)
        _ = external_call["unlink", c_int](path_c)

        assert_true(r_out.completed)
        assert_equal(r_out.error, OK)
        assert_equal(r_out.total_transferred, 1024)
        assert_true(ok)
        assert_equal(ub._leases.in_use_count(), 0)
        assert_true(ub.shutdown(UInt64(100_000_000)))
        ub^.close()
        print("[PASS] UringBackend large/unaligned offset (1 MiB + 13) write_all/read_all")
    except err:
        var msg = String(err)
        assert_true(_contains(msg, "kernel >= 6.1"))
        print("[SKIP] UringBackend large/unaligned offset (restricted env):", msg)


def run_child_crash(filepath: String) raises:
    try:
        var ub = UringBackend(
            sq_entries=64,
            op_capacity=32,
            num_leases=4,
            lease_size=4096,
        )
        var c_path = filepath + "\0"
        var fd = external_call["open", c_int](
            c_path.unsafe_ptr(), c_int(0x242), c_int(0o644)
        )
        assert_true(fd >= 0)

        # Write 16 patterned 256-byte records (4096 bytes total).
        var wl = ub.acquire_lease()._unsafe_take_element()
        var ws = ub.lease_bytes(wl)
        for rec in range(16):
            var base = rec * 256
            ws[base] = UInt8(0xA5)
            ws[base + 1] = UInt8(rec)
            for j in range(2, 256):
                ws[base + j] = UInt8((rec * 31 + j * 7 + 3) & 0xFF)

        var w_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
        var ret_w = write_all(ub, Int32(fd), wl^, UInt32(4096), UInt64(0), w_out)
        ub.release_lease(ret_w^)
        assert_true(w_out.completed)
        assert_equal(w_out.error, OK)
        assert_equal(w_out.total_transferred, 4096)

        # sync(FULL) and wait for completion.
        var sync_tok = ub.sync(Int32(fd), SyncMode.FULL)
        var events = List[Event]()
        var synced = False
        while not synced:
            events.clear()
            _ = ub.wait(events, UInt64(1_000_000_000), 16)
            for i in range(len(events)):
                if events[i].token == sync_tok:
                    assert_equal(events[i].err, 0)
                    synced = True

        print("SYNCED 4096", flush=True)

        # Spin/sleep until parent sends SIGKILL.
        while True:
            _ = external_call["usleep", c_int](UInt32(50_000))
    except err:
        var msg = String(err)
        if _contains(msg, "kernel >= 6.1"):
            print("SKIP_RESTRICTED", msg, flush=True)
            return
        raise err^


def run_child_shutdown() raises:
    try:
        var ub = UringBackend(
            sq_entries=64,
            op_capacity=32,
            num_leases=4,
            lease_size=4096,
        )
        # Open a pipe with no writer data so read_fixed blocks in the kernel.
        var (rfd, wfd) = _make_pipe()
        var lease = ub.acquire_lease()._unsafe_take_element()
        _ = ub.read(Int32(rfd), lease^, UInt32(64), UInt64(0))

        # Immediate shutdown with a 1ms deadline: uncancelled/slow op remains in flight.
        var drained = ub.shutdown(timeout_ns=UInt64(1_000_000))
        if not drained:
            assert_false(ub.pools_freed())
            assert_true(ub.in_flight_count() > 0)
        _ = external_call["close", c_int](rfd)
        _ = external_call["close", c_int](wfd)
        print("SHUTDOWN_OK", flush=True)
        # Exit cleanly without unmapping/freeing buffers still held by in-flight op.
        ub^.close()
    except err:
        var msg = String(err)
        if _contains(msg, "kernel >= 6.1"):
            print("SKIP_RESTRICTED", msg, flush=True)
            return
        raise err^


def main() raises:
    var args = argv()
    if len(args) >= 3 and String(args[1]) == "--child-crash":
        run_child_crash(String(args[2]))
        return
    if len(args) >= 2 and String(args[1]) == "--child-shutdown":
        run_child_shutdown()
        return

    test_uring_pipe_short_read()
    test_uring_pipe_short_write()
    test_uring_large_unaligned_file_offset()
    run_child_shutdown()
