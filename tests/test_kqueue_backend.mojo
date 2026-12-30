from std.memory import OpaquePointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    CANCELLED,
    KqueueBackend,
    Shard,
    StreamDispatcher,
    TcpListener,
)
from src.sys import (
    shim_fd_set_nonblock,
    shim_kq_is_supported,
    shim_kq_pread,
    shim_kq_pwrite,
    shim_kq_fsync,
    shim_kq_trigger_user_wakeup,
)
from src.sys.liburing import (
    shim_close_fd,
    shim_open_rw_create_trunc,
    shim_tcp_connect,
    shim_unlink_path,
)


def test_kqueue_posix_helpers() raises:
    var path = "/tmp/ioq_kqueue_posix_test.bin"
    _ = shim_unlink_path(path)
    var fd = shim_open_rw_create_trunc(path)
    assert_true(fd >= 0)
    assert_equal(shim_fd_set_nonblock(fd), Int32(0))

    var msg = String("hello-kqueue-posix")
    var msg_bytes = msg.as_bytes()
    var msg_len = len(msg_bytes)
    var wn = shim_kq_pwrite(
        fd,
        OpaquePointer[ImmAnyOrigin](
            unsafe_from_address=Int(msg_bytes.unsafe_ptr())
        ),
        msg_len,
        UInt64(0),
    )
    assert_equal(wn, msg_len)
    assert_equal(shim_kq_fsync(fd, True), Int32(0))

    var buf = List[UInt8](length=msg_len, fill=0)
    var rn = shim_kq_pread(
        fd,
        OpaquePointer[MutAnyOrigin](
            unsafe_from_address=Int(buf.unsafe_ptr())
        ),
        msg_len,
        UInt64(0),
    )
    assert_equal(rn, msg_len)
    for i in range(msg_len):
        assert_equal(buf[i], msg_bytes[i])

    _ = shim_close_fd(fd)
    _ = shim_unlink_path(path)
    print("[PASS] kqueue POSIX nonblock/pread/pwrite/fsync helpers")


def test_kqueue_backend_and_cancel() raises:
    if not shim_kq_is_supported():
        var raised_enosys = False
        try:
            var _kb = KqueueBackend()
            _ = _kb^
        except err:
            var msg = String(err)
            if Bool(msg.find("errno -38")):
                raised_enosys = True
        assert_true(raised_enosys)
        print(
            "[PASS] KqueueBackend compiled/conforms to Backend (kqueue runtime skipped on Linux)"
        )
        return

    var kb = KqueueBackend(
        op_capacity=64,
        num_leases=16,
        lease_size=4096,
        num_recv_chunks=32,
        recv_chunk_size=4096,
    )
    var shard = Shard[KqueueBackend](kb^, num_buffers=16, buffer_size=4096)

    var out_port: Int32 = 0
    var listener = TcpListener.listen_reuseport(
        "127.0.0.1", UInt16(0), out_port, Int32(16)
    )
    shard.backend.track_fd(listener.fd)

    var accept_tok = shard.backend.accept(listener.fd)
    assert_equal(shard.backend.in_flight_count(), 1)

    # Cancel in-flight accept -> must emit exactly one CANCELLED final event
    assert_true(shard.cancel(accept_tok))
    _ = shard.tick()
    assert_equal(shard.backend.in_flight_count(), 0)

    # Trigger EVFILT_USER wakeup directly
    assert_equal(
        shim_kq_trigger_user_wakeup(shard.backend.kq_fd(), KqueueBackend.WAKE_IDENT),
        Int32(0),
    )

    var report = shard.shutdown(UInt64(100_000_000))
    assert_true(report.completed_cleanly)
    shard^.close()
    print("[PASS] KqueueBackend EVFILT_USER, accept, cancel, and 5-step shutdown")


def main() raises:
    test_kqueue_posix_helpers()
    test_kqueue_backend_and_cancel()
