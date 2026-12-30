from std.memory import OpaquePointer, Pointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    BROKEN_PIPE,
    CANCELLED,
    CONN_RESET,
    EOF,
    IoqError,
    KqueueBackend,
    NO_BUFS,
    Shard,
    StreamDispatcher,
    SyncMode,
    TcpListener,
    read_all,
    write_all,
)
from src.sys import (
    IOQ_KQ_FILE_READ,
    IOQ_KQ_FILE_SYNC,
    IOQ_KQ_FILE_WRITE,
    KqFileCqe,
    shim_fd_set_nonblock,
    shim_kq_file_pool_cancel_all_and_drain,
    shim_kq_file_pool_cancel_queued,
    shim_kq_file_pool_create,
    shim_kq_file_pool_destroy,
    shim_kq_file_pool_drain_cqes,
    shim_kq_file_pool_submit,
    shim_kq_fsync,
    shim_kq_is_supported,
    shim_kq_pread,
    shim_kq_pwrite,
    shim_kq_trigger_user_wakeup,
)
from src.sys.liburing import (
    shim_close_fd,
    shim_open_rw_create_trunc,
    shim_sleep_ms,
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


def test_bounded_file_thread_pool() raises:
    var path = "/tmp/ioq_kq_file_pool_test.bin"
    _ = shim_unlink_path(path)
    var fd = shim_open_rw_create_trunc(path)
    assert_true(fd >= 0)

    # Create a 2-thread bounded pool (kq_fd=-1 skips EVFILT_USER on Linux)
    var pool_opt = shim_kq_file_pool_create(Int32(-1), UInt64(0), Int32(2), Int32(16))
    assert_true(Bool(pool_opt))
    var pool = pool_opt.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()

    var msg = String("bounded-pool-payload")
    var msg_bytes = msg.as_bytes()
    var msg_len = len(msg_bytes)

    # 1. Submit async WRITE -> drain CQE
    assert_equal(
        shim_kq_file_pool_submit(
            pool,
            UInt64(101),
            IOQ_KQ_FILE_WRITE,
            fd,
            OpaquePointer[MutAnyOrigin](
                unsafe_from_address=Int(msg_bytes.unsafe_ptr())
            ),
            msg_len,
            UInt64(0),
            False,
        ),
        Int32(0),
    )
    var cqes = List[KqFileCqe](capacity=8)
    for _ in range(8):
        cqes.append(KqFileCqe())
    var got = Int32(0)
    for _ in range(100):
        got = shim_kq_file_pool_drain_cqes(
            pool,
            cqes.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
            Int32(8),
        )
        if got > 0:
            break
        shim_sleep_ms(2)
    assert_equal(got, Int32(1))
    assert_equal(cqes[0].token, UInt64(101))
    assert_equal(cqes[0].res, Int64(msg_len))
    assert_equal(cqes[0].err, Int32(0))

    # 2. Submit SYNC + READ -> drain CQEs
    assert_equal(
        shim_kq_file_pool_submit(
            pool,
            UInt64(102),
            IOQ_KQ_FILE_SYNC,
            fd,
            None,
            0,
            UInt64(0),
            False,
        ),
        Int32(0),
    )
    var rbuf = List[UInt8](length=msg_len, fill=0)
    assert_equal(
        shim_kq_file_pool_submit(
            pool,
            UInt64(103),
            IOQ_KQ_FILE_READ,
            fd,
            OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(rbuf.unsafe_ptr())),
            msg_len,
            UInt64(0),
            False,
        ),
        Int32(0),
    )

    var total_got = 0
    for _ in range(100):
        var n = Int(
            shim_kq_file_pool_drain_cqes(
                pool,
                cqes.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
                Int32(8),
            )
        )
        total_got += n
        if total_got >= 2:
            break
        shim_sleep_ms(2)
    assert_equal(total_got, 2)
    for i in range(msg_len):
        assert_equal(rbuf[i], msg_bytes[i])

    assert_true(shim_kq_file_pool_cancel_all_and_drain(pool, UInt64(500_000_000)))
    shim_kq_file_pool_destroy(pool_opt.unsafe_value())
    _ = shim_close_fd(fd)
    _ = shim_unlink_path(path)
    print("[PASS] bounded file thread pool write/sync/read + drain")


def test_error_mapping_parity() raises:
    # Verify raw OS errno -> IoqError parity for ECONNRESET, EPIPE, ECANCELED, ENOBUFS
    assert_equal(IoqError.from_errno(Int32(32)), BROKEN_PIPE)
    assert_equal(
        IoqError.from_errno(Int32(104 if not shim_kq_is_supported() else 54)),
        CONN_RESET,
    )
    assert_equal(
        IoqError.from_errno(Int32(125 if not shim_kq_is_supported() else 89)),
        CANCELLED,
    )
    assert_equal(
        IoqError.from_errno(Int32(105 if not shim_kq_is_supported() else 55)),
        NO_BUFS,
    )
    print("[PASS] ECONNRESET/EPIPE/ECANCELED/ENOBUFS error mapping parity")


def main() raises:
    test_error_mapping_parity()
    test_kqueue_posix_helpers()
    test_bounded_file_thread_pool()
    test_kqueue_backend_and_cancel()
