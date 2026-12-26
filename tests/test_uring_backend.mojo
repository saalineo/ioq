from std.memory import Pointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Event,
    F_BUFFER,
    F_MORE,
    LeasePool,
    NO_BUFS,
    OpKind,
    OpTable,
    OpToken,
    ProvidedBufRing,
    RecvBufState,
    UringBackend,
    format_ring_init_error,
)
from src.sys.liburing import (
    IoUringSqe,
    shim_prep_multishot_accept,
    shim_prep_recv_multishot,
    shim_sock_nonblock_cloexec,
    uring_sqe_set_data64,
)


def _contains(haystack: String, needle: String) -> Bool:
    return haystack.find(needle) != -1


def test_ring_init_diagnostics() raises:
    var msg_nosys = format_ring_init_error(Int32(-38))
    assert_true(_contains(msg_nosys, "ENOSYS"))
    assert_true(_contains(msg_nosys, "kernel >= 6.1"))
    assert_true(_contains(msg_nosys, "seccomp"))
    assert_true(_contains(msg_nosys, "RLIMIT_MEMLOCK"))

    var msg_perm = format_ring_init_error(Int32(-1))
    assert_true(_contains(msg_perm, "EPERM"))
    assert_true(_contains(msg_perm, "kernel >= 6.1"))
    assert_true(_contains(msg_perm, "seccomp"))
    assert_true(_contains(msg_perm, "RLIMIT_MEMLOCK"))

    var msg_nomem = format_ring_init_error(Int32(-12))
    assert_true(_contains(msg_nomem, "ENOMEM"))
    assert_true(_contains(msg_nomem, "RLIMIT_MEMLOCK"))
    assert_true(_contains(msg_nomem, "kernel >= 6.1"))


def test_lease_pool_iovecs() raises:
    var pool = LeasePool(4, 4096)
    var iovs = pool.build_iovecs()
    assert_equal(len(iovs), 4)
    var base_addr = Int(pool._storage.unsafe_ptr())
    for i in range(4):
        assert_true(Bool(iovs[i].iov_base))
        assert_equal(Int(iovs[i].iov_base.unsafe_value()), base_addr + i * 4096)
        assert_equal(Int(iovs[i].iov_len), 4096)
    pool^.close()


def test_uring_backend_init_and_teardown() raises:
    try:
        var ub = UringBackend(
            sq_entries=256,
            op_capacity=64,
            num_leases=8,
            lease_size=4096,
        )
        assert_equal(ub.sq_entries(), UInt32(256))
        assert_equal(ub.cq_entries(), UInt32(1024))
        assert_true(ub.ring_initialized())
        assert_true(ub.buffers_registered())

        # Clean drain (in_flight == 0) allows free_pools() to unregister/unmap.
        ub.free_pools()
        assert_true(ub.pools_freed())
        assert_false(ub.buffers_registered())
        assert_false(ub.ring_initialized())
        ub^.close()
        print("[PASS] UringBackend live ring init, LeasePool registration, and clean teardown")
    except err:
        var msg = String(err)
        assert_true(_contains(msg, "kernel >= 6.1"))
        assert_true(
            _contains(msg, "seccomp") or _contains(msg, "RLIMIT_MEMLOCK")
        )
        print("[PASS] UringBackend diagnostic on restricted environment:", msg)


def test_provided_buf_ring_publish_and_recycle() raises:
    # Non-power-of-2 must raise.
    var bad_entries_rejected = False
    try:
        var bad = ProvidedBufRing(entries=3, chunk_size=4096)
        bad.free_buffers()
    except:
        bad_entries_rejected = True
    assert_true(bad_entries_rejected)

    # Power-of-2 (256 x 4 KB): initially publishes 0..255 and advances tail to 256.
    var pbr = ProvidedBufRing(entries=256, chunk_size=4096, bgid=7)
    assert_equal(pbr.entries(), 256)
    assert_equal(pbr.chunk_size(), 4096)
    assert_equal(pbr.bgid(), UInt16(7))
    assert_equal(pbr.tail(), UInt16(256))
    assert_equal(Int(pbr._br.unsafe_value()) % 4096, 0)
    assert_equal(Int(pbr._slab.unsafe_value()) % 4096, 0)

    # Simulate kernel delivering buffers 0 and 1.
    var ev0 = Event(OpToken(1), Int32(128))
    var ev1 = Event(OpToken(2), Int32(64))
    pbr.on_kernel_deliver(UInt16(0), ev0)
    pbr.on_kernel_deliver(UInt16(1), ev1)
    assert_equal(pbr.state(UInt16(0)), RecvBufState.Pending)
    assert_equal(pbr.state(UInt16(1)), RecvBufState.Pending)

    # Take buffer 0, read raw span, return_chunk; leave buffer 1 untaken.
    var ch0 = pbr.take_chunk(ev0)
    var sp0_len = len(pbr.chunk_bytes_raw(ch0))
    pbr.return_chunk(ch0^)
    assert_equal(sp0_len, 128)
    assert_equal(pbr.state(UInt16(0)), RecvBufState.Idle)

    # Reclaim untaken buffer 1 (Pending -> Idle, bumps generation).
    var reclaimed = pbr.reclaim_untaken()
    assert_equal(reclaimed, 1)
    assert_equal(pbr.state(UInt16(1)), RecvBufState.Idle)
    assert_equal(pbr.pending_return_count(), 2)

    # Batch flush adds both reclaimed buffer IDs back and advances tail by 2.
    var flushed = pbr.flush_returns()
    assert_equal(flushed, 2)
    assert_equal(pbr.pending_return_count(), 0)
    assert_equal(pbr.tail(), UInt16(258))

    pbr.free_buffers()


def test_multishot_sqe_prep_and_cqe_processing() raises:
    # 1) Verify ioq_prep_multishot_accept sets IOSQE_NONE and SOCK_NONBLOCK|SOCK_CLOEXEC.
    var sqe_acc = IoUringSqe()
    var acc_flags = shim_sock_nonblock_cloexec()
    assert_true((acc_flags & Int32(0x800)) != 0)
    assert_true((acc_flags & Int32(0x80000)) != 0)
    shim_prep_multishot_accept(
        Pointer(to=sqe_acc).unsafe_origin_cast[MutAnyOrigin](),
        Int32(9),
        acc_flags,
    )
    uring_sqe_set_data64(
        Pointer(to=sqe_acc).unsafe_origin_cast[MutAnyOrigin](),
        UInt64(0x1111),
    )
    assert_equal(sqe_acc.flags, UInt8(0))  # IOSQE_NONE
    assert_equal(sqe_acc.fd, Int32(9))
    assert_equal(sqe_acc.user_data, UInt64(0x1111))
    assert_true((sqe_acc.ioprio & UInt16(1)) != 0)  # IORING_ACCEPT_MULTISHOT

    # 2) Verify ioq_prep_recv_multishot sets IOSQE_BUFFER_SELECT and buf_group = BGID.
    var sqe_rcv = IoUringSqe()
    shim_prep_recv_multishot(
        Pointer(to=sqe_rcv).unsafe_origin_cast[MutAnyOrigin](),
        Int32(12),
        UInt16(5),
    )
    uring_sqe_set_data64(
        Pointer(to=sqe_rcv).unsafe_origin_cast[MutAnyOrigin](),
        UInt64(0x2222),
    )
    assert_true((sqe_rcv.flags & UInt8(1 << 5)) != 0)  # IOSQE_BUFFER_SELECT
    assert_equal(sqe_rcv.buf_index, UInt16(5))  # buf_group == BGID
    assert_equal(sqe_rcv.fd, Int32(12))
    assert_equal(sqe_rcv.user_data, UInt64(0x2222))
    assert_true((sqe_rcv.ioprio & UInt16(1 << 1)) != 0)  # IORING_RECV_MULTISHOT

    # 3) Verify CQE processing for F_BUFFER + F_MORE and -ENOBUFS termination.
    var ops = OpTable(8)
    var pbr = ProvidedBufRing(entries=16, chunk_size=4096, bgid=5)
    var tok = ops.allocate(OpKind.RECV_MULTISHOT)

    var cqe_flags = F_BUFFER | F_MORE | (UInt32(7) << 16)
    var ev1_opt = UringBackend.process_cqe(
        ops, pbr, tok.raw, Int32(512), cqe_flags
    )
    assert_true(Bool(ev1_opt))
    var ev1 = ev1_opt.take()
    assert_false(ev1.final)
    assert_equal(ev1.bytes_transferred(), 512)
    assert_equal(ev1.buf_id.unsafe_value(), UInt16(7))
    assert_equal(pbr.state(UInt16(7)), RecvBufState.Pending)
    assert_equal(ev1.chunk_generation, pbr.generation(UInt16(7)))

    # -ENOBUFS (-105) maps to NO_BUFS with final = True and frees OpTable slot.
    var ev2_opt = UringBackend.process_cqe(
        ops, pbr, tok.raw, Int32(-105), UInt32(0)
    )
    assert_true(Bool(ev2_opt))
    var ev2 = ev2_opt.take()
    assert_true(ev2.final)
    assert_equal(ev2.error(), NO_BUFS)
    assert_equal(ops.active_count(), 0)

    pbr.free_buffers()


def main() raises:
    test_ring_init_diagnostics()
    print("[PASS] UringBackend ENOSYS/EPERM/ENOMEM diagnostics")
    test_lease_pool_iovecs()
    print("[PASS] LeasePool build_iovecs layout")
    test_provided_buf_ring_publish_and_recycle()
    print("[PASS] ProvidedBufRing page-aligned init, publish 0..N-1, and batched recycle")
    test_multishot_sqe_prep_and_cqe_processing()
    print("[PASS] Multishot accept/recv SQE prep and F_BUFFER / -ENOBUFS CQE processing")
    test_uring_backend_init_and_teardown()
