from std.ffi import c_int, external_call
from std.memory import OpaquePointer, Pointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    BAD_FD,
    BROKEN_PIPE,
    CANCELLED,
    CONN_RESET,
    EOF,
    Event,
    F_BUFFER,
    F_MORE,
    INVALID_ARG,
    IO_ERROR,
    LeasePool,
    NO_BUFS,
    OK,
    OpKind,
    OpTable,
    OpToken,
    ProvidedBufRing,
    RecvBufState,
    SyncMode,
    TIMED_OUT,
    TokenCodec,
    UringBackend,
    WOULD_BLOCK,
    format_ring_init_error,
)
from src.sys.liburing import (
    IoUringSqe,
    shim_monotonic_ns,
    shim_msg_nosignal,
    shim_prep_cancel64,
    shim_prep_cancel_all,
    shim_prep_close,
    shim_prep_multishot_accept,
    shim_prep_recv_multishot,
    shim_prep_send,
    shim_sock_nonblock_cloexec,
    uring_prep_fsync,
    uring_prep_read_fixed,
    uring_prep_write_fixed,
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


def test_send_cancel_close_sqe_prep() raises:
    var nosig = shim_msg_nosignal()
    assert_true(nosig != Int32(0))

    var pool = LeasePool(4, 4096)
    var ops = OpTable(8)
    var pbr = ProvidedBufRing(entries=16, chunk_size=4096, bgid=3)

    # 1) send(socket, lease, length, offset) SQE prep with MSG_NOSIGNAL
    var lease_opt = pool.acquire()
    var lease = lease_opt^._unsafe_take_element()
    var l_idx = lease.index
    var offset = UInt32(128)
    var length = UInt32(512)
    var tok = ops.allocate(OpKind.SEND, lease^, offset, length)
    var expected_addr = Int(
        pool._storage.unsafe_ptr().unsafe_offset(
            Int(l_idx) * pool.lease_size() + Int(offset)
        )
    )
    var sqe_send = IoUringSqe()
    shim_prep_send(
        Pointer(to=sqe_send).unsafe_origin_cast[MutAnyOrigin](),
        Int32(17),
        OpaquePointer[ImmAnyOrigin](unsafe_from_address=expected_addr),
        length,
        nosig,
    )
    uring_sqe_set_data64(
        Pointer(to=sqe_send).unsafe_origin_cast[MutAnyOrigin](),
        tok.raw,
    )
    assert_equal(sqe_send.fd, Int32(17))
    assert_equal(sqe_send.addr_or_splice, UInt64(expected_addr))
    assert_equal(sqe_send.len, length)
    assert_equal(sqe_send.op_flags, UInt32(nosig))
    assert_equal(sqe_send.user_data, tok.raw)

    # 2) cancel(token): request_cancel -> prep_cancel64 -> CANCEL user_data
    assert_true(ops.request_cancel(tok))
    assert_false(ops.request_cancel(tok))  # Already Cancelling
    var cancel_ud = OpTable.cancel_user_data(tok)
    var decoded_cancel = TokenCodec.decode(cancel_ud)
    var decoded_op = TokenCodec.decode_token(tok)
    assert_equal(decoded_cancel.kind, TokenCodec.CANCEL)
    assert_equal(decoded_cancel.generation, decoded_op.generation)
    assert_equal(decoded_cancel.index, decoded_op.index)

    var sqe_cancel = IoUringSqe()
    shim_prep_cancel64(
        Pointer(to=sqe_cancel).unsafe_origin_cast[MutAnyOrigin](),
        tok.raw,
        0,
    )
    uring_sqe_set_data64(
        Pointer(to=sqe_cancel).unsafe_origin_cast[MutAnyOrigin](),
        cancel_ud,
    )
    assert_equal(sqe_cancel.addr_or_splice, tok.raw)
    assert_equal(sqe_cancel.user_data, cancel_ud)

    # CANCEL CQE is ignored by process_cqe; target -ECANCELED completes slot
    var cancel_ev = UringBackend.process_cqe(ops, pbr, cancel_ud, Int32(0), UInt32(0))
    assert_false(Bool(cancel_ev))
    var target_ev = UringBackend.process_cqe(ops, pbr, tok.raw, Int32(-125), UInt32(0))
    assert_true(Bool(target_ev))
    var ev = target_ev.take()
    assert_true(ev.final)
    assert_equal(ev.error(), CANCELLED)
    assert_true(ops.is_completed(tok))
    var reclaimed_lease = ops.take_lease(tok)
    pool.release(reclaimed_lease^)

    # 3) close(fd) SQE prep
    var close_tok = ops.allocate(OpKind.CLOSE)
    var sqe_close = IoUringSqe()
    shim_prep_close(
        Pointer(to=sqe_close).unsafe_origin_cast[MutAnyOrigin](),
        Int32(23),
    )
    uring_sqe_set_data64(
        Pointer(to=sqe_close).unsafe_origin_cast[MutAnyOrigin](),
        close_tok.raw,
    )
    assert_equal(sqe_close.fd, Int32(23))
    assert_equal(sqe_close.user_data, close_tok.raw)
    var close_ev = UringBackend.process_cqe(ops, pbr, close_tok.raw, Int32(0), UInt32(0))
    assert_true(Bool(close_ev))
    assert_equal(close_ev.take().error(), OK)
    assert_equal(ops.active_count(), 0)

    pbr.free_buffers()
    pool^.close()


def test_cqe_error_mapping() raises:
    assert_equal(UringBackend.map_cqe_error(Int32(64)), OK)
    assert_equal(UringBackend.map_cqe_error(Int32(0), zero_is_eof=False), OK)
    assert_equal(UringBackend.map_cqe_error(Int32(0), zero_is_eof=True), EOF)
    assert_equal(UringBackend.map_cqe_error(Int32(-125)), CANCELLED)   # -ECANCELED
    assert_equal(UringBackend.map_cqe_error(Int32(-11)), WOULD_BLOCK)  # -EAGAIN
    assert_equal(UringBackend.map_cqe_error(Int32(-105)), NO_BUFS)     # -ENOBUFS
    assert_equal(UringBackend.map_cqe_error(Int32(-12)), NO_BUFS)      # -ENOMEM
    assert_equal(UringBackend.map_cqe_error(Int32(-104)), CONN_RESET)  # -ECONNRESET
    assert_equal(UringBackend.map_cqe_error(Int32(-103)), CONN_RESET)  # -ECONNABORTED
    assert_equal(UringBackend.map_cqe_error(Int32(-32)), BROKEN_PIPE)  # -EPIPE
    assert_equal(UringBackend.map_cqe_error(Int32(-9)), BAD_FD)        # -EBADF
    assert_equal(UringBackend.map_cqe_error(Int32(-110)), TIMED_OUT)   # -ETIMEDOUT
    assert_equal(UringBackend.map_cqe_error(Int32(-22)), INVALID_ARG)  # -EINVAL
    assert_equal(UringBackend.map_cqe_error(Int32(-5)), IO_ERROR)      # -EIO


def test_cancel_all_sqe_and_monotonic_clock() raises:
    var t1 = shim_monotonic_ns()
    var t2 = shim_monotonic_ns()
    assert_true(t1 > UInt64(0))
    assert_true(t2 >= t1)

    var sqe_all = IoUringSqe()
    shim_prep_cancel_all(
        Pointer(to=sqe_all).unsafe_origin_cast[MutAnyOrigin]()
    )
    var cancel_ud = TokenCodec.encode(TokenCodec.CANCEL, UInt32(0), UInt32(0))
    uring_sqe_set_data64(
        Pointer(to=sqe_all).unsafe_origin_cast[MutAnyOrigin](),
        cancel_ud,
    )
    # IORING_ASYNC_CANCEL_ALL (1 << 0) | IORING_ASYNC_CANCEL_ANY (1 << 2) == 5
    assert_equal(sqe_all.op_flags, UInt32(5))
    assert_equal(sqe_all.addr_or_splice, UInt64(0))
    assert_equal(sqe_all.user_data, cancel_ud)


def test_read_write_fixed_sqe_prep() raises:
    var sqe_r = IoUringSqe()
    var r_ptr = Pointer(to=sqe_r)
    var buf_r = OpaquePointer[MutAnyOrigin](unsafe_from_address=0x1000_2000)
    uring_prep_read_fixed(
        r_ptr, Int32(7), buf_r, UInt32(512), UInt64(4096), Int32(3)
    )
    uring_sqe_set_data64(r_ptr, UInt64(0x1111))
    # IORING_OP_READ_FIXED == 4
    assert_equal(sqe_r.opcode, UInt8(4))
    assert_equal(sqe_r.fd, Int32(7))
    assert_equal(sqe_r.addr_or_splice, UInt64(0x1000_2000))
    assert_equal(sqe_r.len, UInt32(512))
    assert_equal(sqe_r.off_or_addr2, UInt64(4096))
    assert_equal(sqe_r.buf_index, UInt16(3))
    assert_equal(sqe_r.user_data, UInt64(0x1111))

    var sqe_w = IoUringSqe()
    var w_ptr = Pointer(to=sqe_w)
    var buf_w = OpaquePointer[ImmAnyOrigin](unsafe_from_address=0x2000_3000)
    uring_prep_write_fixed(
        w_ptr, Int32(9), buf_w, UInt32(256), UInt64(8192), Int32(5)
    )
    uring_sqe_set_data64(w_ptr, UInt64(0x2222))
    # IORING_OP_WRITE_FIXED == 5
    assert_equal(sqe_w.opcode, UInt8(5))
    assert_equal(sqe_w.fd, Int32(9))
    assert_equal(sqe_w.addr_or_splice, UInt64(0x2000_3000))
    assert_equal(sqe_w.len, UInt32(256))
    assert_equal(sqe_w.off_or_addr2, UInt64(8192))
    assert_equal(sqe_w.buf_index, UInt16(5))
    assert_equal(sqe_w.user_data, UInt64(0x2222))


def test_fsync_sqe_prep() raises:
    assert_equal(SyncMode.DATA_ONLY.fsync_flags(), UInt32(1))
    assert_equal(SyncMode.FULL.fsync_flags(), UInt32(0))

    var sqe_data = IoUringSqe()
    var d_ptr = Pointer(to=sqe_data)
    uring_prep_fsync(d_ptr, Int32(11), SyncMode.DATA_ONLY.fsync_flags())
    uring_sqe_set_data64(d_ptr, UInt64(0x3333))
    # IORING_OP_FSYNC == 3, IORING_FSYNC_DATASYNC == 1
    assert_equal(sqe_data.opcode, UInt8(3))
    assert_equal(sqe_data.fd, Int32(11))
    assert_equal(sqe_data.op_flags, UInt32(1))
    assert_equal(sqe_data.user_data, UInt64(0x3333))

    var sqe_full = IoUringSqe()
    var f_ptr = Pointer(to=sqe_full)
    uring_prep_fsync(f_ptr, Int32(12), SyncMode.FULL.fsync_flags())
    uring_sqe_set_data64(f_ptr, UInt64(0x4444))
    assert_equal(sqe_full.opcode, UInt8(3))
    assert_equal(sqe_full.fd, Int32(12))
    assert_equal(sqe_full.op_flags, UInt32(0))
    assert_equal(sqe_full.user_data, UInt64(0x4444))


def test_uring_backend_file_read_write_fixed() raises:
    try:
        var ub = UringBackend(
            sq_entries=256,
            op_capacity=64,
            num_leases=8,
            lease_size=4096,
        )
        var path = String("/tmp/ioq_test_rw_fixed.bin\0")
        var path_c = path.unsafe_ptr()
        # O_RDWR (2) | O_CREAT (0x40) | O_TRUNC (0x200) = 0x242
        var fd = external_call["open", c_int](
            path_c, c_int(0x242), c_int(0o644)
        )
        assert_true(fd >= 0)

        # Write 64 bytes at offset 0 and 64 bytes at offset 128
        var l_w0 = ub.acquire_lease()._unsafe_take_element()
        var s_w0 = ub.lease_bytes(l_w0)
        for i in range(64):
            s_w0[i] = UInt8((i * 3 + 7) & 0xFF)
        var tok_w0 = ub.write(Int32(fd), l_w0^, UInt32(64), UInt64(0))

        var l_w1 = ub.acquire_lease()._unsafe_take_element()
        var s_w1 = ub.lease_bytes(l_w1)
        for i in range(64):
            s_w1[i] = UInt8((i * 5 + 19) & 0xFF)
        var tok_w1 = ub.write(Int32(fd), l_w1^, UInt32(64), UInt64(128))

        var events = List[Event]()
        var done_w = 0
        while done_w < 2:
            _ = ub.wait(events, UInt64(1_000_000_000), 64)
            for i in range(len(events)):
                var ev = events[i].copy()
                if ev.token == tok_w0 or ev.token == tok_w1:
                    assert_equal(ev.err, 0)
                    assert_equal(ev.res, 64)
                    done_w += 1
            events.clear()

        var ret_w0 = ub.take_lease(tok_w0)
        var ret_w1 = ub.take_lease(tok_w1)
        ub.release_lease(ret_w0^)
        ub.release_lease(ret_w1^)

        # Sync with DATA_ONLY and FULL modes
        ub.register_iowq_max_workers(UInt32(2), UInt32(1))
        var tok_sync_d = ub.sync(Int32(fd), SyncMode.DATA_ONLY)
        var tok_sync_f = ub.sync(Int32(fd), SyncMode.FULL)
        var done_s = 0
        while done_s < 2:
            _ = ub.wait(events, UInt64(1_000_000_000), 64)
            for i in range(len(events)):
                var ev = events[i].copy()
                if ev.token == tok_sync_d or ev.token == tok_sync_f:
                    assert_equal(ev.err, 0)
                    assert_equal(ev.res, 0)
                    done_s += 1
            events.clear()
        assert_true(ub.file_op_count() >= 4)
        assert_true(ub.task_thread_count() >= 1)
        assert_true(ub.peak_task_threads() >= 1)

        # Read back out-of-order (offset 128 first, then offset 0) + EOF read at offset 4096
        var l_r1 = ub.acquire_lease()._unsafe_take_element()
        var tok_r1 = ub.read(Int32(fd), l_r1^, UInt32(64), UInt64(128))

        var l_r0 = ub.acquire_lease()._unsafe_take_element()
        var tok_r0 = ub.read(Int32(fd), l_r0^, UInt32(64), UInt64(0))

        var l_eof = ub.acquire_lease()._unsafe_take_element()
        var tok_eof = ub.read(Int32(fd), l_eof^, UInt32(64), UInt64(4096))

        var done_r = 0
        while done_r < 3:
            _ = ub.wait(events, UInt64(1_000_000_000), 64)
            for i in range(len(events)):
                var ev = events[i].copy()
                if ev.token == tok_r0 or ev.token == tok_r1:
                    assert_equal(ev.err, 0)
                    assert_equal(ev.res, 64)
                    done_r += 1
                elif ev.token == tok_eof:
                    assert_equal(ev.err, 0)
                    assert_equal(ev.res, 0)
                    done_r += 1
            events.clear()

        var ret_r1 = ub.take_lease(tok_r1)
        var d1 = ub.lease_bytes(ret_r1)
        var ok1 = True
        for i in range(64):
            if d1[i] != UInt8((i * 5 + 19) & 0xFF):
                ok1 = False
        ub.release_lease(ret_r1^)
        assert_true(ok1)

        var ret_r0 = ub.take_lease(tok_r0)
        var d0 = ub.lease_bytes(ret_r0)
        var ok0 = True
        for i in range(64):
            if d0[i] != UInt8((i * 3 + 7) & 0xFF):
                ok0 = False
        ub.release_lease(ret_r0^)
        assert_true(ok0)

        var ret_eof = ub.take_lease(tok_eof)
        ub.release_lease(ret_eof^)

        _ = external_call["close", c_int](fd)
        _ = external_call["unlink", c_int](path_c)

        assert_true(ub.shutdown(UInt64(100_000_000)))
        ub^.close()
        print("[PASS] UringBackend read_fixed/write_fixed explicit offsets + EOF")
    except err:
        var msg = String(err)
        assert_true(_contains(msg, "kernel >= 6.1"))
        print("[PASS] UringBackend file read/write skipped on restricted environment:", msg)


def test_uring_backend_wait_and_shutdown() raises:
    try:
        var ub = UringBackend(
            sq_entries=256,
            op_capacity=64,
            num_leases=8,
            lease_size=4096,
        )
        var events = List[Event]()
        # timeout_ns == 0 -> io_uring_submit_and_get_events (DEFER_TASKRUN)
        var n0 = ub.wait(events, UInt64(0), 64)
        assert_equal(n0, 0)
        assert_false(ub.cq_has_overflow())
        assert_equal(ub.cq_overflow_count(), 0)

        # timeout_ns > 0 -> io_uring_submit_and_wait_timeout (-ETIME handled cleanly)
        var n1 = ub.wait(events, UInt64(1_000_000), 64)
        assert_equal(n1, 0)

        # 5-step shutdown
        var drained = ub.shutdown(UInt64(100_000_000))
        assert_true(drained)
        assert_true(ub.is_shutting_down())
        assert_true(ub.pools_freed())
        ub^.close()
        print("[PASS] UringBackend wait(0/timeout), overflow check, and 5-step shutdown")
    except err:
        var msg = String(err)
        assert_true(_contains(msg, "kernel >= 6.1"))
        print("[PASS] UringBackend wait/shutdown skipped on restricted environment:", msg)


def main() raises:
    test_ring_init_diagnostics()
    print("[PASS] UringBackend ENOSYS/EPERM/ENOMEM diagnostics")
    test_lease_pool_iovecs()
    print("[PASS] LeasePool build_iovecs layout")
    test_provided_buf_ring_publish_and_recycle()
    print("[PASS] ProvidedBufRing page-aligned init, publish 0..N-1, and batched recycle")
    test_multishot_sqe_prep_and_cqe_processing()
    print("[PASS] Multishot accept/recv SQE prep and F_BUFFER / -ENOBUFS CQE processing")
    test_send_cancel_close_sqe_prep()
    print("[PASS] send (MSG_NOSIGNAL), cancel (prep_cancel64), and close SQE prep")
    test_cqe_error_mapping()
    print("[PASS] CQE -errno -> IoqError mapping")
    test_cancel_all_sqe_and_monotonic_clock()
    print("[PASS] IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL SQE prep and monotonic clock")
    test_read_write_fixed_sqe_prep()
    print("[PASS] read_fixed and write_fixed SQE prep")
    test_fsync_sqe_prep()
    print("[PASS] SyncMode and io_uring_prep_fsync SQE prep")
    test_uring_backend_init_and_teardown()
    test_uring_backend_file_read_write_fixed()
    test_uring_backend_wait_and_shutdown()
