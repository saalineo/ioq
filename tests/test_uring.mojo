from std.memory import Pointer, OpaquePointer
from std.ffi import c_size_t
from std.testing import assert_equal, assert_true
from src.sys.liburing import (
    IoUringCqe,
    Iovec,
    verify_uring_abi,
    ring_alloc,
    ring_free,
    ring_init,
    uring_queue_exit,
    uring_register_buffers,
    uring_unregister_buffers,
    uring_get_sqe,
    uring_prep_nop,
    uring_prep_read_fixed,
    uring_sqe_set_data64,
    uring_submit,
    uring_submit_and_get_events,
    uring_peek_cqe,
    uring_wait_cqe,
    uring_peek_batch_cqe,
    uring_cqe_seen,
    uring_cq_advance,
    uring_cqe_get_data64,
    c_aligned_alloc,
    c_free,
    shim_open_rw_create_trunc,
    shim_open_rdonly,
    shim_write_fd,
    shim_close_fd,
    shim_unlink_path,
)
from bench.m0_proto.ring import Uring, BufferHandle, Lease, RecvChunk


def test_smoke_direct_liburing_ffi() raises:
    comptime PAGE = 4096
    var path = String("/tmp/ioq_smoke_4k.bin")

    var wfd = shim_open_rw_create_trunc(path)
    assert_true(wfd >= 0)
    var expected = List[UInt8](length=PAGE, fill=0)
    for i in range(PAGE):
        expected[i] = UInt8((i * 13 + 5) & 0xFF)
    assert_equal(
        shim_write_fd(
            wfd,
            expected.unsafe_ptr().unsafe_mut_cast[False]().unsafe_origin_cast[
                ImmAnyOrigin
            ](),
            PAGE,
        ),
        PAGE,
    )
    assert_equal(shim_close_fd(wfd), Int32(0))

    var raw_ring = ring_alloc()
    assert_true(Bool(raw_ring))
    var ring = raw_ring.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()
    assert_equal(ring_init(ring, 16, 0, 32), Int32(0))

    var page_opt = c_aligned_alloc(PAGE, PAGE)
    assert_true(Bool(page_opt))
    var page_raw = page_opt.unsafe_value()
    var page_bytes = Pointer[UInt8, MutAnyOrigin](
        unsafe_from_address=Int(page_raw)
    )
    for i in range(PAGE):
        page_bytes[unsafe_offset=i] = 0

    var iov = Array[Iovec, 1](
        fill=Iovec(page_raw, c_size_t(PAGE))
    )
    assert_equal(
        uring_register_buffers(
            ring,
            iov.unsafe_ptr().unsafe_mut_cast[False]().unsafe_origin_cast[
                ImmAnyOrigin
            ](),
            1,
        ),
        Int32(0),
    )

    # 1. Submit IORING_OP_NOP with user_data = 1 via submit_and_get_events + peek_cqe
    var nop_sqe = uring_get_sqe(ring).unsafe_value()
    uring_prep_nop(nop_sqe)
    uring_sqe_set_data64(nop_sqe, UInt64(1))
    assert_true(uring_submit_and_get_events(ring) >= Int32(1))

    var nop_cqe_opt: Optional[Pointer[IoUringCqe, MutAnyOrigin]] = None
    assert_equal(
        uring_peek_cqe(
            ring,
            Pointer(to=nop_cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
        ),
        Int32(0),
    )
    var nop_cqe = nop_cqe_opt.unsafe_value()
    assert_equal(nop_cqe[].res, Int32(0))
    assert_equal(
        uring_cqe_get_data64(nop_cqe.unsafe_mut_cast[False]()),
        UInt64(1),
    )
    uring_cqe_seen(ring, nop_cqe)

    # 2. Submit 4 KB IORING_OP_READ_FIXED (buf_index = 0) and verify contents
    var rfd = shim_open_rdonly(path)
    assert_true(rfd >= 0)
    var rd_sqe = uring_get_sqe(ring).unsafe_value()
    uring_prep_read_fixed(
        rd_sqe,
        rfd,
        page_raw.unsafe_origin_cast[MutAnyOrigin](),
        UInt32(PAGE),
        UInt64(0),
        Int32(0),
    )
    uring_sqe_set_data64(rd_sqe, UInt64(2))
    assert_true(uring_submit_and_get_events(ring) >= Int32(1))

    var rd_cqe_opt: Optional[Pointer[IoUringCqe, MutAnyOrigin]] = None
    var peek_rc = uring_peek_cqe(
        ring,
        Pointer(to=rd_cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
    )
    if peek_rc != 0 or not rd_cqe_opt:
        assert_equal(
            uring_wait_cqe(
                ring,
                Pointer(to=rd_cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
            ),
            Int32(0),
        )
    var rd_cqe = rd_cqe_opt.unsafe_value()
    assert_equal(rd_cqe[].res, Int32(PAGE))
    assert_equal(
        uring_cqe_get_data64(rd_cqe.unsafe_mut_cast[False]()),
        UInt64(2),
    )
    uring_cqe_seen(ring, rd_cqe)

    for i in range(PAGE):
        assert_equal(page_bytes[unsafe_offset=i], expected[i])

    assert_equal(uring_unregister_buffers(ring), Int32(0))
    c_free(page_raw)
    uring_queue_exit(ring)
    ring_free(raw_ring.unsafe_value())
    assert_equal(shim_close_fd(rfd), Int32(0))
    _ = shim_unlink_path(path)


def test_abi_assertions() raises:
    verify_uring_abi()


def test_nop_and_batched_nop() raises:
    var ring = Uring(64)
    var got = ring.submit_nop(0x1122334455667788)
    assert_equal(got, UInt64(0x1122334455667788))

    # Batched 16 no-ops
    comptime BATCH = 16
    for i in range(BATCH):
        ring.prep_nop(UInt64(1000 + i))
    var submitted = uring_submit(ring.ring_ptr())
    assert_equal(submitted, Int32(BATCH))

    var cqes = Array[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]], 32](
        fill=None
    )
    var collected = 0
    while collected < BATCH:
        var n = Int(
            uring_peek_batch_cqe(
                ring.ring_ptr(),
                cqes.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
                UInt32(BATCH - collected),
            )
        )
        if n == 0:
            var cqe_opt: Optional[Pointer[IoUringCqe, MutAnyOrigin]] = None
            var wrc = uring_wait_cqe(
                ring.ring_ptr(),
                Pointer(to=cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
            )
            assert_equal(wrc, Int32(0))
            continue
        for j in range(n):
            var cqe_ptr = cqes[j].unsafe_value()
            assert_equal(cqe_ptr[].res, Int32(0))
            var ud = uring_cqe_get_data64(
                cqe_ptr.unsafe_mut_cast[False]().unsafe_origin_cast[
                    ImmAnyOrigin
                ]()
            )
            assert_equal(ud, UInt64(1000 + collected + j))
        uring_cq_advance(ring.ring_ptr(), UInt32(n))
        collected += n

    assert_equal(collected, BATCH)
    ring^.close()


def test_registered_buffer_read_4k() raises:
    comptime PAGE = 4096
    var path = String("/tmp/ioq_test_read_4k.bin")

    # Prepare deterministic 4 KB pattern file
    var wfd = shim_open_rw_create_trunc(path)
    assert_true(wfd >= 0)
    var expected = List[UInt8](length=PAGE, fill=0)
    for i in range(PAGE):
        expected[i] = UInt8((i * 31 + 7) & 0xFF)
    var written = shim_write_fd(
        wfd,
        expected.unsafe_ptr().unsafe_mut_cast[False]().unsafe_origin_cast[
            ImmAnyOrigin
        ](),
        PAGE,
    )
    assert_equal(written, PAGE)
    assert_equal(shim_close_fd(wfd), Int32(0))

    var rfd = shim_open_rdonly(path)
    assert_true(rfd >= 0)

    var ring = Uring(16)
    var handle = BufferHandle(PAGE, buf_index=0)
    ring.register_buffer(handle)

    var lease = ring.start_read_fixed(
        rfd, handle, UInt32(PAGE), UInt64(0), UInt64(0xABCD)
    )
    var chunk = ring.finish_read_fixed(lease^)
    var chunk_len = chunk.length

    var span = chunk.as_span(handle)
    var span_len = len(span)
    var mismatch_idx = -1
    for i in range(span_len):
        if span[i] != expected[i]:
            mismatch_idx = i
            break
    chunk^.release()

    assert_equal(chunk_len, PAGE)
    assert_equal(span_len, PAGE)
    assert_equal(mismatch_idx, -1)
    ring.unregister_buffers()
    handle^.close()
    ring^.close()
    assert_equal(shim_close_fd(rfd), Int32(0))
    _ = shim_unlink_path(path)


def main() raises:
    test_abi_assertions()
    print("[PASS] ABI compile-time and startup layout assertions")
    test_smoke_direct_liburing_ffi()
    print("[PASS] Direct liburing-ffi smoke test (aligned_alloc, submit_and_get_events, peek_cqe, nop, 4KB read_fixed)")
    test_nop_and_batched_nop()
    print("[PASS] io_uring setup, teardown, nop, and batched nop")
    test_registered_buffer_read_4k()
    print("[PASS] io_uring 4 KB registered buffer read with Lease/RecvChunk/Span")
