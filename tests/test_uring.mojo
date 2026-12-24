from std.memory import Pointer
from std.testing import assert_equal, assert_true
from ioq.uring_ffi import (
    IoUringCqe,
    verify_uring_abi,
    uring_submit,
    uring_wait_cqe,
    uring_peek_batch_cqe,
    uring_cq_advance,
    uring_cqe_get_data64,
    shim_open_rw_create_trunc,
    shim_open_rdonly,
    shim_write_fd,
    shim_close_fd,
    shim_unlink_path,
)
from ioq.ring import Uring, BufferHandle, Lease, RecvChunk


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
    test_nop_and_batched_nop()
    print("[PASS] io_uring setup, teardown, nop, and batched nop")
    test_registered_buffer_read_4k()
    print("[PASS] io_uring 4 KB registered buffer read with Lease/RecvChunk/Span")
