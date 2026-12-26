from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Event,
    LeasePool,
    OpToken,
    ProvidedBufRing,
    RecvBufState,
    UringBackend,
    format_ring_init_error,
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


def main() raises:
    test_ring_init_diagnostics()
    print("[PASS] UringBackend ENOSYS/EPERM/ENOMEM diagnostics")
    test_lease_pool_iovecs()
    print("[PASS] LeasePool build_iovecs layout")
    test_provided_buf_ring_publish_and_recycle()
    print("[PASS] ProvidedBufRing page-aligned init, publish 0..N-1, and batched recycle")
    test_uring_backend_init_and_teardown()
