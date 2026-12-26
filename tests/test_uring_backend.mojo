from std.testing import assert_equal, assert_false, assert_true
from src.ioq import LeasePool, UringBackend, format_ring_init_error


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


def main() raises:
    test_ring_init_diagnostics()
    print("[PASS] UringBackend ENOSYS/EPERM/ENOMEM diagnostics")
    test_lease_pool_iovecs()
    print("[PASS] LeasePool build_iovecs layout")
    test_uring_backend_init_and_teardown()
