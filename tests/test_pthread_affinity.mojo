from std.memory import OpaquePointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import Event, UringBackend
from src.sys import (
    cpu_count,
    current_cpu,
    thread_is_pinned_to,
    thread_join,
    thread_set_affinity,
    thread_spawn,
    thread_spawn_pinned,
)


struct WorkerArgs(Copyable, Movable):
    var target_core: Int
    var observed_cpu: Int
    var observed_pinned: Bool
    var uring_ok: Bool
    var uring_skipped: Bool
    var err_msg: String

    def __init__(out self, target_core: Int):
        self.target_core = target_core
        self.observed_cpu = -1
        self.observed_pinned = False
        self.uring_ok = False
        self.uring_skipped = False
        self.err_msg = ""


def _contains(haystack: String, needle: String) -> Bool:
    return Bool(haystack.find(needle))


def _unpinned_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var val_ptr = Pointer[Int, MutAnyOrigin](
        unsafe_from_address=Int(arg)
    )
    val_ptr[] = val_ptr[] + 41
    return arg


def _pinned_uring_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[WorkerArgs, MutAnyOrigin](
        unsafe_from_address=Int(arg)
    )
    try:
        ctx[].observed_pinned = thread_is_pinned_to(ctx[].target_core)
        ctx[].observed_cpu = current_cpu()
        # Only create UringBackend after verifying pthread_setaffinity_np succeeded.
        if not ctx[].observed_pinned:
            ctx[].err_msg = "thread not pinned before UringBackend init"
            return arg
        var ub = UringBackend(
            sq_entries=16,
            op_capacity=16,
            num_leases=2,
            lease_size=4096,
        )
        var reg = ub.buffers_registered()
        var drained = ub.shutdown(UInt64(100_000_000))
        ub^.close()
        ctx[].uring_ok = reg and drained
    except err:
        var msg = String(err)
        if _contains(msg, "kernel >= 6.1"):
            ctx[].uring_skipped = True
        else:
            ctx[].err_msg = msg
    return arg


def test_cpu_count_and_spawn_join() raises:
    var ncpu = cpu_count()
    assert_true(ncpu >= 1)

    var value = 1
    var arg = OpaquePointer[MutAnyOrigin](
        unsafe_from_address=Int(Pointer(to=value))
    )
    var tid = thread_spawn(_unpinned_worker, arg)
    assert_true(tid != 0)
    var ret = thread_join(tid)
    assert_true(Bool(ret))
    assert_equal(Int(ret.unsafe_value()), Int(arg))
    assert_equal(value, 42)
    print("[PASS] cpu_count() =", ncpu, "and pthread_create/pthread_join")


def test_set_affinity_and_spawn_pinned_uring() raises:
    var ncpu = cpu_count()
    var target = 1 if ncpu >= 2 else 0

    # Test thread_set_affinity on a spawned thread (without mutating main thread).
    var wargs = WorkerArgs(target)
    var arg = OpaquePointer[MutAnyOrigin](
        unsafe_from_address=Int(Pointer(to=wargs))
    )
    var tid = thread_spawn_pinned(_pinned_uring_worker, arg, target)
    var ret = thread_join(tid)
    if wargs.uring_ok:
        assert_true(Bool(ret))
        assert_equal(Int(ret.unsafe_value()), Int(arg))
    assert_equal(wargs.err_msg, "")
    assert_true(wargs.observed_pinned)
    assert_equal(wargs.observed_cpu, target)
    if wargs.uring_skipped:
        print(
            "[PASS] ioq_thread_spawn_pinned(core="
            + String(target)
            + ") verified affinity (UringBackend skipped in restricted env)"
        )
    else:
        assert_true(wargs.uring_ok)
        print(
            "[PASS] ioq_thread_spawn_pinned(core="
            + String(target)
            + ") pinned + created UringBackend + ran nop"
        )

    # Also test thread_set_affinity directly on core 0.
    thread_set_affinity(0)
    assert_true(thread_is_pinned_to(0))
    assert_equal(current_cpu(), 0)
    print("[PASS] thread_set_affinity(0) + thread_is_pinned_to(0)")


def test_invalid_args_raise() raises:
    var raised_neg = False
    try:
        thread_set_affinity(-1)
    except:
        raised_neg = True
    assert_true(raised_neg)

    var raised_spawn = False
    try:
        _ = thread_spawn_pinned(_unpinned_worker, None, -1)
    except:
        raised_spawn = True
    assert_true(raised_spawn)

    var raised_join = False
    try:
        _ = thread_join(UInt64(0))
    except:
        raised_join = True
    assert_true(raised_join)
    print("[PASS] invalid core_id / tid raise cleanly")


def main() raises:
    test_cpu_count_and_spawn_join()
    test_set_affinity_and_spawn_pinned_uring()
    test_invalid_args_raise()
