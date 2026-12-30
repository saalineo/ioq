from std.memory import OpaquePointer, Pointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    CrossShardMsg,
    MultiShardCoordinator,
    SHUTDOWN_MSG_TAG,
    Shard,
    SimBackend,
    TcpListener,
    UringBackend,
)
from src.sys import (
    shim_sock_get_reuseaddr,
    shim_sock_get_reuseport,
    thread_join,
    thread_spawn,
)
from src.sys.liburing import (
    shim_close_fd,
    shim_monotonic_ns,
    shim_sleep_ms,
    shim_tcp_connect,
)


def _contains(haystack: String, needle: String) -> Bool:
    return Bool(haystack.find(needle))


def _is_restricted_uring_error(msg: String) -> Bool:
    return (
        _contains(msg, "kernel >= 6.1")
        or _contains(msg, "EPERM")
        or _contains(msg, "ENOMEM")
    )


def test_reuseport_listeners() raises:
    var num_shards = 4
    var coord = MultiShardCoordinator(num_shards)
    var bound_port = coord.bind_listeners("127.0.0.1", UInt16(0), Int32(64))
    assert_true(bound_port > 0)
    assert_equal(coord.bound_port(), bound_port)

    var fds = List[Int32]()
    for i in range(num_shards):
        var fd = coord.listener_fd(i)
        assert_true(fd >= 0)
        assert_equal(shim_sock_get_reuseaddr(fd), Int32(1))
        assert_equal(shim_sock_get_reuseport(fd), Int32(1))
        for j in range(len(fds)):
            assert_true(fds[j] != fd)
        fds.append(fd)

    # Also verify TcpListener.listen_reuseport can bind an additional socket on the same port.
    var extra_port: Int32 = 0
    var extra = TcpListener.listen_reuseport(
        "127.0.0.1", UInt16(bound_port), extra_port, Int32(64)
    )
    assert_equal(Int(extra_port), bound_port)
    assert_equal(shim_sock_get_reuseaddr(extra.fd), Int32(1))
    assert_equal(shim_sock_get_reuseport(extra.fd), Int32(1))

    # Verify a client can connect to the SO_REUSEPORT listener group.
    var cfd = shim_tcp_connect("127.0.0.1", UInt16(bound_port), True)
    assert_true(cfd >= 0)
    _ = shim_close_fd(cfd)
    _ = shim_close_fd(extra.fd)
    assert_equal(coord.close_listeners(), num_shards)
    print(
        "[PASS] SO_REUSEPORT + SO_REUSEADDR bound across",
        num_shards,
        "shards on port",
        bound_port,
    )


struct SimShardWorkerCtx(Copyable, Movable):
    var coord_addr: Int
    var shard_id: Int
    var ticks_run: Int
    var clean_shutdown: Bool
    var pools_freed: Bool
    var remaining_in_flight: Int
    var err_msg: String

    def __init__(out self, coord_addr: Int, shard_id: Int):
        self.coord_addr = coord_addr
        self.shard_id = shard_id
        self.ticks_run = 0
        self.clean_shutdown = False
        self.pools_freed = False
        self.remaining_in_flight = -1
        self.err_msg = ""


def _sim_shard_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[SimShardWorkerCtx, MutAnyOrigin](
        unsafe_from_address=Int(arg)
    )
    var coord = Pointer[MultiShardCoordinator, MutAnyOrigin](
        unsafe_from_address=ctx[].coord_addr
    )
    var sid = ctx[].shard_id
    try:
        var shard = Shard[SimBackend](
            num_buffers=4, buffer_size=256, op_capacity=8
        )
        shard.set_shard_id(sid)
        coord[].publish_ring_fd(sid, Int32(100 + sid))
        _ = coord[].wait_startup_barrier()
        shard.set_ring_directory(coord[].ring_directory_ptr())

        while not coord[].is_shutdown_requested():
            _ = shard.tick()
            ctx[].ticks_run += 1
            shim_sleep_ms(1)

        var report = shard.shutdown(UInt64(100_000_000))
        ctx[].clean_shutdown = report.completed_cleanly
        ctx[].pools_freed = report.pools_freed
        ctx[].remaining_in_flight = report.remaining_in_flight
        shard^.close()
    except err:
        ctx[].err_msg = String(err)
        try:
            _ = coord[].wait_startup_barrier()
        except:
            pass
    return arg


def test_sim_multi_shard_startup_and_shutdown_coordinator() raises:
    var num_shards = 3
    var coord = MultiShardCoordinator(
        num_shards, include_main_in_barrier=True
    )
    var ctxs = List[SimShardWorkerCtx]()
    for i in range(num_shards):
        ctxs.append(SimShardWorkerCtx(Int(Pointer(to=coord)), i))

    var tids = List[UInt64]()
    for i in range(num_shards):
        var tid = thread_spawn(
            _sim_shard_worker,
            OpaquePointer[MutAnyOrigin](
                unsafe_from_address=Int(Pointer(to=ctxs[i]))
            ),
        )
        tids.append(tid)

    # Main participates in startup barrier, ensuring ring_dir is frozen before traffic.
    _ = coord.wait_startup_barrier()
    assert_true(coord.ring_dir.is_frozen())

    shim_sleep_ms(15)
    coord.request_shutdown()

    for i in range(num_shards):
        _ = thread_join(tids[i])

    for i in range(num_shards):
        assert_equal(ctxs[i].err_msg, "")
        assert_true(ctxs[i].ticks_run > 0)
        assert_true(ctxs[i].clean_shutdown)
        assert_true(ctxs[i].pools_freed)
        assert_equal(ctxs[i].remaining_in_flight, 0)

    _ = coord.ring_dir.is_frozen()
    print(
        "[PASS] MultiShardCoordinator[SimBackend] startup barrier + shutdown drain across",
        num_shards,
        "shards",
    )


struct KernelShardWorkerCtx(Copyable, Movable):
    var coord_addr: Int
    var shard_id: Int
    var skipped: Bool
    var wake_elapsed_ns: UInt64
    var saw_shutdown_msg: Bool
    var clean_shutdown: Bool
    var pools_freed: Bool
    var remaining_in_flight: Int
    var err_msg: String

    def __init__(out self, coord_addr: Int, shard_id: Int):
        self.coord_addr = coord_addr
        self.shard_id = shard_id
        self.skipped = False
        self.wake_elapsed_ns = 0
        self.saw_shutdown_msg = False
        self.clean_shutdown = False
        self.pools_freed = False
        self.remaining_in_flight = -1
        self.err_msg = ""


def _kernel_shard_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[KernelShardWorkerCtx, MutAnyOrigin](
        unsafe_from_address=Int(arg)
    )
    var coord = Pointer[MultiShardCoordinator, MutAnyOrigin](
        unsafe_from_address=ctx[].coord_addr
    )
    var sid = ctx[].shard_id
    try:
        var ub = UringBackend(
            sq_entries=16,
            op_capacity=16,
            num_leases=4,
            lease_size=4096,
            num_recv_chunks=8,
            recv_chunk_size=4096,
        )
        var shard = Shard[UringBackend](ub^, num_buffers=4, buffer_size=4096)
        shard.set_shard_id(sid)
        coord[].publish_ring_fd(sid, shard.ring_fd())

        _ = coord[].wait_startup_barrier()
        shard.set_ring_directory(coord[].ring_directory_ptr())

        # Arm multishot accept on this shard's SO_REUSEPORT listener fd.
        var lfd = coord[].listener_fd(sid)
        _ = shard.backend.accept(lfd)

        # Sleep up to 5s in io_uring_submit_and_wait_timeout until MSG_RING wakes us.
        _ = shard.schedule_timer_after(UInt64(5_000_000_000))
        var t0 = shim_monotonic_ns()
        while not coord[].is_shutdown_requested():
            _ = shard.tick()
            var inbox = shard.drain_inbox()
            for j in range(len(inbox)):
                if MultiShardCoordinator.is_shutdown_msg(inbox[j]):
                    ctx[].saw_shutdown_msg = True
                    break
            if ctx[].saw_shutdown_msg:
                break
        ctx[].wake_elapsed_ns = shim_monotonic_ns() - t0

        var report = shard.shutdown(UInt64(200_000_000))
        ctx[].clean_shutdown = report.completed_cleanly
        ctx[].pools_freed = report.pools_freed
        ctx[].remaining_in_flight = report.remaining_in_flight
        shard^.close()
    except err:
        var msg = String(err)
        if _is_restricted_uring_error(msg):
            ctx[].skipped = True
        else:
            ctx[].err_msg = msg
        try:
            _ = coord[].wait_startup_barrier()
        except:
            pass
    return arg


def test_kernel_reuseport_and_msg_ring_shutdown_broadcast() raises:
    var num_shards = 3
    var coord = MultiShardCoordinator(
        num_shards, include_main_in_barrier=True
    )
    var bound_port = coord.bind_listeners("127.0.0.1", UInt16(0), Int32(64))
    assert_true(bound_port > 0)

    var ctxs = List[KernelShardWorkerCtx]()
    for i in range(num_shards):
        ctxs.append(KernelShardWorkerCtx(Int(Pointer(to=coord)), i))

    var tids = List[UInt64]()
    for i in range(num_shards):
        var tid = thread_spawn(
            _kernel_shard_worker,
            OpaquePointer[MutAnyOrigin](
                unsafe_from_address=Int(Pointer(to=ctxs[i]))
            ),
        )
        tids.append(tid)

    _ = coord.wait_startup_barrier()

    var any_skipped = False
    for i in range(num_shards):
        if ctxs[i].skipped:
            any_skipped = True

    if not any_skipped:
        # Give all shards 30ms to enter io_uring_submit_and_wait_timeout (DEFER_TASKRUN).
        shim_sleep_ms(30)
        try:
            coord.broadcast_shutdown()
        except err:
            var msg = String(err)
            if _is_restricted_uring_error(msg):
                any_skipped = True
                coord.request_shutdown()
            else:
                coord.request_shutdown()
                for i in range(num_shards):
                    _ = thread_join(tids[i])
                raise err^
    else:
        coord.request_shutdown()

    for i in range(num_shards):
        _ = thread_join(tids[i])

    _ = coord.close_listeners()

    if any_skipped:
        print(
            "[PASS] real-kernel SO_REUSEPORT + MSG_RING shutdown broadcast skipped in restricted env"
        )
        return

    for i in range(num_shards):
        assert_equal(ctxs[i].err_msg, "")
        assert_true(ctxs[i].saw_shutdown_msg)
        assert_true(ctxs[i].wake_elapsed_ns < UInt64(1_000_000_000))
        assert_true(ctxs[i].clean_shutdown)
        assert_true(ctxs[i].pools_freed)
        assert_equal(ctxs[i].remaining_in_flight, 0)

    print(
        "[PASS] real-kernel SO_REUSEPORT + MSG_RING shutdown broadcast drained",
        num_shards,
        "shards cleanly",
    )


def main() raises:
    test_reuseport_listeners()
    test_sim_multi_shard_startup_and_shutdown_coordinator()
    test_kernel_reuseport_and_msg_ring_shutdown_broadcast()
