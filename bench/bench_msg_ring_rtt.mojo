from std.memory import OpaquePointer, Pointer
from std.sys import argv
from src.ioq import (
    MultiShardCoordinator,
    Shard,
    UringBackend,
)
from src.sys import thread_join, thread_spawn_pinned
from src.sys.liburing import shim_monotonic_ns


def _parse_int_arg(idx: Int, default_val: Int) -> Int:
    var args = argv()
    if len(args) <= idx:
        return default_val
    try:
        return Int(args[idx])
    except:
        return default_val


def _contains(haystack: String, needle: String) -> Bool:
    return Bool(haystack.find(needle))


def _is_restricted_uring_error(msg: String) -> Bool:
    return (
        _contains(msg, "kernel >= 6.1")
        or _contains(msg, "EPERM")
        or _contains(msg, "ENOMEM")
    )


def _sort_u64(mut arr: List[UInt64]):
    # Shell sort: O(N log^2 N), zero recursion, clean for 10k-100k samples.
    var n = len(arr)
    var gap = n // 2
    while gap > 0:
        for i in range(gap, n):
            var tmp = arr[i]
            var j = i
            while j >= gap and arr[j - gap] > tmp:
                arr[j] = arr[j - gap]
                j -= gap
            arr[j] = tmp
        gap //= 2


struct RttCtx(Copyable, Movable):
    var coord_addr: Int
    var shard_id: Int
    var warmup: Int
    var iters: Int
    var skipped: Bool
    var clean_shutdown: Bool
    var err_msg: String
    var rtts: List[UInt64]

    def __init__(out self, coord_addr: Int, shard_id: Int, warmup: Int, iters: Int):
        self.coord_addr = coord_addr
        self.shard_id = shard_id
        self.warmup = warmup
        self.iters = iters
        self.skipped = False
        self.clean_shutdown = False
        self.err_msg = ""
        self.rtts = List[UInt64](capacity=iters if shard_id == 0 else 0)


def _ping_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[RttCtx, MutAnyOrigin](unsafe_from_address=Int(arg))
    var coord = Pointer[MultiShardCoordinator, MutAnyOrigin](
        unsafe_from_address=ctx[].coord_addr
    )
    try:
        var ub = UringBackend(
            sq_entries=32,
            op_capacity=32,
            num_leases=4,
            lease_size=4096,
            num_recv_chunks=8,
            recv_chunk_size=4096,
        )
        var shard = Shard[UringBackend](ub^, num_buffers=4, buffer_size=4096)
        shard.set_shard_id(0)
        coord[].publish_ring_fd(0, shard.ring_fd())
        _ = coord[].wait_startup_barrier()
        shard.set_ring_directory(coord[].ring_directory_ptr())

        var total = ctx[].warmup + ctx[].iters
        for i in range(total):
            var t0 = shim_monotonic_ns()
            _ = shard.send_msg(
                target_shard_id=1,
                payload_len=UInt32(0),
                tag=UInt32(i),
            )
            var got_pong = False
            while not got_pong:
                _ = shard.tick()
                var inbox = shard.drain_inbox()
                for j in range(len(inbox)):
                    if inbox[j].tag == UInt32(i):
                        got_pong = True
            var dt = shim_monotonic_ns() - t0
            if i >= ctx[].warmup:
                ctx[].rtts.append(dt)

        coord[].broadcast_shutdown_from_shard(shard)
        _ = shard.tick()
        var report = shard.shutdown(UInt64(200_000_000))
        ctx[].clean_shutdown = report.completed_cleanly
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


def _pong_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[RttCtx, MutAnyOrigin](unsafe_from_address=Int(arg))
    var coord = Pointer[MultiShardCoordinator, MutAnyOrigin](
        unsafe_from_address=ctx[].coord_addr
    )
    try:
        var ub = UringBackend(
            sq_entries=32,
            op_capacity=32,
            num_leases=4,
            lease_size=4096,
            num_recv_chunks=8,
            recv_chunk_size=4096,
        )
        var shard = Shard[UringBackend](ub^, num_buffers=4, buffer_size=4096)
        shard.set_shard_id(1)
        coord[].publish_ring_fd(1, shard.ring_fd())
        _ = coord[].wait_startup_barrier()
        shard.set_ring_directory(coord[].ring_directory_ptr())

        var done = False
        while not done and not coord[].is_shutdown_requested():
            _ = shard.tick()
            var inbox = shard.drain_inbox()
            for j in range(len(inbox)):
                if MultiShardCoordinator.is_shutdown_msg(inbox[j]):
                    done = True
                    break
                _ = shard.send_msg(
                    target_shard_id=0,
                    payload_len=UInt32(0),
                    tag=inbox[j].tag,
                )

        var report = shard.shutdown(UInt64(200_000_000))
        ctx[].clean_shutdown = report.completed_cleanly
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


def main() raises:
    var warmup = _parse_int_arg(1, 1000)
    var iters = _parse_int_arg(2, 10000)
    var core0 = _parse_int_arg(3, 0)
    var core1 = _parse_int_arg(4, 1)

    var coord = MultiShardCoordinator(2, include_main_in_barrier=False)
    var ctx0 = RttCtx(Int(Pointer(to=coord)), 0, warmup, iters)
    var ctx1 = RttCtx(Int(Pointer(to=coord)), 1, warmup, iters)

    var tid1 = thread_spawn_pinned(
        _pong_worker,
        OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(Pointer(to=ctx1))),
        core1,
    )
    var tid0 = thread_spawn_pinned(
        _ping_worker,
        OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(Pointer(to=ctx0))),
        core0,
    )

    _ = thread_join(tid0)
    _ = thread_join(tid1)
    # Keep coord alive until both worker threads have joined.
    _ = coord.num_shards

    if ctx0.skipped or ctx1.skipped:
        print("[SKIP] bench_msg_ring_rtt: io_uring restricted in current environment")
        return

    if ctx0.err_msg != "":
        raise Error("ping worker failed: " + ctx0.err_msg)
    if ctx1.err_msg != "":
        raise Error("pong worker failed: " + ctx1.err_msg)

    _sort_u64(ctx0.rtts)
    var n = len(ctx0.rtts)
    var sum_ns: UInt64 = 0
    for i in range(n):
        sum_ns += ctx0.rtts[i]

    var p50_us = Float64(ctx0.rtts[(n - 1) * 50 // 100]) / 1000.0
    var p99_us = Float64(ctx0.rtts[(n - 1) * 99 // 100]) / 1000.0
    var p999_us = Float64(ctx0.rtts[(n - 1) * 999 // 1000]) / 1000.0
    var min_us = Float64(ctx0.rtts[0]) / 1000.0
    var max_us = Float64(ctx0.rtts[n - 1]) / 1000.0
    var mean_us = (Float64(sum_ns) / Float64(n)) / 1000.0

    print(
        "msg_ring_rtt cores="
        + String(core0)
        + ","
        + String(core1)
        + " iters="
        + String(n)
        + " min="
        + String(min_us)
        + " us mean="
        + String(mean_us)
        + " us p50="
        + String(p50_us)
        + " us p99="
        + String(p99_us)
        + " us p99.9="
        + String(p999_us)
        + " us max="
        + String(max_us)
        + " us clean="
        + String(ctx0.clean_shutdown and ctx1.clean_shutdown)
    )
