from std.memory import OpaquePointer, Pointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    CrossShardMsg,
    Event,
    OpKind,
    OpTable,
    ProvidedBufRing,
    Shard,
    ShardRingDirectory,
    SimBackend,
    TokenCodec,
    UringBackend,
)
from src.sys import StartupBarrier, thread_join, thread_spawn
from src.sys.liburing import shim_monotonic_ns, shim_sleep_ms


def _contains(haystack: String, needle: String) -> Bool:
    return Bool(haystack.find(needle))


def _is_restricted_uring_error(msg: String) -> Bool:
    return (
        _contains(msg, "kernel >= 6.1")
        or _contains(msg, "EPERM")
        or _contains(msg, "ENOMEM")
    )


def _on_sim_msg(msg: CrossShardMsg):
    _ = msg.tag


def test_shard_ring_directory() raises:
    var dir = ShardRingDirectory(3)
    assert_equal(dir.num_shards(), 3)
    assert_false(dir.is_frozen())

    dir.publish_ring_fd(0, Int32(10))
    dir.publish_ring_fd(1, Int32(11))
    dir.publish_ring_fd(2, Int32(12))
    dir.freeze()
    assert_true(dir.is_frozen())

    assert_equal(dir.ring_fd(0), Int32(10))
    assert_equal(dir.ring_fd(1), Int32(11))
    assert_equal(dir.ring_fd(2), Int32(12))

    var span = dir.ring_fds_span()
    assert_equal(len(span), 3)
    assert_equal(span[1], Int32(11))

    var raised_frozen = False
    try:
        dir.publish_ring_fd(0, Int32(99))
    except:
        raised_frozen = True
    assert_true(raised_frozen)
    print("[PASS] ShardRingDirectory publish, freeze, and read-only lookup")


def test_process_cqe_bypasses_op_table() raises:
    var ops = OpTable(2)
    var buf_ring = ProvidedBufRing(entries=4, chunk_size=64, bgid=0)
    var ud = TokenCodec.encode(TokenCodec.MSG, UInt32(5), UInt32(1234))

    var ev_opt = UringBackend.process_cqe(
        ops, buf_ring, ud, Int32(256), UInt32(0)
    )
    assert_true(Bool(ev_opt))
    var ev = ev_opt.take()
    assert_equal(ev.op_kind, OpKind.MSG_RING)
    assert_equal(ev.res, Int32(256))
    assert_equal(ev.token.raw, ud)
    assert_equal(ops.active_count(), 0)
    assert_equal(ops.in_flight_count(), 0)

    var msg = CrossShardMsg.from_event(ev)
    assert_equal(msg.src_shard_or_gen, UInt32(5))
    assert_equal(msg.tag, UInt32(1234))
    assert_equal(msg.payload_len, UInt32(256))
    print("[PASS] UringBackend.process_cqe bypasses OpTable for TokenCodec.MSG")


def test_sim_shard_cross_shard_channel() raises:
    var dir = ShardRingDirectory(2)
    dir.publish_ring_fd(0, Int32(100))
    dir.publish_ring_fd(1, Int32(101))
    dir.freeze()

    var s0 = Shard[SimBackend](num_buffers=4, buffer_size=256, op_capacity=8)
    s0.set_shard_id(0)
    s0.set_ring_directory(
        Pointer(to=dir).unsafe_mut_cast[False]().unsafe_origin_cast[ImmAnyOrigin]()
    )
    s0.set_msg_handler(_on_sim_msg)

    # Sender side: send_msg targets shard 1 via directory
    var send_tok = s0.send_msg(1, UInt32(512), UInt32(42))
    assert_true(send_tok.raw != 0)

    # Receiver side: inject MSG CQE onto s0's SimBackend
    s0.backend.inject_msg(payload_len=UInt32(2048), gen_or_src_shard=UInt32(1), tag=UInt32(99))
    var stats = s0.tick()
    assert_equal(stats.completions_dispatched, 2)

    var inbox = s0.drain_inbox()
    assert_equal(len(inbox), 1)
    assert_equal(inbox[0].src_shard_or_gen, UInt32(1))
    assert_equal(inbox[0].tag, UInt32(99))
    assert_equal(inbox[0].payload_len, UInt32(2048))
    assert_equal(s0.inbox_count(), 0)
    assert_equal(s0.backend.in_flight_count(), 0)

    var report = s0.shutdown()
    assert_true(report.completed_cleanly)
    s0^.close()
    print("[PASS] Shard[SimBackend] cross-shard send_msg and inbox handler")


def test_reserved_system_msg_tags_rejected() raises:
    var dir = ShardRingDirectory(2)
    dir.publish_ring_fd(0, Int32(10))
    dir.publish_ring_fd(1, Int32(11))
    dir.freeze()

    var s0 = Shard[SimBackend].sim(num_buffers=4, buffer_size=256, op_capacity=8)
    s0.set_shard_id(0)
    s0.set_ring_directory(
        Pointer(to=dir)
        .unsafe_mut_cast[False]()
        .unsafe_origin_cast[ImmAnyOrigin]()
    )

    # Just below reserved range must succeed
    var ok_tok = s0.send_msg(1, UInt32(0), UInt32(0xFFFF_FFEF))
    assert_true(ok_tok.raw != 0)

    # Reserved range 0xFFFF_FFF0..0xFFFF_FFFF must be rejected for user send_msg / send_msg_fd
    var reserved_tags = [
        UInt32(0xFFFF_FFF0),
        UInt32(0xFFFF_FFFE),
        UInt32(0xFFFF_FFFF),
    ]
    for i in range(len(reserved_tags)):
        var tag = reserved_tags[i]
        var rejected_msg = False
        try:
            _ = s0.send_msg(1, UInt32(0), tag)
        except:
            rejected_msg = True
        assert_true(rejected_msg)

        var rejected_fd = False
        try:
            _ = s0.send_msg_fd(Int32(11), UInt32(0), tag)
        except:
            rejected_fd = True
        assert_true(rejected_fd)

    _ = s0.tick()
    var report = s0.shutdown()
    assert_true(report.completed_cleanly)
    s0^.close()
    print("[PASS] Shard.send_msg / send_msg_fd reject reserved system tags")


struct KernelTestCtx(Copyable, Movable):
    var dir_addr: Int
    var barrier_addr: Int
    var receiver_init_ok: Bool
    var receiver_skipped: Bool
    var receiver_err: String
    var wake_elapsed_ns: UInt64
    var received_count: Int
    var received_src: UInt32
    var received_tag: UInt32
    var received_len: UInt32
    var receiver_in_flight_after: Int
    var receiver_clean_shutdown: Bool

    def __init__(out self, dir_addr: Int, barrier_addr: Int):
        self.dir_addr = dir_addr
        self.barrier_addr = barrier_addr
        self.receiver_init_ok = False
        self.receiver_skipped = False
        self.receiver_err = ""
        self.wake_elapsed_ns = 0
        self.received_count = 0
        self.received_src = 0
        self.received_tag = 0
        self.received_len = 0
        self.receiver_in_flight_after = -1
        self.receiver_clean_shutdown = False


def _on_kernel_rx_msg(msg: CrossShardMsg):
    _ = msg.tag


def _receiver_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[KernelTestCtx, MutAnyOrigin](unsafe_from_address=Int(arg))
    var dir_ptr = Pointer[ShardRingDirectory, MutAnyOrigin](
        unsafe_from_address=ctx[].dir_addr
    )
    var barrier_ptr = Pointer[StartupBarrier, MutAnyOrigin](
        unsafe_from_address=ctx[].barrier_addr
    )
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
        shard.set_shard_id(0)
        shard.set_msg_handler(_on_kernel_rx_msg)
        var rx_fd = shard.ring_fd()
        dir_ptr[].publish_ring_fd(0, rx_fd)
        ctx[].receiver_init_ok = True

        # Wait at startup barrier before event loop begins
        var is_serial = barrier_ptr[].wait()
        if is_serial:
            dir_ptr[].freeze()

        shard.set_ring_directory(
            dir_ptr.unsafe_mut_cast[False]().unsafe_origin_cast[ImmAnyOrigin]()
        )

        # Schedule a 5s timer so Shard.tick() enters io_uring_submit_and_wait_timeout(5s)
        # under IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN.
        _ = shard.schedule_timer_after(UInt64(5_000_000_000))
        var t0 = shim_monotonic_ns()
        _ = shard.tick()
        ctx[].wake_elapsed_ns = shim_monotonic_ns() - t0

        var inbox = shard.drain_inbox()
        ctx[].received_count = len(inbox)
        if len(inbox) > 0:
            ctx[].received_src = inbox[0].src_shard_or_gen
            ctx[].received_tag = inbox[0].tag
            ctx[].received_len = inbox[0].payload_len
        ctx[].receiver_in_flight_after = shard.backend.in_flight_count()

        var report = shard.shutdown(UInt64(200_000_000))
        ctx[].receiver_clean_shutdown = report.completed_cleanly
        shard^.close()
    except err:
        var msg = String(err)
        if _is_restricted_uring_error(msg):
            ctx[].receiver_skipped = True
            try:
                _ = barrier_ptr[].wait()
            except:
                pass
        else:
            ctx[].receiver_err = msg
            try:
                _ = barrier_ptr[].wait()
            except:
                pass
    return arg


def test_real_kernel_msg_ring_defer_taskrun() raises:
    var dir = ShardRingDirectory(2)
    var barrier = StartupBarrier(2)
    var ctx = KernelTestCtx(Int(Pointer(to=dir)), Int(Pointer(to=barrier)))

    var tid = thread_spawn(
        _receiver_worker,
        OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(Pointer(to=ctx))),
    )

    var sender_skipped = False
    try:
        var ub_tx = UringBackend(
            sq_entries=16,
            op_capacity=16,
            num_leases=4,
            lease_size=4096,
            num_recv_chunks=8,
            recv_chunk_size=4096,
        )
        var shard_tx = Shard[UringBackend](
            ub_tx^, num_buffers=4, buffer_size=4096
        )
        shard_tx.set_shard_id(1)
        dir.publish_ring_fd(1, shard_tx.ring_fd())

        var is_serial = barrier.wait()
        if is_serial:
            dir.freeze()

        shard_tx.set_ring_directory(
            Pointer(to=dir)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )

        if ctx.receiver_init_ok:
            # Give receiver 30ms to enter io_uring_submit_and_wait_timeout (DEFER_TASKRUN)
            shim_sleep_ms(30)
            _ = shard_tx.send_msg(
                target_shard_id=0,
                payload_len=UInt32(4096),
                tag=UInt32(777),
            )
            # Submit and reap sender CQE
            _ = shard_tx.tick()

        var tx_report = shard_tx.shutdown(UInt64(200_000_000))
        assert_true(tx_report.completed_cleanly)
        shard_tx^.close()
    except err:
        var msg = String(err)
        if _is_restricted_uring_error(msg):
            sender_skipped = True
            _ = barrier.wait()
        else:
            _ = thread_join(tid)
            raise err^

    _ = thread_join(tid)
    # Keep dir and barrier alive until worker thread has joined.
    _ = dir.is_frozen()
    _ = barrier._ptr

    if sender_skipped or ctx.receiver_skipped:
        print(
            "[PASS] real-kernel MSG_RING + DEFER_TASKRUN skipped in restricted env"
        )
        return

    assert_equal(ctx.receiver_err, "")
    assert_true(ctx.receiver_init_ok)
    assert_true(ctx.wake_elapsed_ns < UInt64(1_000_000_000))
    assert_equal(ctx.received_count, 1)
    assert_equal(ctx.received_src, UInt32(1))
    assert_equal(ctx.received_tag, UInt32(777))
    assert_equal(ctx.received_len, UInt32(4096))
    assert_equal(ctx.receiver_in_flight_after, 0)
    assert_true(ctx.receiver_clean_shutdown)
    print(
        "[PASS] real-kernel IORING_OP_MSG_RING woke DEFER_TASKRUN shard in",
        Float64(ctx.wake_elapsed_ns) / 1e6,
        "ms without eventfd",
    )


def main() raises:
    test_shard_ring_directory()
    test_process_cqe_bypasses_op_table()
    test_sim_shard_cross_shard_channel()
    test_reserved_system_msg_tags_rejected()
    test_real_kernel_msg_ring_defer_taskrun()