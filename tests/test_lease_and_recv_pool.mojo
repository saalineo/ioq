from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Event,
    F_BUFFER,
    F_MORE,
    Lease,
    LeasePool,
    OpKind,
    OpTable,
    OpToken,
    RecvBufEntry,
    RecvBufState,
    RecvChunk,
    RecvRingTracker,
)


def _consume_lease_to_idx(var lease: Lease) -> UInt16:
    return lease^.into_index()


def _take_opt_lease(var opt: Optional[Lease]) -> Lease:
    return opt^._unsafe_take_element()


def _run_lease_pool_roundtrip() -> (
    Tuple[
        Int,
        Int,
        Int,
        Int,
        Bool,
        Bool,
        UInt16,
        UInt16,
        UInt16,
        UInt16,
        Int,
        Int,
        Bool,
        UInt8,
        UInt8,
        UInt8,
        UInt8,
        Bool,
        UInt32,
        Int,
        Int,
        UInt16,
        UInt32,
        Bool,
        Int,
        Int,
    ]
):
    var pool = LeasePool(num_leases=4, lease_size=64)
    var cap = pool.capacity()
    var lsize = pool.lease_size()
    var avail0 = pool.available()
    var in_use0 = pool.in_use_count()

    var l0_opt = pool.acquire()
    var ok0 = Bool(l0_opt)
    var l0 = _take_opt_lease(l0_opt^)
    var idx0 = l0.index
    var in_use_0_after = pool.is_in_use(0)
    var in_use_1_before = pool.is_in_use(1)

    var l1 = _take_opt_lease(pool.acquire())
    var l2 = _take_opt_lease(pool.acquire())
    var l3 = _take_opt_lease(pool.acquire())
    var idx1 = l1.index
    var idx2 = l2.index
    var idx3 = l3.index
    var avail_exhausted = pool.available()
    var in_use_exhausted = pool.in_use_count()

    var empty = pool.acquire()
    var empty_is_some = Bool(empty^.map(_consume_lease_to_idx))

    # Write distinct patterns into slot 0 and slot 1 spans
    var s0 = pool.lease_bytes(l0)
    var s1 = pool.lease_bytes(l1)
    s0[0] = 0xA0
    s0[63] = 0xAF
    s1[0] = 0xB0
    s1[63] = 0xBF
    var b0_start = s0[0]
    var b0_end = s0[63]
    var b1_start = s1[0]
    var b1_end = s1[63]

    # Release slot 1 and verify bitset + generation bump
    pool.release(l1^)
    var in_use_1_after_release = pool.is_in_use(1)
    var gen1_after_release = pool.generation(1)
    var avail_after_release = pool.available()
    var in_use_after_release = pool.in_use_count()

    # Re-acquire slot 1
    var l1_re = _take_opt_lease(pool.acquire())
    var idx1_re = l1_re.index
    var gen1_re = l1_re.generation
    var in_use_1_re = pool.is_in_use(1)

    # Release all remaining leases
    pool.release(l0^)
    pool.release(l1_re^)
    pool.release(l2^)
    pool.release(l3^)
    var avail_final = pool.available()
    var in_use_final = pool.in_use_count()
    pool^.close()

    return (
        cap,
        lsize,
        avail0,
        in_use0,
        ok0 and in_use_0_after,
        in_use_1_before,
        idx0,
        idx1,
        idx2,
        idx3,
        avail_exhausted,
        in_use_exhausted,
        empty_is_some,
        b0_start,
        b0_end,
        b1_start,
        b1_end,
        in_use_1_after_release,
        gen1_after_release,
        avail_after_release,
        in_use_after_release,
        idx1_re,
        gen1_re,
        in_use_1_re,
        avail_final,
        in_use_final,
    )


def test_lease_pool_acquire_span_and_release() raises:
    var r = _run_lease_pool_roundtrip()
    assert_equal(r[0], 4)
    assert_equal(r[1], 64)
    assert_equal(r[2], 4)
    assert_equal(r[3], 0)
    assert_true(r[4])
    assert_false(r[5])
    assert_equal(r[6], UInt16(0))
    assert_equal(r[7], UInt16(1))
    assert_equal(r[8], UInt16(2))
    assert_equal(r[9], UInt16(3))
    assert_equal(r[10], 0)
    assert_equal(r[11], 4)
    assert_false(r[12])
    assert_equal(r[13], UInt8(0xA0))
    assert_equal(r[14], UInt8(0xAF))
    assert_equal(r[15], UInt8(0xB0))
    assert_equal(r[16], UInt8(0xBF))
    assert_false(r[17])
    assert_equal(r[18], UInt32(1))
    assert_equal(r[19], 1)
    assert_equal(r[20], 3)
    assert_equal(r[21], UInt16(1))
    assert_equal(r[22], UInt32(1))
    assert_true(r[23])
    assert_equal(r[24], 4)
    assert_equal(r[25], 0)


def test_recv_ring_tracker_happy_path_and_return() raises:
    var tracker = RecvRingTracker(num_chunks=4)
    assert_equal(tracker.num_chunks(), 4)
    assert_equal(tracker.count_in_state(RecvBufState.Idle), 4)
    assert_equal(tracker.pending_ring_return_count(), 0)

    # Kernel delivers chunk id=2 on an Event
    var ev = Event(OpToken(10), Int32(512), op_kind=OpKind.RECV_MULTISHOT)
    tracker.on_kernel_deliver(UInt16(2), ev)
    assert_true(tracker.state(UInt16(2)) == RecvBufState.Pending)
    assert_equal(tracker.generation(UInt16(2)), UInt32(1))
    assert_true(Bool(ev.buf_id))
    assert_equal(ev.buf_id.unsafe_value(), UInt16(2))
    assert_equal(ev.chunk_generation, UInt32(1))
    assert_equal(tracker.count_in_state(RecvBufState.Pending), 1)

    # User claims chunk -> Pending -> Taken, then returns -> Taken -> Idle
    var chunk = tracker.take_chunk(ev)
    var c_idx = chunk.index
    var c_len = chunk.length
    var c_gen = chunk.generation
    var state_while_taken = tracker.state(UInt16(2))
    var count_taken = tracker.count_in_state(RecvBufState.Taken)
    tracker.return_chunk(chunk^)

    assert_equal(c_idx, UInt16(2))
    assert_equal(c_len, 512)
    assert_equal(c_gen, UInt32(1))
    assert_true(state_while_taken == RecvBufState.Taken)
    assert_equal(count_taken, 1)
    assert_true(tracker.state(UInt16(2)) == RecvBufState.Idle)
    assert_equal(tracker.generation(UInt16(2)), UInt32(1))
    assert_equal(tracker.pending_ring_return_count(), 1)

    var returns = tracker.drain_ring_returns()
    assert_equal(len(returns), 1)
    assert_equal(returns[0], UInt16(2))
    assert_equal(tracker.pending_ring_return_count(), 0)

    # Second delivery on same id=2 bumps generation to 2
    var ev2 = tracker.deliver_event(UInt16(2), OpToken(11), Int32(128))
    var ev2_gen = ev2.chunk_generation
    var chunk2 = tracker.take_chunk(ev2)
    tracker.return_chunk(chunk2^)
    _ = tracker.drain_ring_returns()
    assert_equal(ev2_gen, UInt32(2))

    tracker^.close()


def test_recv_ring_tracker_reclaim_untaken() raises:
    var tracker = RecvRingTracker(num_chunks=4)

    var ev0 = tracker.deliver_event(UInt16(0), OpToken(1), Int32(64))
    var ev1 = tracker.deliver_event(UInt16(1), OpToken(2), Int32(128))
    var ev3 = tracker.deliver_event(UInt16(3), OpToken(3), Int32(256))

    # User takes only chunk 1, leaves chunks 0 and 3 untaken
    var c1 = tracker.take_chunk(ev1)
    var s0_before = tracker.state(UInt16(0))
    var s1_before = tracker.state(UInt16(1))
    var s2_before = tracker.state(UInt16(2))
    var s3_before = tracker.state(UInt16(3))

    # Start of wait(): reclaim_untaken moves Pending -> Idle, bumps gen, queues ring return
    var reclaimed = tracker.reclaim_untaken()
    var s0_after = tracker.state(UInt16(0))
    var g0_after = tracker.generation(UInt16(0))
    var s1_after = tracker.state(UInt16(1))
    var g1_after = tracker.generation(UInt16(1))
    var s2_after = tracker.state(UInt16(2))
    var g2_after = tracker.generation(UInt16(2))
    var s3_after = tracker.state(UInt16(3))
    var g3_after = tracker.generation(UInt16(3))
    var returns = tracker.drain_ring_returns()

    # Re-deliver chunk 0 (now Idle again, takes gen=3) and return both chunks
    var ev0_new = tracker.deliver_event(UInt16(0), OpToken(4), Int32(32))
    var g0_new = ev0_new.chunk_generation
    var c0 = tracker.take_chunk(ev0_new)
    tracker.return_chunk(c0^)
    tracker.return_chunk(c1^)
    var final_returns = tracker.drain_ring_returns()
    tracker^.close()

    assert_true(s0_before == RecvBufState.Pending)
    assert_true(s1_before == RecvBufState.Taken)
    assert_true(s2_before == RecvBufState.Idle)
    assert_true(s3_before == RecvBufState.Pending)

    assert_equal(reclaimed, 2)
    assert_true(s0_after == RecvBufState.Idle)
    assert_equal(g0_after, UInt32(2))
    assert_true(s1_after == RecvBufState.Taken)
    assert_equal(g1_after, UInt32(1))
    assert_true(s2_after == RecvBufState.Idle)
    assert_equal(g2_after, UInt32(0))
    assert_true(s3_after == RecvBufState.Idle)
    assert_equal(g3_after, UInt32(2))

    # Old events now have stale chunk_generation (1 != 2)
    assert_true(ev0.chunk_generation != g0_after)
    assert_true(ev3.chunk_generation != g3_after)

    assert_equal(len(returns), 2)
    assert_equal(returns[0], UInt16(0))
    assert_equal(returns[1], UInt16(3))
    assert_equal(g0_new, UInt32(3))
    assert_equal(len(final_returns), 2)


def _run_op_table_integration() -> (
    Tuple[
        Bool,
        Int,
        UInt16,
        UInt32,
        Int,
        Int,
        UInt16,
        Int,
        UInt32,
        Int,
        UInt16,
    ]
):
    var pool = LeasePool(num_leases=2, lease_size=32)
    var table = OpTable(4)
    var tracker = RecvRingTracker(num_chunks=4)

    # 1. LeasePool -> OpTable.allocate -> OpTable.on_completion -> take_lease -> release
    var lease = _take_opt_lease(pool.acquire())
    var span = pool.lease_bytes(lease)
    span[0] = 0x42
    var tok_write = table.allocate(
        OpKind.WRITE, lease^, lease_offset=UInt32(0), lease_length=UInt32(16)
    )
    var in_use_mid = pool.is_in_use(0)
    var ev_w = table.on_completion(tok_write.raw, 16, 0, 0)
    var ev_w_ok = Bool(ev_w)
    var reclaimed = table.take_lease(tok_write)
    var rec_idx = reclaimed.index
    pool.release(reclaimed^)
    var gen0_after = pool.generation(0)
    var avail_after = pool.available()
    var table_free_after = table.free_count()

    # 2. OpTable F_BUFFER completion -> RecvRingTracker.on_kernel_deliver -> take_chunk -> return_chunk
    var tok_recv = table.allocate(OpKind.RECV_MULTISHOT)
    var flags = F_MORE | F_BUFFER | (UInt32(3) << 16)
    var ev_r_opt = table.on_completion(tok_recv.raw, 25, 0, flags)
    var ev_r = ev_r_opt.take()
    var raw_buf_id = ev_r.buf_id.unsafe_value()
    tracker.on_kernel_deliver(raw_buf_id, ev_r)
    var chunk = tracker.take_chunk(ev_r)
    var c_idx = chunk.index
    var c_len = chunk.length
    var c_gen = chunk.generation
    tracker.return_chunk(chunk^)
    var returns = tracker.drain_ring_returns()
    var ret_len = len(returns)
    var ret_0 = returns[0]

    _ = table.on_completion(tok_recv.raw, 0, 0, 0)
    tracker^.close()
    pool^.close()

    return (
        in_use_mid and ev_w_ok,
        avail_after,
        rec_idx,
        gen0_after,
        table_free_after,
        ret_len,
        c_idx,
        c_len,
        c_gen,
        Int(raw_buf_id),
        ret_0,
    )


def test_op_table_pool_and_recv_integration() raises:
    var r = _run_op_table_integration()
    assert_true(r[0])
    assert_equal(r[1], 2)
    assert_equal(r[2], UInt16(0))
    assert_equal(r[3], UInt32(1))
    assert_equal(r[4], 4)
    assert_equal(r[5], 1)
    assert_equal(r[6], UInt16(3))
    assert_equal(r[7], 25)
    assert_equal(r[8], UInt32(1))
    assert_equal(r[9], 3)
    assert_equal(r[10], UInt16(3))


def main() raises:
    test_lease_pool_acquire_span_and_release()
    print("[PASS] LeasePool acquire, Span borrow, in_use bitset, and release")
    test_recv_ring_tracker_happy_path_and_return()
    print("[PASS] RecvRingTracker deliver -> take_chunk -> return_chunk")
    test_recv_ring_tracker_reclaim_untaken()
    print("[PASS] RecvRingTracker reclaim_untaken bumps gen and queues returns")
    test_op_table_pool_and_recv_integration()
    print("[PASS] OpTable + LeasePool + RecvRingTracker integration")
