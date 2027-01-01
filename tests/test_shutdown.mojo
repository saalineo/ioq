from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Event,
    Lease,
    OpToken,
    RecvBufState,
    RecvChunk,
    Shard,
    ShutdownReport,
    SimBackend,
)


def _on_op_event(event: Event):
    _ = event.token


def test_shutdown_rejects_new_submissions() raises:
    var shard = Shard[SimBackend].sim(num_buffers=4, buffer_size=64, op_capacity=16, seed=101)

    var report = shard.shutdown(timeout_ns=UInt64(100))
    assert_true(report.completed_cleanly)
    assert_true(shard.is_shutting_down())
    assert_true(shard.backend.is_shutting_down())
    assert_true(shard.pools_freed())

    # Attempting to acquire a lease after shutdown must raise.
    var acquire_rejected = False
    try:
        var extra = shard.acquire_lease()
        shard.return_lease(extra^)
    except:
        acquire_rejected = True
    assert_true(acquire_rejected)

    # Attempting to submit_send or submit_read while shutting_down must raise
    # (and consume the linear Lease cleanly).
    var shard_send = Shard[SimBackend].sim(num_buffers=4, buffer_size=64, op_capacity=16, seed=101)
    var lease = shard_send.acquire_lease()
    shard_send.shutting_down = True
    var send_rejected = False
    try:
        _ = shard_send.submit_send(Int32(4), lease^, UInt32(8))
    except:
        send_rejected = True
    assert_true(send_rejected)

    var shard2 = Shard[SimBackend].sim(num_buffers=4, buffer_size=64, op_capacity=16, seed=102)
    var lease2 = shard2.acquire_lease()
    shard2.shutting_down = True
    var read_rejected = False
    try:
        _ = shard2.submit_read(Int32(5), lease2^, UInt32(8), UInt64(0))
    except:
        read_rejected = True
    assert_true(read_rejected)

    shard^.close()
    shard_send^.close()
    shard2^.close()


def test_shutdown_sq_full_retries_and_clean_cleanup() raises:
    var sim = SimBackend(
        capacity=32,
        num_leases=8,
        lease_size=64,
        num_recv_chunks=8,
        recv_chunk_size=64,
        seed=0xCAFE_1234,
        max_delay=4,
        cancel_all_sq_full_retries=3,
    )
    sim.track_fd(Int32(40))
    sim.track_fd(Int32(41))
    var shard = Shard(sim^, num_buffers=8, buffer_size=64)

    # 1) Create a Completed slot (with an unclaimed Lease) before shutdown.
    var l_done = shard.acquire_lease()
    var tok_done = shard.submit_send(Int32(40), l_done^, UInt32(16), task_id=1)
    while not shard.backend.is_op_completed(tok_done):
        _ = shard.tick()

    # 2) Submit additional in-flight ops of mixed kinds.
    var l1 = shard.acquire_lease()
    var tok_send = shard.submit_send(Int32(40), l1^, UInt32(32), task_id=2)
    shard.register_op_handler(tok_send, _on_op_event)

    var l2 = shard.acquire_lease()
    _ = shard.submit_read(Int32(41), l2^, UInt32(32), UInt64(0), task_id=3)
    _ = shard.backend.accept(Int32(3))
    _ = shard.backend.sync(Int32(40))

    # 3) Create a Taken RecvChunk right before shutdown.
    var evs = List[Event]()
    var chunk_idx = -1
    for attempt in range(16):
        var rtok = shard.backend.receive_stream(Int32(50 + attempt))
        evs.clear()
        _ = shard.backend.wait(evs, UInt64(100), 16)
        for i in range(len(evs)):
            if Bool(evs[i].buf_id):
                chunk_idx = i
                break
        if chunk_idx >= 0:
            break
        _ = shard.backend.cancel(rtok)
        _ = shard.tick()
    assert_true(chunk_idx >= 0)
    var taken_chunk = shard.take_chunk(evs[chunk_idx])
    var taken_buf_id = taken_chunk.index
    var was_taken = shard.backend.recv_state(taken_buf_id) == RecvBufState.Taken

    var in_flight_before = shard.backend.in_flight_count()
    var completed_before = shard.backend.completed_count()
    var open_fds_before = shard.backend.open_fd_count()

    # Execute 5-step shutdown with generous deadline, ensuring linear taken_chunk
    # is consumed even if shutdown raises.
    var report: ShutdownReport
    try:
        report = shard.shutdown(timeout_ns=UInt64(10_000))
    except err:
        _ = taken_chunk^.into_index()
        raise err^
    _ = taken_chunk^.into_index()

    assert_true(was_taken)
    assert_true(in_flight_before > 0)
    assert_true(completed_before >= 1)
    assert_true(open_fds_before >= 2)
    assert_true(report.completed_cleanly)
    assert_equal(report.cancel_all_retries, 3)
    assert_equal(shard.backend.cancel_all_sq_full_count(), 3)
    assert_equal(report.remaining_in_flight, 0)
    assert_equal(shard.backend.in_flight_count(), 0)
    assert_equal(shard.backend.active_ops(), 0)
    assert_true(report.discarded_completed >= 1)
    assert_true(report.reclaimed_chunks >= 1)
    assert_true(report.closed_fds >= 2)
    assert_equal(shard.backend.open_fd_count(), 0)
    assert_true(report.pools_freed)
    assert_true(shard.pools_freed())
    assert_true(shard.backend.pools_freed())
    assert_equal(len(report.stuck_tokens), 0)
    assert_equal(len(report.stuck_fds), 0)

    shard^.close()


def test_shutdown_deadline_exceeded_skips_free() raises:
    # Configure large max_delay and no SQ-full retries so ops stay in-flight past deadline.
    var sim = SimBackend(
        capacity=16,
        num_leases=4,
        lease_size=64,
        num_recv_chunks=4,
        recv_chunk_size=64,
        seed=0xDEAD_BEEF,
        max_delay=500,
        cancel_all_sq_full_retries=0,
    )
    sim.track_fd(Int32(77))
    var shard = Shard(sim^, num_buffers=4, buffer_size=64)

    # Stage an active lease with recognizable bytes that must remain untouched.
    var lease = shard.acquire_lease()
    var l_slot = Int(lease.index)
    var span = shard.lease_bytes(lease)
    span[0] = 0xDE
    span[1] = 0xAD
    span[2] = 0xBE
    span[3] = 0xEF

    # Submit a slow read (delay >= 1, up to 500) and a slow send; with timeout_ns=0,
    # deadline == start_ns so the wait loop exits immediately with ops still in flight.
    var tok_read = shard.submit_read(Int32(77), lease^, UInt32(16), UInt64(0))
    var l2 = shard.acquire_lease()
    var tok_send = shard.submit_send(Int32(77), l2^, UInt32(16))

    assert_equal(shard.backend.in_flight_count(), 2)
    assert_equal(shard._leases.in_use_count(), 2)

    var report = shard.shutdown(timeout_ns=UInt64(0))

    assert_false(report.completed_cleanly)
    assert_true(report.remaining_in_flight > 0)
    assert_equal(len(report.stuck_tokens), 2)
    assert_true(
        (report.stuck_tokens[0] == tok_read and report.stuck_tokens[1] == tok_send)
        or (report.stuck_tokens[0] == tok_send and report.stuck_tokens[1] == tok_read)
    )
    assert_equal(len(report.stuck_fds), 1)
    assert_equal(report.stuck_fds[0], Int32(77))
    assert_equal(report.discarded_completed, 0)
    assert_equal(report.reclaimed_chunks, 0)
    assert_equal(report.closed_fds, 0)
    assert_false(report.pools_freed)
    assert_false(shard.pools_freed())
    assert_false(shard.backend.pools_freed())
    assert_equal(shard.backend.open_fd_count(), 1)
    # Active buffers in Shard's LeasePool were not freed or touched.
    assert_equal(shard._leases.in_use_count(), 2)
    assert_true(shard._leases.is_in_use(l_slot))
    var base = l_slot * shard._leases.lease_size()
    assert_equal(shard._leases._storage[base], UInt8(0xDE))
    assert_equal(shard._leases._storage[base + 1], UInt8(0xAD))
    assert_equal(shard._leases._storage[base + 2], UInt8(0xBE))
    assert_equal(shard._leases._storage[base + 3], UInt8(0xEF))

    shard^.close()


def main() raises:
    test_shutdown_rejects_new_submissions()
    print("[PASS] Shard/SimBackend shutdown rejects new submissions")
    test_shutdown_sq_full_retries_and_clean_cleanup()
    print("[PASS] 5-step shutdown SQ-full retries, discard, reclaim, close fds, free pools")
    test_shutdown_deadline_exceeded_skips_free()
    print("[PASS] Shutdown deadline exceeded skips unmap/free without touching active buffers")
