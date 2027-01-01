from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Event,
    Lease,
    OpToken,
    RecvBufState,
    RecvChunk,
    Shard,
    SimBackend,
    TickStats,
    TimerEntry,
    TimerQueue,
)


def _on_task_cb(task_id: UInt64):
    # Used to verify callback invocation without panicking.
    _ = task_id


def _on_op_cb(event: Event):
    _ = event.token


def _on_timer_cb(timer_id: UInt64, token: OpToken):
    _ = timer_id
    _ = token


def test_timer_queue_min_heap_and_cancel() raises:
    var tq = TimerQueue()
    assert_true(tq.is_empty())
    assert_equal(tq.len(), 0)
    assert_false(Bool(tq.next_deadline_ns()))
    assert_false(Bool(tq.peek()))
    assert_false(Bool(tq.pop()))

    # Insert out of order with duplicate deadlines to verify FIFO tie-breaking.
    var id1 = tq.schedule(UInt64(50), OpToken(1))
    var id2 = tq.schedule(UInt64(10), OpToken(2))
    var id3 = tq.schedule(UInt64(30), OpToken(3))
    var id4 = tq.schedule(UInt64(10), OpToken(4))
    var id5 = tq.schedule(UInt64(20), OpToken(5), _on_timer_cb)
    var id6 = tq.schedule_after(UInt64(15), UInt64(25), OpToken(6))  # 40

    assert_equal(tq.len(), 6)
    assert_equal(tq.next_deadline_ns().unsafe_value(), UInt64(10))

    # Cancel middle and root entries.
    assert_true(tq.cancel(id3))  # 30
    assert_false(tq.cancel(id3))  # already cancelled
    assert_true(tq.cancel(id2))  # 10 (first)
    assert_equal(tq.len(), 4)
    assert_equal(tq.next_deadline_ns().unsafe_value(), UInt64(10))

    # Pop expired up to now_ns = 25 -> should pop id4 (10) and id5 (20).
    var expired = List[TimerEntry]()
    var n_exp = tq.pop_expired(UInt64(25), expired)
    assert_equal(n_exp, 2)
    assert_equal(expired[0].timer_id, id4)
    assert_equal(expired[0].deadline_ns, UInt64(10))
    assert_equal(expired[1].timer_id, id5)
    assert_equal(expired[1].deadline_ns, UInt64(20))
    expired[1].fire()

    # Remaining: id6 (40), id1 (50).
    assert_equal(tq.len(), 2)
    assert_equal(tq.next_deadline_ns().unsafe_value(), UInt64(40))
    var opt6 = tq.pop()
    var e6 = opt6.take()
    assert_equal(e6.timer_id, id6)
    var opt1 = tq.pop()
    var e1 = opt1.take()
    assert_equal(e1.timer_id, id1)
    assert_true(tq.is_empty())

    # Saturating schedule_after near UInt64.MAX.
    var id_sat = tq.schedule_after(UInt64.MAX - UInt64(5), UInt64(100), OpToken(9))
    assert_equal(tq.next_deadline_ns().unsafe_value(), UInt64.MAX)
    assert_true(tq.cancel(id_sat))


def test_shard_task_budget_and_zero_timeout() raises:
    var shard = Shard[SimBackend].sim(num_buffers=8, buffer_size=64, op_capacity=64, seed=11)

    # Queue 70 ready tasks (> TASK_BUDGET=64) and a future timer at 1000 ns.
    for i in range(70):
        shard.enqueue_task(UInt64(i + 1), _on_task_cb)
    var tid = shard.schedule_timer_task(UInt64(1000), UInt64(999))
    assert_equal(shard.ready_task_count(), 70)

    # Tick 1: drains 64 tasks, 6 remain -> timeout_ns must be 0, clock stays 0.
    var s1 = shard.tick()
    assert_equal(s1.tasks_run, 64)
    assert_equal(s1.tasks_remaining, 6)
    assert_equal(s1.wait_timeout_ns, UInt64(0))
    assert_equal(s1.timers_fired, 0)
    assert_equal(shard.now_ns(), UInt64(0))
    assert_equal(shard.ready_task_count(), 6)

    # Tick 2: drains remaining 6 tasks, 0 remain -> timeout_ns = 1000, timer fires.
    var s2 = shard.tick()
    assert_equal(s2.tasks_run, 6)
    assert_equal(s2.tasks_remaining, 0)
    assert_equal(s2.wait_timeout_ns, UInt64(1000))
    assert_equal(s2.timers_fired, 1)
    assert_equal(shard.now_ns(), UInt64(1000))
    # Timer woke task 999 into ready queue.
    assert_equal(shard.ready_task_count(), 1)
    _ = tid

    # Tick 3: runs woken task 999.
    var s3 = shard.tick()
    assert_equal(s3.tasks_run, 1)
    var ran = shard.drain_executed_tasks()
    assert_equal(len(ran), 71)
    assert_equal(ran[70], UInt64(999))

    shard^.close()


def test_shard_io_completion_and_timer_ordering() raises:
    var shard = Shard[SimBackend].sim(num_buffers=8, buffer_size=64, op_capacity=32, seed=42)

    var lease = shard.acquire_lease()
    var span = shard.lease_bytes(lease)
    span[0] = 0xAB
    span[1] = 0xCD

    # Submit send op and register both a handler and a wakeup task_id.
    var tok = shard.backend.send(Int32(5), lease^, UInt32(2))
    shard.register_op_handler(tok, UInt64(500), _on_op_cb)

    # Schedule a timer far in the future (10_000 ns) so I/O completes first.
    var tid = shard.schedule_timer(UInt64(10_000), tok, _on_timer_cb)

    var io_done = False
    for _ in range(8):
        var st = shard.tick()
        if shard.backend.is_op_completed(tok):
            io_done = True
            assert_true(st.timers_fired == 0)
            break
    assert_true(io_done)
    assert_true(shard.now_ns() < UInt64(10_000))
    assert_equal(shard.ready_task_count(), 1)

    # Next tick runs the woken task 500, then advances to 10_000 and fires the timer.
    var st_final = shard.tick()
    assert_equal(st_final.tasks_run, 1)
    assert_equal(st_final.timers_fired, 1)
    assert_equal(shard.now_ns(), UInt64(10_000))
    assert_false(shard.cancel_timer(tid))  # already fired

    var reclaimed_lease = shard.backend.take_lease(tok)
    shard.return_lease(reclaimed_lease^)
    assert_equal(shard.available_leases(), 8)
    shard^.close()


def test_shard_completion_budget_and_untaken_chunk_reclaim() raises:
    var sim = SimBackend(
        capacity=128,
        num_leases=8,
        lease_size=64,
        num_recv_chunks=4,
        recv_chunk_size=64,
        seed=0xBEEF,
        max_delay=1,
    )
    var shard = Shard(sim^, num_buffers=8, buffer_size=64)

    # Schedule 70 sync ops so all 70 complete at clock=1 (> COMPLETION_BUDGET=64).
    for i in range(70):
        var tok = shard.backend.sync(Int32(i + 3))
        shard.register_op_task(tok, UInt64(i + 1))

    var st1 = shard.tick()
    assert_equal(st1.events_polled, 64)
    assert_equal(st1.completions_dispatched, 64)
    assert_equal(shard.ready_task_count(), 64)

    # Drain remaining 6 ops on next tick.
    var st2 = shard.tick()
    assert_equal(st2.tasks_run, 64)
    assert_equal(st2.events_polled, 6)
    assert_equal(st2.completions_dispatched, 6)
    assert_equal(shard.pending_events(), 0)

    # Now test untaken RecvChunk reclamation across waits:
    # Start a receive_stream; wait directly on backend to inspect the Pending chunk,
    # then call shard.tick() which calls backend.wait() and reclaims the untaken chunk.
    var rtok = OpToken(0)
    var evs = List[Event]()
    var found_idx = -1
    for attempt in range(16):
        rtok = shard.backend.receive_stream(Int32(9 + attempt))
        evs.clear()
        _ = shard.backend.wait(evs, UInt64(100), 16)
        for i in range(len(evs)):
            if Bool(evs[i].buf_id):
                found_idx = i
                break
        if found_idx >= 0:
            break
        _ = shard.backend.cancel(rtok)
        _ = shard.tick()
    assert_true(found_idx >= 0)
    var buf_id = evs[found_idx].buf_id.unsafe_value()
    assert_equal(shard.backend.recv_state(buf_id), RecvBufState.Pending)
    var gen_before = shard.backend.recv_generation(buf_id)

    # Do NOT take_chunk(evs[found_idx]); run shard.tick() -> backend.wait() reclaims it
    # (bumping its generation so the old Event can no longer be taken).
    _ = shard.backend.cancel(rtok)
    assert_equal(shard.backend.recv_state(buf_id), RecvBufState.Pending)
    _ = shard.tick()
    assert_true(shard.backend.recv_generation(buf_id) != gen_before)
    while shard.backend.active_ops() > 0:
        _ = shard.tick()
    _ = shard.tick()
    assert_equal(shard.backend.recv_state(buf_id), RecvBufState.Idle)

    # Also verify taking a chunk and reading via shard.chunk_bytes(chunk) with origin_of(self, chunk).
    var rtok2 = OpToken(0)
    var evs2 = List[Event]()
    var found_idx2 = -1
    for attempt in range(16):
        rtok2 = shard.backend.receive_stream(Int32(30 + attempt))
        evs2.clear()
        _ = shard.backend.wait(evs2, UInt64(100), 16)
        for i in range(len(evs2)):
            if Bool(evs2[i].buf_id):
                found_idx2 = i
                break
        if found_idx2 >= 0:
            break
        _ = shard.backend.cancel(rtok2)
        _ = shard.tick()
    assert_true(found_idx2 >= 0)
    var chunk = shard.take_chunk(evs2[found_idx2])
    var cspan = shard.chunk_bytes(chunk)
    var clen = len(cspan)
    shard.return_chunk(chunk^)
    assert_equal(clen, evs2[found_idx2].bytes_transferred())
    _ = shard.backend.cancel(rtok2)
    _ = shard.tick()

    shard^.close()


def test_shard_after_and_timeout_cancel_patterns() raises:
    var sim = SimBackend(
        capacity=16,
        num_leases=4,
        lease_size=64,
        num_recv_chunks=4,
        recv_chunk_size=64,
        seed=0xCAFE,
        max_delay=2,
    )
    var shard = Shard(sim^, num_buffers=4, buffer_size=64)

    # Pattern 1: Timer cancelled before firing -> never fires, no dangling state
    var tid_cancel = shard.after(UInt64(5_000), _on_timer_cb)
    assert_equal(shard.timer_count(), 1)
    assert_true(shard.cancel_timer(tid_cancel))
    assert_false(shard.cancel_timer(tid_cancel))
    assert_equal(shard.timer_count(), 0)

    var st0 = shard.tick()
    assert_equal(st0.timers_fired, 0)

    # Pattern 2: Shard.after(duration_ns, callback) computes timeout_ns = max(0, dl - now)
    var tid_after = shard.after(UInt64(250), _on_timer_cb)
    assert_equal(shard.timer_count(), 1)
    var st1 = shard.tick()
    assert_equal(st1.wait_timeout_ns, UInt64(250))
    assert_equal(st1.timers_fired, 1)
    assert_false(shard.cancel_timer(tid_after))

    # Pattern 3: Timer fires -> cancels an in-flight socket op without dangling state
    var sim2 = SimBackend(
        capacity=16,
        num_leases=4,
        lease_size=64,
        num_recv_chunks=32,
        recv_chunk_size=64,
        seed=0xCAFE,
        max_delay=5,
    )
    var shard2 = Shard(sim2^, num_buffers=4, buffer_size=64)
    var sock_tok = shard2.backend.receive_stream(Int32(42))
    shard2.register_op_task(sock_tok, UInt64(900))
    var tid_timeout = shard2.after(UInt64(1), _on_timer_cb)
    assert_equal(shard2.timer_count(), 1)

    # Advance ticks until timer fires while socket op is in flight
    var fired_total = 0
    for _ in range(8):
        var st2 = shard2.tick()
        fired_total += st2.timers_fired
        if fired_total > 0:
            break
    assert_equal(fired_total, 1)
    assert_equal(shard2.timer_count(), 0)
    assert_false(shard2.cancel_timer(tid_timeout))

    # Cancel the in-flight socket op and drain all completions cleanly
    assert_true(shard2.cancel(sock_tok))
    for _ in range(16):
        if shard2.backend.active_ops() == 0 and shard2.pending_events() == 0:
            break
        _ = shard2.tick()

    assert_equal(shard2.backend.active_ops(), 0)
    assert_equal(shard2.timer_count(), 0)
    shard2^.close()
    shard^.close()


def main() raises:
    test_timer_queue_min_heap_and_cancel()
    print("[PASS] TimerQueue min-heap ordering, pop_expired, and cancel")
    test_shard_task_budget_and_zero_timeout()
    print("[PASS] Shard TASK_BUDGET=64 and timeout_ns=0 when tasks remain")
    test_shard_io_completion_and_timer_ordering()
    print("[PASS] Shard 4-step tick I/O completion and timer wakeup")
    test_shard_completion_budget_and_untaken_chunk_reclaim()
    print("[PASS] Shard completion budget and untaken RecvChunk reclamation")
    test_shard_after_and_timeout_cancel_patterns()
    print("[PASS] Shard.after(duration_ns, callback), cancel_timer, and socket timeout cancel")
