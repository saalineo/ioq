from std.sys import argv
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Event,
    OpToken,
    RecvBufState,
    Shard,
    ShutdownReport,
    SimBackend,
    SimRng,
    TokenCodec,
)


def _prev_gen(gen: UInt32) -> UInt32:
    if gen == 0:
        return UInt32(0x00FF_FFFF)
    return gen - UInt32(1)


def _record_events(
    mut shard: Shard[SimBackend],
    mut rng: SimRng,
    submitted_tokens: List[OpToken],
    mut final_counts: List[Int],
) raises:
    var events = shard.drain_dispatched_events()
    for i in range(len(events)):
        var ev = events[i].copy()
        if ev.final:
            for k in range(len(submitted_tokens)):
                if submitted_tokens[k] == ev.token:
                    final_counts[k] += 1
                    break

        if (
            Bool(ev.buf_id)
            and not ev.is_err()
            and not shard.pools_freed()
        ):
            # Randomly either take & return the RecvChunk or skip it
            # so wait() exercises untaken chunk reclamation.
            if rng.next_range(2) == 0:
                var chunk = shard.take_chunk(ev)
                var span = shard.chunk_bytes(chunk)
                _ = len(span)
                shard.return_chunk(chunk^)


def _inject_stale_tokens(mut shard: Shard[SimBackend], mut rng: SimRng) raises:
    var active_before = shard.backend.active_ops()
    var in_flight_before = shard.backend.in_flight_count()
    var completed_before = shard.backend.completed_count()
    var leases_before = shard.available_leases()

    var cap = shard.backend._ops.capacity()
    var idx = rng.next_range(cap)
    var slot = shard.backend.op_slot(idx)

    # 1) Stale generation (gen - 1) completion & cancel.
    var stale_gen = _prev_gen(slot.generation)
    var stale_ud = TokenCodec.encode(TokenCodec.OP, stale_gen, UInt32(idx))
    var ev1 = shard.backend._ops.on_completion(stale_ud, 42, 0, 0)
    assert_false(Bool(ev1))
    assert_false(shard.backend._ops.request_cancel(OpToken(stale_ud)))

    # 2) Wrong token kind (MSG / invalid 0xFF) completion & cancel.
    var wrong_ud = TokenCodec.encode(
        TokenCodec.MSG, slot.generation, UInt32(idx)
    )
    var ev2 = shard.backend._ops.on_completion(wrong_ud, 42, 0, 0)
    assert_false(Bool(ev2))
    assert_false(shard.backend._ops.request_cancel(OpToken(wrong_ud)))

    var invalid_kind_ud = TokenCodec.encode(
        UInt8(0xFF), slot.generation, UInt32(idx)
    )
    var ev3 = shard.backend._ops.on_completion(invalid_kind_ud, 42, 0, 0)
    assert_false(Bool(ev3))
    assert_false(shard.backend._ops.request_cancel(OpToken(invalid_kind_ud)))

    assert_equal(shard.backend.active_ops(), active_before)
    assert_equal(shard.backend.in_flight_count(), in_flight_before)
    assert_equal(shard.backend.completed_count(), completed_before)
    assert_equal(shard.available_leases(), leases_before)


def run_seed(seed: UInt64) raises:
    var rng = SimRng(seed ^ UInt64(0x9E37_79B9_7F4A_7C15))
    var sq_retries = rng.next_range(3)
    var sim = SimBackend(
        capacity=16,
        num_leases=8,
        lease_size=64,
        num_recv_chunks=8,
        recv_chunk_size=64,
        seed=seed,
        simulate_zc=True,
        max_delay=6,
        max_recv_chunks=3,
        cancel_all_sq_full_retries=sq_retries,
    )
    var shard = Shard(sim^, num_buffers=8, buffer_size=64)
    shard.enable_event_recording(True)

    var submitted_tokens = List[OpToken](capacity=16)
    var submitted_has_lease = List[Bool](capacity=16)
    var final_counts = List[Int](capacity=16)
    var lease_resolved = List[Bool](capacity=16)
    var lease_in_flight = List[Bool](length=8, fill=False)
    var active_timers = List[UInt64](capacity=8)

    var abrupt_shutdown = rng.next_range(5) == 0
    var num_steps = rng.next_inclusive(6, 14)
    var shutdown_at = num_steps // 2 if abrupt_shutdown else -1
    var did_shutdown = False
    var shutdown_report = ShutdownReport()

    for step in range(num_steps):
        if abrupt_shutdown and step == shutdown_at and len(submitted_tokens) > 0:
            var use_zero_deadline = rng.next_range(5) == 0
            var timeout = (
                UInt64(0) if use_zero_deadline else UInt64(10_000)
            )
            shutdown_report = shard.shutdown(timeout_ns=timeout)
            _record_events(shard, rng, submitted_tokens, final_counts)
            did_shutdown = True
            break

        var action = rng.next_range(6)
        if action < 3 and shard.backend.has_capacity():
            var op_pick = rng.next_range(4)
            if op_pick == 0 and shard.available_leases() > 0:
                var lease = shard.acquire_lease()
                var l_idx = Int(lease.index)
                var already_in_flight = lease_in_flight[l_idx]
                lease_in_flight[l_idx] = True
                var span = shard.lease_bytes(lease)
                span[0] = UInt8(seed & UInt64(0xFF))
                var tok = shard.submit_send(
                    Int32(10 + step), lease^, UInt32(16)
                )
                assert_false(already_in_flight)
                submitted_tokens.append(tok)
                submitted_has_lease.append(True)
                final_counts.append(0)
                lease_resolved.append(False)
            elif op_pick == 1 and shard.available_leases() > 0:
                var lease = shard.acquire_lease()
                var l_idx = Int(lease.index)
                var already_in_flight = lease_in_flight[l_idx]
                lease_in_flight[l_idx] = True
                var tok = shard.submit_read(
                    Int32(20 + step), lease^, UInt32(16), UInt64(0)
                )
                assert_false(already_in_flight)
                submitted_tokens.append(tok)
                submitted_has_lease.append(True)
                final_counts.append(0)
                lease_resolved.append(False)
            elif op_pick == 2:
                var tok = shard.backend.receive_stream(Int32(30 + step))
                submitted_tokens.append(tok)
                submitted_has_lease.append(False)
                final_counts.append(0)
                lease_resolved.append(True)
            elif op_pick == 3:
                var tok = shard.backend.accept(Int32(40 + step))
                submitted_tokens.append(tok)
                submitted_has_lease.append(False)
                final_counts.append(0)
                lease_resolved.append(True)
        elif action == 3 and len(submitted_tokens) > 0:
            var k = rng.next_range(len(submitted_tokens))
            _ = shard.backend.cancel(submitted_tokens[k])
        elif action == 4:
            if rng.next_range(2) == 0 or len(active_timers) == 0:
                var delay = UInt64(rng.next_inclusive(1, 20))
                var tid = shard.schedule_timer_after(delay, OpToken(UInt64(step + 1)))
                active_timers.append(tid)
            else:
                var ti = rng.next_range(len(active_timers))
                var tid = active_timers[ti]
                _ = shard.cancel_timer(tid)
                var last = len(active_timers) - 1
                if ti != last:
                    active_timers[ti] = active_timers[last]
                _ = active_timers.pop()
        else:
            _inject_stale_tokens(shard, rng)

        _ = shard.tick()
        _record_events(shard, rng, submitted_tokens, final_counts)

        # Reclaim completed leases (either via take_lease or leave for shutdown discard).
        for k in range(len(submitted_tokens)):
            if (
                submitted_has_lease[k]
                and not lease_resolved[k]
                and shard.backend.is_op_completed(submitted_tokens[k])
            ):
                if not abrupt_shutdown or rng.next_range(2) == 0:
                    var rec = shard.backend.take_lease(submitted_tokens[k])
                    var l_idx = Int(rec.index)
                    var was_in_flight = lease_in_flight[l_idx]
                    lease_in_flight[l_idx] = False
                    shard.return_lease(rec^)
                    assert_true(was_in_flight)
                    lease_resolved[k] = True

    if did_shutdown:
        if not shutdown_report.completed_cleanly:
            # Deadline-abort path triggered: verify pools were not freed.
            assert_false(shutdown_report.pools_freed)
            assert_false(shard.pools_freed())
            shard^.close()
            return

        # Clean shutdown within deadline: verify all 4 invariants.
        for k in range(len(submitted_tokens)):
            assert_equal(final_counts[k], 1)
        assert_equal(
            shard.backend.free_ops(), shard.backend._ops.capacity()
        )
        assert_true(shutdown_report.pools_freed)
        assert_true(shard.pools_freed())
        assert_equal(shard.backend.open_fd_count(), 0)
        shard^.close()
        return

    # Normal drain path: tick until all in-flight ops complete.
    var drain_iters = 0
    while shard.backend.in_flight_count() > 0:
        _ = shard.tick()
        _record_events(shard, rng, submitted_tokens, final_counts)
        drain_iters += 1
        assert_true(drain_iters < 1000)

    # Reclaim all completed leases.
    for k in range(len(submitted_tokens)):
        if submitted_has_lease[k] and not lease_resolved[k]:
            var rec = shard.backend.take_lease(submitted_tokens[k])
            var l_idx = Int(rec.index)
            var was_in_flight = lease_in_flight[l_idx]
            lease_in_flight[l_idx] = False
            shard.return_lease(rec^)
            assert_true(was_in_flight)
            lease_resolved[k] = True

    # Reclaim any remaining untaken Pending recv chunks.
    _ = shard.backend.reclaim_untaken()
    _inject_stale_tokens(shard, rng)

    # Verify all 4 spec invariants.
    for i in range(len(lease_in_flight)):
        assert_false(lease_in_flight[i])
    for k in range(len(submitted_tokens)):
        assert_equal(final_counts[k], 1)

    assert_equal(shard.backend.free_ops(), shard.backend._ops.capacity())
    assert_equal(shard.available_leases(), shard._leases.capacity())
    assert_equal(
        shard.backend._recv.count_in_state(RecvBufState.Idle),
        shard.backend._recv.num_chunks(),
    )

    shard^.close()


def _parse_u64(s: StringSpan) raises -> UInt64:
    return UInt64(Int(s))


def main() raises:
    var args = argv()
    var single_seed: Optional[UInt64] = None
    var num_runs = 1_000_000

    var i = 1
    while i < len(args):
        if args[i] == "--seed" and i + 1 < len(args):
            single_seed = _parse_u64(args[i + 1])
            i += 2
        elif args[i] == "--runs" and i + 1 < len(args):
            num_runs = Int(args[i + 1])
            i += 2
        else:
            i += 1

    if single_seed:
        var s = single_seed.unsafe_value()
        run_seed(s)
        print("[PASS] sim_fuzz seed", s)
        return

    for seed in range(num_runs):
        try:
            run_seed(UInt64(seed))
        except err:
            print("[FAIL] sim_fuzz failed on seed", seed, ":", err)
            raise err^

    print("[PASS] sim_fuzz completed", num_runs, "seeds with 0 failures")
