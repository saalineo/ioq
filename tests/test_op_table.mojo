from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    CANCELLED,
    OK,
    Event,
    F_BUFFER,
    F_MORE,
    F_NOTIF,
    Lease,
    OpKind,
    OpSlot,
    OpState,
    OpTable,
    OpToken,
    Shard,
    SimBackend,
    TokenCodec,
)


def assert_slot_eq(a: OpSlot, b: OpSlot) raises:
    assert_true(a.state == b.state)
    assert_equal(a.generation, b.generation)
    assert_true(a.op_kind == b.op_kind)
    assert_equal(a.has_lease, b.has_lease)
    assert_equal(a.lease_index, b.lease_index)
    assert_equal(a.lease_offset, b.lease_offset)
    assert_equal(a.lease_length, b.lease_length)
    assert_equal(a.saved_result, b.saved_result)
    assert_equal(a.saved_error, b.saved_error)
    assert_equal(a.has_result, b.has_result)


def test_allocate_free_list_and_capacity() raises:
    var table = OpTable(4)
    assert_equal(table.capacity(), 4)
    assert_equal(table.free_count(), 4)
    assert_equal(table.active_count(), 0)
    assert_true(table.has_capacity())

    var tokens = List[OpToken]()
    for i in range(4):
        assert_true(table.has_capacity())
        var tok = table.allocate(OpKind.NOP)
        var dec = TokenCodec.decode_token(tok)
        assert_equal(dec.kind, TokenCodec.OP)
        assert_equal(dec.index, UInt32(i))
        assert_equal(dec.generation, UInt32(0))
        var sl = table.slot(i)
        assert_true(sl.state == OpState.InFlight)
        assert_true(sl.op_kind == OpKind.NOP)
        assert_false(sl.has_lease)
        assert_false(sl.has_result)
        tokens.append(tok)

    assert_false(table.has_capacity())
    assert_equal(table.free_count(), 0)
    assert_equal(table.active_count(), 4)

    # Complete slot 1 without lease -> immediately Free, gen advances 0 -> 1
    var ev1 = table.on_completion(tokens[1].raw, 0, 0, 0)
    assert_true(Bool(ev1))
    var e1 = ev1.take()
    assert_true(e1.final)
    assert_equal(e1.token.raw, tokens[1].raw)
    assert_true(table.has_capacity())
    assert_equal(table.free_count(), 1)
    assert_equal(table.active_count(), 3)

    var sl1 = table.slot(1)
    assert_true(sl1.state == OpState.Free)
    assert_equal(sl1.generation, UInt32(1))

    # Re-allocating reuses slot 1 with generation 1
    var tok1_reused = table.allocate(OpKind.READ)
    var dec_reused = TokenCodec.decode_token(tok1_reused)
    assert_equal(dec_reused.index, UInt32(1))
    assert_equal(dec_reused.generation, UInt32(1))
    assert_false(table.has_capacity())

    # Complete remaining slots
    for idx in [0, 2, 3]:
        var ev = table.on_completion(tokens[idx].raw, 10, 0, 0)
        assert_true(Bool(ev))
    var ev_r = table.on_completion(tok1_reused.raw, 20, 0, 0)
    assert_true(Bool(ev_r))
    assert_equal(table.free_count(), 4)
    assert_equal(table.active_count(), 0)


def test_request_cancel_transitions_and_guards() raises:
    var table = OpTable(2)
    var tok = table.allocate(
        OpKind.READ,
        has_lease=True,
        lease_index=UInt32(0),
        lease_offset=UInt32(0),
        lease_length=UInt32(64),
    )

    # First cancel transitions InFlight -> Cancelling
    assert_true(table.request_cancel(tok))
    assert_true(table.slot(0).state == OpState.Cancelling)

    # Second cancel on Cancelling returns False
    assert_false(table.request_cancel(tok))

    # Out-of-bounds, wrong kind, and stale generation return False
    assert_false(
        table.request_cancel(TokenCodec.encode_token(TokenCodec.OP, 0, 99))
    )
    assert_false(
        table.request_cancel(
            TokenCodec.encode_token(TokenCodec.CANCEL, 0, 0)
        )
    )
    assert_false(
        table.request_cancel(TokenCodec.encode_token(TokenCodec.OP, 1, 0))
    )

    # CANCEL CQE must be ignored and keep slot in Cancelling
    var cancel_ud = OpTable.cancel_user_data(tok)
    assert_equal(TokenCodec.decode_kind(cancel_ud), TokenCodec.CANCEL)
    var ev_cancel = table.on_completion(cancel_ud, 0, 0, 0)
    assert_false(Bool(ev_cancel))
    assert_true(table.slot(0).state == OpState.Cancelling)
    assert_equal(table.free_count(), 1)

    # Final completion on Cancelling op with lease -> Completed
    var ev_done = table.on_completion(tok.raw, -125, -125, 0)
    assert_true(Bool(ev_done))
    var e = ev_done.take()
    assert_true(e.final)
    assert_equal(e.error(), CANCELLED)
    assert_true(table.slot(0).state == OpState.Completed)

    # request_cancel on Completed slot returns False
    assert_false(table.request_cancel(tok))

    # Discard transitions Completed -> Free and advances generation
    table.discard(tok)
    assert_true(table.slot(0).state == OpState.Free)
    assert_equal(table.slot(0).generation, UInt32(1))
    assert_false(table.slot(0).has_lease)
    assert_equal(table.free_count(), 2)

    # request_cancel on Free slot returns False
    assert_false(table.request_cancel(tok))


def test_send_zc_f_more_and_f_notif() raises:
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=4096)
    var table = OpTable(4)

    var lease = shard.acquire_lease()
    var orig_idx = lease.index
    var orig_gen = lease.generation

    var tok = table.allocate(
        OpKind.SEND_ZC,
        lease^,
        lease_offset=UInt32(128),
        lease_length=UInt32(1024),
    )

    var sl_init = table.slot(0)
    assert_true(sl_init.state == OpState.InFlight)
    assert_true(sl_init.op_kind == OpKind.SEND_ZC)
    assert_true(sl_init.has_lease)
    assert_equal(sl_init.lease_index, UInt32(orig_idx))
    assert_equal(sl_init.lease_offset, UInt32(128))
    assert_equal(sl_init.lease_length, UInt32(1024))
    assert_false(sl_init.has_result)

    # CQE 1: transfer completion with F_MORE -> non-final Event, keep InFlight
    var ev1_opt = table.on_completion(tok.raw, 1024, 0, F_MORE)
    assert_true(Bool(ev1_opt))
    var ev1 = ev1_opt.take()
    assert_false(ev1.final)
    assert_equal(ev1.res, Int32(1024))
    assert_equal(ev1.error(), OK)
    assert_true(ev1.op_kind == OpKind.SEND_ZC)

    var sl_mid = table.slot(0)
    assert_true(sl_mid.state == OpState.InFlight)
    assert_true(sl_mid.has_result)
    assert_equal(sl_mid.saved_result, 1024)
    assert_equal(sl_mid.saved_error, 0)

    # CQE 2: F_NOTIF with res=0, err=0, !F_MORE -> MUST NOT overwrite saved_result/saved_error
    var ev2_opt = table.on_completion(tok.raw, 0, 0, F_NOTIF)
    assert_true(Bool(ev2_opt))
    var ev2 = ev2_opt.take()
    assert_true(ev2.final)
    assert_equal(ev2.res, Int32(1024))
    assert_equal(ev2.err, Int32(0))
    assert_equal(ev2.bytes_transferred(), 1024)

    # Slot is now Completed, generation & lease metadata intact
    var sl_done = table.slot(0)
    assert_true(sl_done.state == OpState.Completed)
    assert_equal(sl_done.generation, UInt32(0))
    assert_true(sl_done.has_lease)
    assert_equal(sl_done.lease_index, UInt32(orig_idx))
    assert_equal(sl_done.lease_offset, UInt32(128))
    assert_equal(sl_done.lease_length, UInt32(1024))
    assert_equal(sl_done.saved_result, 1024)
    assert_equal(sl_done.saved_error, 0)
    assert_true(table.is_completed(tok))

    # Reclaim Lease and return to Shard before asserting (Lease is linear / not Deinitable)
    var reclaimed = table.take_lease(tok)
    var r_idx = reclaimed.index
    var r_cap = reclaimed.capacity
    var r_gen = reclaimed.generation
    shard.return_lease(reclaimed^)
    assert_equal(r_idx, orig_idx)
    assert_equal(r_cap, 4096)
    assert_equal(r_gen, orig_gen)
    assert_equal(shard.available_leases(), 2)

    # Slot is now Free with generation advanced and lease cleared
    var sl_free = table.slot(0)
    assert_true(sl_free.state == OpState.Free)
    assert_equal(sl_free.generation, UInt32(1))
    assert_false(sl_free.has_lease)
    assert_equal(table.free_count(), 4)
    shard^.close()


def test_notif_without_prior_result_and_multishot_cancelling() raises:
    var table = OpTable(2)

    # Case A: F_NOTIF arrives when has_result is False -> records result
    var tok_a = table.allocate(OpKind.SEND_ZC)
    var ev_a = table.on_completion(tok_a.raw, -32, -32, F_NOTIF)
    assert_true(Bool(ev_a))
    var ea = ev_a.take()
    assert_true(ea.final)
    assert_equal(ea.res, Int32(-32))
    assert_equal(ea.err, Int32(-32))
    assert_true(table.slot(0).state == OpState.Free)
    assert_equal(table.slot(0).generation, UInt32(1))

    # Case B: Multishot op cancelled mid-stream keeps Cancelling across F_MORE
    var tok_b = table.allocate(OpKind.RECV_MULTISHOT)
    var slot_b = Int(TokenCodec.decode_index(tok_b.raw))
    assert_true(table.request_cancel(tok_b))
    assert_true(table.slot(slot_b).state == OpState.Cancelling)

    # Non-final CQE with F_MORE | F_BUFFER(buf_id=7)
    var flags_m1 = F_MORE | F_BUFFER | (UInt32(7) << 16)
    var ev_m1 = table.on_completion(tok_b.raw, 256, 0, flags_m1)
    assert_true(Bool(ev_m1))
    var em1 = ev_m1.take()
    assert_false(em1.final)
    assert_equal(em1.res, Int32(256))
    assert_true(Bool(em1.buf_id))
    assert_equal(em1.buf_id.unsafe_value(), UInt16(7))
    assert_true(table.slot(slot_b).state == OpState.Cancelling)

    # Final CQE terminates multishot
    var ev_m2 = table.on_completion(tok_b.raw, -125, -125, 0)
    assert_true(Bool(ev_m2))
    var em2 = ev_m2.take()
    assert_true(em2.final)
    assert_equal(em2.error(), CANCELLED)
    assert_true(table.slot(slot_b).state == OpState.Free)


def test_stale_cqe_no_mutation_and_generation_wraparound() raises:
    var table = OpTable(2)
    var tok = table.allocate(
        OpKind.READ,
        has_lease=True,
        lease_index=UInt32(1),
        lease_offset=UInt32(0),
        lease_length=UInt32(512),
    )

    # Complete -> Completed
    _ = table.on_completion(tok.raw, 512, 0, 0)
    var snap_completed = table.slot(0)
    var free_before = table.free_count()

    # Duplicate completion on Completed slot -> must drop & not mutate
    var dup = table.on_completion(tok.raw, 999, -5, 0)
    assert_false(Bool(dup))
    assert_slot_eq(table.slot(0), snap_completed)
    assert_equal(table.free_count(), free_before)

    # Stale generation CQE -> must drop & not mutate
    var stale_gen_ud = TokenCodec.encode(TokenCodec.OP, UInt32(42), UInt32(0))
    assert_false(Bool(table.on_completion(stale_gen_ud, 123, 0, 0)))
    assert_slot_eq(table.slot(0), snap_completed)
    assert_equal(table.free_count(), free_before)

    # Out-of-bounds index -> must drop & not mutate
    var oob_ud = TokenCodec.encode(TokenCodec.OP, UInt32(0), UInt32(99))
    assert_false(Bool(table.on_completion(oob_ud, 123, 0, 0)))
    assert_slot_eq(table.slot(0), snap_completed)
    assert_equal(table.free_count(), free_before)

    # Discard -> Free (gen = 1)
    table.discard(tok)
    var snap_free = table.slot(0)
    assert_true(snap_free.state == OpState.Free)
    assert_equal(snap_free.generation, UInt32(1))

    # Stale CQE for old token (gen=0) on Free slot -> must drop & not mutate
    assert_false(Bool(table.on_completion(tok.raw, 100, 0, 0)))
    assert_slot_eq(table.slot(0), snap_free)
    assert_equal(table.free_count(), 2)

    # CANCEL CQE on Free slot -> ignored, does not even increment stale_dropped
    var dropped_before = table.stale_dropped_count()
    assert_false(
        Bool(table.on_completion(OpTable.cancel_user_data(tok), 0, 0, 0))
    )
    assert_equal(table.stale_dropped_count(), dropped_before)
    assert_slot_eq(table.slot(0), snap_free)

    # Generation wraparound 0x00FF_FFFF -> 0 on free
    var table_wrap = OpTable(1)
    table_wrap._slots[0].generation = UInt32(0x00FF_FFFF)
    var tok_max = table_wrap.allocate(OpKind.NOP)
    assert_equal(
        TokenCodec.decode_generation(tok_max.raw), UInt32(0x00FF_FFFF)
    )
    var ev_wrap = table_wrap.on_completion(tok_max.raw, 0, 0, 0)
    assert_true(Bool(ev_wrap))
    assert_equal(table_wrap.slot(0).generation, UInt32(0))

    # Wraparound via take_lease as well
    table_wrap._slots[0].generation = UInt32(0x00FF_FFFF)
    var tok_max_lease = table_wrap.allocate(
        OpKind.WRITE,
        has_lease=True,
        lease_index=UInt32(0),
        lease_offset=UInt32(0),
        lease_length=UInt32(64),
    )
    _ = table_wrap.on_completion(tok_max_lease.raw, 64, 0, 0)
    assert_equal(table_wrap.slot(0).generation, UInt32(0x00FF_FFFF))
    var l_wrap = table_wrap.take_lease(tok_max_lease)
    _ = l_wrap^.into_index()
    assert_equal(table_wrap.slot(0).generation, UInt32(0))


def test_state_machine_simulator() raises:
    var capacity = 8
    var shard = Shard[SimBackend].sim(num_buffers=capacity, buffer_size=256)
    var table = OpTable(capacity)

    # Track active tokens in simulator to assert exact state transitions
    var in_flight = List[OpToken]()
    var completed_leases = List[OpToken]()
    var stale_history = List[UInt64]()

    var rng: UInt64 = 0x9E37_79B9_7F4A_7C15
    for step in range(500):
        rng = rng * 6364136223846793005 + 1442695040888963407
        var action = Int((rng >> 32) % 6)

        if action <= 1 and table.has_capacity():
            # Allocate either lease-backed SEND_ZC/READ or leaseless NOP/RECV_MULTISHOT
            if shard.available_leases() > 0 and (step % 2 == 0):
                var lease = shard.acquire_lease()
                var kind = (
                    OpKind.SEND_ZC if (step % 4 == 0) else OpKind.READ
                )
                var tok = table.allocate(kind, lease^)
                in_flight.append(tok)
            else:
                var kind = (
                    OpKind.RECV_MULTISHOT if (step % 3 == 0) else OpKind.NOP
                )
                var tok = table.allocate(kind)
                in_flight.append(tok)
        elif action == 2 and len(in_flight) > 0:
            var idx = Int((rng >> 16) % UInt64(len(in_flight)))
            var tok = in_flight[idx]
            var dec = TokenCodec.decode_token(tok)
            var prev_state = table.slot(Int(dec.index)).state
            var ok_cancel = table.request_cancel(tok)
            if prev_state == OpState.InFlight:
                assert_true(ok_cancel)
                assert_true(
                    table.slot(Int(dec.index)).state == OpState.Cancelling
                )
            else:
                assert_false(ok_cancel)
            # Fire a CANCEL CQE immediately (must be ignored)
            assert_false(
                Bool(
                    table.on_completion(
                        OpTable.cancel_user_data(tok), 0, 0, 0
                    )
                )
            )
        elif action == 3 and len(in_flight) > 0:
            var idx = Int((rng >> 20) % UInt64(len(in_flight)))
            var tok = in_flight[idx]
            var dec = TokenCodec.decode_token(tok)
            var sl = table.slot(Int(dec.index))
            if sl.op_kind == OpKind.SEND_ZC and not sl.has_result:
                # Emit transfer CQE with F_MORE, then later F_NOTIF
                var ev_opt = table.on_completion(tok.raw, 128, 0, F_MORE)
                assert_true(Bool(ev_opt))
                assert_false(ev_opt.take().final)
            elif sl.op_kind == OpKind.SEND_ZC and sl.has_result:
                # Emit F_NOTIF final CQE; must preserve saved_result=128
                var ev_opt = table.on_completion(tok.raw, 0, 0, F_NOTIF)
                assert_true(Bool(ev_opt))
                var ev = ev_opt.take()
                assert_true(ev.final)
                assert_equal(ev.res, Int32(128))
                _ = in_flight.pop(idx)
                completed_leases.append(tok)
                stale_history.append(tok.raw)
            else:
                var ev_opt = table.on_completion(tok.raw, 64, 0, 0)
                assert_true(Bool(ev_opt))
                var ev = ev_opt.take()
                assert_true(ev.final)
                _ = in_flight.pop(idx)
                if sl.has_lease:
                    completed_leases.append(tok)
                stale_history.append(tok.raw)
        elif action == 4 and len(completed_leases) > 0:
            var tok = completed_leases.pop(0)
            var lease = table.take_lease(tok)
            shard.return_lease(lease^)
        elif action == 5 and len(stale_history) > 0:
            # Inject stale CQE and assert zero mutation across ALL slots
            var stale_ud = stale_history[
                Int((rng >> 24) % UInt64(len(stale_history)))
            ]
            var before = List[OpSlot]()
            for i in range(capacity):
                before.append(table.slot(i))
            var free_before = table.free_count()
            var ev_opt = table.on_completion(stale_ud, 777, -9, 0)
            assert_false(Bool(ev_opt))
            assert_equal(table.free_count(), free_before)
            for i in range(capacity):
                assert_slot_eq(table.slot(i), before[i])

        # Global invariants
        assert_equal(
            table.free_count() + table.active_count(), table.capacity()
        )
        assert_equal(
            len(in_flight) + len(completed_leases), table.active_count()
        )

    # Drain all remaining in-flight & completed operations
    while len(in_flight) > 0:
        var tok = in_flight.pop(0)
        var dec = TokenCodec.decode_token(tok)
        var sl = table.slot(Int(dec.index))
        var ev_opt = table.on_completion(tok.raw, 32, 0, 0)
        assert_true(Bool(ev_opt))
        var ev = ev_opt.take()
        assert_true(ev.final)
        if sl.has_lease:
            completed_leases.append(tok)

    while len(completed_leases) > 0:
        var tok = completed_leases.pop(0)
        var lease = table.take_lease(tok)
        shard.return_lease(lease^)

    assert_equal(table.free_count(), capacity)
    assert_equal(table.active_count(), 0)
    assert_equal(shard.available_leases(), capacity)
    shard^.close()


def main() raises:
    test_allocate_free_list_and_capacity()
    print("[PASS] OpTable allocate, free list, and fixed capacity")
    test_request_cancel_transitions_and_guards()
    print("[PASS] OpTable request_cancel and CANCEL CQE handling")
    test_send_zc_f_more_and_f_notif()
    print("[PASS] OpTable F_MORE + F_NOTIF + take_lease lifecycle")
    test_notif_without_prior_result_and_multishot_cancelling()
    print("[PASS] OpTable F_NOTIF fallback and Cancelling multishot")
    test_stale_cqe_no_mutation_and_generation_wraparound()
    print("[PASS] OpTable stale CQE non-mutation and 24-bit generation wraparound")
    test_state_machine_simulator()
    print("[PASS] OpTable randomized state-machine simulator invariants")
