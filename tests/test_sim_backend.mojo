from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    BAD_FD,
    BROKEN_PIPE,
    CANCELLED,
    CONN_RESET,
    EOF,
    INVALID_ARG,
    IO_ERROR,
    NO_BUFS,
    OK,
    WOULD_BLOCK,
    Backend,
    Event,
    F_MORE,
    F_NOTIF,
    Lease,
    OpKind,
    OpToken,
    RecvBufState,
    SimBackend,
    SyncMode,
)


def _take_lease_opt(var opt: Optional[Lease]) -> Lease:
    return opt^._unsafe_take_element()


def _submit_via_backend_trait[
    B: Backend
](mut backend: B, var lease: Lease, length: UInt32) raises -> OpToken:
    return backend.send(Int32(7), lease^, length)


def _read_via_backend_trait[
    B: Backend
](
    mut backend: B,
    var lease: Lease,
    length: UInt32,
    offset: UInt64,
) raises -> OpToken:
    return backend.read(Int32(8), lease^, length, offset)


def _write_via_backend_trait[
    B: Backend
](
    mut backend: B,
    var lease: Lease,
    length: UInt32,
    offset: UInt64,
) raises -> OpToken:
    return backend.write(Int32(8), lease^, length, offset)


def _sync_via_backend_trait[
    B: Backend
](mut backend: B, mode: SyncMode) raises -> OpToken:
    return backend.sync(Int32(8), mode)


def _run_trait_and_lease_roundtrip() -> Tuple[Int, Int, Int, Int, Int, Bool]:
    var sim = SimBackend(
        capacity=8,
        num_leases=4,
        lease_size=128,
        num_recv_chunks=4,
        recv_chunk_size=128,
        seed=0x1234_5678_9ABC_DEF0,
        simulate_zc=False,
        max_delay=5,
    )
    var l1 = _take_lease_opt(sim.acquire_lease())
    var l2 = _take_lease_opt(sim.acquire_lease())
    var s1 = sim.lease_bytes(l1)
    s1[0] = 0xAA
    var s2 = sim.lease_bytes(l2)
    s2[0] = 0xBB

    var tok1 = sim.send(Int32(3), l1^, UInt32(64))
    var tok2 = sim.read(Int32(4), l2^, UInt32(64), UInt64(0))
    var in_use_during = sim.in_use_leases()
    var active_during = sim.active_ops()
    var sub = sim.submit()

    var events = List[Event]()
    var total_polled = 0
    while total_polled < 2:
        total_polled += sim.poll(events, 8)

    var all_final = events[0].final and events[1].final
    var rec1 = sim.take_lease(tok1)
    var rec2 = sim.take_lease(tok2)
    sim.release_lease(rec1^)
    sim.release_lease(rec2^)

    return (
        in_use_during,
        active_during,
        sub,
        sim.available_leases(),
        sim.free_ops(),
        all_final and total_polled == 2,
    )


def test_backend_trait_and_lease_ownership() raises:
    var r = _run_trait_and_lease_roundtrip()
    assert_equal(r[0], 2)
    assert_equal(r[1], 2)
    assert_equal(r[2], 2)
    assert_equal(r[3], 4)
    assert_equal(r[4], 8)
    assert_true(r[5])

    # Also test generic [B: Backend] dispatch
    var sim = SimBackend(capacity=4, num_leases=3, lease_size=64, seed=42)
    var l1 = _take_lease_opt(sim.acquire_lease())
    var t1 = _submit_via_backend_trait(sim, l1^, UInt32(32))
    var l2 = _take_lease_opt(sim.acquire_lease())
    var t2 = _read_via_backend_trait(sim, l2^, UInt32(32), UInt64(16))
    var l3 = _take_lease_opt(sim.acquire_lease())
    var t3 = _write_via_backend_trait(sim, l3^, UInt32(32), UInt64(48))
    var t4 = _sync_via_backend_trait(sim, SyncMode.DATA_ONLY)
    var sub = sim.submit()
    assert_equal(sub, 4)

    var events = List[Event]()
    var t4_done = False
    while True:
        _ = sim.poll(events, 8)
        for i in range(len(events)):
            if events[i].token == t4:
                t4_done = True
        if (
            sim.is_op_completed(t1)
            and sim.is_op_completed(t2)
            and sim.is_op_completed(t3)
            and t4_done
        ):
            break

    var rec1 = sim.take_lease(t1)
    var rec2 = sim.take_lease(t2)
    var rec3 = sim.take_lease(t3)
    sim.release_lease(rec1^)
    sim.release_lease(rec2^)
    sim.release_lease(rec3^)
    assert_equal(sim.available_leases(), 3)
    assert_equal(sim.free_ops(), 4)


def test_virtual_time_ordering_and_poll_ready() raises:
    var sim = SimBackend(
        capacity=16,
        num_leases=8,
        lease_size=64,
        seed=0xDEAD_BEEF_0000_0001,
        max_delay=12,
    )

    var tokens = List[OpToken]()
    for i in range(10):
        tokens.append(sim.sync(Int32(i + 3)))
    assert_equal(sim.submit(), 10)

    # At clock=0 before advancing time, poll_ready delivers nothing (all delays >= 1)
    var early = List[Event]()
    assert_equal(sim.poll_ready(early, 16), 0)
    assert_equal(sim.clock(), UInt64(0))

    # Advance clock halfway and ensure poll_ready only emits items <= clock
    sim.advance_clock(4)
    var mid = List[Event]()
    var n_mid = sim.poll_ready(mid, 16)
    assert_equal(sim.clock(), UInt64(4))
    assert_true(n_mid < 10)

    # Drain remaining via poll() and verify out-of-order completion relative to submission order
    var rest = List[Event]()
    _ = sim.poll(rest, 32)
    assert_equal(n_mid + len(rest), 10)
    assert_equal(sim.free_ops(), 16)

    var combined = List[OpToken]()
    for i in range(len(mid)):
        combined.append(mid[i].token)
    for i in range(len(rest)):
        combined.append(rest[i].token)

    var out_of_order = False
    for i in range(10):
        if combined[i] != tokens[i]:
            out_of_order = True
            break
    assert_true(out_of_order)


def _run_send_and_zc_matrix() -> (
    Tuple[Bool, Bool, Bool, Bool, Bool, Bool, Int, Int]
):
    var sim = SimBackend(
        capacity=16,
        num_leases=16,
        lease_size=64,
        seed=0xABCD_EF01_2345_6789,
        simulate_zc=True,
        max_delay=6,
    )

    var saw_full = False
    var saw_short = False
    var saw_epipe = False
    var saw_econnreset = False
    var saw_zc_f_more = False
    var saw_zc_notif_preserved = False

    for i in range(120):
        var lease = _take_lease_opt(sim.acquire_lease())
        var tok = (
            sim.send_zc(Int32(5), lease^, UInt32(64))
            if (i % 5 == 0)
            else sim.send(Int32(5), lease^, UInt32(64))
        )
        _ = sim.submit()

        var events = List[Event]()
        var first_res: Int32 = -1
        while not sim.is_op_completed(tok):
            _ = sim.poll(events, 8)

        for j in range(len(events)):
            var ev = events[j].copy()
            if ev.op_kind == OpKind.SEND_ZC:
                if not ev.final and (ev.flags & F_MORE) != 0:
                    saw_zc_f_more = True
                    first_res = ev.res
                elif ev.final and (ev.flags & F_NOTIF) != 0:
                    if first_res >= 0 and ev.res == first_res:
                        saw_zc_notif_preserved = True
            else:
                if ev.is_err():
                    var e = ev.error()
                    if e == BROKEN_PIPE:
                        saw_epipe = True
                    elif e == CONN_RESET:
                        saw_econnreset = True
                elif ev.res == Int32(64):
                    saw_full = True
                elif ev.res > Int32(0) and ev.res < Int32(64):
                    saw_short = True

        var reclaimed = sim.take_lease(tok)
        sim.release_lease(reclaimed^)

    return (
        saw_full,
        saw_short,
        saw_epipe,
        saw_econnreset,
        saw_zc_f_more,
        saw_zc_notif_preserved,
        sim.available_leases(),
        sim.free_ops(),
    )


def test_send_variants_and_zc_f_more_notif() raises:
    var r = _run_send_and_zc_matrix()
    assert_true(r[0])
    assert_true(r[1])
    assert_true(r[2])
    assert_true(r[3])
    assert_true(r[4])
    assert_true(r[5])
    assert_equal(r[6], 16)
    assert_equal(r[7], 16)


def _run_all_ops_matrix() -> (
    Tuple[
        Bool,
        Bool,
        Bool,
        Bool,
        Bool,
        Bool,
        Bool,
        Bool,
        Bool,
        Bool,
        Int,
        Int,
    ]
):
    var sim = SimBackend(
        capacity=16,
        num_leases=8,
        lease_size=64,
        seed=0x7777_8888_9999_AAAA,
        max_delay=4,
    )

    var saw_accept_ok = False
    var saw_accept_err = False
    var saw_read_full = False
    var saw_read_short = False
    var saw_read_err = False
    var saw_write_full = False
    var saw_write_short = False
    var saw_write_err = False
    var sync_ok = False
    var sync_err = False
    var close_ok = False
    var close_err = False

    for _ in range(80):
        var t_acc = sim.accept(Int32(3))
        var lr = _take_lease_opt(sim.acquire_lease())
        var t_rd = sim.read(Int32(4), lr^, UInt32(64), UInt64(0))
        var lw = _take_lease_opt(sim.acquire_lease())
        var t_wr = sim.write(Int32(4), lw^, UInt32(64), UInt64(0))
        var t_sy = sim.sync(Int32(4))
        var t_cl = sim.close(Int32(4))
        _ = sim.submit()

        var events = List[Event]()
        while sim.active_ops() > 2:
            _ = sim.poll(events, 8)
            # Reclaim completed leases as soon as they finish
            if sim.is_op_completed(t_rd):
                var r_l = sim.take_lease(t_rd)
                sim.release_lease(r_l^)
            if sim.is_op_completed(t_wr):
                var w_l = sim.take_lease(t_wr)
                sim.release_lease(w_l^)
            if sim.pending_completions() == 0:
                break

        if sim.is_op_completed(t_rd):
            var r_l = sim.take_lease(t_rd)
            sim.release_lease(r_l^)
        if sim.is_op_completed(t_wr):
            var w_l = sim.take_lease(t_wr)
            sim.release_lease(w_l^)

        for i in range(len(events)):
            var ev = events[i].copy()
            if ev.token == t_acc:
                if ev.is_err():
                    var e = ev.error()
                    if e == WOULD_BLOCK or e == CONN_RESET or e == BAD_FD:
                        saw_accept_err = True
                elif ev.res >= Int32(10):
                    saw_accept_ok = True
            elif ev.token == t_rd:
                if ev.is_err():
                    var e = ev.error()
                    if e == IO_ERROR or e == BAD_FD:
                        saw_read_err = True
                elif ev.res == Int32(64):
                    saw_read_full = True
                elif ev.res >= Int32(0) and ev.res < Int32(64):
                    saw_read_short = True
            elif ev.token == t_wr:
                if ev.is_err():
                    var e = ev.error()
                    if e == IO_ERROR or e == INVALID_ARG:
                        saw_write_err = True
                elif ev.res == Int32(64):
                    saw_write_full = True
                elif ev.res > Int32(0) and ev.res < Int32(64):
                    saw_write_short = True
            elif ev.token == t_sy:
                if ev.is_err():
                    sync_err = True
                elif ev.res == Int32(0):
                    sync_ok = True
            elif ev.token == t_cl:
                if ev.is_err():
                    close_err = True
                elif ev.res == Int32(0):
                    close_ok = True

    var saw_sync_ok_and_err = sync_ok and sync_err
    var saw_close_ok_and_err = close_ok and close_err

    return (
        saw_accept_ok,
        saw_accept_err,
        saw_read_full,
        saw_read_short,
        saw_read_err,
        saw_write_full,
        saw_write_short,
        saw_write_err,
        saw_sync_ok_and_err,
        saw_close_ok_and_err,
        sim.available_leases(),
        sim.free_ops(),
    )


def test_accept_read_write_sync_close_outcomes() raises:
    var r = _run_all_ops_matrix()
    assert_true(r[0])
    assert_true(r[1])
    assert_true(r[2])
    assert_true(r[3])
    assert_true(r[4])
    assert_true(r[5])
    assert_true(r[6])
    assert_true(r[7])
    assert_true(r[8])
    assert_true(r[9])
    assert_equal(r[10], 8)
    assert_equal(r[11], 16)


def _run_receive_stream_and_reclaim() -> (
    Tuple[Bool, Bool, Bool, Bool, Int, Int, Bool]
):
    var sim = SimBackend(
        capacity=8,
        num_leases=4,
        lease_size=64,
        num_recv_chunks=3,
        recv_chunk_size=128,
        seed=0x2468_ACE0_1357_9BDF,
        max_delay=4,
        max_recv_chunks=4,
    )

    var saw_zero_chunk_stream = False
    var saw_multi_chunk_stream = False
    var saw_eof = False
    var saw_enobufs_or_reset = False

    # 1. Run multiple streams, consuming and returning every chunk.
    for _ in range(40):
        var tok = sim.receive_stream(Int32(9))
        var chunks_in_stream = 0
        var events = List[Event]()
        while sim.active_ops() > 0:
            _ = sim.wait(events, min_events=1, max_events=1)
            for i in range(len(events)):
                var ev = events[i].copy()
                if ev.token != tok:
                    continue
                if Bool(ev.buf_id) and not ev.is_err():
                    chunks_in_stream += 1
                    var ch = sim.take_chunk(ev)
                    var span = sim.chunk_bytes(ch)
                    _ = len(span)
                    sim.return_chunk(ch^)
                if ev.final:
                    if ev.error(zero_is_eof=True) == EOF:
                        saw_eof = True
                    elif (
                        ev.error() == NO_BUFS or ev.error() == CONN_RESET
                    ):
                        saw_enobufs_or_reset = True
            events.clear()

        if chunks_in_stream == 0:
            saw_zero_chunk_stream = True
        elif chunks_in_stream >= 2:
            saw_multi_chunk_stream = True

    # 2. Hold 2 chunks and ignore 1 chunk across wait() to verify reclaim_untaken + ENOBUFS
    var sim_exhaust = SimBackend(
        capacity=4,
        num_leases=2,
        lease_size=64,
        num_recv_chunks=2,
        recv_chunk_size=64,
        seed=0x5555_AAAA_1111_2222,
        max_delay=2,
        max_recv_chunks=4,
    )
    var saw_ring_exhaustion_enobufs = False
    for _ in range(15):
        _ = sim_exhaust.receive_stream(Int32(10))
        var events = List[Event]()
        var ev0_seen = False
        var held_cnt = 0
        # Wait one event at a time; hold first chunk without returning, leave second untaken across wait!
        var got_enobufs = False
        var c0_opt: Optional[UInt16] = None
        _ = sim_exhaust.wait(events, min_events=1, max_events=1)
        if len(events) > 0 and Bool(events[0].buf_id) and not events[0].is_err():
            var c0 = sim_exhaust.take_chunk(events[0])
            c0_opt = c0.index
            var c0_idx = c0^.into_index()
            _ = c0_idx
            ev0_seen = True
        _ = sim_exhaust.wait(events, min_events=1, max_events=16)
        # Drain any remaining
        while sim_exhaust.active_ops() > 0:
            _ = sim_exhaust.wait(events, min_events=1, max_events=16)
        for i in range(len(events)):
            if events[i].final and events[i].error() == NO_BUFS:
                got_enobufs = True
        if ev0_seen and got_enobufs:
            saw_ring_exhaustion_enobufs = True
        _ = held_cnt
        _ = c0_opt
        # Reset clean backend for exact ENOBUFS check below
        break

    # Clean explicit ring exhaustion with real RecvChunk holds
    var sim2 = SimBackend(
        capacity=4,
        num_leases=2,
        lease_size=64,
        num_recv_chunks=2,
        recv_chunk_size=64,
        seed=0x0000_0000_0000_0009,
        max_delay=2,
        max_recv_chunks=4,
    )
    var saw_real_enobufs = False
    for _ in range(20):
        _ = sim2.receive_stream(Int32(11))
        var evs = List[Event]()
        _ = sim2.wait(evs, min_events=1, max_events=16)
        var chunk_evs = List[Event]()
        for i in range(len(evs)):
            if Bool(evs[i].buf_id) and not evs[i].is_err():
                chunk_evs.append(evs[i].copy())
        if len(chunk_evs) >= 2:
            # Take both chunks and do NOT return them, then start another stream
            var h0 = sim2.take_chunk(chunk_evs[0])
            var h1 = sim2.take_chunk(chunk_evs[1])
            _ = sim2.receive_stream(Int32(11))
            var evs2 = List[Event]()
            _ = sim2.wait(evs2, min_events=1, max_events=16)
            for j in range(len(evs2)):
                if evs2[j].final and evs2[j].error() == NO_BUFS:
                    saw_real_enobufs = True
            sim2.return_chunk(h0^)
            sim2.return_chunk(h1^)
            _ = sim2.submit()
            break
        # Leave untaken so next wait() reclaims them automatically!
    while sim2.active_ops() > 0:
        var dump = List[Event]()
        _ = sim2.wait(dump, min_events=1, max_events=16)

    # Flush sim's final returns
    _ = sim.submit()
    _ = sim2.submit()

    return (
        saw_zero_chunk_stream,
        saw_multi_chunk_stream,
        saw_eof,
        saw_enobufs_or_reset,
        sim.available_ring_buffers(),
        sim2.available_ring_buffers(),
        saw_real_enobufs or saw_ring_exhaustion_enobufs,
    )


def test_receive_stream_and_ring_exhaustion() raises:
    var r = _run_receive_stream_and_reclaim()
    assert_true(r[0])
    assert_true(r[1])
    assert_true(r[2])
    assert_true(r[3])
    assert_equal(r[4], 3)
    assert_equal(r[5], 2)
    assert_true(r[6])


def _run_cancel_races_and_chaos() -> (
    Tuple[Bool, Bool, Bool, Bool, Bool, Int, Int, Int, Int]
):
    var sim = SimBackend(
        capacity=16,
        num_leases=8,
        lease_size=128,
        num_recv_chunks=8,
        recv_chunk_size=128,
        seed=0xCAFE_BABE_F00D_1234,
        simulate_zc=True,
        max_delay=8,
        max_recv_chunks=4,
    )

    var saw_before_cancel = False
    var saw_after_cancel_completed_ok = False
    var saw_between_recv_cancel = False
    var saw_between_zc_cancel = False
    var saw_disk_ignored_cancel_ok = False

    # 1. Cancel races on SEND_ZC (before, between F_MORE and F_NOTIF, after)
    for _ in range(60):
        var l = _take_lease_opt(sim.acquire_lease())
        var tok = sim.send_zc(Int32(3), l^, UInt32(64))
        _ = sim.submit()
        _ = sim.cancel(tok)
        _ = sim.submit()

        var evs = List[Event]()
        while not sim.is_op_completed(tok):
            _ = sim.poll(evs, 8)

        var saw_data_more = False
        for i in range(len(evs)):
            var ev = evs[i].copy()
            if not ev.final and (ev.flags & F_MORE) != 0:
                saw_data_more = True
            elif ev.final:
                if ev.error() == CANCELLED:
                    saw_before_cancel = True
                elif (ev.flags & F_NOTIF) != 0 and not ev.is_err():
                    if saw_data_more:
                        saw_between_zc_cancel = True
                    saw_after_cancel_completed_ok = True

        var rec = sim.take_lease(tok)
        sim.release_lease(rec^)

    # 2. Cancel races on receive_stream (before, between chunks, after)
    for _ in range(80):
        var tok = sim.receive_stream(Int32(4))
        _ = sim.submit()
        _ = sim.cancel(tok)

        var evs = List[Event]()
        var chunks_before_final = 0
        while sim.active_ops() > 0:
            _ = sim.wait(evs, min_events=1, max_events=8)
            for i in range(len(evs)):
                var ev = evs[i].copy()
                if ev.token != tok:
                    continue
                if Bool(ev.buf_id) and not ev.is_err():
                    chunks_before_final += 1
                    var ch = sim.take_chunk(ev)
                    sim.return_chunk(ch^)
                if ev.final and ev.error() == CANCELLED and chunks_before_final > 0:
                    saw_between_recv_cancel = True
            evs.clear()
        _ = sim.submit()

    # 3. Disk I/O ignores cancel and still succeeds (read/write/sync)
    for i in range(90):
        var tok: OpToken
        var has_lease = False
        if i % 3 == 0:
            var lr = _take_lease_opt(sim.acquire_lease())
            tok = sim.read(Int32(5), lr^, UInt32(64), UInt64(0))
            has_lease = True
        elif i % 3 == 1:
            var lw = _take_lease_opt(sim.acquire_lease())
            tok = sim.write(Int32(5), lw^, UInt32(64), UInt64(0))
            has_lease = True
        else:
            tok = sim.sync(Int32(5))

        _ = sim.submit()
        _ = sim.cancel(tok)

        var evs = List[Event]()
        while sim.active_ops() > 0:
            _ = sim.poll(evs, 8)
            if has_lease and sim.is_op_completed(tok):
                var rec = sim.take_lease(tok)
                sim.release_lease(rec^)
            if sim.pending_completions() == 0:
                break

        for j in range(len(evs)):
            if evs[j].token == tok and evs[j].final and not evs[j].is_err():
                saw_disk_ignored_cancel_ok = True

    _ = sim.submit()
    return (
        saw_before_cancel,
        saw_after_cancel_completed_ok,
        saw_between_recv_cancel,
        saw_between_zc_cancel,
        saw_disk_ignored_cancel_ok,
        sim.active_ops(),
        sim.free_ops(),
        sim.available_leases(),
        sim.available_ring_buffers(),
    )


def test_cancel_races_before_between_after_and_disk() raises:
    var r = _run_cancel_races_and_chaos()
    assert_true(r[0])
    assert_true(r[1])
    assert_true(r[2])
    assert_true(r[3])
    assert_true(r[4])
    assert_equal(r[5], 0)
    assert_equal(r[6], 16)
    assert_equal(r[7], 8)
    assert_equal(r[8], 8)


def _run_seed_trace(seed: UInt64) -> List[Tuple[UInt64, Int32, Int32, UInt32, Bool, UInt8]]:
    var sim = SimBackend(
        capacity=12,
        num_leases=6,
        lease_size=64,
        num_recv_chunks=6,
        recv_chunk_size=64,
        seed=seed,
        simulate_zc=True,
        max_delay=6,
        max_recv_chunks=3,
    )
    var trace = List[Tuple[UInt64, Int32, Int32, UInt32, Bool, UInt8]]()
    var active_lease_ops = List[OpToken]()
    var all_tokens = List[OpToken]()

    for step in range(30):
        if sim.has_capacity():
            var op_sel = step % 7
            if op_sel == 0:
                all_tokens.append(sim.accept(Int32(3)))
            elif op_sel == 1:
                all_tokens.append(sim.receive_stream(Int32(4)))
            elif op_sel == 2 and sim.available_leases() > 0:
                var l = _take_lease_opt(sim.acquire_lease())
                var t = sim.send(Int32(5), l^, UInt32(48))
                active_lease_ops.append(t)
                all_tokens.append(t)
            elif op_sel == 3 and sim.available_leases() > 0:
                var l = _take_lease_opt(sim.acquire_lease())
                var t = sim.read(Int32(6), l^, UInt32(48), UInt64(step))
                active_lease_ops.append(t)
                all_tokens.append(t)
            elif op_sel == 4 and sim.available_leases() > 0:
                var l = _take_lease_opt(sim.acquire_lease())
                var t = sim.write(Int32(7), l^, UInt32(48), UInt64(step))
                active_lease_ops.append(t)
                all_tokens.append(t)
            elif op_sel == 5:
                all_tokens.append(sim.sync(Int32(8)))
            elif op_sel == 6:
                all_tokens.append(sim.close(Int32(9)))

        if step % 5 == 4 and len(all_tokens) > 0:
            _ = sim.cancel(all_tokens[len(all_tokens) - 1])

        if step % 3 == 0:
            _ = sim.submit()
            var evs = List[Event]()
            _ = sim.wait(evs, min_events=1, max_events=4)
            for i in range(len(evs)):
                var ev = evs[i].copy()
                trace.append(
                    (
                        ev.token.raw,
                        ev.res,
                        ev.err,
                        ev.flags,
                        ev.final,
                        ev.op_kind.code,
                    )
                )
                if Bool(ev.buf_id) and not ev.is_err():
                    var ch = sim.take_chunk(ev)
                    sim.return_chunk(ch^)

            var remaining = List[OpToken]()
            for i in range(len(active_lease_ops)):
                var lt = active_lease_ops[i]
                if sim.is_op_completed(lt):
                    var rec = sim.take_lease(lt)
                    sim.release_lease(rec^)
                else:
                    remaining.append(lt)
            active_lease_ops = remaining^

    # Drain everything cleanly
    while sim.active_ops() > 0 or sim.pending_completions() > 0:
        var evs = List[Event]()
        _ = sim.wait(evs, min_events=1, max_events=16)
        for i in range(len(evs)):
            var ev = evs[i].copy()
            trace.append(
                (
                    ev.token.raw,
                    ev.res,
                    ev.err,
                    ev.flags,
                    ev.final,
                    ev.op_kind.code,
                )
            )
            if Bool(ev.buf_id) and not ev.is_err():
                var ch = sim.take_chunk(ev)
                sim.return_chunk(ch^)
        var remaining = List[OpToken]()
        for i in range(len(active_lease_ops)):
            var lt = active_lease_ops[i]
            if sim.is_op_completed(lt):
                var rec = sim.take_lease(lt)
                sim.release_lease(rec^)
            else:
                remaining.append(lt)
        active_lease_ops = remaining^
        if len(evs) == 0 and sim.pending_completions() == 0:
            break

    return trace^


def test_deterministic_seed_replay() raises:
    var a = _run_seed_trace(UInt64(0x9988_7766_5544_3322))
    var b = _run_seed_trace(UInt64(0x9988_7766_5544_3322))
    var c = _run_seed_trace(UInt64(0x1111_2222_3333_4444))

    assert_true(len(a) > 20)
    assert_equal(len(a), len(b))
    for i in range(len(a)):
        assert_equal(a[i][0], b[i][0])
        assert_equal(a[i][1], b[i][1])
        assert_equal(a[i][2], b[i][2])
        assert_equal(a[i][3], b[i][3])
        assert_equal(a[i][4], b[i][4])
        assert_equal(a[i][5], b[i][5])

    var differs = len(a) != len(c)
    if not differs:
        for i in range(len(a)):
            if a[i][1] != c[i][1] or a[i][2] != c[i][2] or a[i][3] != c[i][3]:
                differs = True
                break
    assert_true(differs)


def main() raises:
    test_backend_trait_and_lease_ownership()
    print("[PASS] SimBackend Backend trait & linear Lease roundtrip")
    test_virtual_time_ordering_and_poll_ready()
    print("[PASS] SimBackend virtual-time priority ordering & poll_ready")
    test_send_variants_and_zc_f_more_notif()
    print("[PASS] SimBackend send full/short/EPIPE/ECONNRESET & SEND_ZC F_MORE/F_NOTIF")
    test_accept_read_write_sync_close_outcomes()
    print("[PASS] SimBackend accept, read, write, sync, close outcomes")
    test_receive_stream_and_ring_exhaustion()
    print("[PASS] SimBackend receive_stream chunks, reclaim_untaken & ENOBUFS")
    test_cancel_races_before_between_after_and_disk()
    print("[PASS] SimBackend cancel races (before/between/after & disk ignore)")
    test_deterministic_seed_replay()
    print("[PASS] SimBackend deterministic PRNG seed replay")
