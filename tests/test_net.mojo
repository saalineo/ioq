from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    BROKEN_PIPE,
    Event,
    Lease,
    NO_BUFS,
    OK,
    OpKind,
    OpToken,
    RecvChunk,
    SimBackend,
    StreamDispatcher,
    TcpListener,
    TcpStream,
)


def _take_opt_lease(var opt: Optional[Lease]) -> Lease:
    return opt^._unsafe_take_element()


def test_partial_send_state_machine_and_single_inflight() raises:
    var sim = SimBackend(
        capacity=8,
        num_leases=4,
        lease_size=4096,
        num_recv_chunks=8,
        seed=42,
        simulate_zc=False,
    )
    var stream = TcpStream(Int32(10))

    var l1 = _take_opt_lease(sim.acquire_lease())
    var tok1 = stream.start_send(sim, l1^, UInt32(1000), UInt32(64))
    assert_true(stream.has_in_flight_send())
    assert_equal(stream.send_offset, UInt32(64))
    assert_equal(stream.send_length, UInt32(1000))

    # At most one in-flight send token per TcpStream; second send rejects and frees lease.
    var l2 = _take_opt_lease(sim.acquire_lease())
    var rejected = False
    try:
        _ = stream.start_send(sim, l2^, UInt32(100))
    except:
        rejected = True
    assert_true(rejected)
    assert_equal(sim._leases.available(), 3)  # l2 was returned on rejection

    # Simulate partial CQE completion: 300 of 1000 bytes sent.
    _ = sim._ops.on_completion(tok1.raw, 300, 0, UInt32(0))
    var ev_partial = Event(
        tok1, Int32(300), UInt32(0), None, True, Int32(0), OpKind.SEND
    )
    var out1 = stream.on_send_completion(sim, ev_partial)
    assert_false(out1.completed)
    assert_true(out1.resubmitted)
    assert_equal(out1.bytes_transferred, 300)
    assert_equal(out1.total_sent, 300)
    assert_equal(out1.error, OK)
    assert_true(stream.has_in_flight_send())
    assert_equal(stream.send_offset, UInt32(364))
    assert_equal(stream.send_length, UInt32(700))

    # Simulate final CQE completion: remaining 700 bytes sent.
    var tok2 = stream.send_token.unsafe_value()
    _ = sim._ops.on_completion(tok2.raw, 700, 0, UInt32(0))
    var ev_done = Event(
        tok2, Int32(700), UInt32(0), None, True, Int32(0), OpKind.SEND
    )
    var out2 = stream.on_send_completion(sim, ev_done)
    assert_true(out2.completed)
    assert_false(out2.resubmitted)
    assert_equal(out2.bytes_transferred, 700)
    assert_equal(out2.total_sent, 1000)
    assert_equal(out2.error, OK)
    assert_false(stream.has_in_flight_send())
    assert_equal(sim._leases.available(), 4)  # l1 returned to pool

    # Fatal error returns Lease to LeasePool and reports error.
    var l3 = _take_opt_lease(sim.acquire_lease())
    var tok3 = stream.start_send(sim, l3^, UInt32(256))
    _ = sim._ops.on_completion(tok3.raw, -32, -32, UInt32(0))
    var ev_err = Event(
        tok3, Int32(-32), UInt32(0), None, True, Int32(-32), OpKind.SEND
    )
    var out3 = stream.on_send_completion(sim, ev_err)
    assert_true(out3.completed)
    assert_equal(out3.error, BROKEN_PIPE)
    assert_false(stream.has_in_flight_send())
    assert_equal(sim._leases.available(), 4)

    sim.free_pools()


def test_enobufs_rearm_on_chunk_return() raises:
    var sim = SimBackend(
        capacity=16,
        num_leases=4,
        lease_size=4096,
        num_recv_chunks=2,
        seed=7,
    )
    var disp = StreamDispatcher()
    var s_idx = disp.add_stream(Int32(21))
    assert_true(disp.start_recv(s_idx, sim))
    assert_true(disp.streams[s_idx].recv_active)
    var recv_tok = disp.streams[s_idx].recv_token.unsafe_value()

    # Simulate kernel buffer ring exhaustion: deliver 1 chunk (bid 0), then -ENOBUFS (-105).
    var bid = UInt16(0)
    var ev_chunk = Event(
        recv_tok,
        Int32(64),
        UInt32(1 << 0) | UInt32(1 << 1),  # F_BUFFER | F_MORE
        bid,
        False,
        Int32(0),
        OpKind.RECV_MULTISHOT,
        sim._recv.generation(bid),
    )
    sim._recv.on_kernel_deliver(bid, ev_chunk)
    _ = disp.on_event(sim, ev_chunk)

    _ = sim._ops.on_completion(recv_tok.raw, -105, -105, UInt32(0))
    var ev_enobufs = Event(
        recv_tok,
        Int32(-105),
        UInt32(0),
        None,
        True,
        Int32(-105),
        OpKind.RECV_MULTISHOT,
    )
    _ = disp.on_event(sim, ev_enobufs)

    assert_equal(disp.paused_recv_count(), 1)
    assert_false(disp.streams[s_idx].recv_active)
    assert_true(disp.streams[s_idx].recv_paused)

    # Take and return the held chunk through StreamDispatcher.return_chunk -> re-arms!
    var ch = sim.take_chunk(ev_chunk)
    var rearmed = disp.return_chunk(sim, ch^)
    assert_equal(rearmed, 1)
    assert_equal(disp.paused_recv_count(), 0)
    assert_true(disp.streams[s_idx].recv_active)
    assert_false(disp.streams[s_idx].recv_paused)

    sim.free_pools()


def test_overload_backpressure_and_resume() raises:
    # Small OpTable capacity=1 to force overload backpressure.
    var sim = SimBackend(
        capacity=1,
        num_leases=2,
        lease_size=4096,
        num_recv_chunks=4,
        seed=11,
        simulate_zc=False,
    )
    var disp = StreamDispatcher()
    var l_idx = disp.add_listener(Int32(30))
    var s_idx = disp.add_stream(Int32(31))

    # Occupy the single OpTable slot with a send.
    var lease = _take_opt_lease(sim.acquire_lease())
    var send_tok = disp.send(s_idx, sim, lease^, UInt32(128))
    assert_false(sim.has_capacity())

    # Overload backpressure: accept and receive_stream pause instead of exhausting OpTable.
    assert_false(disp.start_accept(l_idx, sim))
    assert_false(disp.start_recv(s_idx, sim))
    assert_true(disp.listeners[l_idx].accept_paused)
    assert_true(disp.streams[s_idx].recv_paused)
    assert_equal(disp.paused_accept_count(), 1)
    assert_equal(disp.paused_recv_count(), 1)

    # Complete the in-flight send to free the OpTable slot.
    _ = sim._ops.on_completion(send_tok.raw, 128, 0, UInt32(0))
    var ev_send = Event(
        send_tok, Int32(128), UInt32(0), None, True, Int32(0), OpKind.SEND
    )
    _ = disp.on_event(sim, ev_send)
    assert_true(sim.has_capacity())

    # rearm_paused prioritizes existing paused_recv streams (takes the 1 slot),
    # while paused_accept waits until capacity frees up again.
    var rearmed = disp.rearm_paused(sim)
    assert_equal(rearmed, 1)
    assert_true(disp.streams[s_idx].recv_active)
    assert_equal(disp.paused_recv_count(), 0)
    assert_equal(disp.paused_accept_count(), 1)

    sim.free_pools()


def main() raises:
    test_partial_send_state_machine_and_single_inflight()
    print("[PASS] TcpStream partial-send state machine, single in-flight token, and Lease return")
    test_enobufs_rearm_on_chunk_return()
    print("[PASS] ENOBUFS paused_recv tracking and re-arm")
    test_overload_backpressure_and_resume()
    print("[PASS] Overload backpressure pauses accept/recv when OpTable full and resumes on capacity")
