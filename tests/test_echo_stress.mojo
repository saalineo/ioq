from std.memory import OpaquePointer
from std.testing import assert_equal, assert_true
from src.ioq import (
    EchoServer,
    Event,
    OpKind,
    OpToken,
    RecvBufState,
    SimBackend,
    StreamDispatcher,
    TokenCodec,
)
from src.sys.liburing import (
    shim_close_fd,
    shim_fd_recv,
    shim_fd_send,
    shim_fd_set_rcvbuf,
    shim_fd_shutdown_wr,
    shim_monotonic_ns,
    shim_poll_rw,
    shim_tcp_connect,
    shim_tcp_set_linger_rst,
    shim_tcp_set_nodelay,
)


def _connect_client(port: Int32) raises -> Int32:
    var fd = shim_tcp_connect("127.0.0.1", UInt16(port), nonblock=True)
    if fd < 0:
        raise Error("shim_tcp_connect failed: " + String(fd))
    _ = shim_tcp_set_nodelay(fd, True)
    return fd


def _drive_echo(
    mut server: EchoServer,
    cfd: Int32,
    payload: List[UInt8],
    timeout_ns: UInt64 = UInt64(10_000_000_000),
) raises -> List[UInt8]:
    var sent = 0
    var total = len(payload)
    var received = List[UInt8](capacity=total)
    var scratch = List[UInt8](length=4096, fill=UInt8(0))
    var start = shim_monotonic_ns()

    while len(received) < total:
        if shim_monotonic_ns() - start > timeout_ns:
            raise Error(
                "echo timed out: sent="
                + String(sent)
                + "/"
                + String(total)
                + " recv="
                + String(len(received))
            )
        if sent < total:
            var ptr = (
                payload.unsafe_ptr()
                .unsafe_offset(sent)
                .unsafe_mut_cast[False]()
                .unsafe_origin_cast[ImmAnyOrigin]()
            )
            var n = shim_fd_send(
                cfd,
                OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
                total - sent,
            )
            if n > 0:
                sent += n

        _ = server.step(UInt64(500_000))

        while len(received) < total:
            var rptr = scratch.unsafe_ptr()
            var r = shim_fd_recv(
                cfd,
                OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(rptr)),
                len(scratch),
            )
            if r > 0:
                for i in range(r):
                    received.append(scratch[i])
            else:
                break

    return received^


def _drain_closed(
    mut server: EchoServer,
    expected_closed: Int,
    timeout_ns: UInt64 = UInt64(10_000_000_000),
) raises:
    var start = shim_monotonic_ns()
    while server.total_closed < expected_closed:
        if shim_monotonic_ns() - start > timeout_ns:
            raise Error(
                "timed out waiting for closed="
                + String(expected_closed)
                + " got="
                + String(server.total_closed)
            )
        _ = server.step(UInt64(1_000_000))


def test_1_close_reuse_slot_old_completion() raises:
    """Close a stream, reuse its slot, then deliver the old completion."""
    var sim = SimBackend(
        capacity=16,
        num_leases=8,
        lease_size=256,
        num_recv_chunks=8,
        recv_chunk_size=256,
        seed=1,
    )
    var disp = StreamDispatcher()
    var s0 = disp.add_stream(100)
    assert_equal(s0, 0)
    assert_true(disp.start_recv(s0, sim))
    var old_recv_tok = disp.streams[s0].recv_token.unsafe_value()

    # Release stream 0 and reuse slot 0 for a new connection (fd=101).
    disp.release_stream(s0)
    assert_equal(disp.active_stream_count(), 0)
    var s1 = disp.add_stream(101)
    assert_equal(s1, 0)
    assert_true(disp.start_recv(s1, sim))
    var new_recv_tok = disp.streams[s1].recv_token.unsafe_value()
    assert_true(new_recv_tok != old_recv_tok)

    # Deliver old completion for the closed stream's token.
    var stale_ev = Event(
        old_recv_tok, Int32(-104), UInt32(0), None, True, Int32(0), OpKind.RECV_MULTISHOT
    )
    assert_equal(disp.find_stream_by_recv_token(old_recv_tok), -1)
    _ = disp.on_event(sim, stale_ev)

    # New connection on slot 0 must be completely unaffected.
    assert_true(not disp.streams[s1].closed)
    assert_true(disp.streams[s1].recv_active)
    assert_true(disp.streams[s1].recv_token.unsafe_value() == new_recv_tok)
    assert_equal(disp.find_stream_by_recv_token(new_recv_tok), s1)
    print("[PASS] C1: Close stream, reuse slot, old completion leaves new connection unaffected")


def test_2_reuse_op_index_new_generation() raises:
    """Reuse an op index with a new generation -> old token is rejected."""
    var sim = SimBackend(
        capacity=4,
        num_leases=4,
        lease_size=256,
        num_recv_chunks=4,
        recv_chunk_size=256,
        seed=2,
    )
    var disp = StreamDispatcher()
    var s0 = disp.add_stream(200)
    var l1 = sim.acquire_lease()^._unsafe_take_element()
    var old_tok = disp.send(s0, sim, l1^, UInt32(16))
    var old_idx = TokenCodec.decode_index(old_tok.raw)
    var old_gen = TokenCodec.decode_generation(old_tok.raw)

    # Complete old_tok via OpTable / SimBackend by stepping or direct OpTable completion.
    var done_ev = Event(old_tok, Int32(16), UInt32(0), None, True, Int32(0), OpKind.SEND)
    _ = sim._ops.on_completion(old_tok.raw, 16, 0, 0)
    _ = disp.on_event(sim, done_ev)

    # Now start a new send which reuses the same op index with bumped generation.
    var l2 = sim.acquire_lease()^._unsafe_take_element()
    var new_tok = disp.send(s0, sim, l2^, UInt32(16))
    assert_equal(TokenCodec.decode_index(new_tok.raw), old_idx)
    assert_true(TokenCodec.decode_generation(new_tok.raw) != old_gen)

    # Old token must be rejected by both OpTable and StreamDispatcher.
    assert_equal(disp.find_stream_by_send_token(old_tok), -1)
    assert_true(not sim._ops.on_completion(old_tok.raw, 16, 0, 0))
    assert_equal(disp.find_stream_by_send_token(new_tok), s0)
    print("[PASS] C2: Reuse op index with new generation rejects old token")


def test_3_partial_sends_large_slow_reader() raises:
    """Force partial sends (128 KB payload, slow reader) -> all bytes arrive in order."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        num_leases=16,
        lease_size=4096,
        num_recv_chunks=64,
        recv_chunk_size=4096,
    )
    var cfd = _connect_client(server.port)
    _ = shim_fd_set_rcvbuf(cfd, Int32(2048))

    var size = 131072
    var payload = List[UInt8](capacity=size)
    for i in range(size):
        payload.append(UInt8((i * 73 + 19) & 0xFF))

    var echoed = _drive_echo(server, cfd, payload)
    assert_equal(len(echoed), size)
    for i in range(size):
        if echoed[i] != payload[i]:
            raise Error("partial send mismatch at byte " + String(i))

    _ = shim_fd_shutdown_wr(cfd)
    _drain_closed(server, 1)
    _ = shim_close_fd(cfd)
    assert_true(server.shutdown())
    print("[PASS] C3: Partial sends (128 KB + slow reader) arrive in order")


def test_4_recv_while_send_in_flight() raises:
    """Receive more data while a send is in flight -> outbox drains, nothing lost or duplicated."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        num_leases=8,
        lease_size=1024,
        num_recv_chunks=64,
        recv_chunk_size=1024,
    )
    var cfd = _connect_client(server.port)
    _ = shim_fd_set_rcvbuf(cfd, Int32(1024))

    # Blast 32 KB before reading anything back so outbox queues while sends are in flight.
    var size = 32768
    var payload = List[UInt8](capacity=size)
    for i in range(size):
        payload.append(UInt8((i * 29 + 5) & 0xFF))

    var sent = 0
    while sent < size:
        var ptr = (
            payload.unsafe_ptr()
            .unsafe_offset(sent)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )
        var n = shim_fd_send(
            cfd,
            OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
            size - sent,
        )
        if n > 0:
            sent += n
        _ = server.step(UInt64(200_000))

    # Now drain all echoed bytes.
    var received = List[UInt8](capacity=size)
    var scratch = List[UInt8](length=4096, fill=UInt8(0))
    var start = shim_monotonic_ns()
    while len(received) < size:
        if shim_monotonic_ns() - start > UInt64(10_000_000_000):
            raise Error("outbox drain timed out: got=" + String(len(received)))
        _ = server.step(UInt64(500_000))
        while len(received) < size:
            var r = shim_fd_recv(
                cfd,
                OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(scratch.unsafe_ptr())),
                len(scratch),
            )
            if r > 0:
                for i in range(r):
                    received.append(scratch[i])
            else:
                break

    assert_equal(len(received), size)
    for i in range(size):
        if received[i] != payload[i]:
            raise Error("outbox mismatch at byte " + String(i))

    _ = shim_fd_shutdown_wr(cfd)
    _drain_closed(server, 1)
    _ = shim_close_fd(cfd)
    assert_true(server.shutdown())
    print("[PASS] C4: Recv while send in flight drains outbox with no loss/duplication")


def test_5_peer_rst_with_send_pending() raises:
    """Peer closes/resets with a send pending -> stream closes once, lease returned."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        num_leases=8,
        lease_size=65536,
        num_recv_chunks=32,
        recv_chunk_size=4096,
    )
    var cfd = _connect_client(server.port)
    _ = shim_fd_set_rcvbuf(cfd, Int32(2048))
    assert_equal(shim_tcp_set_linger_rst(cfd), Int32(0))

    var payload = List[UInt8](length=32768, fill=UInt8(0xCD))
    var sent = 0
    while sent < 32768:
        var ptr = (
            payload.unsafe_ptr()
            .unsafe_offset(sent)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )
        var n = shim_fd_send(
            cfd,
            OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
            32768 - sent,
        )
        if n > 0:
            sent += n
        _ = server.step(UInt64(500_000))
        if server.total_accepted >= 1 and sent >= 16384:
            break

    _ = shim_close_fd(cfd)
    _drain_closed(server, 1)
    assert_equal(server.total_closed, 1)
    assert_equal(server.backend.available_leases(), 8)
    assert_equal(server.disp.active_stream_count(), 0)
    assert_true(server.shutdown())
    print("[PASS] C5: Peer RST with send pending closes once and returns lease")


def test_6_exhaust_bufs_and_ops_resumes() raises:
    """Run out of recv buffers or op slots -> paused connections resume."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        backlog=32,
        sq_entries=32,
        op_capacity=12,
        num_leases=4,
        lease_size=512,
        num_recv_chunks=8,
        recv_chunk_size=512,
    )
    var num_clients = 16
    var msg_len = 64
    var fds = List[Int32](capacity=num_clients)
    var sent = List[Int](length=num_clients, fill=0)
    var recv_bufs = List[List[UInt8]](capacity=num_clients)
    for _ in range(num_clients):
        fds.append(_connect_client(server.port))
        recv_bufs.append(List[UInt8](capacity=msg_len))

    var scratch = List[UInt8](length=256, fill=UInt8(0))
    var done = 0
    var start = shim_monotonic_ns()
    while done < num_clients:
        if shim_monotonic_ns() - start > UInt64(15_000_000_000):
            raise Error("paused resume timed out: done=" + String(done))
        for i in range(num_clients):
            if sent[i] < msg_len:
                var p = List[UInt8](length=msg_len, fill=UInt8(0x41 + (i % 26)))
                var ptr = (
                    p.unsafe_ptr()
                    .unsafe_offset(sent[i])
                    .unsafe_mut_cast[False]()
                    .unsafe_origin_cast[ImmAnyOrigin]()
                )
                var n = shim_fd_send(
                    fds[i],
                    OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
                    msg_len - sent[i],
                )
                if n > 0:
                    sent[i] += n
        _ = server.step(UInt64(500_000))
        for i in range(num_clients):
            if len(recv_bufs[i]) < msg_len:
                while len(recv_bufs[i]) < msg_len:
                    var r = shim_fd_recv(
                        fds[i],
                        OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(scratch.unsafe_ptr())),
                        len(scratch),
                    )
                    if r > 0:
                        for k in range(r):
                            recv_bufs[i].append(scratch[k])
                    else:
                        break
                if len(recv_bufs[i]) == msg_len:
                    done += 1
                    _ = shim_fd_shutdown_wr(fds[i])

    _drain_closed(server, num_clients)
    for i in range(num_clients):
        _ = shim_close_fd(fds[i])
    assert_equal(server.total_closed, num_clients)
    assert_true(server.shutdown())
    print("[PASS] C6: Exhausted op slots/recv buffers resumed and echoed all 16 clients")


def test_7_churn_10000_cycles() raises:
    """10,000 connect/disconnect cycles -> stream count and free slots return to baseline."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        backlog=128,
        sq_entries=256,
        op_capacity=256,
        num_leases=64,
        lease_size=1024,
        num_recv_chunks=256,
        recv_chunk_size=1024,
    )
    var baseline_free_ops = server.backend._ops.free_count()
    var baseline_leases = server.backend.available_leases()

    var total_cycles = 10000
    var batch = 25
    var payload = List[UInt8](length=32, fill=UInt8(0x55))
    var scratch = List[UInt8](length=64, fill=UInt8(0))

    var completed = 0
    while completed < total_cycles:
        var cur_batch = batch if (total_cycles - completed) >= batch else (total_cycles - completed)
        var fds = List[Int32](capacity=cur_batch)
        var got = List[Int](length=cur_batch, fill=0)
        for _ in range(cur_batch):
            var fd = _connect_client(server.port)
            _ = shim_tcp_set_linger_rst(fd)
            fds.append(fd)

        var sent = List[Int](length=cur_batch, fill=0)
        var done_batch = 0
        while done_batch < cur_batch:
            for i in range(cur_batch):
                if sent[i] < 32:
                    var ptr = (
                        payload.unsafe_ptr()
                        .unsafe_offset(sent[i])
                        .unsafe_mut_cast[False]()
                        .unsafe_origin_cast[ImmAnyOrigin]()
                    )
                    var n = shim_fd_send(
                        fds[i],
                        OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
                        32 - sent[i],
                    )
                    if n > 0:
                        sent[i] += n
            _ = server.step(UInt64(200_000))
            for i in range(cur_batch):
                if got[i] < 32:
                    while got[i] < 32:
                        var r = shim_fd_recv(
                            fds[i],
                            OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(scratch.unsafe_ptr())),
                            len(scratch),
                        )
                        if r > 0:
                            got[i] += r
                        else:
                            break
                    if got[i] == 32:
                        done_batch += 1

        for i in range(cur_batch):
            _ = shim_close_fd(fds[i])
        completed += cur_batch
        _drain_closed(server, completed)

    assert_equal(server.total_accepted, total_cycles)
    assert_equal(server.total_closed, total_cycles)
    assert_equal(server.disp.active_stream_count(), 0)
    assert_true(len(server.disp.streams) <= batch * 2)
    assert_equal(server.backend._ops.free_count(), baseline_free_ops)
    assert_equal(server.backend.available_leases(), baseline_leases)
    assert_true(server.shutdown())
    print("[PASS] C7: 10,000 connect/disconnect cycles returned stream count & slots to baseline")


def test_8_512_clients_unique_patterns() raises:
    """512 clients, each sending a unique pattern -> every client gets back its exact bytes."""
    var num_clients = 512
    var msg_len = 128
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        backlog=1024,
        sq_entries=1024,
        op_capacity=2048,
        num_leases=512,
        lease_size=4096,
        num_recv_chunks=1024,
        recv_chunk_size=4096,
    )

    var fds = List[Int32](capacity=num_clients)
    var sent_counts = List[Int](length=num_clients, fill=0)
    var recv_bufs = List[List[UInt8]](capacity=num_clients)
    var payloads = List[List[UInt8]](capacity=num_clients)

    for i in range(num_clients):
        fds.append(_connect_client(server.port))
        recv_bufs.append(List[UInt8](capacity=msg_len))
        var p = List[UInt8](capacity=msg_len)
        for j in range(msg_len):
            p.append(UInt8(((i * 17) ^ (j * 31) ^ (i >> 3)) & 0xFF))
        payloads.append(p^)

    var scratch = List[UInt8](length=512, fill=UInt8(0))
    var done_clients = 0
    var start = shim_monotonic_ns()
    while done_clients < num_clients:
        if shim_monotonic_ns() - start > UInt64(20_000_000_000):
            raise Error("512 clients timed out: done=" + String(done_clients))
        for i in range(num_clients):
            if sent_counts[i] < msg_len:
                var ptr = (
                    payloads[i].unsafe_ptr()
                    .unsafe_offset(sent_counts[i])
                    .unsafe_mut_cast[False]()
                    .unsafe_origin_cast[ImmAnyOrigin]()
                )
                var n = shim_fd_send(
                    fds[i],
                    OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
                    msg_len - sent_counts[i],
                )
                if n > 0:
                    sent_counts[i] += n
        _ = server.step(UInt64(500_000))
        for i in range(num_clients):
            if len(recv_bufs[i]) < msg_len:
                while len(recv_bufs[i]) < msg_len:
                    var r = shim_fd_recv(
                        fds[i],
                        OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(scratch.unsafe_ptr())),
                        len(scratch),
                    )
                    if r > 0:
                        for k in range(r):
                            recv_bufs[i].append(scratch[k])
                    else:
                        break
                if len(recv_bufs[i]) == msg_len:
                    done_clients += 1
                    _ = shim_fd_shutdown_wr(fds[i])

    for i in range(num_clients):
        assert_equal(len(recv_bufs[i]), msg_len)
        for j in range(msg_len):
            if recv_bufs[i][j] != payloads[i][j]:
                raise Error("512 client mismatch client=" + String(i) + " byte=" + String(j))

    _drain_closed(server, num_clients)
    for i in range(num_clients):
        _ = shim_close_fd(fds[i])
    assert_true(server.shutdown())
    print("[PASS] C8: 512 clients each echoed exact unique 128 B pattern")


def test_9_shutdown_under_load() raises:
    """Shut down under load -> no crash, no hang."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        backlog=128,
        sq_entries=256,
        op_capacity=512,
        num_leases=64,
        lease_size=4096,
        num_recv_chunks=256,
        recv_chunk_size=4096,
    )
    var num_clients = 64
    var fds = List[Int32](capacity=num_clients)
    var payload = List[UInt8](length=256, fill=UInt8(0x7E))
    for _ in range(num_clients):
        fds.append(_connect_client(server.port))

    # Drive a few steps with active sends/recvs in flight.
    for _ in range(10):
        for i in range(num_clients):
            _ = shim_fd_send(
                fds[i],
                OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(payload.unsafe_ptr())),
                len(payload),
            )
        _ = server.step(UInt64(500_000))

    assert_true(server.shutdown(UInt64(2_000_000_000)))
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)
    for i in range(num_clients):
        _ = shim_close_fd(fds[i])
    print("[PASS] C9: Shutdown under load completed cleanly with 0 in-flight ops")


def test_10_partial_send_from_chunk() raises:
    """Partial send from a RecvChunk advances offset, resubmits, and returns chunk once."""
    var sim = SimBackend(
        capacity=8,
        num_leases=4,
        lease_size=256,
        num_recv_chunks=4,
        recv_chunk_size=256,
        seed=10,
    )
    var disp = StreamDispatcher()
    var s0 = disp.add_stream(100)
    var rtok = sim.receive_stream(100)
    var rev = sim._recv.deliver_event(
        UInt16(0), rtok, Int32(100), UInt32(0), OpKind.RECV_MULTISHOT
    )
    var chunk = sim.take_chunk(rev)
    var tok1 = disp.send_chunk(s0, sim, chunk^, UInt32(100), UInt32(0))
    assert_equal(sim._recv.count_in_state(RecvBufState.Taken), 1)
    assert_true(disp.streams[s0].has_in_flight_send())
    assert_true(disp.streams[s0].send_is_chunk)

    # Simulate partial send of 40 bytes.
    assert_true(sim._ops.on_completion(tok1.raw, 40, 0, 0))
    var ev1 = Event(tok1, Int32(40), UInt32(0), None, True, Int32(0), OpKind.SEND)
    _ = disp.on_event(sim, ev1)
    assert_true(disp.last_send_outcome)
    var out1 = disp.last_send_outcome.unsafe_value().copy()
    assert_true(not out1.completed)
    assert_true(out1.resubmitted)
    assert_equal(disp.streams[s0].send_offset, UInt32(40))
    assert_equal(disp.streams[s0].send_length, UInt32(60))
    assert_equal(sim._recv.count_in_state(RecvBufState.Taken), 1)

    # Complete remaining 60 bytes.
    var tok2 = disp.streams[s0].send_token.unsafe_value()
    assert_true(sim._ops.on_completion(tok2.raw, 60, 0, 0))
    var ev2 = Event(tok2, Int32(60), UInt32(0), None, True, Int32(0), OpKind.SEND)
    _ = disp.on_event(sim, ev2)
    var out2 = disp.last_send_outcome.unsafe_value().copy()
    assert_true(out2.completed)
    assert_equal(out2.total_sent, 100)
    assert_equal(sim._recv.count_in_state(RecvBufState.Taken), 0)
    assert_equal(sim._recv.count_in_state(RecvBufState.Idle), 4)
    print("[PASS] C10: Partial send from RecvChunk advances offset and returns chunk once")


def test_11_close_with_chunks_queued() raises:
    """Close/RST with chunks queued accounts for every recv chunk and lease."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        num_leases=8,
        lease_size=4096,
        num_recv_chunks=32,
        recv_chunk_size=4096,
    )
    var cfd = _connect_client(server.port)
    _ = shim_fd_set_rcvbuf(cfd, Int32(1024))
    assert_equal(shim_tcp_set_linger_rst(cfd), Int32(0))

    var payload = List[UInt8](length=32768, fill=UInt8(0xEF))
    var sent = 0
    while sent < 32768:
        var ptr = (
            payload.unsafe_ptr()
            .unsafe_offset(sent)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )
        var n = shim_fd_send(
            cfd,
            OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
            32768 - sent,
        )
        if n > 0:
            sent += n
        _ = server.step(UInt64(200_000))
        if server.total_accepted >= 1 and sent >= 16384:
            break

    _ = shim_close_fd(cfd)
    _drain_closed(server, 1)
    _ = server.backend.reclaim_untaken()
    assert_equal(server.backend.available_leases(), 8)
    assert_equal(server.backend.available_recv_chunks(), 32)
    assert_true(server.shutdown())
    print("[PASS] C11: Close with chunks queued returned all 32 recv chunks and 8 leases")


def test_12_slow_readers_exhaust_buf_ring_fallback() raises:
    """Slow readers exhausting recv buffers fall back to copy and account for all buffers."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        backlog=64,
        sq_entries=128,
        op_capacity=256,
        num_leases=32,
        lease_size=4096,
        num_recv_chunks=16,
        recv_chunk_size=4096,
    )
    var num_clients = 24
    var msg_len = 2048
    var fds = List[Int32](capacity=num_clients)
    var sent = List[Int](length=num_clients, fill=0)
    var recv_bufs = List[List[UInt8]](capacity=num_clients)
    var payloads = List[List[UInt8]](capacity=num_clients)

    for i in range(num_clients):
        var fd = _connect_client(server.port)
        _ = shim_fd_set_rcvbuf(fd, Int32(1024))
        fds.append(fd)
        recv_bufs.append(List[UInt8](capacity=msg_len))
        var p = List[UInt8](capacity=msg_len)
        for j in range(msg_len):
            p.append(UInt8(((i * 13) ^ (j * 37)) & 0xFF))
        payloads.append(p^)

    var scratch = List[UInt8](length=1024, fill=UInt8(0))
    var done = 0
    var start = shim_monotonic_ns()
    while done < num_clients:
        if shim_monotonic_ns() - start > UInt64(15_000_000_000):
            raise Error("slow reader buf_ring test timed out: done=" + String(done))
        for i in range(num_clients):
            if sent[i] < msg_len:
                var ptr = (
                    payloads[i].unsafe_ptr()
                    .unsafe_offset(sent[i])
                    .unsafe_mut_cast[False]()
                    .unsafe_origin_cast[ImmAnyOrigin]()
                )
                var n = shim_fd_send(
                    fds[i],
                    OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
                    msg_len - sent[i],
                )
                if n > 0:
                    sent[i] += n
        _ = server.step(UInt64(500_000))
        for i in range(num_clients):
            if len(recv_bufs[i]) < msg_len:
                while len(recv_bufs[i]) < msg_len:
                    var r = shim_fd_recv(
                        fds[i],
                        OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(scratch.unsafe_ptr())),
                        len(scratch),
                    )
                    if r > 0:
                        for k in range(r):
                            recv_bufs[i].append(scratch[k])
                    else:
                        break
                if len(recv_bufs[i]) == msg_len:
                    done += 1
                    _ = shim_fd_shutdown_wr(fds[i])

    for i in range(num_clients):
        assert_equal(len(recv_bufs[i]), msg_len)
        for j in range(msg_len):
            if recv_bufs[i][j] != payloads[i][j]:
                raise Error("slow reader mismatch client=" + String(i) + " byte=" + String(j))

    _drain_closed(server, num_clients)
    for i in range(num_clients):
        _ = shim_close_fd(fds[i])
    _ = server.backend.reclaim_untaken()
    assert_equal(server.backend.available_leases(), 32)
    assert_equal(server.backend.available_recv_chunks(), 16)
    assert_true(server.shutdown())
    print("[PASS] C12: Slow readers with 16-chunk ring echoed in order & returned all buffers")


def test_13_shutdown_with_chunk_sends_in_flight() raises:
    """Shutdown with chunk sends in flight frees cleanly with 0 ops in flight."""
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        backlog=128,
        sq_entries=256,
        op_capacity=512,
        num_leases=64,
        lease_size=4096,
        num_recv_chunks=256,
        recv_chunk_size=4096,
    )
    var num_clients = 64
    var fds = List[Int32](capacity=num_clients)
    var payload = List[UInt8](length=4096, fill=UInt8(0x9A))
    for _ in range(num_clients):
        var fd = _connect_client(server.port)
        _ = shim_fd_set_rcvbuf(fd, Int32(2048))
        fds.append(fd)

    for _ in range(8):
        for i in range(num_clients):
            _ = shim_fd_send(
                fds[i],
                OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(payload.unsafe_ptr())),
                len(payload),
            )
        _ = server.step(UInt64(200_000))

    assert_true(server.shutdown(UInt64(2_000_000_000)))
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)
    for i in range(num_clients):
        _ = shim_close_fd(fds[i])
    print("[PASS] C13: Shutdown with chunk sends in flight drained cleanly")


def main() raises:
    test_1_close_reuse_slot_old_completion()
    test_2_reuse_op_index_new_generation()
    test_3_partial_sends_large_slow_reader()
    test_4_recv_while_send_in_flight()
    test_5_peer_rst_with_send_pending()
    test_6_exhaust_bufs_and_ops_resumes()
    test_7_churn_10000_cycles()
    test_8_512_clients_unique_patterns()
    test_9_shutdown_under_load()
    test_10_partial_send_from_chunk()
    test_11_close_with_chunks_queued()
    test_12_slow_readers_exhaust_buf_ring_fallback()
    test_13_shutdown_with_chunk_sends_in_flight()
