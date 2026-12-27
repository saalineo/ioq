from std.memory import OpaquePointer, Pointer
from std.testing import assert_equal, assert_false, assert_true
from src.ioq import EchoServer, Event
from src.sys.liburing import (
    shim_close_fd,
    shim_fd_recv,
    shim_fd_send,
    shim_fd_set_rcvbuf,
    shim_fd_shutdown_wr,
    shim_install_sigint_handler,
    shim_monotonic_ns,
    shim_reset_sigint,
    shim_send_sigint_self,
    shim_sigint_received,
    shim_sleep_ms,
    shim_tcp_connect,
    shim_tcp_set_linger_rst,
    shim_tcp_set_nodelay,
)


def _is_restricted_env(msg: String) -> Bool:
    return msg.find("kernel >= 6.1") != -1


def _connect_client(port: Int32) raises -> Int32:
    var cfd = shim_tcp_connect("127.0.0.1", UInt16(port), nonblock=True)
    if cfd < 0:
        raise Error("shim_tcp_connect failed: " + String(cfd))
    _ = shim_tcp_set_nodelay(cfd, True)
    return cfd


def _drive_echo_client(
    mut server: EchoServer,
    cfd: Int32,
    payload: List[UInt8],
    timeout_ns: UInt64 = UInt64(5_000_000_000),
) raises -> List[UInt8]:
    """Interleave non-blocking client send/recv with `server.step()`."""
    var total = len(payload)
    var sent = 0
    var received = List[UInt8](capacity=total)
    var scratch = List[UInt8](length=4096, fill=UInt8(0))
    var start = shim_monotonic_ns()

    while len(received) < total:
        if shim_monotonic_ns() - start > timeout_ns:
            raise Error(
                "echo client timed out: sent="
                + String(sent)
                + " recv="
                + String(len(received))
                + "/"
                + String(total)
            )

        if sent < total:
            var chunk_len = total - sent
            if chunk_len > 16384:
                chunk_len = 16384
            var ptr = (
                payload.unsafe_ptr()
                .unsafe_offset(sent)
                .unsafe_mut_cast[False]()
                .unsafe_origin_cast[ImmAnyOrigin]()
            )
            var n = shim_fd_send(
                cfd,
                OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
                chunk_len,
            )
            if n > 0:
                sent += n

        _ = server.step(UInt64(1_000_000))

        while len(received) < total:
            var rptr = scratch.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin]()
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


def _drain_server_until_closed(
    mut server: EchoServer,
    expected_closed: Int,
    timeout_ns: UInt64 = UInt64(5_000_000_000),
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
        _ = server.step(UInt64(2_000_000))


def test_small_payload_1b() raises:
    var server = EchoServer(ip="127.0.0.1", port=0)
    var cfd = _connect_client(server.port)

    var payload = List[UInt8]()
    payload.append(UInt8(0x5A))
    var echoed = _drive_echo_client(server, cfd, payload)
    assert_equal(len(echoed), 1)
    assert_equal(echoed[0], UInt8(0x5A))

    assert_equal(shim_fd_shutdown_wr(cfd), Int32(0))
    _drain_server_until_closed(server, 1)
    _ = shim_close_fd(cfd)

    assert_equal(server.total_accepted, 1)
    assert_equal(server.total_bytes_echoed, 1)
    assert_true(server.shutdown())
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)
    print("[PASS] 1 B small payload echo + clean EOF")


def test_64kb_partial_sends() raises:
    # 4 KB leases + 4 KB client SO_RCVBUF force multi-chunk & partial sends on 64 KB.
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        num_leases=32,
        lease_size=4096,
        num_recv_chunks=64,
        recv_chunk_size=4096,
    )
    var cfd = _connect_client(server.port)
    _ = shim_fd_set_rcvbuf(cfd, Int32(4096))

    var size = 65536
    var payload = List[UInt8](capacity=size)
    for i in range(size):
        payload.append(UInt8((i * 131 + 17) & 0xFF))

    var echoed = _drive_echo_client(server, cfd, payload)
    assert_equal(len(echoed), size)
    for i in range(size):
        if echoed[i] != payload[i]:
            raise Error("64 KB mismatch at byte " + String(i))

    assert_equal(shim_fd_shutdown_wr(cfd), Int32(0))
    _drain_server_until_closed(server, 1)
    _ = shim_close_fd(cfd)

    assert_equal(server.total_bytes_echoed, size)
    assert_true(server.shutdown())
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)
    print("[PASS] 64 KB payload echo (chunked + partial sends)")


def test_100_plus_concurrent_clients() raises:
    var num_clients = 120
    var msg_len = 64
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        backlog=256,
        sq_entries=512,
        op_capacity=512,
        num_leases=128,
        lease_size=4096,
        num_recv_chunks=512,
        recv_chunk_size=4096,
    )

    var fds = List[Int32](capacity=num_clients)
    var sent_counts = List[Int](length=num_clients, fill=0)
    var recv_bufs = List[List[UInt8]](capacity=num_clients)
    for _ in range(num_clients):
        fds.append(_connect_client(server.port))
        recv_bufs.append(List[UInt8](capacity=msg_len))

    var payloads = List[List[UInt8]](capacity=num_clients)
    for i in range(num_clients):
        var p = List[UInt8](capacity=msg_len)
        for j in range(msg_len):
            p.append(UInt8((i + j * 7) & 0xFF))
        payloads.append(p^)

    var scratch = List[UInt8](length=256, fill=UInt8(0))
    var start = shim_monotonic_ns()
    var done_clients = 0
    while done_clients < num_clients:
        if shim_monotonic_ns() - start > UInt64(15_000_000_000):
            raise Error(
                "120 concurrent clients timed out: done="
                + String(done_clients)
                + " accepted="
                + String(server.total_accepted)
            )

        for i in range(num_clients):
            if sent_counts[i] < msg_len:
                var rem = msg_len - sent_counts[i]
                var ptr = (
                    payloads[i]
                    .unsafe_ptr()
                    .unsafe_offset(sent_counts[i])
                    .unsafe_mut_cast[False]()
                    .unsafe_origin_cast[ImmAnyOrigin]()
                )
                var n = shim_fd_send(
                    fds[i],
                    OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
                    rem,
                )
                if n > 0:
                    sent_counts[i] += n

        _ = server.step(UInt64(1_000_000))

        done_clients = 0
        for i in range(num_clients):
            while len(recv_bufs[i]) < msg_len:
                var rptr = scratch.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin]()
                var r = shim_fd_recv(
                    fds[i],
                    OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(rptr)),
                    len(scratch),
                )
                if r > 0:
                    for k in range(r):
                        recv_bufs[i].append(scratch[k])
                else:
                    break
            if len(recv_bufs[i]) == msg_len:
                done_clients += 1

    for i in range(num_clients):
        assert_equal(len(recv_bufs[i]), msg_len)
        for j in range(msg_len):
            assert_equal(recv_bufs[i][j], payloads[i][j])
        _ = shim_fd_shutdown_wr(fds[i])

    _drain_server_until_closed(server, num_clients)
    for i in range(num_clients):
        _ = shim_close_fd(fds[i])

    assert_equal(server.total_accepted, num_clients)
    assert_equal(server.total_bytes_echoed, num_clients * msg_len)
    assert_true(server.shutdown())
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)
    print("[PASS] 120 concurrent clients echoed cleanly")


def test_deliberate_client_rst_mid_send() raises:
    var server = EchoServer(
        ip="127.0.0.1",
        port=0,
        num_leases=16,
        lease_size=65536,
        num_recv_chunks=64,
        recv_chunk_size=4096,
    )
    var cfd = _connect_client(server.port)
    _ = shim_fd_set_rcvbuf(cfd, Int32(4096))
    assert_equal(shim_tcp_set_linger_rst(cfd), Int32(0))

    # Send 64 KB without reading back so the server's send hits backpressure,
    # then close with SO_LINGER=0 to trigger an immediate TCP RST.
    var payload = List[UInt8](length=65536, fill=UInt8(0xAB))
    var sent = 0
    var start = shim_monotonic_ns()
    while sent < 65536 and shim_monotonic_ns() - start < UInt64(2_000_000_000):
        var ptr = (
            payload.unsafe_ptr()
            .unsafe_offset(sent)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )
        var n = shim_fd_send(
            cfd,
            OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(ptr)),
            65536 - sent,
        )
        if n > 0:
            sent += n
        _ = server.step(UInt64(500_000))
        if server.total_accepted >= 1 and sent >= 16384:
            break

    # Deliberate RST mid-send.
    _ = shim_close_fd(cfd)
    _drain_server_until_closed(server, 1)

    assert_true(server.total_send_errors >= 1 or server.conns[0].error_seen)
    assert_equal(server.backend.available_leases(), 16)
    assert_true(server.shutdown())
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)
    print("[PASS] deliberate client RST mid-send handled with zero lease leaks")


def test_server_initiated_cancel_mid_recv() raises:
    var server = EchoServer(ip="127.0.0.1", port=0)
    var cfd = _connect_client(server.port)

    var payload = List[UInt8](length=16, fill=UInt8(0x3C))
    var echoed = _drive_echo_client(server, cfd, payload)
    assert_equal(len(echoed), 16)
    assert_true(server.disp.streams[0].recv_active)

    # Server cancels the active multishot recv mid-flight.
    assert_true(server.cancel_recv(0))
    _drain_server_until_closed(server, 1)
    assert_true(server.total_cancelled >= 1)

    _ = shim_close_fd(cfd)
    assert_true(server.shutdown())
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)
    print("[PASS] server-initiated cancel mid-recv")


def test_clean_sigint_shutdown() raises:
    var server = EchoServer(ip="127.0.0.1", port=0)
    var c1 = _connect_client(server.port)
    var c2 = _connect_client(server.port)

    var start = shim_monotonic_ns()
    while server.total_accepted < 2:
        if shim_monotonic_ns() - start > UInt64(2_000_000_000):
            raise Error("timed out waiting for 2 accepted connections")
        _ = server.step(UInt64(1_000_000))

    assert_equal(server.active_connections(), 2)
    assert_equal(shim_install_sigint_handler(), Int32(0))
    shim_reset_sigint()
    assert_equal(shim_send_sigint_self(), Int32(0))
    assert_true(shim_sigint_received())

    # wait() must handle -EINTR / pending signal cleanly, and shutdown() must drain.
    var events = List[Event]()
    _ = server.backend.wait(events, UInt64(10_000_000), 64)
    assert_true(server.shutdown())
    assert_true(server.backend.is_shutting_down())
    assert_true(server.backend.pools_freed())
    assert_equal(server.backend.in_flight_count(), 0)

    _ = shim_close_fd(c1)
    _ = shim_close_fd(c2)
    shim_reset_sigint()
    print("[PASS] clean SIGINT shutdown with active connections")


def main() raises:
    try:
        test_small_payload_1b()
        test_64kb_partial_sends()
        test_100_plus_concurrent_clients()
        test_deliberate_client_rst_mid_send()
        test_server_initiated_cancel_mid_recv()
        test_clean_sigint_shutdown()
    except err:
        var msg = String(err)
        if _is_restricted_env(msg):
            print("[SKIP] m2_echo_test skipped on restricted environment:", msg)
            return
        raise err^
