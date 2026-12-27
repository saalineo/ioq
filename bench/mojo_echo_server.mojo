from std.sys import argv
from src.ioq import EchoServer
from src.sys.liburing import shim_tcp_set_nodelay


def _parse_int_arg(idx: Int, default_val: Int) -> Int:
    var args = argv()
    if len(args) <= idx:
        return default_val
    try:
        return Int(args[idx])
    except:
        return default_val


def main() raises:
    var port = UInt16(_parse_int_arg(1, 7000))
    var sq_entries = UInt32(_parse_int_arg(2, 1024))
    var num_chunks = _parse_int_arg(3, 1024)

    var server = EchoServer(
        ip="127.0.0.1",
        port=port,
        backlog=1024,
        sq_entries=sq_entries,
        op_capacity=2048,
        num_leases=512,
        lease_size=4096,
        num_recv_chunks=num_chunks,
        recv_chunk_size=4096,
    )
    _ = shim_tcp_set_nodelay(server.listener_fd, True)
    print(
        "mojo_echo_server listening on 127.0.0.1:"
        + String(server.port)
        + " (sq="
        + String(sq_entries)
        + " chunks="
        + String(num_chunks)
        + ")"
    )
    var clean = server.run_until_sigint()
    print(
        "mojo_echo_server shutdown clean="
        + String(clean)
        + " accepted="
        + String(server.total_accepted)
        + " echoed_bytes="
        + String(server.total_bytes_echoed)
        + " closed="
        + String(server.total_closed)
    )
