from std.sys import argv
from src.ioq import EchoServer


def _parse_int_arg(args: List[String], flag: String, default_val: Int) -> Int:
    for i in range(1, len(args) - 1):
        if args[i] == flag:
            try:
                return Int(args[i + 1])
            except:
                return default_val
    return default_val


def _has_flag(args: List[String], flag: String) -> Bool:
    for i in range(1, len(args)):
        if args[i] == flag:
            return True
    return False


def main() raises:
    var raw_args = argv()
    var args = List[String](capacity=len(raw_args))
    for i in range(len(raw_args)):
        args.append(String(raw_args[i]))
    var port = UInt16(_parse_int_arg(args, "--port", 0))
    var num_leases = _parse_int_arg(args, "--num-leases", 32)
    var lease_size = _parse_int_arg(args, "--lease-size", 4096)
    var num_recv_chunks = _parse_int_arg(args, "--num-recv-chunks", 64)
    var recv_chunk_size = _parse_int_arg(args, "--recv-chunk-size", 4096)
    var op_capacity = _parse_int_arg(args, "--op-capacity", 512)
    var sq_entries = UInt32(_parse_int_arg(args, "--sq-entries", 512))
    var send_timeout_ms = _parse_int_arg(args, "--send-timeout-ms", 500)
    var debug_checks = not _has_flag(args, "--no-debug")

    var send_timeout_ns = (
        UInt64(send_timeout_ms) * UInt64(1_000_000)
        if send_timeout_ms > 0
        else UInt64(0)
    )

    var server = EchoServer(
        ip="127.0.0.1",
        port=port,
        backlog=1024,
        sq_entries=sq_entries,
        op_capacity=op_capacity,
        num_leases=num_leases,
        lease_size=lease_size,
        num_recv_chunks=num_recv_chunks,
        recv_chunk_size=recv_chunk_size,
        send_timeout_ns=send_timeout_ns,
        debug_checks=debug_checks,
    )

    print(
        "READY port="
        + String(server.port)
        + " baseline_fds="
        + String(server._baseline_fd_count)
        + " debug="
        + String(server.debug_checks),
        flush=True,
    )

    var clean = server.run_until_sigint(UInt64(10_000_000))
    print(
        "SHUTDOWN clean="
        + String(clean)
        + " accepted="
        + String(server.total_accepted)
        + " closed="
        + String(server.total_closed)
        + " echoed_bytes="
        + String(server.total_bytes_echoed)
        + " send_errors="
        + String(server.total_send_errors)
        + " cancelled="
        + String(server.total_cancelled)
        + " send_timeouts="
        + String(server.total_send_timeouts)
        + " enobufs="
        + String(server.total_enobufs),
        flush=True,
    )
