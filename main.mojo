from std.sys import argv
from src.ioq import EchoServer, Shard, SimBackend, SyncMode


def _print_usage():
    print("ioq CLI launcher")
    print("Usage:")
    print("  ioq sim-demo          Run deterministic SimBackend shard demo")
    print(
        "  ioq echo [port]       Run TCP EchoServer on 127.0.0.1:<port>"
        " (default 7000)"
    )
    print("  ioq --help            Show this help message")


def _run_sim_demo() raises:
    var shard = Shard[SimBackend].sim(
        num_buffers=8, buffer_size=4096, op_capacity=32, seed=42
    )
    var lease = shard.acquire_lease()
    var span = shard.lease_bytes(lease)
    var msg = String("hello ioq")
    var msg_bytes = msg.as_bytes()
    for i in range(len(msg_bytes)):
        span[i] = msg_bytes[i]
    var tok = shard.submit_write(
        Int32(1), lease^, UInt32(len(msg_bytes)), UInt64(0)
    )
    var stats = shard.tick()
    var report = shard.shutdown()
    print(
        "sim-demo: write_token="
        + String(tok.raw)
        + " completions="
        + String(stats.completions_dispatched)
        + " clean_shutdown="
        + String(report.completed_cleanly)
    )
    shard^.close()


def _parse_port() -> UInt16:
    var args = argv()
    if len(args) < 3:
        return UInt16(7000)
    try:
        var p = Int(args[2])
        if p >= 0 and p <= 65535:
            return UInt16(p)
    except:
        pass
    return UInt16(7000)


def main() raises:
    var args = argv()
    if len(args) < 2:
        _print_usage()
        return

    var cmd = String(args[1])
    if cmd == "--help" or cmd == "-h" or cmd == "help":
        _print_usage()
    elif cmd == "sim-demo":
        _run_sim_demo()
    elif cmd == "echo":
        var port = _parse_port()
        var server = EchoServer(ip="127.0.0.1", port=port)
        print(
            "ioq echo_server listening on 127.0.0.1:"
            + String(server.port)
            + " (Ctrl-C / SIGINT to stop)"
        )
        var clean = server.run_until_sigint()
        print(
            "echo_server shutdown clean="
            + String(clean)
            + " accepted="
            + String(server.total_accepted)
            + " echoed_bytes="
            + String(server.total_bytes_echoed)
            + " closed="
            + String(server.total_closed)
        )
    else:
        print("Unknown command: " + cmd)
        _print_usage()
