from std.sys import argv
from src.ioq import EchoServer


def _parse_port() -> UInt16:
    var args = argv()
    if len(args) < 2:
        return UInt16(7000)
    try:
        var p = Int(args[1])
        if p >= 0 and p <= 65535:
            return UInt16(p)
    except:
        pass
    return UInt16(7000)


def main() raises:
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
