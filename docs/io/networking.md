# TCP Networking & `EchoServer`

`ioq` provides two layers for TCP servers: the high-level `EchoServer` ([src/ioq/echo.mojo](file:///home/oxide/Desktop/ioq/src/ioq/echo.mojo)) and the composable `StreamDispatcher`, `TcpListener`, and `TcpStream` primitives ([src/ioq/net.mojo](file:///home/oxide/Desktop/ioq/src/ioq/net.mojo)).

---

## 1. High-Level `EchoServer`

`EchoServer` wraps `UringBackend` + `StreamDispatcher` with zero-copy `RecvChunk` sends (`send_chunk`), dirty-connection outbox flushing, send-timeout cancellation, and `SIGINT` handling:

```mojo
from src.ioq import EchoServer

def main() raises:
    var server = EchoServer(ip="127.0.0.1", port=UInt16(7000))
    var clean = server.run_until_sigint()
    print("clean=", clean, "accepted=", server.total_accepted)
```

Key options on `EchoServer.__init__`:
- `sq_entries`, `op_capacity`, `num_leases`, `lease_size`, `num_recv_chunks`, `recv_chunk_size`
- `send_timeout_ns` — cancels stalled sends after the timeout
- `existing_listener_fd`, `existing_port` — attach to a pre-bound `SO_REUSEPORT` listener FD (used by multi-shard servers)

See [examples/echo_server.mojo](file:///home/oxide/Desktop/ioq/examples/echo_server.mojo) for a complete runnable CLI example.

---

## 2. Custom Servers with `StreamDispatcher`

`StreamDispatcher` provides O(1) token-to-stream routing, automatic partial-send resubmission (`TcpStream`), overload backpressure when `OpTable` is full, and `-ENOBUFS` paused-FD tracking and re-arming.

### Typical Event Loop Pattern

```mojo
from src.ioq import Event, OpKind, StreamDispatcher, TcpListener

# 1. Bind a non-blocking SO_REUSEADDR + SO_REUSEPORT listener
var bound_port: Int32 = 0
var listener = TcpListener.listen_reuseport(
    "127.0.0.1", UInt16(0), bound_port, backlog=128
)

# 2. Register listener and arm multishot accept
var disp = StreamDispatcher()
var l_idx = disp.add_listener(listener.fd)
_ = disp.start_accept(l_idx, backend)

# 3. Poll events and dispatch
var events = List[Event]()
_ = backend.wait(events, UInt64(10_000_000), 64)
for i in range(len(events)):
    var ev = events[i].copy()
    var new_stream = disp.on_event(backend, ev)
    if new_stream:
        # Arm multishot receive on the accepted TcpStream
        _ = disp.start_recv(new_stream.unsafe_value(), backend)
    elif ev.op_kind == OpKind.RECV_MULTISHOT and ev.bytes_transferred() > 0:
        var s_idx = disp.find_stream_by_recv_token(ev.token)
        if s_idx >= 0:
            var chunk = backend.take_chunk(ev)
            var n = UInt32(chunk.length)
            _ = disp.send_chunk(s_idx, backend, chunk^, n)

# 4. Re-arm any sockets paused on -ENOBUFS or full OpTable
_ = disp.rearm_paused(backend)
```

### Key `StreamDispatcher` & `TcpStream` Details
- **`disp.send(stream_idx, backend, lease^, length, offset=0)` / `disp.send_chunk(...)`:** Submits a send on `TcpStream` (which allows at most one in-flight `send_token` at a time). On partial writes, `TcpStream.on_send_completion()` advances `send_offset`, decrements `send_length`, and resubmits automatically while `backend.has_capacity()` is `True`.
- **`disp.last_send_outcome`:** Holds the most recent `SendOutcome` (`completed`, `resubmitted`, `bytes_transferred`, `total_sent`, `error`).
- **`disp.release_stream(stream_idx)`:** Unbinds `recv_token`/`send_token`, marks the stream closed, and returns its slot to the free list.
- **`disp.return_chunk(backend, chunk^)`:** Returns a `RecvChunk` and immediately calls `rearm_paused(backend)` to resume any `-ENOBUFS`-paused streams.
