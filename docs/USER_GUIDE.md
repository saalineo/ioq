# ioq Developer User Guide

The `ioq` developer documentation is organized by topic so you can jump straight to what you need:

| Guide | What You Will Learn |
|---|---|
| **[Getting Started](setup/getting-started.md)** | Prerequisites, `RLIMIT_MEMLOCK` setup, simulator vs. `liburing` builds, and troubleshooting |
| **[Linear Ownership Model](core/ownership-model.md)** | `Lease` and `RecvChunk` lifecycles, `Span` origin lifetimes, and fixing compiler errors |
| **[Event Loop, Timers & Shutdown](core/event-loop-and-timers.md)** | `Shard[B]`, 4-step `tick()`, `TimerQueue`, `KqueueBackend`, and 5-step ordered shutdown |
| **[TCP Networking & EchoServer](io/networking.md)** | `EchoServer`, `StreamDispatcher`, `TcpListener`, `TcpStream`, zero-copy `send_chunk`, `-ENOBUFS` re-arming |
| **[File I/O & Durability](io/file-io.md)** | `read_all` / `write_all`, `FileTransfer`, `SyncMode` (`DATA_ONLY` / `FULL`), `io-wq` worker caps |
| **[Multi-Shard Architecture](scaling/multi-shard.md)** | `MultiShardCoordinator`, `SO_REUSEPORT`, `pthread` pinning, `MSG_RING` messaging, ASAP lifetimes |
| **[Testing & Simulation](testing/testing-and-sim.md)** | `SimBackend` fault injection, 1M-seed `sim_fuzz`, compile-fail/abort suites, chaos soak |
| **[Architecture & Internals](internals/architecture.md)** | `TokenCodec`, `OpTable`, `RecvRingTracker`, `ProvidedBufRing`, `KqueueBackend`, and C shims |
| **[Test & Benchmark Results](testing/TEST_RESULTS.md)** | Verified test matrix, single-core C parity, 6-core scaling, `MSG_RING` RTT, and 30m soak |

---

## Quick Examples

### 1. Deterministic `SimBackend` Shard + Timer
```mojo
from src.ioq import OpToken, Shard, SimBackend

def on_timer(timer_id: UInt64, token: OpToken):
    print("timer fired:", timer_id)

def main() raises:
    var shard = Shard[SimBackend](num_buffers=8, buffer_size=4096, op_capacity=32)
    _ = shard.after(UInt64(10_000_000), on_timer)  # 10 ms

    for _ in range(4):
        _ = shard.tick()

    var report = shard.shutdown(UInt64(100_000_000))
    assert(report.completed_cleanly)
    shard^.close()
```

### 2. Real-Kernel `UringBackend` Echo Server
```mojo
from src.ioq import EchoServer

def main() raises:
    var server = EchoServer(ip="127.0.0.1", port=UInt16(7000))
    var clean = server.run_until_sigint()
    print("clean=", clean, "accepted=", server.total_accepted)
```
