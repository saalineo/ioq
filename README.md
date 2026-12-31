<p align="center">
  <img src="assets/logo.svg" alt="ioq logo" width="140" />
</p>

<h1 align="center">ioq</h1>

<p align="center">
  <strong>Zero-copy, thread-per-core async I/O runtime for Mojo.</strong><br/>
  Built on Linux <code>io_uring</code>, compile-time linear buffer ownership, and deterministic simulation.
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Mojo-%3E%3D%201.3.0-orange" alt="Mojo >= 1.3.0" />
  <img src="https://img.shields.io/badge/Linux-io__uring%20%28%3E%3D%206.1%29-blue" alt="Linux io_uring >= 6.1" />
  <img src="https://img.shields.io/badge/macOS%20%2F%20BSD-kqueue%20%28experimental%29-9cf" alt="macOS / BSD kqueue (experimental)" />
  <img src="https://img.shields.io/badge/Simulator-Deterministic-green" alt="Deterministic Simulator" />
  <img src="https://img.shields.io/badge/License-Apache%202.0-lightgrey" alt="Apache 2.0 License" />
</p>

---

## Why `ioq`?

- **Compile-Time Buffer Safety:** `Lease` and `RecvChunk` are Mojo linear types (`Movable, not Deinitable`). Dropping a buffer, double-returning it, or reading a borrowed `Span` after submission is a **compile-time error**—verified by `16+` compile-fail tests.
- **C-Level `io_uring` Performance:** Uses `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN`, registered fixed buffers (`READ_FIXED` / `WRITE_FIXED`), and `ProvidedBufRing` multishot receives with zero-copy `send_chunk`.
- **Thread-Per-Core Scaling:** Shared-nothing `Shard[B]` event loops pinned to CPU cores with `SO_REUSEPORT` listeners and `IORING_OP_MSG_RING` cross-shard wakeups (no `eventfd` or mutexes on the hot path).
- **Deterministic Simulation:** Everything above the `Backend` trait runs identically against `SimBackend` to fuzz cancel races, short I/O, `-ENOBUFS`, and shutdown timeouts across `1,000,000+` seeds before touching kernel rings.

---

## Quickstart

Build and run the standalone `EchoServer` ([examples/echo_server.mojo](examples/echo_server.mojo)):

```mojo
from src.ioq import EchoServer

def main() raises:
    var server = EchoServer(ip="127.0.0.1", port=UInt16(7000))
    print("listening on 127.0.0.1:" + String(server.port))
    var clean = server.run_until_sigint()
    print("shutdown clean=", clean, "accepted=", server.total_accepted)
```

```bash
pixi run bash scripts/build_mojo.sh examples/echo_server.mojo build/echo_server
./build/echo_server 7000
```

---

## Performance Highlights

Measured on Linux (`7.4.0-6-cachyos`, `nproc=12`, `64B` echo, `ulimit -l unlimited`):

| Benchmark | Result | Details |
|---|---|---|
| **Single-core C parity** (`512` conns) | **352,984 req/s** (`p50=1.37 ms`) | vs. raw C `liburing` baseline `333,515 req/s` (`p50=1.45 ms`) |
| **6-core `SO_REUSEPORT` scaling** (`512` conns) | **1,153,937 req/s** (`p50=438.5 us`) | **3.66x** throughput scaling (`1 -> 6` pinned cores), `clean=True` |
| **Cross-shard `MSG_RING` RTT** (`2` pinned cores) | **1.378 us** p50 (`3.487 us` p99) | `10,000` measured kernel-mediated round-trips |
| **30-minute chaos soak** (`tests/stress_m2.py`) | **53.5 GB** echoed, **0** leaked FDs | `116,854` connections, `8.3M` `-ENOBUFS` events, `SHUTDOWN clean=True` |

Full benchmark tables, `M0` raw ring numbers, `io-wq` probes, and test matrices are in [docs/testing/TEST_RESULTS.md](docs/testing/TEST_RESULTS.md).

---

## Backend Support Matrix

| Backend | Target Platform | Status | Capabilities |
|---|---|---|---|
| `UringBackend` | Linux (`>= 6.1`) | **Production** | `DEFER_TASKRUN`, `ProvidedBufRing`, `READ_FIXED`/`WRITE_FIXED`, `MSG_RING` |
| `SimBackend` | Cross-platform | **Production** | Virtual clock, PRNG fault injection, `SEND_ZC`, 1M-seed fuzzer |
| `KqueueBackend` | macOS / BSD | **Experimental** | `kqueue`/`kevent` + bounded `pthread` file pool (stub-tested on Linux) |

---

## Documentation

The developer guide ([docs/USER_GUIDE.md](docs/USER_GUIDE.md)) is split by topic:

| Guide | Topic |
|---|---|
| [Getting Started](docs/setup/getting-started.md) | Prerequisites, `RLIMIT_MEMLOCK`, simulator vs. `liburing` builds, troubleshooting |
| [Linear Ownership Model](docs/core/ownership-model.md) | `Lease`, `RecvChunk`, `Span` lifetimes, and compiler error cheat sheet |
| [Event Loop, Timers & Shutdown](docs/core/event-loop-and-timers.md) | `Shard[B]`, `tick()`, `TimerQueue`, `KqueueBackend`, and 5-step shutdown |
| [TCP Networking & EchoServer](docs/io/networking.md) | `EchoServer`, `StreamDispatcher`, `TcpListener`, `TcpStream`, `-ENOBUFS` re-arming |
| [File I/O & Durability](docs/io/file-io.md) | `read_all`/`write_all`, `FileTransfer`, `SyncMode`, and `io-wq` worker caps |
| [Multi-Shard Architecture](docs/scaling/multi-shard.md) | `MultiShardCoordinator`, `SO_REUSEPORT`, `pthread` pinning, `MSG_RING` |
| [Testing & Simulation](docs/testing/testing-and-sim.md) | `SimBackend` fault injection, `sim_fuzz`, compile-fail & abort-guard suites |
| [Architecture & Internals](docs/internals/architecture.md) | `TokenCodec`, `OpTable`, `RecvRingTracker`, `ProvidedBufRing`, C shims |
| [Test & Benchmark Results](docs/testing/TEST_RESULTS.md) | Full unit test matrix, scaling benchmarks, `MSG_RING` RTT, 30-min soak |

---

## Architecture Overview

```mermaid
flowchart LR
  App["EchoServer / FileTransfer / Custom Handlers"] --> Shard["Shard[B] (Event Loop + Timers + 5-Step Shutdown)"]
  Shard --> Trait["Backend Trait (Linear Lease & RecvChunk Ownership)"]
  Trait --> Uring["UringBackend (Linux io_uring)"]
  Trait --> Sim["SimBackend (Deterministic Virtual-Time)"]
  Trait --> Kq["KqueueBackend (macOS/BSD kqueue + File Pool)"]
```

---

## Building & Testing

### Simulator & Ownership Tests (No `liburing` Required)
```bash
# 1,000,000-seed deterministic fuzzer
pixi run mojo build -I . tests/sim_fuzz.mojo -o build/sim_fuzz
./build/sim_fuzz

# Compile-fail & runtime abort-guard suites
bash scripts/test_compile_fail.sh
pixi run test-compile-fail
python3 tests/test_pool_aborts.py
python3 tests/test_sim_backend_aborts.py
```

### Real-Kernel `io_uring` Tests & Benchmarks (Linux `>= 6.1` + `liburing-ffi`)
```bash
pixi run build-all
./build/test_uring
bash scripts/run_m0_bench.sh
bash scripts/run_scaling_bench.sh
```

See [docs/testing/testing-and-sim.md](docs/testing/testing-and-sim.md) for the complete list of unit, networking, file I/O, and soak test commands.

---

## Repository Layout

```text
c/          liburing-ffi and kqueue/file-pool C shims
examples/   Standalone EchoServer CLI example
ioq/        M0 low-level io_uring FFI prototype (used by test_uring & bench_uring)
src/sys/    Mojo FFI bindings (liburing, kqueue, pthread affinity & barriers)
src/ioq/    Core runtime (Shard, Backends, Net, EchoServer, FileTransfer, Coordinator)
tests/      Unit, compile-fail, abort-guard, fuzzer, and chaos soak suites
bench/      C & Mojo echo, ring, MSG_RING RTT, and io-wq benchmarks
scripts/    Build, test, scaling benchmark, and soak runner scripts
docs/       Purpose-based user guides, architecture reference, and test results
```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
