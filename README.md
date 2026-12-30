<p align="center">
  <img src="assets/logo.svg" alt="ioq logo" width="140" />
</p>

# ioq

`ioq` is an async I/O runtime for Mojo (`>= 1.3.0`) built on Linux `io_uring` and a deterministic virtual-time simulator.

The core runtime lives in `src/ioq/` and enforces buffer ownership at compile time using Mojo's linear (`not Deinitable`) types, generation-tagged 64-bit completion tokens, a single-threaded `Shard` event loop, and a 5-step ordered shutdown sequence. Everything above the `Backend` trait runs identically against `SimBackend` so cancellation races, short I/O, buffer-ring exhaustion, and shutdown timeouts can be fuzzed across millions of seeds before touching kernel rings.

## Architecture

### Linear buffer ownership (`src/ioq/types.mojo`)

`Lease` and `RecvChunk` are `Movable, not Deinitable`. They cannot be copied or silently dropped at the end of a scope or on an early return:

- `Shard.acquire_lease()` hands out a `Lease` backed by `LeasePool`.
- `Shard.lease_bytes(lease)` returns a `Span[UInt8, origin_of(self, lease)]` tied to both the `Shard` and the `Lease`, so reading the span after `submit_send`, `submit_read`, or `return_lease` is a compile error.
- Passing `lease^` to `Backend.send()` or `Backend.read()` transfers ownership into `OpTable`. The caller only gets the `Lease` back via `take_lease(token)` after the operation finishes.
- `RecvChunk` follows the same rule for multishot receives: `take_chunk(event)` claims it, `chunk_bytes(chunk)` borrows a read-only `Span` tied to `origin_of(self, chunk)`, and `return_chunk(chunk^)` hands it back to the buffer ring.

`tests/compile_fail/` contains 16 negative tests verifying that the Mojo compiler rejects drops, copies, and use-after-return on `Lease`, `RecvChunk`, and their borrowed `Span`s.

### Token packing and `OpTable` (`src/ioq/token.mojo`, `src/ioq/op_table.mojo`)

Every `io_uring` submission packs a 64-bit `user_data` value via `TokenCodec`:

```
bits 63..56 (8b)   kind        (OP = 1, CANCEL = 2, MSG = 3)
bits 55..32 (24b)  generation  (wraps at 0x00FF_FFFF)
bits 31..0  (32b)  index       (slot index in OpTable)
```

`OpTable` manages fixed-capacity operation slots through:

```
Free -> InFlight -> [Cancelling] -> Completed -> Free   (ops holding a Lease)
Free -> InFlight -> [Cancelling] -> Free                (ops without a Lease)
```

- `on_completion()` checks `kind`, `index`, `generation`, and slot state before updating anything. Stale CQEs from earlier generations or wrong kinds are dropped without mutating state.
- Zero-copy sends (`SEND_ZC`) handle `F_MORE` followed by `F_NOTIF`, holding the `Lease` until the notification CQE arrives.
- `discard(token)` and `discard_all_completed()` drop `Completed` slots when reclaiming leases individually is not needed (such as during clean shutdown).

### Receive buffer ring (`src/ioq/recv_pool.mojo`)

`RecvRingTracker` tracks provided receive buffers across three states (`Idle`, `Pending`, `Taken`) with per-buffer generation counters. When the kernel (or simulator) delivers a chunk, its buffer moves `Idle -> Pending` with a bumped generation. If the caller does not claim it with `take_chunk()` before the next `wait()`, `reclaim_untaken()` moves it back to `Idle`, bumps its generation so the old `Event` can no longer be taken, and queues the buffer ID for return to the ring.

### `Shard` event loop and ordered shutdown (`src/ioq/shard.mojo`)

`Shard[B: Backend]` owns a backend, a `LeasePool`, a `TimerQueue` (min-heap with `UInt64` nanosecond deadlines), a ready-task queue, and operation registrations.

Each `Shard.tick()` runs four steps:

1. Drain ready tasks up to `TASK_BUDGET` (64).
2. Compute `timeout_ns` from `TimerQueue.next_deadline_ns()` (or `0` if ready tasks remain) and call `backend.wait()`.
3. Dispatch up to `COMPLETION_BUDGET` (64) completions to registered handlers and task wakeups.
4. Pop and fire all timers with `deadline_ns <= now_ns()`.

`Shard.shutdown(timeout_ns)` runs a 5-step sequence:

1. Set `shutting_down = True` on both `Shard` and `Backend`, rejecting new `acquire_lease()`, `submit_send()`, and `submit_read()` calls (and aborting direct `SimBackend` submissions).
2. Call `backend.try_cancel_all()` (`IORING_ASYNC_CANCEL_ANY` equivalent), looping `wait()` + dispatch on SQ-full retries until accepted or the deadline expires.
3. Loop `wait()` + dispatch until `in_flight_count() == 0` or `now_ns() >= shutdown_deadline_ns`.
4. If all in-flight operations drained within the deadline: discard any `Completed` slots, reclaim all `RecvChunk`s, close tracked fds, and free pools.
5. If the deadline expired with operations still in flight: skip unmap/free and return cleanly without touching active buffers.

### Deterministic simulator (`src/ioq/sim_backend.mojo`)

`SimBackend` implements `Backend` on top of `OpTable`, `LeasePool`, `RecvRingTracker`, a SplitMix64-seeded PCG32 PRNG (`SimRng`), and a virtual-time CQE min-heap. It simulates short reads/writes, connection resets and broken pipes, `SEND_ZC` `F_MORE`/`F_NOTIF` pairs, multishot `RECV_MULTISHOT` chunk delivery and `-ENOBUFS`, before/between/after cancel races (including disk ops that ignore cancellation), and configurable SQ-full retries on `cancel_all`.

### `io_uring` backend (`src/ioq/uring_backend.mojo`)

`UringBackend` implements `Backend` on top of `c/ioq_uring_shim.c` and `src/sys/liburing.mojo`:

- Ring setup sets `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_CQSIZE` with `cq_entries = 4 * sq_entries` (256 SQ / 1024 CQ by default). Initialization failures (`ENOSYS`, `EPERM`, `ENOMEM`) report kernel >= 6.1, container `seccomp`, and `RLIMIT_MEMLOCK` requirements.
- `LeasePool` slots are registered with `io_uring_register_buffers`. `ProvidedBufRing` allocates page-aligned memory for a power-of-2 `io_uring_buf_ring` and chunk slab, registers it via `io_uring_register_buf_ring`, publishes `0..N-1`, and batches `return_chunk` / `reclaim_untaken` refills before the next kernel entry.
- `get_sqe_or_submit()` retries after `io_uring_submit_and_get_events` (or `io_uring_submit` when flushing) if the SQ is full. `accept()` submits multishot accept with `SOCK_NONBLOCK | SOCK_CLOEXEC`; `receive_stream()` submits multishot recv with `IOSQE_BUFFER_SELECT`; `send()` submits `IORING_OP_SEND` with `MSG_NOSIGNAL` (taking linear `Lease` ownership); `cancel()` submits `io_uring_prep_cancel64` tagged with `TokenCodec.CANCEL`; and `close()` submits `IORING_OP_CLOSE`. CQE processing extracts `buffer_id` on `F_BUFFER`, marks it `Pending` in `RecvRingTracker`, and maps `-cqe->res` (`ECANCELED`, `EAGAIN`, `ENOBUFS`, `ECONNRESET`, `EPIPE`, `EBADF`, `ETIMEDOUT`, etc.) to `IoqError` (with `-ENOBUFS` setting `final = True`).
- `wait(events, timeout_ns)` reclaims untaken `RecvChunk`s and flushes `buf_ring` returns before entering the kernel, calls `io_uring_submit_and_get_events` when `timeout_ns == 0` (for `IORING_SETUP_DEFER_TASKRUN`) or `io_uring_submit_and_wait_timeout` when `timeout_ns > 0`, drains up to 64 CQEs per batch, and flushes remaining CQEs if `IORING_SQ_CQ_OVERFLOW` is set.
- `try_cancel_all()` submits `io_uring_prep_cancel` with `IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL` (retrying on SQ-full), and `shutdown(timeout_ns)` (or `Shard.shutdown()`) drains until `in_flight_count() == 0` or deadline, discards `Completed` slots, reclaims chunks, closes tracked fds, and only unregisters/unmaps pools when `in_flight_count() == 0` (skipped on deadline expiry).
- `register_iowq_max_workers(bounded, unbounded)` caps `io-wq` kernel worker threads via `IORING_REGISTER_IOWQ_MAX_WORKERS`.

### Networking, Echo Server & File I/O (`src/ioq/net.mojo`, `src/ioq/echo.mojo`, `src/ioq/file.mojo`)

- **`StreamDispatcher`, `TcpListener`, `TcpStream` (`src/ioq/net.mojo`):** O(1) token routing, multishot `accept` / `recv` with `-ENOBUFS` paused-fd tracking and re-arming, overload backpressure when `OpTable` capacity is full, and `TcpListener.listen_reuseport` (`SO_REUSEADDR` + `SO_REUSEPORT`).
- **`EchoServer` (`src/ioq/echo.mojo`):** Zero-copy echo path sending directly from `RecvChunk`s (`send_chunk`) without copying into a `Lease`, dirty-connection flushing, batched CQE draining, and send-timeout cancellation.
- **File I/O & Durability (`src/ioq/file.mojo`):** `FileTransfer`, `read_all`, and `write_all` using fixed-buffer `READ_FIXED` / `WRITE_FIXED` with short-I/O looping and explicit `SyncMode` (`NONE`, `DATASYNC`, `FULL` via `IORING_OP_FSYNC`).

### Multi-Shard Threading, `MSG_RING` & Coordinator (`src/sys/pthread.mojo`, `src/ioq/msg_ring.mojo`, `src/ioq/coordinator.mojo`)

- **Pthread Pinning (`src/sys/pthread.mojo`):** `cpu_count`, `current_cpu`, `thread_set_affinity`, `thread_is_pinned_to`, `thread_spawn_pinned`, `thread_join`, and `StartupBarrier` (`pthread_barrier_t`).
- **Cross-Shard `IORING_OP_MSG_RING` Channel (`src/ioq/msg_ring.mojo`):** `ShardRingDirectory` (published before and frozen at `StartupBarrier`), `CrossShardMsg`, `MsgHandler`, and `Shard.send_msg()` / `Shard.send_msg_fd()`. `TokenCodec.MSG` CQEs bypass `OpTable`, waking `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN` shards directly without an `eventfd`.
- **Multi-Shard Startup/Shutdown Coordinator (`src/ioq/coordinator.mojo`):** `MultiShardCoordinator` binds one `SO_REUSEPORT` + `SO_REUSEADDR` listener fd per shard (`bind_listeners`), coordinates startup via `StartupBarrier`, and broadcasts shutdown via an atomic flag + `IORING_OP_MSG_RING` wakeup (`SHUTDOWN_MSG_TAG`) so every shard runs its own independent 5-step drain and joins back to main.

### macOS/BSD `kqueue` backend (`src/ioq/kqueue_backend.mojo`, `c/ioq_kqueue_shim.c`)

`KqueueBackend` implements `Backend` on macOS/BSD using `kqueue`/`kevent` (`EVFILT_READ`, `EVFILT_WRITE`, `EVFILT_USER` wakeup) and a bounded `pthread` worker pool for `pread`/`pwrite`/`fsync`/`F_FULLFSYNC`, reusing the exact same `OpTable`, `LeasePool`, and `RecvRingTracker`. On Linux, `c/ioq_kqueue_shim.c` provides `-ENOSYS` stubs for `kqueue` while the bounded file pool compiles and runs portably.

### `io_uring` C shim and M0 layer (`c/`, `ioq/`, `src/sys/`)

The `c/` directory contains `ioq_uring_shim.c` and `ioq_uring_shim.h`, which wrap `liburing-ffi` helpers (including inline `buf_ring` and multishot prep wrappers) and export struct layout checks (`ioq_layout_check`) for SQE/CQE/ring offsets. `ioq/` and `src/sys/liburing.mojo` hold the low-level Mojo FFI bindings and ring wrapper used by the M0 tests and benchmarks.

## Repository layout

```
main.mojo                     Minimal Mojo entrypoint
assets/
  logo.svg                    Project logo
c/
  ioq_uring_shim.h/.c         liburing-ffi C shim and struct layout verification
  ioq_kqueue_shim.h/.c        macOS/BSD kqueue, EVFILT_USER, and bounded file pool shim
examples/
  echo_server.mojo            Standalone CLI EchoServer example (port arg, SIGINT drain)
ioq/
  ring.mojo, uring_ffi.mojo   M0 io_uring ring wrapper and FFI bindings
src/
  sys/
    liburing.mojo             liburing-ffi, socket, atomic, and MSG_RING bindings
    kqueue.mojo               kqueue, EVFILT_USER, and bounded file pool bindings
    pthread.mojo              CPU affinity, pinned pthread spawn/join, StartupBarrier
  ioq/
    errors.mojo               Platform-neutral IoqError codes (Linux / Darwin errno mapping)
    token.mojo                64-bit TokenCodec and wraparound generation counter
    types.mojo                OpToken, OpKind, Lease, RecvChunk, Event, SyncMode, Backend trait
    op_table.mojo             OpTable state machine and slot lifecycle
    lease_pool.mojo           Fixed-slab LeasePool with in-use and generation checks
    recv_pool.mojo            RecvRingTracker for provided buffer rings
    timer.mojo                TimerQueue min-heap and Shard.after() timer callbacks
    sim_backend.mojo          Deterministic SimBackend and SimRng
    uring_backend.mojo        Linux io_uring Backend and ProvidedBufRing
    kqueue_backend.mojo       macOS/BSD kqueue readiness-to-completion Backend
    shard.mojo                Shard event loop, cross-shard inbox, and 5-step shutdown
    net.mojo                  TcpListener (incl. SO_REUSEPORT), TcpStream, StreamDispatcher
    echo.mojo                 Zero-copy chunk-send EchoServer
    file.mojo                 FileTransfer, read_all/write_all, SyncMode durability
    msg_ring.mojo             CrossShardMsg, MsgHandler, ShardRingDirectory
    coordinator.mojo          MultiShardCoordinator (SO_REUSEPORT + MSG_RING shutdown)
tests/
  test_*.mojo                 Unit tests for pools, OpTable, ownership, SimBackend, Shard,
                              shutdown, net, file short-I/O, pthread affinity, MSG_RING, coordinator
  m2_echo_test.mojo           EchoServer functional integration tests
  test_echo_stress.mojo       EchoServer stress tests
  test_uring_file_and_crash.mojo  File I/O and short-deadline shutdown tests
  sim_fuzz.mojo               1,000,000-seed fuzzer with --seed replay
  test_compile_fail.py        Compile-fail checks for linear types and Span lifetimes
  test_pool_aborts.py         Runtime abort-guard checks for LeasePool and RecvRingTracker
  test_sim_backend_aborts.py  Runtime abort-guard checks for SimBackend
  test_crash_and_shutdown.py  Crash-consistency (SIGKILL) and shutdown-deadline checks
  stress_m2.py                M2 cancel, ENOBUFS, and RST soak harness
bench/
  m0_c_baseline.c             M0 C liburing baseline
  m0_mojo_liburing.mojo       M0 Mojo liburing-ffi benchmark
  bench_uring.c/.mojo         Ring throughput benchmarks
  c_echo_server.c             Single-shard C liburing echo baseline
  churn_client.c              Connection-churn load client used by leak/soak checks
  mojo_echo_server.mojo       Single-shard ioq EchoServer baseline
  mojo_multi_echo_server.mojo Pinned multi-shard SO_REUSEPORT ioq EchoServer
  echo_bench.c                Multi-threaded epoll load generator (throughput + p50/p99/p99.9)
  bench_msg_ring_rtt.mojo     Cross-shard MSG_RING round-trip latency benchmark
  iowq_probe.mojo             io-wq worker thread cap measurement probe
scripts/
  build_mojo.sh               Compiles C shim and links a Mojo binary against liburing-ffi
  test_compile_fail.sh        Runs the 16 negative compile-fail tests in tests/compile_fail/
  run_m0_bench.sh             Builds and runs the M0 C vs. Mojo comparison
  run_echo_bench.sh           Pinned single-shard C liburing vs. Mojo ioq echo benchmark
  run_echo_bench_matrix.sh    Single-shard echo benchmark matrix across connection counts
  run_scaling_bench.sh        1..N/2 core scaling benchmark + MSG_RING RTT
  run_m2_soak.sh              M2 30-minute / 24-hour soak test runner
  run_ab_decision.sh          A/B benchmark comparison script
  run_phase1.sh               Phase 1 echo benchmark script
  run_phase_a_alternating.sh  Phase A alternating C/Mojo echo benchmark script
  run_phase_d_main.sh         Phase D main benchmark script
  run_phase_d_extra.sh        Phase D 10k-churn RSS leak check script
  run_final_64b_4kb.sh        Final 64B and 4KB echo benchmark runner
  run_final_16kb.sh           Final 16KB echo benchmark runner
```

## Prerequisites

- [Pixi](https://pixi.sh/) (manages `mojo >= 1.3.0,<2`)
- `cc`, `ar`, `pkg-config`, and `liburing-ffi` (required for `c/ioq_uring_shim.c` and the M0 `io_uring` tests/benchmarks; not required to run the `src/ioq` simulator tests)
- Python 3 (for the compile-fail and abort-guard test runners)

## Running tests

Run the `src/ioq` Mojo test suites:

```bash
for f in \
  tests/test_token_and_errors.mojo \
  tests/test_lease_and_recv_pool.mojo \
  tests/test_op_table.mojo \
  tests/test_ownership.mojo \
  tests/test_sim_backend.mojo \
  tests/test_shard_and_timer.mojo \
  tests/test_shutdown.mojo; do
  pixi run mojo -I . "$f"
done
```

Build and run the 1,000,000-seed simulator fuzzer (or replay a specific seed):

```bash
pixi run mojo build -I . tests/sim_fuzz.mojo -o build/sim_fuzz
./build/sim_fuzz
./build/sim_fuzz --seed 42
```

Run the compile-fail and runtime abort-guard suites:

```bash
pixi run test-compile-fail
bash scripts/test_compile_fail.sh
python3 tests/test_pool_aborts.py
python3 tests/test_sim_backend_aborts.py
```

Build and run the `UringBackend`, networking, file I/O, threading, `MSG_RING`, coordinator, and M0 `liburing` tests, examples, and benchmarks (requires `liburing-ffi`; `pixi.toml` also provides `build-shim`, `build-tests`, `build-bench-c`, `build-bench-mojo`, and `build-all` tasks):

```bash
for f in \
  tests/test_net.mojo \
  tests/test_file_short_io.mojo \
  tests/test_uring_backend.mojo \
  tests/test_uring_file_and_crash.mojo \
  tests/test_pthread_affinity.mojo \
  tests/test_msg_ring.mojo \
  tests/test_coordinator.mojo \
  tests/test_kqueue_backend.mojo \
  tests/m2_echo_test.mojo \
  tests/test_echo_stress.mojo; do
  name="$(basename "$f" .mojo)"
  pixi run bash scripts/build_mojo.sh "$f" "build/$name"
  "./build/$name"
done
python3 tests/test_crash_and_shutdown.py
pixi run build-tests
./build/test_uring
pixi run bash scripts/build_mojo.sh examples/echo_server.mojo build/echo_server
./build/echo_server 7000
bash scripts/run_m0_bench.sh
bash scripts/run_scaling_bench.sh
```

To build the stress server used by `tests/stress_m2.py` and `scripts/run_m2_soak.sh`:

```bash
pixi run bash scripts/build_mojo.sh tests/stress_server.mojo build/stress_server
```

### M2 Stress, Soak & Scaling Results

See [docs/USER_GUIDE.md](docs/USER_GUIDE.md) for the developer guide (linear ownership, `Shard` event loop, TCP/file APIs, and multi-shard `SO_REUSEPORT` + `MSG_RING` setup) and [docs/TEST_RESULTS.md](docs/TEST_RESULTS.md) for the full unit test matrix, real-kernel multi-core scaling benchmarks (`1–6` pinned cores, up to `1.15M req/s`), cross-shard `MSG_RING` round-trip latencies (`1.38 us` p50), and the 30-minute M2 soak results.

- **24-hour exit soak (not yet run):**
  - Deferred for now; can be launched in the background anytime with:
    ```bash
    ./scripts/run_m2_soak.sh --24h-only
    ```

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
