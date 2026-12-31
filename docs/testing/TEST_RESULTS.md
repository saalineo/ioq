# ioq Test & Benchmark Results

This document records verified test runs and real-kernel benchmark results for `ioq`.

## 1. Unit, Ownership, Simulator & Coordinator Test Suites

Verified with `pixi run mojo -I . <file>` and `scripts/build_mojo.sh`:

| Suite | Scope | Status |
|---|---|---|
| `tests/test_token_and_errors.mojo` | `IoqError` errno mapping, 64-bit `TokenCodec` packing, generation wraparound (3/3 checks) | PASS |
| `tests/test_lease_and_recv_pool.mojo` | `LeasePool` bitset/borrow/release, `RecvRingTracker` deliver/take/return & `reclaim_untaken` (4/4 checks) | PASS |
| `tests/test_op_table.mojo` | `OpTable` state machine, stale CQE generation/kind isolation | PASS |
| `tests/test_ownership.mojo` | Linear `Lease`, `RecvChunk`, and lifetime-bound `Span` ownership | PASS |
| `tests/test_sim_backend.mojo` | Deterministic `SimBackend`, `SEND_ZC` `F_MORE`/`F_NOTIF`, cancel races | PASS |
| `tests/test_shard_and_timer.mojo` | `Shard` 4-step `tick()`, `TimerQueue` min-heap, task wakeups | PASS |
| `tests/test_shutdown.mojo` | 5-step ordered shutdown, SQ-full retries, deadline-exceeded skip (3/3 checks) | PASS |
| `tests/test_file_short_io.mojo` | Unaligned short reads/writes, 50-seed `FileTransfer` Lease conservation, slow disk deadline (3/3 checks) | PASS |
| `tests/test_net.mojo` | `TcpStream` partial send, `-ENOBUFS` re-arm, `OpTable` overload backpressure (3/3 checks) | PASS |
| `tests/test_msg_ring.mojo` | `ShardRingDirectory`, `TokenCodec.MSG` `OpTable` bypass, `Shard[SimBackend]` `send_msg`/inbox (3/3 simulator checks PASS; real-kernel `DEFER_TASKRUN` subtest skips when `io_uring_setup` is restricted) | PASS |
| `tests/test_coordinator.mojo` | `SO_REUSEPORT` + `SO_REUSEADDR` across 4 shards, `MultiShardCoordinator[SimBackend]` 3-shard startup barrier & drain (2/2 non-kernel checks PASS; real-kernel subtest skips when `io_uring_setup` is restricted) | PASS |
| `tests/sim_fuzz.mojo` | 1,000,000-seed deterministic simulator fuzzer (`build/sim_fuzz`) | PASS (1,000,000/1,000,000 seeds) |
| `scripts/test_compile_fail.sh` | Compile-time linear ownership & `Span` lifetime rejection (`tests/compile_fail/`, `16/16` cases) | PASS |
| `tests/test_compile_fail.py` | Self-contained compile-fail ownership checks (`17/18` on Mojo `1.3.0`; `span_cannot_escape_into_outer_origin` fails substring `'identical'` due to updated Mojo error wording) | 17/18 PASS |
| `tests/test_pool_aborts.py` | `LeasePool` & `RecvRingTracker` runtime abort guards (`11/11` cases) | PASS |
| `tests/test_sim_backend_aborts.py` | `SimBackend` capacity/shutdown/stale-chunk runtime abort guards (`9/9` cases) | PASS |
| `tests/test_pthread_affinity.mojo` | CPU count, `thread_spawn_pinned`, `thread_is_pinned_to`, `StartupBarrier` (`io_uring` subtest skips when `io_uring_setup` is restricted) | PASS |
| `tests/test_uring_backend.mojo` | `ProvidedBufRing`, CQE decoding, `OpTable` error mapping (real-kernel ring init subtests skip when `io_uring_setup` is restricted) | PASS (non-kernel) |
| `tests/test_uring.mojo` | M0 ABI layout assertions, `liburing-ffi` smoke, batched NOP, 4KB `READ_FIXED` | PASS (4/4 checks) |
| `tests/m2_echo_test.mojo` | `EchoServer` 1B/64KB echo, 120 concurrent clients, RST, cancel, `SIGINT` drain | PASS (6/6 checks) |
| `tests/test_echo_stress.mojo` | `EchoServer` C1–C13 stress suite (10k churn, 512 clients, `RecvChunk` partial send, slow readers, drain) | PASS (13/13 checks) |
| `tests/test_crash_and_shutdown.py` | `SIGKILL` durability (`write -> sync(FULL) -> SIGKILL -> 4096B intact`) & short-deadline shutdown (`2/2` checks) | PASS |
| `tests/test_kqueue_backend.mojo` | POSIX nonblock/pread/pwrite/fsync, bounded file thread pool write/sync/read + drain, `KqueueBackend` `Backend` conformance (3/3 checks; `kqueue` syscall skipped on Linux) | PASS |

## 2. Multi-Core Scaling Benchmark (Linux Real Kernel)

Measured on Linux (`nproc=12`, CachyOS, `ulimit -l unlimited`), pinning server shards to CPUs `0-5` and the `echo_bench` load generator to CPUs `6-11` (`512` connections, `64B` payload, `4s` duration, `1s` warmup, `sq=1024`, `chunks=1024`) via `bash scripts/run_scaling_bench.sh`:

| Target | Pinned Server Cores | Throughput (req/s) | Bandwidth | p50 (us) | p99 (us) | p99.9 (us) | Shutdown / Connections |
|---|---:|---:|---:|---:|---:|---:|---|
| `c_echo_server` (C `liburing` baseline) | 1 (CPU 0) | 326,414.0 | 19.92 MB/s | 1568.21 | 2139.31 | 2395.21 | `accepted=512 closed=512` |
| `mojo_echo_server` (`ioq` single-shard) | 1 (CPU 0) | 311,999.9 | 19.04 MB/s | 1588.32 | 2350.00 | 2767.20 | `clean=True accepted=512 closed=512` |
| `mojo_multi_echo_server` (`SO_REUSEPORT`) | 1 (CPU 0) | 315,328.2 | 19.25 MB/s | 1598.48 | 2162.45 | 2329.66 | `clean=True accepted=512 closed=512` |
| `mojo_multi_echo_server` (`SO_REUSEPORT`) | 2 (CPUs 0–1) | 547,206.3 | 33.40 MB/s | 929.29 | 1111.79 | 1253.52 | `clean=True accepted=512 closed=512` |
| `mojo_multi_echo_server` (`SO_REUSEPORT`) | 4 (CPUs 0–3) | 873,387.7 | 53.31 MB/s | 577.40 | 1014.85 | 1770.25 | `clean=True accepted=512 closed=512` |
| `mojo_multi_echo_server` (`SO_REUSEPORT`) | 6 (CPUs 0–5) | **1,153,937.4** | **70.43 MB/s** | **438.51** | **661.57** | 2427.54 | `clean=True accepted=512 closed=512` |

### Key Observations
- **Single-core parity:** `ioq` (`312k–315k req/s`) is within ~3–4% of raw C `liburing` (`326k req/s`).
- **Multi-core scaling:** `1 -> 6` pinned shards scales throughput **3.66x** (`315.3k -> 1,153.9k req/s`) and cuts `p50` latency **3.65x** (`1598.5 us -> 438.5 us`) on single-host loopback (where the 6-thread client consumes `379.7%` CPU / `17.93s` kernel `sys` time).
- **Clean multi-shard drain:** Every shard configuration (`1, 2, 4, 6` cores) accepted and closed all `512` connections and completed 5-step shutdown with `clean=True` via `MultiShardCoordinator.broadcast_shutdown()`.
- **Methodology note:** `scripts/run_scaling_bench.sh` runs one `4s` closed-loop ping-pong pass per configuration (`echo_bench` keeps 1 in-flight request per connection), and `c_echo_server` is single-shard only.

## 3. Cross-Shard `IORING_OP_MSG_RING` Round-Trip Latency

Measured via `bench/bench_msg_ring_rtt.mojo` between two pinned `DEFER_TASKRUN` shards on cores `0` and `1` (`1000` warmup, `10000` measured round-trips):

| Metric | Latency (us) |
|---|---:|
| min | 1.07 |
| mean | 1.55 |
| **p50** | **1.378** |
| **p99** | **3.487** |
| **p99.9** | **7.364** |
| max | 45.197 |
| clean shutdown | `True` |

## 4. M2 Stress & Soak Verification (`tests/stress_m2.py`)

Run with `./scripts/run_m2_soak.sh --30m-only`:

- **30-minute soak (PASS):**
  - `SHUTDOWN clean=True` with `accepted=116854`, `closed=116854`, `echoed_bytes=53558855315`
  - `quiesce_checks=30` (all 30 checks returned `/proc/<pid>/fd=5 == baseline=5`), `max_fds=41`, `client_errs=0`
  - Workload & fault counts: `rst=35995`, `stall=20702`, `burst=14256`, `echo=45901`, `enobufs=8302570`, `cancelled=20692`, `send_timeouts=20691`, `send_errors=46630`
- **24-hour exit soak (not yet run):**
  - Deferred; can be launched anytime with `./scripts/run_m2_soak.sh --24h-only`.

## 5. Single-Shard Echo Matrix with Server/Client CPU (`scripts/run_echo_bench_matrix.sh`)

Measured on Linux (`7.4.0-6-cachyos`, `nproc=12`), server pinned to `CPU 2`, `echo_bench` client pinned to `CPU 4` (`1` thread, `64B` payload, `1s` warmup, `4s` duration, `sq=1024`, `chunks=1024`):

| Target | Conns | Throughput (req/s) | Bandwidth | p50 (us) | p99 (us) | p99.9 (us) | Client CPU | Server CPU (usr / sys) |
|---|---:|---:|---:|---:|---:|---:|---:|---|
| `c_echo_server` | 64 | 351,754.1 | 21.47 MB/s | 178.46 | 266.25 | 315.86 | 64.1% | 60.6% (`0.11s` / `2.99s`) |
| `mojo_echo_server` | 64 | 355,207.7 | 21.68 MB/s | 175.00 | 271.30 | 313.06 | 64.7% | 63.0% (`0.39s` / `2.83s`) |
| `c_echo_server` | 128 | 370,025.5 | 22.58 MB/s | 337.03 | 518.79 | 613.24 | 65.2% | 59.4% (`0.09s` / `2.95s`) |
| `mojo_echo_server` | 128 | 363,060.2 | 22.16 MB/s | 342.46 | 507.37 | 576.50 | 65.4% | 62.2% (`0.35s` / `2.83s`) |
| `c_echo_server` | 256 | 386,750.9 | 23.61 MB/s | 643.37 | 965.04 | 1152.84 | 65.9% | 58.7% (`0.06s` / `2.95s`) |
| `mojo_echo_server` | 256 | 381,745.3 | 23.30 MB/s | 654.03 | 961.73 | 1157.07 | 66.4% | 62.3% (`0.34s` / `2.85s`) |
| `c_echo_server` | 512 | 333,515.3 | 20.36 MB/s | 1445.52 | 2668.59 | 3028.59 | 64.4% | 59.6% (`0.13s` / `2.91s`) |
| `mojo_echo_server` | 512 | 352,983.7 | 21.54 MB/s | 1374.62 | 2201.37 | 2863.85 | 65.3% | 62.9% (`0.35s` / `2.86s`) |

## 6. M0 Raw `io_uring` Overhead (`scripts/run_m0_bench.sh` & `bench_uring`)

### `scripts/run_m0_bench.sh` (`m0_c_baseline` vs. `m0_mojo_liburing`)
| Benchmark | Batch | Ops | C Median (ns/op) | C Rate (Mops/s) | Mojo Median (ns/op) | Mojo Rate (Mops/s) |
|---|---:|---:|---:|---:|---:|---:|
| `nop_batched` | 64 | 1,000,000 | 20.94 | 47.747 | 26.65 | 37.528 |
| `read_fixed_4k_batched` | 32 | 100,000 | 435.39 | 2.297 | 420.77 | 2.377 |
| `read_fixed_4k_single` | 1 | 100,000 | 3211.43 | 0.311 | 3208.35 | 0.312 |

### `bench/bench_uring.c` vs. `bench/bench_uring.mojo` (`build/bench_uring_c` / `build/bench_uring_mojo`)
| Benchmark | Batch | Ops | C Median (ns/op) | C Rate (Mops/s) | Mojo Median (ns/op) | Mojo Rate (Mops/s) |
|---|---:|---:|---:|---:|---:|---:|
| `nop_single` | 1 | 50,000 | 147.21 | 6.793 | 146.39 | 6.831 |
| `nop_batched` | 64 | 320,000 | 20.86 | 47.941 | 28.17 | 35.496 |
| `read_fixed_4k_single` | 1 | 20,000 | 3228.77 | 0.310 | 3353.24 | 0.298 |
| `read_fixed_4k_batched` | 32 | 160,000 | 414.70 | 2.411 | 410.78 | 2.434 |

## 7. `io-wq` Worker Thread Cap Probe (`bench/iowq_probe.mojo`)

Measured with `build/iowq_probe` (`size_mb=8`, `block_size=4096`, `blocks=2048`, `iowq_cap=(2,1)`, `baseline_threads=14`):

| Phase | Total (ms) | p50 (us) | p95 (us) | p99 (us) | max (us) | Peak Threads | `io-wq` Fallbacks |
|---|---:|---:|---:|---:|---:|---:|---:|
| `HOT_CACHE` | 26 | 11 | 17 | 18 | 166 | 14 | 0/2048 |
| `COLD_CACHE` | 32 | 16 | 18 | 19 | 29 | 14 | 0/2048 |
