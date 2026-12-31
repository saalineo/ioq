# Getting Started

This guide covers system requirements, locked-memory configuration, and building `ioq` applications for either the deterministic simulator (`SimBackend`) or Linux `io_uring` (`UringBackend`).

---

## 1. Prerequisites

| Requirement | Details | Needed For |
|---|---|---|
| **Mojo** | `>= 1.3.0,<2` (managed via [Pixi](https://pixi.sh/) in `pixi.toml`) | Everything |
| **C toolchain** | `cc`, `ar`, `pkg-config`, and `liburing-ffi` | `UringBackend`, `pthread`, TCP socket shims |
| **Linux Kernel** | `>= 6.1` (for `IORING_SETUP_SINGLE_ISSUER \| IORING_SETUP_DEFER_TASKRUN`) | `UringBackend` |
| **Python 3** | Standard library | Compile-fail, abort-guard, and soak harnesses |

---

## 2. Locked Memory (`RLIMIT_MEMLOCK`)

Each `UringBackend` shard registers fixed `LeasePool` buffers (`io_uring_register_buffers`) and a `ProvidedBufRing` (`io_uring_register_buf_ring`) with the kernel. On systems with a small default `ulimit -l` (such as `8192 KiB`), multi-shard servers can fail during initialization with `ENOMEM`.

Inspect and raise the limit before launching multi-shard services:

```bash
ulimit -l
sudo prlimit --pid $$ --memlock=unlimited:unlimited
```

---

## 3. Building & Running

### Simulator-Only Iteration (No C Shim Required)
Run pure `SimBackend` programs and tests directly with Mojo:

```bash
pixi run mojo -I . path/to/your_sim_app.mojo
```

### Real-Kernel `UringBackend` Binaries
Use `scripts/build_mojo.sh`, which compiles `c/ioq_uring_shim.c` and `c/ioq_kqueue_shim.c` and links against `liburing-ffi`:

```bash
pixi run bash scripts/build_mojo.sh examples/echo_server.mojo build/echo_server
./build/echo_server 7000
```

You can also use the `pixi.toml` tasks:
- `pixi run build-shim` — builds `build/libioq_shim.a` and `build/libioq_shim.so`
- `pixi run build-tests` — builds `build/test_uring`
- `pixi run test-compile-fail` — runs `tests/test_compile_fail.py`
- `pixi run build-all` — builds the C shim, `test_uring`, and `bench_uring` C/Mojo binaries

---

## 4. Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| `ENOSYS (-38)` or `EPERM` on `UringBackend` init | Kernel `< 6.1` or container `seccomp` blocking `io_uring_setup` | Run on Linux `>= 6.1` outside restricted `seccomp`, or use `SimBackend` for unit/fuzz testing. |
| `ENOMEM` when starting multiple shards | `RLIMIT_MEMLOCK` (`ulimit -l`) too low for `N` shards' registered buffers | Raise `memlock` (`sudo prlimit --pid $$ --memlock=unlimited:unlimited`) or reduce `num_leases` / `num_recv_chunks`. |
| Compile error: `does not conform to 'Deinitable'` | `Lease` or `RecvChunk` dropped before being moved | Move (`^`) the value into `return_lease`, `return_chunk`, `submit_*`, or `send_chunk` on every control-flow path. |
| `pthread_barrier` / futex abort in worker thread | Coordinator/barrier destroyed by ASAP before `thread_join` | Keep a use of `coord` (e.g., reading a field or calling `broadcast_shutdown()`) after `thread_join` in `main`. |
