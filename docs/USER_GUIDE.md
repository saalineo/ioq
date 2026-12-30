# ioq Developer User Guide

This guide walks through building applications on `ioq`, from single-shard `SimBackend` prototypes to multi-core `UringBackend` services using `SO_REUSEPORT` and `IORING_OP_MSG_RING`.

---

## 1. Prerequisites & System Setup

- **Mojo:** `>= 1.3.0,<2` (managed via [Pixi](https://pixi.sh/) in `pixi.toml`).
- **C toolchain & `liburing`:** `cc`, `ar`, `pkg-config`, and `liburing-ffi` (required for `UringBackend`, `pthread` helpers, and TCP socket shims; not required for pure `SimBackend` unit tests).
- **Linux Kernel:** `>= 6.1` for `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN`.
- **Locked Memory (`RLIMIT_MEMLOCK`):** Each `UringBackend` shard registers fixed `LeasePool` buffers and a `ProvidedBufRing` with the kernel. On systems with a small default `ulimit -l` (e.g. `8192 KiB`), multi-shard processes can hit `ENOMEM` during ring initialization. Raise the limit before running multi-shard servers:
  ```bash
  ulimit -l            # inspect current limit (KiB)
  sudo prlimit --pid $$ --memlock=unlimited:unlimited
  ```

---

## 2. Building and Running

### Simulator-only scripts (fast iteration, no C shim required)
```bash
pixi run mojo -I . path/to/your_sim_app.mojo
```

### Real-kernel `UringBackend` binaries
Use `scripts/build_mojo.sh`, which compiles `c/ioq_uring_shim.c` and links against `liburing-ffi`:
```bash
pixi run bash scripts/build_mojo.sh path/to/your_app.mojo build/your_app
./build/your_app
```

---

## 3. Core Mental Model: Linear Buffer Ownership

`ioq` prevents use-after-free and double-return bugs at compile time using Mojo's linear (`Movable, not Deinitable`) types:

- **`Lease`** (fixed registered buffer for `send`, `read`, `write`):
  1. Acquire: `var lease = shard.acquire_lease()`
  2. Borrow view: `var span = shard.lease_bytes(lease)` (lifetime tied to `origin_of(shard, lease)`)
  3. Transfer ownership to kernel/sim: `var tok = shard.submit_send(fd, lease^, length)`
  4. Reclaim after completion: `var lease = shard.take_lease(event.token)`
  5. Return to pool (or reuse): `shard.return_lease(lease^)`

- **`RecvChunk`** (kernel-provided buffer from `ProvidedBufRing` on `RECV_MULTISHOT`):
  1. Claim from completion event: `var chunk = shard.take_chunk(event)`
  2. Read borrowed bytes: `var data = shard.chunk_bytes(chunk)`
  3. Either return directly: `shard.return_chunk(chunk^)` **or** pass directly to zero-copy send (`backend.send_chunk(fd, chunk^)` / `StreamDispatcher.send_chunk(...)`), which returns the buffer to the ring when the send completes.

> **Rule of thumb:** Never let a `Lease` or `RecvChunk` fall out of scope or cross an early `return` without being moved (`^`) into a `submit_*`, `return_*`, or `send_chunk` call. The Mojo compiler will reject it (see the 16 examples in `tests/compile_fail/` and the 18 cases in `tests/test_compile_fail.py`).

---

## 4. Writing a Single-Shard Event Loop (`Shard[B]`)

`Shard[B]` is parameterized over `B: Backend & Movable & Deinitable` (`SimBackend` by default, `UringBackend` for Linux `io_uring`, or `KqueueBackend` for macOS/BSD `kqueue`).

### Minimal `SimBackend` Shard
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

`SimBackend` also accepts `seed`, `simulate_zc`, `max_delay`, `max_recv_chunks`, and `cancel_all_sq_full_retries` to deterministically exercise `SEND_ZC` (`F_MORE`/`F_NOTIF`), cancel races, short I/O, and `-ENOBUFS`.

### `Shard` Operations, Tasks & Handlers
- **Submissions & cancellation:** `submit_send`, `submit_read`, `submit_write`, `submit_sync`, and `cancel(token)`.
- **Task & completion routing:** `enqueue_task(...)` queues ready tasks for `tick()` (which returns `TickStats`), while `register_op_task(token, task_id)` and `register_op_handler(token, handler)` route completions back to tasks or callbacks.
- **Shutdown report:** `shard.shutdown(timeout_ns)` returns a `ShutdownReport` (`completed_cleanly`, `cancel_all_retries`, `wait_iterations`, `completions_dispatched`, `remaining_in_flight`, `discarded_completed`, `reclaimed_chunks`, `closed_fds`, `pools_freed`).

### Real-Kernel `UringBackend` Shard
```mojo
from src.ioq import Shard, UringBackend

def main() raises:
    var ub = UringBackend(
        sq_entries=256,
        op_capacity=512,
        num_leases=128,
        lease_size=4096,
        num_recv_chunks=256,
        recv_chunk_size=4096,
    )
    # Optional: cap kernel io-wq bounded/unbounded worker threads
    ub.register_iowq_max_workers(bounded=UInt32(4), unbounded=UInt32(4))

    var shard = Shard[UringBackend](ub^, num_buffers=128, buffer_size=4096)

    # Run event loop ticks...
    _ = shard.tick()

    # 5-step ordered shutdown:
    # 1. Reject new submissions
    # 2. Submit IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL
    # 3. Drain wait() until in_flight_count() == 0 or deadline
    # 4. Discard Completed slots, reclaim chunks, close tracked fds, free pools
    # 5. If deadline expired, skip unmap/free without touching active buffers
    var report = shard.shutdown(UInt64(1_000_000_000))
    shard^.close()
```

> **Thread affinity rule:** `UringBackend` uses `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN`. Construct and use each `UringBackend` / `Shard[UringBackend]` strictly on the single OS thread that owns it.

### macOS/BSD `KqueueBackend`
`KqueueBackend` (`src/ioq/kqueue_backend.mojo`, `c/ioq_kqueue_shim.c`) implements `Backend` on macOS/BSD using `kqueue`/`kevent` (`EVFILT_READ`, `EVFILT_WRITE`, `EVFILT_USER` wakeup) and a bounded `pthread` worker pool for `pread`/`pwrite`/`fsync`/`F_FULLFSYNC`:
```mojo
from src.ioq import KqueueBackend, Shard

var kb = KqueueBackend(
    op_capacity=512,
    num_leases=128,
    lease_size=4096,
    num_recv_chunks=256,
    recv_chunk_size=4096,
    file_threads=4,
)
var shard = Shard[KqueueBackend](kb^, num_buffers=128, buffer_size=4096)
```
On Linux, `c/ioq_kqueue_shim.c` provides `-ENOSYS` stubs for `kqueue` syscalls while the bounded file pool compiles and runs portably.

---

## 5. TCP Networking & `EchoServer`

### `StreamDispatcher`, `TcpListener`, and `TcpStream` (`src/ioq/net.mojo`)
For custom TCP servers:
1. Bind a listener (use `TcpListener.listen_reuseport(ip, port, out_port, backlog)` for multi-shard `SO_REUSEPORT`).
2. Add the listener to `StreamDispatcher` (`var l_idx = disp.add_listener(fd)`) and arm multishot accept (`disp.start_accept(l_idx, backend)`).
3. Feed `Event`s from `backend.wait(...)` into `disp.on_event(event, backend)`.
4. Call `disp.rearm_paused(backend)` after each batch so `-ENOBUFS` or `OpTable`-full paused sockets resume automatically when capacity frees up.
5. Use `disp.send_chunk(...)` to echo/forward `RecvChunk`s directly without copying into a `Lease`.

### Built-in `EchoServer` (`src/ioq/echo.mojo`)
`EchoServer` wraps `UringBackend` + `StreamDispatcher` with zero-copy chunk sends, dirty-connection flushing, and send timeouts:
```mojo
from src.ioq import EchoServer

def main() raises:
    var server = EchoServer(ip="127.0.0.1", port=UInt16(7000))
    var clean = server.run_until_sigint()
    print("clean=", clean, "accepted=", server.total_accepted)
```
To attach `EchoServer` to an existing `SO_REUSEPORT` listener fd, pass `existing_listener_fd=lfd, existing_port=bound_port`. See `examples/echo_server.mojo` for a runnable CLI server (`pixi run bash scripts/build_mojo.sh examples/echo_server.mojo build/echo_server`).

---

## 6. File I/O & Durability (`src/ioq/file.mojo`)

Use `FileTransfer`, `read_all`, and `write_all` with explicit `SyncMode`:
- `SyncMode.NONE` — no `fsync`
- `SyncMode.DATASYNC` — `IORING_OP_FSYNC` with `IORING_FSYNC_DATASYNC`
- `SyncMode.FULL` — full `IORING_OP_FSYNC`

`FileTransfer` tracks `file_offset` and `buf_offset` across partial completions, automatically reclaiming and resubmitting the same `Lease` until all bytes are transferred, EOF is reached, or a fatal error occurs. Both `read_all` and `write_all` return the `Lease` and populate a `FileIoOutcome` (`completed`, `resubmitted`, `eof`, `bytes_transferred`, `total_transferred`, `resubmits`, `error`):

```mojo
from src.ioq import FileIoOutcome, OK, read_all, write_all

var outcome = FileIoOutcome(False, False, False, 0, 0, 0, OK)
lease = write_all(backend, fd, lease^, UInt32(len_bytes), UInt64(0), outcome)
lease = read_all(backend, fd, lease^, UInt32(len_bytes), UInt64(0), outcome)
```

---

## 7. Error Handling (`src/ioq/errors.mojo`)

`Backend` completions and helpers normalize platform `errno` values (via `normalize_errno`) into `IoqError` constants:
- `OK`, `CANCELLED`, `WOULD_BLOCK`, `EOF`, `BAD_FD`, `NO_BUFS`, `CONN_RESET`, `BROKEN_PIPE`, `TIMED_OUT`, `INVALID_ARG`, `IO_ERROR`.

---

## 8. Multi-Shard Architecture (`SO_REUSEPORT` + `MSG_RING` + Pinned Threads)

`MultiShardCoordinator` (`src/ioq/coordinator.mojo`) ties together:
1. Per-shard `SO_REUSEPORT` + `SO_REUSEADDR` listeners (`bind_listeners`).
2. `StartupBarrier` + `ShardRingDirectory` publication and freeze.
3. Cross-shard `IORING_OP_MSG_RING` wakeup (`SHUTDOWN_MSG_TAG`) + atomic shutdown flag (`broadcast_shutdown`).

### Pattern: Pinned Multi-Shard Server
```mojo
from std.memory import OpaquePointer, Pointer
from src.ioq import EchoServer, MultiShardCoordinator
from src.sys import thread_join, thread_spawn_pinned

struct WorkerCtx(Copyable, Movable):
    var coord_addr: Int
    var shard_id: Int
    var port: Int32
    var lfd: Int32
    def __init__(out self, coord_addr: Int, shard_id: Int, port: Int32, lfd: Int32):
        self.coord_addr = coord_addr
        self.shard_id = shard_id
        self.port = port
        self.lfd = lfd

def worker_main(arg: OpaquePointer[MutAnyOrigin]) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[WorkerCtx, MutAnyOrigin](unsafe_from_address=Int(arg))
    var coord = Pointer[MultiShardCoordinator, MutAnyOrigin](
        unsafe_from_address=ctx[].coord_addr
    )
    try:
        var server = EchoServer(
            ip="127.0.0.1",
            port=UInt16(ctx[].port),
            existing_listener_fd=ctx[].lfd,
            existing_port=ctx[].port,
        )
        coord[].publish_ring_fd(ctx[].shard_id, server.backend.ring_fd())
        _ = coord[].wait_startup_barrier()

        while not coord[].is_shutdown_requested():
            _ = server.step(UInt64(5_000_000_000))

        _ = server.shutdown()
    except err:
        try:
            _ = coord[].wait_startup_barrier()
        except:
            pass
    return arg
```

On the `main` thread:
1. Create `var coord = MultiShardCoordinator(num_shards, include_main_in_barrier=True)`.
2. Call `var port = coord.bind_listeners("127.0.0.1", UInt16(0))` (binds `N` `SO_REUSEPORT` sockets; ephemeral port `0` is resolved on shard 0 and reused for shards `1..N-1`).
3. Transfer each listener fd with `coord.take_listener_fd(i)` and spawn each worker pinned to core `i` via `thread_spawn_pinned(worker_main, ..., i)`.
4. Call `_ = coord.wait_startup_barrier()` on `main` (which freezes `coord.ring_dir`).
5. When ready to shut down, call `coord.broadcast_shutdown()` — this sets the atomic shutdown flag and sends `IORING_OP_MSG_RING` to every shard's `ring_fd` so sleeping `DEFER_TASKRUN` shards wake immediately, run their independent 5-step drain, and exit.
6. Join every worker with `thread_join(tid)`.

> **Important Mojo ASAP Lifetime Note:** When passing `Pointer(to=coord)` or `Pointer(to=ctxs[i])` to worker threads, ensure `coord` and `ctxs` are referenced *after* `thread_join(...)` (or used in `broadcast_shutdown()` / result aggregation after `thread_join`) so Mojo's ASAP destruction does not run `__deinit__` on `coord` before the worker threads finish.

### Cross-Shard Messaging (`Shard.send_msg` / `Shard.send_msg_fd`)
Once `shard.set_ring_directory(coord.ring_directory_ptr())` is attached after `wait_startup_barrier()`:
- Send by shard ID: `_ = shard.send_msg(target_shard_id=1, payload_len=UInt32(0), tag=UInt32(42))` (or directly by ring fd via `shard.send_msg_fd(...)`).
- Receive messages: drain `var msgs = shard.drain_inbox()` (or register `shard.set_msg_handler(fn)`).
- `TokenCodec.MSG` CQEs bypass `OpTable`, so cross-shard notifications never consume operation slots or block `in_flight_count() == 0` during shutdown.

### Pthread & Affinity Helpers (`src/sys/pthread.mojo`)
In addition to `thread_spawn_pinned` and `thread_join`, `src/sys/pthread.mojo` exports `cpu_count()`, `current_cpu()`, `thread_set_affinity(core_id)`, `thread_is_pinned_to(core_id)`, `thread_spawn(...)`, and `StartupBarrier`.

---

## 9. Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| `ENOSYS (-38)` or `EPERM` on `UringBackend` init | Kernel `< 6.1` or container `seccomp` blocking `io_uring_setup` | Run on Linux `>= 6.1` outside restricted seccomp, or use `SimBackend` for unit/fuzz testing. |
| `ENOMEM` when starting multiple shards | `RLIMIT_MEMLOCK` (`ulimit -l`) too low for `N` shards' registered buffers | Raise `memlock` (`sudo prlimit --pid $$ --memlock=unlimited:unlimited`) or reduce `num_leases` / `num_recv_chunks`. |
| Compile error: `does not conform to 'Deinitable'` | `Lease` or `RecvChunk` dropped before being moved | Move (`^`) the value into `return_lease`, `return_chunk`, `submit_*`, or `send_chunk` on every control-flow path. |
| `pthread_barrier` / futex abort in worker thread | Coordinator/barrier destroyed by ASAP before `thread_join` | Keep a use of `coord` (e.g., reading a field or checking results) after `thread_join` in `main`. |
