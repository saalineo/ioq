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

> **Rule of thumb:** Never let a `Lease` or `RecvChunk` fall out of scope or cross an early `return` without being moved (`^`) into a `submit_*`, `return_*`, or `send_chunk` call. The Mojo compiler will reject it (see `tests/compile_fail/` for 18 examples).

---

## 4. Writing a Single-Shard Event Loop (`Shard[B]`)

`Shard[B]` is parameterized over `B: Backend & Movable & Deinitable` (`SimBackend` by default, `UringBackend` for Linux `io_uring`, or `KqueueBackend` for macOS/BSD `kqueue`).

### Minimal `SimBackend` Shard
```mojo
from src.ioq import Shard, SimBackend, TimerCallback

def on_timer():
    print("timer fired!")

def main() raises:
    var shard = Shard[SimBackend](num_buffers=8, buffer_size=4096, op_capacity=32)
    _ = shard.after(UInt64(10_000_000), on_timer)  # 10 ms

    for _ in range(4):
        _ = shard.tick()

    var report = shard.shutdown(UInt64(100_000_000))
    assert(report.completed_cleanly)
    shard^.close()
```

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
To attach `EchoServer` to an existing `SO_REUSEPORT` listener fd, pass `existing_listener_fd=lfd, existing_port=bound_port`.

---

## 6. File I/O & Durability (`src/ioq/file.mojo`)

Use `FileTransfer`, `read_all`, and `write_all` with explicit `SyncMode`:
- `SyncMode.NONE` — no `fsync`
- `SyncMode.DATASYNC` — `IORING_OP_FSYNC` with `IORING_FSYNC_DATASYNC`
- `SyncMode.FULL` — full `IORING_OP_FSYNC`

`FileTransfer` automatically loops on short reads/writes while preserving `Lease` ownership across retries.

---

## 7. Multi-Shard Architecture (`SO_REUSEPORT` + `MSG_RING` + Pinned Threads)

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

### Cross-Shard Messaging (`Shard.send_msg`)
Once `shard.set_ring_directory(coord.ring_directory_ptr())` is attached after `wait_startup_barrier()`:
- Send a message: `_ = shard.send_msg(target_shard_id=1, payload_len=UInt32(0), tag=UInt32(42))`
- Receive messages: drain `var msgs = shard.drain_inbox()` (or register `shard.set_msg_handler(fn)`).
- `TokenCodec.MSG` CQEs bypass `OpTable`, so cross-shard notifications never consume operation slots or block `in_flight_count() == 0` during shutdown.

---

## 8. Troubleshooting

| Symptom | Likely Cause | Fix |
|---|---|---|
| `ENOSYS (-38)` or `EPERM` on `UringBackend` init | Kernel `< 6.1` or container `seccomp` blocking `io_uring_setup` | Run on Linux `>= 6.1` outside restricted seccomp, or use `SimBackend` for unit/fuzz testing. |
| `ENOMEM` when starting multiple shards | `RLIMIT_MEMLOCK` (`ulimit -l`) too low for `N` shards' registered buffers | Raise `memlock` (`sudo prlimit --pid $$ --memlock=unlimited:unlimited`) or reduce `num_leases` / `num_recv_chunks`. |
| Compile error: `does not conform to 'Deinitable'` | `Lease` or `RecvChunk` dropped before being moved | Move (`^`) the value into `return_lease`, `return_chunk`, `submit_*`, or `send_chunk` on every control-flow path. |
| `pthread_barrier` / futex abort in worker thread | Coordinator/barrier destroyed by ASAP before `thread_join` | Keep a use of `coord` (e.g., reading a field or checking results) after `thread_join` in `main`. |
