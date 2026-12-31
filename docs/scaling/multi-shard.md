# Multi-Shard Architecture (`SO_REUSEPORT` + `MSG_RING` + Pinned Threads)

`MultiShardCoordinator` ([src/ioq/coordinator.mojo](file:///home/oxide/Desktop/ioq/src/ioq/coordinator.mojo)) coordinates thread-per-core services using:
1. Per-shard `SO_REUSEPORT` + `SO_REUSEADDR` listeners (`bind_listeners`).
2. `StartupBarrier` (`pthread_barrier_t`) + `ShardRingDirectory` publication and freeze.
3. Cross-shard `IORING_OP_MSG_RING` wakeups (`SHUTDOWN_MSG_TAG`) + an atomic shutdown flag (`broadcast_shutdown`).

---

## 1. Pinned Multi-Shard Server Pattern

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
2. Call `var port = coord.bind_listeners("127.0.0.1", UInt16(0))` (ephemeral port `0` is resolved on shard `0` and reused for shards `1..N-1`).
3. Transfer each listener FD with `coord.take_listener_fd(i)` and spawn each worker pinned to core `i` via `thread_spawn_pinned(worker_main, ..., i)`.
4. Call `_ = coord.wait_startup_barrier()` on `main` (which freezes `coord.ring_dir`).
5. Call `coord.broadcast_shutdown()` when ready to stop—this sets the atomic flag and sends `IORING_OP_MSG_RING` to every shard's `ring_fd` so sleeping `DEFER_TASKRUN` shards wake immediately, run their independent 5-step drain, and exit.
6. Join every worker with `thread_join(tid)`.

> **Mojo ASAP Lifetime Rule:** When passing `Pointer(to=coord)` or `Pointer(to=ctxs[i])` to worker threads, ensure `coord` and `ctxs` are referenced *after* `thread_join(...)` so Mojo's ASAP destruction does not run `__deinit__` before the worker threads finish.

See [bench/mojo_multi_echo_server.mojo](file:///home/oxide/Desktop/ioq/bench/mojo_multi_echo_server.mojo) for a complete runnable implementation.

---

## 2. Cross-Shard Messaging (`Shard.send_msg` / `Shard.drain_inbox`)

Once `shard.set_ring_directory(coord.ring_directory_ptr())` is attached after `wait_startup_barrier()`:
- **Send:** `_ = shard.send_msg(target_shard_id=1, payload_len=UInt32(0), tag=UInt32(42))` (or `shard.send_msg_fd(target_ring_fd, ...)`).
- **Receive:** drain `var msgs = shard.drain_inbox()` or register `shard.set_msg_handler(fn)`.
- **Encoding limits:** `CrossShardMsg` carries a 32-bit `tag`, 32-bit `payload_len` (`res`), and 24-bit `src_shard_or_gen` packed into `user_data` via `TokenCodec`.
- **Zero slot overhead:** `TokenCodec.MSG` CQEs bypass `OpTable`, so cross-shard notifications never consume operation slots or block `in_flight_count() == 0` during shutdown.

---

## 3. Pthread & Affinity Helpers (`src/sys/pthread.mojo`)

`src/sys/pthread.mojo` exports `cpu_count()`, `current_cpu()`, `thread_set_affinity(core_id)`, `thread_is_pinned_to(core_id)`, `thread_spawn(...)`, `thread_spawn_pinned(...)`, `thread_join(...)`, and `StartupBarrier`.
