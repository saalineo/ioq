# Event Loop, Timers & Ordered Shutdown (`Shard[B]`)

`Shard[B]` ([src/ioq/shard.mojo](file:///home/oxide/Desktop/ioq/src/ioq/shard.mojo)) is the single-threaded event loop parameterized over `B: Backend & Movable & Deinitable` (`SimBackend` by default, `UringBackend` on Linux, `KqueueBackend` on macOS/BSD).

---

## 1. Minimal `SimBackend` Example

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

---

## 2. `UringBackend` Shard Setup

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
    _ = shard.tick()

    var report = shard.shutdown(UInt64(1_000_000_000))
    shard^.close()
```

> **Thread affinity rule:** `UringBackend` uses `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN`. Construct and drive each `UringBackend` / `Shard[UringBackend]` strictly on the single OS thread that owns it.

---

## 3. `KqueueBackend` (macOS / BSD)

`KqueueBackend` ([src/ioq/kqueue_backend.mojo](file:///home/oxide/Desktop/ioq/src/ioq/kqueue_backend.mojo), [c/ioq_kqueue_shim.c](file:///home/oxide/Desktop/ioq/c/ioq_kqueue_shim.c)) implements `Backend` using `kqueue`/`kevent` (`EVFILT_READ`, `EVFILT_WRITE`, `EVFILT_USER` wakeup) and a bounded `pthread` worker pool for `pread`/`pwrite`/`fsync`/`F_FULLFSYNC`:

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

On Linux, `c/ioq_kqueue_shim.c` provides `-ENOSYS` stubs for `kqueue` syscalls while the bounded file pool compiles and runs portably (`tests/test_kqueue_backend.mojo`). `KqueueBackend` does not implement `send_msg` (`IORING_OP_MSG_RING` is Linux-only) and has been verified via the Linux stub + file-pool suite rather than native macOS hardware.

---

## 4. `Shard.tick()` Execution Order

Each `shard.tick()` returns `TickStats` and runs four steps:

1. **Drain ready tasks** up to `TASK_BUDGET` (`64`). Queue tasks with `enqueue_task(...)`.
2. **Compute `timeout_ns`** from `TimerQueue.next_deadline_ns()` (or `0` if ready tasks remain; `UInt64.MAX` if no timers are pending) and call `backend.wait(...)`.
3. **Dispatch completions** up to `COMPLETION_BUDGET` (`64`) to handlers registered via `register_op_task(token, task_id)` or `register_op_handler(token, handler)`, and deliver any `CrossShardMsg`s to `inbox` / `msg_handler`.
4. **Fire expired timers** (`deadline_ns <= now_ns()`).

### Timer APIs
- `shard.after(duration_ns, callback) -> UInt64`
- `shard.schedule_timer(deadline_ns, token, callback)` / `schedule_timer_after(delay_ns, token, callback)`
- `shard.schedule_timer_task(deadline_ns, task_id)`
- `shard.cancel_timer(timer_id) -> Bool`

---

## 5. 5-Step Ordered Shutdown

`shard.shutdown(timeout_ns)` returns a `ShutdownReport` (`completed_cleanly`, `cancel_all_retries`, `wait_iterations`, `completions_dispatched`, `remaining_in_flight`, `discarded_completed`, `reclaimed_chunks`, `closed_fds`, `pools_freed`) and executes:

1. Mark `shutting_down = True` on `Shard` and `Backend`, rejecting new `acquire_lease()`, `submit_send()`, `submit_read()`, `submit_write()`, and `submit_sync()` calls.
2. Call `backend.try_cancel_all()` (`IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL`), retrying on SQ-full until accepted or the deadline expires.
3. Loop `wait()` + completion dispatch until `in_flight_count() == 0` or `now_ns() >= deadline`.
4. **If drained cleanly (`in_flight_count() == 0`):** discard `Completed` slots, reclaim all `RecvChunk`s, close tracked FDs, and free/unmap pools.
5. **If deadline expired:** skip unmap/free and return cleanly without touching buffers still held by the kernel.
