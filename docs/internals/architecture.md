# Architecture & Internals

This reference describes the internal mechanics of `ioq` for contributors and systems engineers.

---

## 1. Token Packing (`src/ioq/token.mojo`)

Every `io_uring` submission packs a 64-bit `user_data` value via `TokenCodec`:

```text
bits 63..56 (8b)   kind        (OP = 1, CANCEL = 2, MSG = 3)
bits 55..32 (24b)  generation  (wraps at 0x00FF_FFFF)
bits 31..0  (32b)  index       (slot index in OpTable, or 32-bit tag for MSG)
```

---

## 2. `OpTable` State Machine (`src/ioq/op_table.mojo`)

`OpTable` manages fixed-capacity operation slots through:

```text
Free -> InFlight -> [Cancelling] -> Completed -> Free   (ops holding a Lease or RecvChunk)
Free -> InFlight -> [Cancelling] -> Free                (ops without a Lease)
```

- `on_completion()` checks `kind`, `index`, `generation`, and slot state before mutating anything. Stale CQEs from earlier generations or wrong kinds are dropped safely.
- Zero-copy sends (`SEND_ZC`) handle `F_MORE` followed by `F_NOTIF`, holding the `Lease` until the notification CQE arrives.
- `discard(token)` and `discard_all_completed()` drop `Completed` slots during clean shutdown when individual lease reclamation is not needed.

---

## 3. Receive Buffer Ring (`src/ioq/recv_pool.mojo`)

`RecvRingTracker` tracks provided receive buffers across three states (`Idle`, `Pending`, `Taken`) with per-buffer generation counters. When the kernel (or simulator) delivers a chunk, its buffer moves `Idle -> Pending` with a bumped generation. If the caller does not claim it with `take_chunk()` before the next `wait()`, `reclaim_untaken()` moves it back to `Idle`, bumps its generation so the old `Event` can no longer be taken, and queues the buffer ID for return to the ring.

---

## 4. `UringBackend` (`src/ioq/uring_backend.mojo`)

- **Ring setup:** Sets `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN | IORING_SETUP_CQSIZE` with `cq_entries = 4 * sq_entries` (`256` SQ / `1024` CQ by default).
- **Buffer registration:** `LeasePool` slots are registered with `io_uring_register_buffers`. `ProvidedBufRing` allocates page-aligned memory for a power-of-2 `io_uring_buf_ring` and chunk slab, registers it via `io_uring_register_buf_ring`, publishes `0..N-1`, and batches refills before the next kernel entry.
- **Submission & waiting:** `get_sqe_or_submit()` retries after `io_uring_submit_and_get_events` (or `io_uring_submit`) if the SQ is full. `wait(events, timeout_ns)` reclaims untaken `RecvChunk`s, flushes `buf_ring` returns, calls `io_uring_submit_and_get_events` (`timeout_ns == 0`) or `io_uring_submit_and_wait_timeout` (`timeout_ns > 0`), drains up to `64` CQEs per batch, and flushes overflow CQEs if `IORING_SQ_CQ_OVERFLOW` is set.
- **Safe teardown:** Pools are only unregistered and unmapped during `shutdown()` when `in_flight_count() == 0`; if the shutdown deadline expires with operations still in flight, `UringBackend` skips unmap/free to avoid kernel use-after-free.

---

## 5. `SimBackend`, `KqueueBackend`, and C Shims

- **`SimBackend` (`src/ioq/sim_backend.mojo`):** Implements `Backend` on `OpTable`, `LeasePool`, `RecvRingTracker`, `SimRng`, and a virtual-time CQE min-heap. Models short I/O, resets/broken pipes, `SEND_ZC` `F_MORE`/`F_NOTIF`, multishot `RECV_MULTISHOT` + `-ENOBUFS`, cancel races, and SQ-full retries.
- **`KqueueBackend` (`src/ioq/kqueue_backend.mojo`, `c/ioq_kqueue_shim.c`):** Implements `Backend` using `kqueue`/`kevent` (`EVFILT_READ`, `EVFILT_WRITE`, `EVFILT_USER`) and a bounded `pthread` pool for `pread`/`pwrite`/`fsync`/`F_FULLFSYNC`.
- **C Shims & M0 Layer (`c/`, `ioq/`, `src/sys/`):** `c/ioq_uring_shim.c/.h` wrap `liburing-ffi` inline helpers and export `ioq_layout_check` for struct ABI verification. `ioq/` (`ring.mojo`, `uring_ffi.mojo`) holds the earlier M0 low-level prototype used by `tests/test_uring.mojo` and `bench/bench_uring.mojo`.
