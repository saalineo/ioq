# File I/O & Durability

`ioq` provides short-I/O-safe file transfers via `FileTransfer`, `read_all`, and `write_all` ([src/ioq/file.mojo](file:///home/oxide/Desktop/ioq/src/ioq/file.mojo)), and explicit durability via `SyncMode` ([src/ioq/types.mojo](file:///home/oxide/Desktop/ioq/src/ioq/types.mojo)).

---

## 1. Durability Modes (`SyncMode`)

`Backend.sync(fd, mode)` and `Shard.submit_sync(fd, mode)` accept:
- `SyncMode.DATA_ONLY` — `IORING_OP_FSYNC` with `IORING_FSYNC_DATASYNC` (`fsync_flags() == 1`)
- `SyncMode.FULL` — full `IORING_OP_FSYNC` (`fsync_flags() == 0`)

On `UringBackend`, `read()` and `write()` use `IORING_OP_READ_FIXED` / `IORING_OP_WRITE_FIXED` against the `Lease`s registered in `UringBackend`'s `LeasePool` (acquire them via `backend.acquire_lease()` when calling `UringBackend` directly).

---

## 2. Blocking Helpers: `write_all` & `read_all`

Both helpers drive `FileTransfer` to completion (looping `backend.wait(...)` on short reads/writes), return the reclaimed `Lease`, and populate a `FileIoOutcome` (`completed`, `resubmitted`, `eof`, `bytes_transferred`, `total_transferred`, `resubmits`, `error`):

```mojo
from src.ioq import FileIoOutcome, OK, SyncMode, read_all, write_all

var len_bytes = UInt32(4096)
var outcome = FileIoOutcome(False, False, False, 0, 0, 0, OK)

lease = write_all(backend, fd, lease^, len_bytes, UInt64(0), outcome)
# Optional explicit durability barrier:
var sync_tok = backend.sync(fd, SyncMode.FULL)
# Wait for sync_tok completion via backend.wait(...)

lease = read_all(backend, fd, lease^, len_bytes, UInt64(0), outcome)
```

---

## 3. Event-Loop-Driven Transfers: `FileTransfer`

To avoid blocking inside `read_all`/`write_all`, drive `FileTransfer(fd, seekable=True)` from your own event loop:

1. Call `var tok = xfer.start_write(backend, lease^, length, file_offset, buf_offset=0)` (or `start_read`).
2. When a completion `Event` matches `xfer.token`, call `var outcome = xfer.on_cqe(backend, ev)`:
   - On short I/O, `on_cqe` automatically calls `backend.take_lease(ev.token)`, advances `file_offset` (if `seekable=True`) and `buf_offset`, and resubmits the remainder.
   - When `outcome.completed` is `True` (all bytes transferred, EOF, or fatal error), reclaim the `Lease` with `var lease = xfer.take_lease(backend)`.

---

## 4. Capping `io-wq` Kernel Worker Threads

Buffered or unaligned file I/O on `io_uring` can spill onto kernel `io-wq` worker threads. Cap them per ring via:

```mojo
backend.register_iowq_max_workers(bounded=UInt32(4), unbounded=UInt32(4))
```

Or pass `iowq_max_bounded` / `iowq_max_unbounded` directly to `UringBackend.__init__`.

---

## 5. Normalized Error Codes (`src/ioq/errors.mojo`)

Completions normalize Linux and Darwin/BSD `errno` values into platform-neutral `IoqError` constants:
`OK`, `CANCELLED`, `WOULD_BLOCK`, `EOF`, `BAD_FD`, `NO_BUFS`, `CONN_RESET`, `BROKEN_PIPE`, `TIMED_OUT`, `INVALID_ARG`, `IO_ERROR`.
