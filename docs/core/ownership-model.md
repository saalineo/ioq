# Linear Buffer Ownership Model

`ioq` prevents use-after-free, double-return, and dangling buffer views at **compile time** using Mojo's linear (`Movable, not Deinitable`) types in [src/ioq/types.mojo](file:///home/oxide/Desktop/ioq/src/ioq/types.mojo).

---

## 1. `Lease` Lifecycle (Fixed Buffers for `send`, `read`, `write`)

A `Lease` represents exclusive ownership of a fixed buffer slot in `LeasePool`. Because it is `not Deinitable`, the Mojo compiler rejects any code path where a `Lease` falls out of scope or crosses an early `return` without being moved (`^`).

1. **Acquire:**
   - On `Shard`: `var lease = shard.acquire_lease()` (borrows from `Shard._leases`).
   - On `UringBackend` directly: `var lease = backend.acquire_lease()` (borrows from `UringBackend`'s kernel-registered `io_uring_register_buffers` pool; `Shard` maintains its own `LeasePool` sized by `num_buffers`/`buffer_size`).
2. **Borrow view:**
   - `var span = shard.lease_bytes(lease)` (or `backend.lease_bytes(lease)`).
   - The returned `Span[UInt8, origin_of(self, lease)]` is tied to both the owner and the `Lease`. Reading or writing the `Span` after moving `lease^` is a compile error.
3. **Transfer ownership to backend:**
   - `var tok = shard.submit_send(fd, lease^, length)` (or `backend.send` / `backend.read` / `backend.write`).
   - Ownership moves into `OpTable` for the duration of the in-flight operation.
4. **Reclaim after completion:**
   - `var lease = shard.backend.take_lease(event.token)` (or `backend.take_lease(event.token)`).
5. **Return to pool:**
   - `shard.return_lease(lease^)` (or `backend.release_lease(lease^)`).

### End-to-End `Lease` Example
```mojo
from src.ioq import Event, Shard, SimBackend

def main() raises:
    var shard = Shard[SimBackend](num_buffers=4, buffer_size=4096, op_capacity=16)

    # 1. Acquire and write into the borrowed Span
    var lease = shard.acquire_lease()
    var span = shard.lease_bytes(lease)
    span[0] = UInt8(65)  # 'A'
    # Do not use `span` after moving `lease^` below

    # 2. Submit using linear move (`^`)
    var tok = shard.submit_send(Int32(10), lease^, UInt32(1))

    # 3. Poll until completion, then reclaim and return the Lease
    var events = List[Event]()
    while len(events) == 0:
        _ = shard.backend.wait(events, UInt64(1_000_000), 16)
    var reclaimed = shard.backend.take_lease(tok)
    shard.return_lease(reclaimed^)

    _ = shard.shutdown(UInt64(10_000_000))
    shard^.close()
```

---

## 2. `RecvChunk` Lifecycle (Provided Buffer Ring for `RECV_MULTISHOT`)

A `RecvChunk` represents a kernel-provided buffer from `ProvidedBufRing` (or `SimBackend`'s ring):

1. **Claim from completion:** `var chunk = shard.take_chunk(event)` (or `backend.take_chunk(event)`).
2. **Borrow read-only bytes:** `var data = shard.chunk_bytes(chunk)` (returns `Span[UInt8, origin_of(self, chunk)]`).
3. **Consume the `RecvChunk` on every path:**
   - **Return directly:** `shard.return_chunk(chunk^)` (or `backend.return_chunk(chunk^)`), **or**
   - **Zero-copy send:** pass `chunk^` to `backend.send_chunk(fd, chunk^, length)` or `StreamDispatcher.send_chunk(stream_idx, backend, chunk^, length)`. When the send completes, reclaim and return via `backend.take_sent_chunk(event.token)` + `backend.return_chunk(chunk^)` (handled automatically by `TcpStream.on_send_completion` / `StreamDispatcher`).

> **Untaken chunks:** If you do not call `take_chunk(event)` before the next `wait()`, `reclaim_untaken()` automatically returns the buffer ID to the ring and bumps its generation so the stale `Event` can no longer be taken.

---

## 3. Common Compiler Errors & Fixes

`tests/compile_fail/` (16 cases) and `tests/test_compile_fail.py` (18 cases) verify that the compiler rejects unsafe patterns:

| Compiler Error | Cause | Fix |
|---|---|---|
| `'lease' abandoned without being explicitly destroyed` | `Lease` or `RecvChunk` went out of scope or hit an early `return` | Move (`^`) it into `return_lease`, `return_chunk`, `submit_*`, or `send_chunk` on every branch. |
| `use of uninitialized value 'lease'` | Used `lease` (or a `Span` borrowed from it) after `lease^` moved ownership | Finish all `Span` reads/writes before submitting or returning `lease^`. |
| `value of type 'Lease' cannot be implicitly copied` | Tried to assign or pass `Lease` / `RecvChunk` without `^` | Always transfer with `^`. |
| `expression must be mutable in assignment` | Tried to mutate a read-only `chunk_bytes(chunk)` `Span` | `RecvChunk` spans are immutable; copy into a `Lease` if mutation is needed. |
