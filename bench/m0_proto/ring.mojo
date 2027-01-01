from std.memory import Pointer, OpaquePointer
from std.ffi import c_size_t
from bench.m0_proto.uring_ffi import (
    IoUringCqe,
    Iovec,
    verify_uring_abi,
    ring_alloc,
    ring_free,
    ring_init,
    uring_queue_exit,
    uring_register_buffers,
    uring_unregister_buffers,
    uring_get_sqe,
    uring_prep_nop,
    uring_prep_read_fixed,
    uring_sqe_set_data64,
    uring_cqe_get_data64,
    uring_submit,
    uring_wait_cqe,
    uring_cqe_seen,
    shim_alloc_aligned,
    shim_free_aligned,
)


struct BufferHandle(Movable):
    """Owns a page-aligned registered buffer allocation.

    Supports both RAII cleanup (`__deinit__`) and explicit teardown (`close()`).
    """

    var ptr: Pointer[UInt8, MutUntrackedOrigin]
    var capacity: Int
    var buf_index: UInt16

    def __init__(out self, capacity: Int, buf_index: UInt16 = 0, alignment: Int = 4096) raises:
        if capacity <= 0:
            raise Error("BufferHandle capacity must be positive")
        var raw = shim_alloc_aligned(alignment, capacity)
        if not raw:
            raise Error("ioq_alloc_aligned failed")
        self.ptr = Pointer[UInt8, MutUntrackedOrigin](
            unsafe_from_address=Int(raw.unsafe_value())
        )
        self.capacity = capacity
        self.buf_index = buf_index

    def as_iovec(imm self) -> Iovec:
        return Iovec(
            OpaquePointer[MutUntrackedOrigin](
                unsafe_from_address=Int(self.ptr)
            ),
            c_size_t(self.capacity),
        )

    def raw_mut_ptr(mut self) -> OpaquePointer[MutUntrackedOrigin]:
        return OpaquePointer[MutUntrackedOrigin](
            unsafe_from_address=Int(self.ptr)
        )

    def __deinit__(deinit self):
        shim_free_aligned(
            OpaquePointer[MutUntrackedOrigin](unsafe_from_address=Int(self.ptr))
        )

    def close(deinit self):
        shim_free_aligned(
            OpaquePointer[MutUntrackedOrigin](unsafe_from_address=Int(self.ptr))
        )


struct Lease(Movable, not Deinitable):
    """Linear token representing an in-flight operation / pinned buffer lease.

    Cannot be copied or implicitly dropped; must be explicitly consumed via
    `complete()` or `release()`.
    """

    var user_data: UInt64
    var buf_index: UInt16

    def __init__(out self, user_data: UInt64, buf_index: UInt16):
        self.user_data = user_data
        self.buf_index = buf_index

    def borrow_span(
        imm self,
        imm handle: BufferHandle,
    ) -> Span[UInt8, origin_of(self, handle)]:
        return Span[UInt8, origin_of(self, handle)](
            unsafe_ptr=handle.ptr.unsafe_mut_cast[False]().unsafe_origin_cast[
                origin_of(self, handle)
            ](),
            length=handle.capacity,
        )

    def complete(deinit self, nbytes: Int) -> RecvChunk:
        return RecvChunk(self.buf_index, nbytes)

    def release(deinit self):
        pass


struct RecvChunk(Movable, not Deinitable):
    """Linear token representing completed read bytes inside a registered buffer.

    Borrows produced via `as_span` / `as_mut_span` bind to `origin_of(self, handle)`,
    preventing dangling spans when either the chunk is released or the backing
    `BufferHandle` is closed.
    """

    var buf_index: UInt16
    var length: Int

    def __init__(out self, buf_index: UInt16, length: Int):
        self.buf_index = buf_index
        self.length = length

    def as_span(
        imm self,
        imm handle: BufferHandle,
    ) -> Span[UInt8, origin_of(self, handle)]:
        var clamped = self.length if self.length <= handle.capacity else handle.capacity
        return Span[UInt8, origin_of(self, handle)](
            unsafe_ptr=handle.ptr.unsafe_mut_cast[False]().unsafe_origin_cast[
                origin_of(self, handle)
            ](),
            length=clamped,
        )

    def as_mut_span(
        mut self,
        mut handle: BufferHandle,
    ) -> Span[UInt8, origin_of(self, handle)]:
        var clamped = self.length if self.length <= handle.capacity else handle.capacity
        return Span[UInt8, origin_of(self, handle)](
            unsafe_ptr=handle.ptr.unsafe_origin_cast[origin_of(self, handle)](),
            length=clamped,
        )

    def release(deinit self):
        pass


struct Uring(Movable):
    """Thin RAII wrapper over an opaque C-allocated `struct io_uring`."""

    var _ring: Optional[OpaquePointer[MutUntrackedOrigin]]
    var _initialized: Bool
    var _buffers_registered: Bool

    def __init__(
        out self,
        entries: UInt32,
        flags: UInt32 = 0,
        cq_entries: UInt32 = 0,
    ) raises:
        self._ring = None
        self._initialized = False
        self._buffers_registered = False
        verify_uring_abi()

        var raw = ring_alloc()
        if not raw:
            raise Error("ioq_ring_alloc failed")
        self._ring = raw

        var rc = ring_init(
            raw.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
            entries,
            flags,
            cq_entries,
        )
        if rc < 0:
            raise Error("ioq_ring_init failed: " + String(rc))
        self._initialized = True

    def ring_ptr(mut self) -> OpaquePointer[MutAnyOrigin]:
        return self._ring.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()

    def register_buffer(mut self, imm handle: BufferHandle) raises:
        var iov = handle.as_iovec()
        var rc = uring_register_buffers(
            self.ring_ptr(),
            Pointer(to=iov).unsafe_mut_cast[False]().unsafe_origin_cast[
                ImmAnyOrigin
            ](),
            1,
        )
        if rc < 0:
            raise Error("io_uring_register_buffers failed: " + String(rc))
        self._buffers_registered = True

    def unregister_buffers(mut self) raises:
        if self._buffers_registered:
            var rc = uring_unregister_buffers(self.ring_ptr())
            if rc < 0:
                raise Error("io_uring_unregister_buffers failed: " + String(rc))
            self._buffers_registered = False

    def prep_nop(mut self, user_data: UInt64) raises:
        var sqe_opt = uring_get_sqe(self.ring_ptr())
        if not sqe_opt:
            raise Error("io_uring_get_sqe returned null (SQ full)")
        var sqe = sqe_opt.unsafe_value()
        uring_prep_nop(sqe)
        uring_sqe_set_data64(sqe, user_data)

    def submit_nop(mut self, user_data: UInt64) raises -> UInt64:
        self.prep_nop(user_data)
        var sub = uring_submit(self.ring_ptr())
        if sub < 0:
            raise Error("io_uring_submit failed: " + String(sub))
        var cqe_opt: Optional[Pointer[IoUringCqe, MutAnyOrigin]] = None
        var wrc = uring_wait_cqe(
            self.ring_ptr(),
            Pointer(to=cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
        )
        if wrc < 0 or not cqe_opt:
            raise Error("io_uring_wait_cqe failed: " + String(wrc))
        var cqe = cqe_opt.unsafe_value()
        var res = cqe[].res
        var data = uring_cqe_get_data64(cqe.unsafe_mut_cast[False]())
        uring_cqe_seen(self.ring_ptr(), cqe)
        if res < 0:
            raise Error("NOP CQE error: " + String(res))
        return data

    def start_read_fixed(
        mut self,
        fd: Int32,
        mut handle: BufferHandle,
        nbytes: UInt32,
        offset: UInt64,
        user_data: UInt64,
    ) raises -> Lease:
        if Int(nbytes) > handle.capacity:
            raise Error("nbytes exceeds registered buffer capacity")
        var sqe_opt = uring_get_sqe(self.ring_ptr())
        if not sqe_opt:
            raise Error("io_uring_get_sqe returned null (SQ full)")
        var sqe = sqe_opt.unsafe_value()
        uring_prep_read_fixed(
            sqe,
            fd,
            handle.raw_mut_ptr().unsafe_origin_cast[MutAnyOrigin](),
            nbytes,
            offset,
            Int32(handle.buf_index),
        )
        uring_sqe_set_data64(sqe, user_data)
        return Lease(user_data, handle.buf_index)

    def finish_read_fixed(mut self, var lease: Lease) raises -> RecvChunk:
        var sub = uring_submit(self.ring_ptr())
        if sub < 0:
            lease^.release()
            raise Error("io_uring_submit failed: " + String(sub))
        var cqe_opt: Optional[Pointer[IoUringCqe, MutAnyOrigin]] = None
        var wrc = uring_wait_cqe(
            self.ring_ptr(),
            Pointer(to=cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
        )
        if wrc < 0 or not cqe_opt:
            lease^.release()
            raise Error("io_uring_wait_cqe failed: " + String(wrc))
        var cqe = cqe_opt.unsafe_value()
        var res = cqe[].res
        var data = uring_cqe_get_data64(cqe.unsafe_mut_cast[False]())
        uring_cqe_seen(self.ring_ptr(), cqe)
        if data != lease.user_data:
            lease^.release()
            raise Error("Unexpected CQE user_data")
        if res < 0:
            lease^.release()
            raise Error("READ_FIXED CQE failed: " + String(res))
        return lease^.complete(Int(res))

    @staticmethod
    def _teardown(
        ring: Optional[OpaquePointer[MutUntrackedOrigin]],
        initialized: Bool,
        buffers_registered: Bool,
    ):
        if ring:
            var raw = ring.unsafe_value()
            var rptr = raw.unsafe_origin_cast[MutAnyOrigin]()
            if initialized:
                if buffers_registered:
                    _ = uring_unregister_buffers(rptr)
                uring_queue_exit(rptr)
            ring_free(raw)

    def __deinit__(deinit self):
        Self._teardown(self._ring, self._initialized, self._buffers_registered)

    def close(deinit self):
        Self._teardown(self._ring, self._initialized, self._buffers_registered)
