from std.memory import OpaquePointer, Pointer
from src.ioq.lease_pool import LeasePool
from src.ioq.op_table import OpTable
from src.ioq.token import TokenCodec
from src.ioq.types import Backend, Event, Lease, OpKind, OpToken
from src.sys.liburing import (
    IoUringCqe,
    Iovec,
    ring_alloc,
    ring_free,
    ring_init,
    uring_cq_advance,
    uring_cqe_get_data64,
    uring_get_sqe,
    uring_peek_batch_cqe,
    uring_prep_read_fixed,
    uring_queue_exit,
    uring_register_buffers,
    uring_sqe_set_data64,
    uring_submit,
    uring_submit_and_get_events,
    uring_unregister_buffers,
    verify_uring_abi,
)


comptime _ERRNO_EPERM: Int32 = -1
comptime _ERRNO_ENOMEM: Int32 = -12
comptime _ERRNO_ENOSYS: Int32 = -38


def format_ring_init_error(rc: Int32) -> String:
    """Format a clear diagnostic when `io_uring_queue_init_params` fails."""
    if rc == _ERRNO_ENOSYS:
        return (
            "io_uring_queue_init_params failed with ENOSYS (-38): io_uring"
            " syscall unavailable (requires Linux kernel >= 6.1 for"
            " IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN, or"
            " blocked by container seccomp profile; also check RLIMIT_MEMLOCK)"
        )
    if rc == _ERRNO_EPERM:
        return (
            "io_uring_queue_init_params failed with EPERM (-1): permission"
            " denied (blocked by container seccomp profile or io_uring sysctl;"
            " requires Linux kernel >= 6.1 and sufficient RLIMIT_MEMLOCK)"
        )
    if rc == _ERRNO_ENOMEM:
        return (
            "io_uring_queue_init_params failed with ENOMEM (-12): insufficient"
            " locked memory (raise RLIMIT_MEMLOCK / ulimit -l; requires"
            " Linux kernel >= 6.1 and seccomp allowance)"
        )
    return (
        "io_uring_queue_init_params failed with errno "
        + String(rc)
        + " (check Linux kernel >= 6.1, container seccomp, and RLIMIT_MEMLOCK)"
    )


struct UringBackend(Backend, Movable):
    """Real Linux `io_uring` backend using `c/ioq_uring_shim.c` + `liburing-ffi`.

    Configures `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN |
    IORING_SETUP_CQSIZE` with `cq_entries = 4 * sq_entries` (default 256 / 1024),
    registers `LeasePool` buffers via `io_uring_register_buffers`, and only
    unregisters/unmaps on teardown after drain succeeds (`in_flight_count == 0`).
    """

    var _ring: Optional[OpaquePointer[MutUntrackedOrigin]]
    var _initialized: Bool
    var _buffers_registered: Bool
    var _shutting_down: Bool
    var _pools_freed: Bool
    var _sq_entries: UInt32
    var _cq_entries: UInt32
    var _ops: OpTable
    var _leases: LeasePool

    def __init__(
        out self,
        sq_entries: UInt32 = 256,
        cq_entries: UInt32 = 0,
        flags: UInt32 = 0,
        op_capacity: Int = 256,
        num_leases: Int = 64,
        lease_size: Int = 4096,
    ) raises:
        if sq_entries == 0:
            raise Error("UringBackend sq_entries must be positive")
        var resolved_cq = cq_entries if cq_entries > 0 else (sq_entries * 4)

        verify_uring_abi()

        var raw = ring_alloc()
        if not raw:
            raise Error("ioq_ring_alloc failed")

        var rptr = raw.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()
        var rc = ring_init(rptr, sq_entries, flags, resolved_cq)
        if rc < 0:
            ring_free(raw.unsafe_value())
            raise Error(format_ring_init_error(rc))

        self._ring = raw
        self._initialized = True
        self._buffers_registered = False
        self._shutting_down = False
        self._pools_freed = False
        self._sq_entries = sq_entries
        self._cq_entries = resolved_cq
        self._ops = OpTable(op_capacity)
        self._leases = LeasePool(num_leases, lease_size)

        var iovecs = self._leases.build_iovecs()
        var reg_rc = uring_register_buffers(
            rptr,
            iovecs.unsafe_ptr()
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin](),
            UInt32(len(iovecs)),
        )
        if reg_rc < 0:
            uring_queue_exit(rptr)
            ring_free(raw.unsafe_value())
            self._ring = None
            self._initialized = False
            raise Error(
                "io_uring_register_buffers failed with errno "
                + String(reg_rc)
                + " (check RLIMIT_MEMLOCK / ulimit -l)"
            )
        self._buffers_registered = True

    def sq_entries(self) -> UInt32:
        return self._sq_entries

    def cq_entries(self) -> UInt32:
        return self._cq_entries

    def buffers_registered(self) -> Bool:
        return self._buffers_registered

    def ring_initialized(self) -> Bool:
        return self._initialized

    def is_shutting_down(self) -> Bool:
        return self._shutting_down

    def pools_freed(self) -> Bool:
        return self._pools_freed

    def _ring_ptr(mut self) -> OpaquePointer[MutAnyOrigin]:
        return self._ring.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()

    def register_lease_pool(mut self, pool: LeasePool) raises:
        """Unregister any prior buffers and register `pool`'s slots."""
        if not self._initialized or not self._ring:
            raise Error("UringBackend is not initialized")
        var rptr = self._ring_ptr()
        if self._buffers_registered:
            var urc = uring_unregister_buffers(rptr)
            if urc < 0:
                raise Error(
                    "io_uring_unregister_buffers failed with errno "
                    + String(urc)
                )
            self._buffers_registered = False

        var iovecs = pool.build_iovecs()
        if len(iovecs) == 0:
            return
        var rc = uring_register_buffers(
            rptr,
            iovecs.unsafe_ptr()
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin](),
            UInt32(len(iovecs)),
        )
        if rc < 0:
            raise Error(
                "io_uring_register_buffers failed with errno "
                + String(rc)
                + " (check RLIMIT_MEMLOCK / ulimit -l)"
            )
        self._buffers_registered = True

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken:
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("UringBackend is shutting down: send rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("UringBackend OpTable capacity exhausted")
        var sqe_opt = uring_get_sqe(self._ring_ptr())
        if not sqe_opt:
            self._leases.release(lease^)
            raise Error("io_uring_get_sqe returned null (SQ full)")

        var l_idx = lease.index
        var tok = self._ops.allocate(OpKind.WRITE_FIXED, lease^, UInt32(0), length)
        var slot = self._ops.slot(Int(TokenCodec.decode_token(tok).index))
        _ = slot
        var sqe = sqe_opt.unsafe_value()
        var buf_ptr = OpaquePointer[MutAnyOrigin](
            unsafe_from_address=Int(
                self._leases._storage.unsafe_ptr().unsafe_offset(
                    Int(l_idx) * self._leases.lease_size()
                )
            )
        )
        uring_prep_read_fixed(
            sqe,
            fd,
            buf_ptr,
            length,
            UInt64(0),
            Int32(l_idx),
        )
        uring_sqe_set_data64(sqe, tok.raw)
        return tok

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("UringBackend is shutting down: read rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("UringBackend OpTable capacity exhausted")
        var sqe_opt = uring_get_sqe(self._ring_ptr())
        if not sqe_opt:
            self._leases.release(lease^)
            raise Error("io_uring_get_sqe returned null (SQ full)")

        var l_idx = lease.index
        var tok = self._ops.allocate(OpKind.READ_FIXED, lease^, UInt32(0), length)
        var sqe = sqe_opt.unsafe_value()
        var buf_ptr = OpaquePointer[MutAnyOrigin](
            unsafe_from_address=Int(
                self._leases._storage.unsafe_ptr().unsafe_offset(
                    Int(l_idx) * self._leases.lease_size()
                )
            )
        )
        uring_prep_read_fixed(
            sqe,
            fd,
            buf_ptr,
            length,
            offset,
            Int32(l_idx),
        )
        uring_sqe_set_data64(sqe, tok.raw)
        return tok

    def submit(mut self) raises -> Int:
        if not self._initialized:
            return 0
        var rc = uring_submit(self._ring_ptr())
        if rc < 0:
            raise Error("io_uring_submit failed with errno " + String(rc))
        return Int(rc)

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int:
        if not self._initialized or max_events <= 0:
            return 0
        var cap = max_events if max_events <= 64 else 64
        var cqes = List[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]]](
            length=cap, fill=None
        )
        var n = uring_peek_batch_cqe(
            self._ring_ptr(),
            cqes.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
            UInt32(cap),
        )
        var delivered = 0
        for i in range(Int(n)):
            if cqes[i]:
                var cqe = cqes[i].unsafe_value()
                var ud = uring_cqe_get_data64(
                    cqe.unsafe_mut_cast[False]().unsafe_origin_cast[ImmAnyOrigin]()
                )
                var res = cqe[].res
                var flags = cqe[].flags
                var err = res if res < 0 else Int32(0)
                var ev_opt = self._ops.on_completion(
                    ud, Int(res), Int(err), flags
                )
                if ev_opt:
                    events.append(ev_opt.take())
                    delivered += 1
        if n > 0:
            uring_cq_advance(self._ring_ptr(), n)
        return delivered

    def wait(
        mut self,
        mut events: List[Event],
        timeout_ns: UInt64,
        max_events: Int = 64,
    ) raises -> Int:
        _ = timeout_ns
        if not self._initialized:
            return 0
        var rc = uring_submit_and_get_events(self._ring_ptr())
        if rc < 0:
            raise Error(
                "io_uring_submit_and_get_events failed with errno "
                + String(rc)
            )
        return self.poll(events, max_events)

    def begin_shutdown(mut self):
        self._shutting_down = True

    def in_flight_count(self) -> Int:
        return self._ops.in_flight_count()

    def discard_completed(mut self) -> Int:
        return self._ops.discard_all_completed()

    def free_pools(mut self):
        """Only unregister buffers and unmap ring when drain has succeeded."""
        if self._ops.in_flight_count() != 0:
            return
        Self._teardown_ring(
            self._ring,
            self._initialized,
            self._buffers_registered,
            0,
        )
        self._ring = None
        self._initialized = False
        self._buffers_registered = False
        self._leases.free_pool()
        self._pools_freed = True

    @staticmethod
    def _teardown_ring(
        ring: Optional[OpaquePointer[MutUntrackedOrigin]],
        initialized: Bool,
        buffers_registered: Bool,
        in_flight: Int,
    ):
        # Never unregister/unmap if operations are still in flight (deadline exceeded).
        if in_flight > 0:
            return
        if ring:
            var raw = ring.unsafe_value()
            var rptr = raw.unsafe_origin_cast[MutAnyOrigin]()
            if initialized:
                if buffers_registered:
                    _ = uring_unregister_buffers(rptr)
                uring_queue_exit(rptr)
            ring_free(raw)

    def __deinit__(deinit self):
        Self._teardown_ring(
            self._ring,
            self._initialized,
            self._buffers_registered,
            self._ops.in_flight_count(),
        )

    def close(deinit self):
        Self._teardown_ring(
            self._ring,
            self._initialized,
            self._buffers_registered,
            self._ops.in_flight_count(),
        )
