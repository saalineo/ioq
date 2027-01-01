from std.memory import OpaquePointer, Pointer
from src.ioq.errors import IoqError
from src.ioq.lease_pool import LeasePool
from src.ioq.msg_ring import CrossShardMsg, MsgHandler
from src.ioq.op_table import F_BUFFER, F_MORE, OpTable
from src.ioq.recv_pool import RecvBufState, RecvRingTracker
from src.ioq.token import TokenCodec
from src.ioq.types import (
    Backend,
    Event,
    Lease,
    OpKind,
    OpToken,
    RecvChunk,
    SyncMode,
)
from src.sys.liburing import (
    IoUringCqe,
    IoUringSqe,
    Iovec,
    ring_alloc,
    ring_free,
    ring_init,
    shim_alloc_aligned,
    shim_buf_ring_add,
    shim_buf_ring_advance,
    shim_buf_ring_bytes,
    shim_buf_ring_init,
    shim_buf_ring_tail,
    shim_close_fd,
    shim_count_task_threads,
    shim_cq_has_overflow,
    shim_cq_ready,
    shim_free_aligned,
    shim_monotonic_ns,
    shim_msg_nosignal,
    shim_prep_cancel64,
    shim_prep_cancel_all,
        shim_prep_close,
    shim_prep_msg_ring,
    shim_prep_multishot_accept,
    shim_prep_recv_multishot,
    shim_prep_send,
    shim_register_buf_ring,
    shim_register_iowq_max_workers,
    shim_ring_fd,
    shim_sock_nonblock_cloexec,
    shim_submit_and_wait_timeout,
    shim_unregister_buf_ring,
    uring_cq_advance,
    uring_cqe_get_data64,
    uring_get_sqe,
    uring_peek_batch_cqe,
    uring_prep_fsync,
    uring_prep_read_fixed,
    uring_prep_write_fixed,
    uring_queue_exit,
    uring_register_buffers,
    uring_sqe_set_data64,
    uring_submit,
    uring_submit_and_get_events,
    uring_unregister_buffers,
    verify_uring_abi,
)


comptime _ERRNO_EPERM: Int32 = -1
comptime _ERRNO_EINTR: Int32 = -4
comptime _ERRNO_ENOMEM: Int32 = -12
comptime _ERRNO_ENOSYS: Int32 = -38
comptime _ERRNO_ETIME: Int32 = -62
comptime _ERRNO_ENOBUFS: Int32 = -105
comptime _CQE_BUFFER_SHIFT: UInt32 = 16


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


struct ProvidedBufRing(Movable):
    """Page-aligned `io_uring_buf_ring` + chunk slab backed by `RecvRingTracker`.

    Publishes all `0..entries-1` buffer IDs on initialization and batches
    `return_chunk` / `reclaim_untaken` refills before the next kernel entry.
    """

    var _br: Optional[OpaquePointer[MutUntrackedOrigin]]
    var _slab: Optional[OpaquePointer[MutUntrackedOrigin]]
    var _entries: Int
    var _chunk_size: Int
    var _bgid: UInt16
    var _mask: Int32
    var _tracker: RecvRingTracker
    var _registered: Bool

    def __init__(
        out self,
        entries: Int = 256,
        chunk_size: Int = 4096,
        bgid: UInt16 = 0,
    ) raises:
        if entries <= 0 or entries > 65536 or (entries & (entries - 1)) != 0:
            raise Error(
                "ProvidedBufRing entries must be a power of 2 in 1..65536"
            )
        if chunk_size <= 0:
            raise Error("ProvidedBufRing chunk_size must be positive")

        var br_bytes = shim_buf_ring_bytes(UInt32(entries))
        var br_opt = shim_alloc_aligned(4096, br_bytes)
        if not br_opt:
            raise Error("ProvidedBufRing ioq_alloc_aligned(br) failed")

        var slab_opt = shim_alloc_aligned(4096, entries * chunk_size)
        if not slab_opt:
            shim_free_aligned(br_opt.unsafe_value())
            raise Error("ProvidedBufRing ioq_alloc_aligned(slab) failed")

        self._br = br_opt
        self._slab = slab_opt
        self._entries = entries
        self._chunk_size = chunk_size
        self._bgid = bgid
        self._mask = Int32(entries - 1)
        self._tracker = RecvRingTracker(entries)
        self._registered = False

        var br_mut = br_opt.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()
        shim_buf_ring_init(br_mut)

        var slab_addr = Int(slab_opt.unsafe_value())
        for bid in range(entries):
            var addr = OpaquePointer[MutAnyOrigin](
                unsafe_from_address=slab_addr + bid * chunk_size
            )
            shim_buf_ring_add(
                br_mut,
                addr,
                UInt32(chunk_size),
                UInt16(bid),
                self._mask,
                Int32(bid),
            )
        shim_buf_ring_advance(br_mut, Int32(entries))

    def entries(self) -> Int:
        return self._entries

    def chunk_size(self) -> Int:
        return self._chunk_size

    def bgid(self) -> UInt16:
        return self._bgid

    def is_registered(self) -> Bool:
        return self._registered

    def tail(self) -> UInt16:
        if not self._br:
            return UInt16(0)
        return shim_buf_ring_tail(
            self._br.unsafe_value()
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )

    def state(self, id: UInt16) -> RecvBufState:
        return self._tracker.state(id)

    def generation(self, id: UInt16) -> UInt32:
        return self._tracker.generation(id)

    def pending_return_count(self) -> Int:
        return self._tracker.pending_ring_return_count()

    def register(mut self, ring: OpaquePointer[MutAnyOrigin]) raises:
        if not self._br:
            raise Error("ProvidedBufRing buffer ring is not allocated")
        var rc = shim_register_buf_ring(
            ring,
            self._br.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
            UInt32(self._entries),
            self._bgid,
            0,
        )
        if rc < 0:
            raise Error(
                "io_uring_register_buf_ring failed with errno "
                + String(rc)
                + " (requires Linux kernel >= 5.19 / 6.1 and RLIMIT_MEMLOCK)"
            )
        self._registered = True

    def unregister(mut self, ring: OpaquePointer[MutAnyOrigin]):
        if self._registered:
            _ = shim_unregister_buf_ring(ring, Int32(self._bgid))
            self._registered = False

    def on_kernel_deliver(mut self, bid: UInt16, mut event: Event):
        self._tracker.on_kernel_deliver(bid, event)

    def take_chunk(mut self, event: Event) -> RecvChunk:
        return self._tracker.take_chunk(event)

    def return_chunk(mut self, var chunk: RecvChunk):
        self._tracker.return_chunk(chunk^)

    def reclaim_untaken(mut self) -> Int:
        return self._tracker.reclaim_untaken()

    def reclaim_all(mut self) -> Int:
        return self._tracker.reclaim_all()

    def flush_returns(mut self) -> Int:
        """Add all queued `RecvRingTracker` returns to `buf_ring` and advance tail."""
        var returns = self._tracker.drain_ring_returns()
        var n = len(returns)
        if n == 0 or not self._br or not self._slab:
            return 0
        var br_mut = self._br.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()
        var slab_addr = Int(self._slab.unsafe_value())
        for i in range(n):
            var bid = returns[i]
            var addr = OpaquePointer[MutAnyOrigin](
                unsafe_from_address=slab_addr + Int(bid) * self._chunk_size
            )
            shim_buf_ring_add(
                br_mut,
                addr,
                UInt32(self._chunk_size),
                bid,
                self._mask,
                Int32(i),
            )
        shim_buf_ring_advance(br_mut, Int32(n))
        return n

    def chunk_bytes_raw(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, ImmutAnyOrigin]:
        if not self._slab:
            return Span[UInt8, ImmutAnyOrigin]()
        var slot = Int(chunk.index)
        if (
            slot < 0
            or slot >= self._entries
            or chunk.offset < 0
            or chunk.length <= 0
            or chunk.offset >= self._chunk_size
        ):
            return Span[UInt8, ImmutAnyOrigin]()
        var avail = self._chunk_size - chunk.offset
        var length = chunk.length if chunk.length <= avail else avail
        var addr = (
            Int(self._slab.unsafe_value())
            + slot * self._chunk_size
            + chunk.offset
        )
        return Span[UInt8, ImmutAnyOrigin](
            unsafe_ptr=Pointer[UInt8, ImmutAnyOrigin](unsafe_from_address=addr),
            length=length,
        )

    @staticmethod
    def _free_allocs(
        br: Optional[OpaquePointer[MutUntrackedOrigin]],
        slab: Optional[OpaquePointer[MutUntrackedOrigin]],
    ):
        if br:
            shim_free_aligned(br.unsafe_value())
        if slab:
            shim_free_aligned(slab.unsafe_value())

    def free_buffers(mut self):
        Self._free_allocs(self._br, self._slab)
        self._br = None
        self._slab = None
        self._tracker.free_pool()

    def detach_without_free(mut self):
        """Detach buffer pointers without freeing when uncancelled ops remain."""
        self._br = None
        self._slab = None

    def __deinit__(deinit self):
        Self._free_allocs(self._br, self._slab)


def _noop_uring_msg_handler(msg: CrossShardMsg):
    pass


struct UringBackend(Backend, Movable):
    """Real Linux `io_uring` backend using `c/ioq_uring_shim.c` + `liburing-ffi`.

    Configures `IORING_SETUP_SINGLE_ISSUER | IORING_SETUP_DEFER_TASKRUN |
    IORING_SETUP_CQSIZE` with `cq_entries = 4 * sq_entries` (default 256 / 1024),
    registers `LeasePool` buffers via `io_uring_register_buffers` and a
    `ProvidedBufRing` via `io_uring_register_buf_ring`, and only unregisters/unmaps
    on teardown after drain succeeds (`in_flight_count == 0`).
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
    var _buf_ring: ProvidedBufRing
    var _cq_overflow_count: Int
    var _tracked_fds: List[Int32]
    var _cqe_scratch: List[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]]]
    var _baseline_task_threads: Int32
    var _peak_task_threads: Int32
    var _total_file_ops: Int
    var _in_flight_file_ops: Int
    var _iowq_fallback_ops: Int
    var _has_msg_handler: Bool
    var _msg_handler: MsgHandler

    def __init__(
        out self,
        sq_entries: UInt32 = 256,
        cq_entries: UInt32 = 0,
        flags: UInt32 = 0,
        op_capacity: Int = 256,
        num_leases: Int = 64,
        lease_size: Int = 4096,
        num_recv_chunks: Int = 256,
        recv_chunk_size: Int = 4096,
        recv_bgid: UInt16 = 0,
        iowq_max_bounded: Int = -1,
        iowq_max_unbounded: Int = -1,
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
        self._buf_ring = ProvidedBufRing(
            entries=num_recv_chunks, chunk_size=recv_chunk_size, bgid=recv_bgid
        )
        self._cq_overflow_count = 0
        self._tracked_fds = List[Int32]()
        self._cqe_scratch = List[
            Optional[Pointer[IoUringCqe, MutUntrackedOrigin]]
        ](length=64, fill=None)
        var base_threads = shim_count_task_threads()
        if base_threads < 1:
            base_threads = 1
        self._baseline_task_threads = base_threads
        self._peak_task_threads = base_threads
        self._total_file_ops = 0
        self._in_flight_file_ops = 0
        self._iowq_fallback_ops = 0
        self._has_msg_handler = False
        self._msg_handler = _noop_uring_msg_handler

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

        try:
            self._buf_ring.register(rptr)
        except err:
            _ = uring_unregister_buffers(rptr)
            uring_queue_exit(rptr)
            ring_free(raw.unsafe_value())
            self._ring = None
            self._initialized = False
            self._buffers_registered = False
            raise err^

        if iowq_max_bounded >= 0 or iowq_max_unbounded >= 0:
            var b = UInt32(iowq_max_bounded) if iowq_max_bounded >= 0 else UInt32(0)
            var u = UInt32(iowq_max_unbounded) if iowq_max_unbounded >= 0 else UInt32(0)
            self.register_iowq_max_workers(b, u)

    def register_iowq_max_workers(
        mut self, bounded: UInt32, unbounded: UInt32
    ) raises:
        """Cap kernel `io-wq` bounded and unbounded worker threads for this ring."""
        if not self._initialized or not self._ring:
            raise Error("UringBackend is not initialized")
        var rc = shim_register_iowq_max_workers(
            self._ring_ptr(), bounded, unbounded
        )
        if rc < 0:
            raise Error(
                "io_uring_register_iowq_max_workers failed with errno "
                + String(rc)
            )

    def task_thread_count(self) -> Int:
        var c = shim_count_task_threads()
        return Int(c) if c >= 0 else 0

    def peak_task_threads(self) -> Int:
        return Int(self._peak_task_threads)

    def file_op_count(self) -> Int:
        return self._total_file_ops

    def iowq_fallback_count(self) -> Int:
        return self._iowq_fallback_ops

    def reset_iowq_stats(mut self):
        var cur = shim_count_task_threads()
        if cur < 1:
            cur = 1
        self._baseline_task_threads = cur
        self._peak_task_threads = cur
        self._total_file_ops = 0
        self._iowq_fallback_ops = 0

    def sq_entries(self) -> UInt32:
        return self._sq_entries

    def cq_entries(self) -> UInt32:
        return self._cq_entries

    def buffers_registered(self) -> Bool:
        return self._buffers_registered

    def buf_ring_registered(self) -> Bool:
        return self._buf_ring.is_registered()

    def ring_initialized(self) -> Bool:
        return self._initialized

    def ring_fd(self) -> Int32:
        """Return the underlying io_uring file descriptor, or `-1` if uninitialized."""
        if not self._initialized or not self._ring:
            return -1
        return shim_ring_fd(
            self._ring.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()
        )

    def set_msg_handler(mut self, handler: MsgHandler):
        """Register a direct cross-shard `MSG` handler invoked during `wait()`/`poll()`."""
        self._has_msg_handler = True
        self._msg_handler = handler

    def clear_msg_handler(mut self):
        self._has_msg_handler = False
        self._msg_handler = _noop_uring_msg_handler

    def is_shutting_down(self) -> Bool:
        return self._shutting_down

    def pools_freed(self) -> Bool:
        return self._pools_freed

    def has_capacity(self) -> Bool:
        return self._ops.has_capacity()

    def available_leases(self) -> Int:
        return self._leases.available()

    def leases_in_use(self) -> Int:
        return self._leases.in_use_count()

    def available_recv_chunks(self) -> Int:
        return self._buf_ring._tracker.idle_count()

    def chunks_taken(self) -> Int:
        return self._buf_ring._tracker.count_in_state(RecvBufState.Taken)

    def chunks_pending(self) -> Int:
        return self._buf_ring._tracker.count_in_state(RecvBufState.Pending)

    def op_leases_held(self) -> Int:
        return self._ops.leases_held_count()

    def op_chunks_held(self) -> Int:
        return self._ops.chunks_held_count()

    def op_active_count(self) -> Int:
        return self._ops.active_count()

    def op_completed_count(self) -> Int:
        return self._ops.completed_count()

    def tracked_fd_count(self) -> Int:
        return len(self._tracked_fds)

    def recv_chunk_capacity(self) -> Int:
        return self._buf_ring.entries()

    def acquire_lease(mut self) -> Optional[Lease]:
        return self._leases.acquire()

    def acquire_lease_or_raise(mut self) raises -> Lease:
        return self._leases.acquire_or_raise()

    def lease_bytes(
        mut self,
        mut lease: Lease,
    ) -> Span[UInt8, origin_of(self, lease)]:
        var inner = self._leases.lease_bytes(lease)
        return Span[UInt8, origin_of(self, lease)](
            unsafe_ptr=inner.unsafe_ptr().unsafe_origin_cast[
                origin_of(self, lease)
            ](),
            length=len(inner),
        )

    def release_lease(mut self, var lease: Lease):
        self._leases.release(lease^)

    def take_lease(mut self, token: OpToken) -> Lease:
        return self._ops.take_lease(token)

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

    def get_sqe_or_submit(
        mut self, flush_only: Bool = False
    ) raises -> Pointer[IoUringSqe, MutAnyOrigin]:
        """Acquire an SQE; if the SQ is full, flush/submit and retry."""
        var rptr = self._ring_ptr()
        var sqe_opt = uring_get_sqe(rptr)
        if sqe_opt:
            return sqe_opt.unsafe_value()

        _ = self._buf_ring.flush_returns()
        var rc = (
            uring_submit(rptr)
            if flush_only
            else uring_submit_and_get_events(rptr)
        )
        if rc < 0:
            raise Error(
                "get_sqe_or_submit: ring submit failed with errno "
                + String(rc)
            )

        sqe_opt = uring_get_sqe(rptr)
        if not sqe_opt:
            raise Error("io_uring_get_sqe returned null after submit retry")
        return sqe_opt.unsafe_value()

    def accept(mut self, listener: Int32) raises -> OpToken:
        """Submit a multishot `ACCEPT` producing non-blocking `CLOEXEC` fds."""
        if self._shutting_down:
            raise Error("UringBackend is shutting down: accept rejected")
        if not self._ops.has_capacity():
            raise Error("UringBackend OpTable capacity exhausted")

        var sqe = self.get_sqe_or_submit()
        var tok = self._ops.allocate(OpKind.ACCEPT)
        shim_prep_multishot_accept(
            sqe, listener, shim_sock_nonblock_cloexec()
        )
        uring_sqe_set_data64(sqe, tok.raw)
        return tok

    def receive_stream(mut self, socket: Int32) raises -> OpToken:
        """Submit a multishot `RECV_MULTISHOT` with `IOSQE_BUFFER_SELECT`."""
        if self._shutting_down:
            raise Error(
                "UringBackend is shutting down: receive_stream rejected"
            )
        if not self._ops.has_capacity():
            raise Error("UringBackend OpTable capacity exhausted")

        var sqe = self.get_sqe_or_submit()
        var tok = self._ops.allocate(OpKind.RECV_MULTISHOT)
        shim_prep_recv_multishot(sqe, socket, self._buf_ring.bgid())
        uring_sqe_set_data64(sqe, tok.raw)
        return tok

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken:
        return self.send(fd, lease^, length, UInt32(0))

    def send(
        mut self,
        socket: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt32,
    ) raises -> OpToken:
        """Submit `IORING_OP_SEND` with `MSG_NOSIGNAL` so closed sockets return `-EPIPE`."""
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("UringBackend is shutting down: send rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("UringBackend OpTable capacity exhausted")
        if Int(offset) + Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error(
                "UringBackend.send: offset + length exceeds lease capacity"
            )
        var sqe: Pointer[IoUringSqe, MutAnyOrigin]
        try:
            sqe = self.get_sqe_or_submit()
        except err:
            self._leases.release(lease^)
            raise err^

        var l_idx = lease.index
        var tok = self._ops.allocate(OpKind.SEND, lease^, offset, length)
        var buf_ptr = OpaquePointer[ImmAnyOrigin](
            unsafe_from_address=Int(
                self._leases._storage.unsafe_ptr().unsafe_offset(
                    Int(l_idx) * self._leases.lease_size() + Int(offset)
                )
            )
        )
        shim_prep_send(
            sqe,
            socket,
            buf_ptr,
            length,
            shim_msg_nosignal(),
        )
        uring_sqe_set_data64(sqe, tok.raw)
        return tok

    def send_chunk(
        mut self,
        socket: Int32,
        var chunk: RecvChunk,
        length: UInt32,
        offset: UInt32 = 0,
    ) raises -> OpToken:
        """Submit `IORING_OP_SEND` directly from a `RecvChunk` taking linear ownership."""
        if self._shutting_down:
            self._buf_ring.return_chunk(chunk^)
            raise Error("UringBackend is shutting down: send_chunk rejected")
        if not self._ops.has_capacity():
            self._buf_ring.return_chunk(chunk^)
            raise Error("UringBackend OpTable capacity exhausted")
        if Int(offset) + Int(length) > self._buf_ring.chunk_size():
            self._buf_ring.return_chunk(chunk^)
            raise Error(
                "UringBackend.send_chunk: offset + length exceeds chunk_size"
            )
        var sqe: Pointer[IoUringSqe, MutAnyOrigin]
        try:
            sqe = self.get_sqe_or_submit()
        except err:
            self._buf_ring.return_chunk(chunk^)
            raise err^

        var c_idx = chunk.index
        var tok = self._ops.allocate(OpKind.SEND, chunk^, offset, length)
        var slab_addr = Int(self._buf_ring._slab.unsafe_value())
        var buf_ptr = OpaquePointer[ImmAnyOrigin](
            unsafe_from_address=slab_addr
            + Int(c_idx) * self._buf_ring.chunk_size()
            + Int(offset)
        )
        shim_prep_send(
            sqe,
            socket,
            buf_ptr,
            length,
            shim_msg_nosignal(),
        )
        uring_sqe_set_data64(sqe, tok.raw)
        return tok

    def take_sent_chunk(mut self, token: OpToken) raises -> RecvChunk:
        """Reclaim the `RecvChunk` from a completed `send_chunk` operation."""
        return self._ops.take_chunk(token)

    def cancel(mut self, token: OpToken) raises -> Bool:
        """Request cancellation via `io_uring_prep_cancel64` with `CANCEL` user_data."""
        if not self._ops.request_cancel(token):
            return False
        var sqe = self.get_sqe_or_submit()
        var cancel_ud = OpTable.cancel_user_data(token)
        shim_prep_cancel64(sqe, token.raw, 0)
        uring_sqe_set_data64(sqe, cancel_ud)
        return True

    def close(mut self, fd: Int32) raises -> OpToken:
        """Submit `IORING_OP_CLOSE` for `fd`."""
        if self._shutting_down:
            raise Error("UringBackend is shutting down: close rejected")
        if not self._ops.has_capacity():
            raise Error("UringBackend OpTable capacity exhausted")
        var sqe = self.get_sqe_or_submit()
        var tok = self._ops.allocate(OpKind.CLOSE)
        shim_prep_close(sqe, fd)
        uring_sqe_set_data64(sqe, tok.raw)
        self.untrack_fd(fd)
        return tok

    @staticmethod
    def map_cqe_error(res: Int32, zero_is_eof: Bool = False) -> IoqError:
        """Map a CQE `res` value (`-errno`) into a normalized `IoqError`."""
        return IoqError.from_cqe_res(res, zero_is_eof)

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        """Submit `IORING_OP_READ_FIXED` at explicit file `offset` using `lease.index`."""
        return self.read(fd, lease^, length, offset, UInt32(0))

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        """Submit `IORING_OP_READ_FIXED` at explicit file `offset` and `buf_offset` in `lease`."""
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("UringBackend is shutting down: read rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("UringBackend OpTable capacity exhausted")
        if Int(buf_offset) + Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error("UringBackend.read: offset + length exceeds lease capacity")
        var sqe: Pointer[IoUringSqe, MutAnyOrigin]
        try:
            sqe = self.get_sqe_or_submit()
        except err:
            self._leases.release(lease^)
            raise err^

        var l_idx = lease.index
        var tok = self._ops.allocate(
            OpKind.READ_FIXED, lease^, buf_offset, length
        )
        var buf_ptr = OpaquePointer[MutAnyOrigin](
            unsafe_from_address=Int(
                self._leases._storage.unsafe_ptr().unsafe_offset(
                    Int(l_idx) * self._leases.lease_size() + Int(buf_offset)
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
        self._total_file_ops += 1
        self._in_flight_file_ops += 1
        return tok

    def send_msg(
        mut self,
        target_ring_fd: Int32,
        payload_len: UInt32,
        gen_or_src_shard: UInt32,
        tag: UInt32,
    ) raises -> OpToken:
        """Submit `IORING_OP_MSG_RING` to `target_ring_fd` with packed `MSG` user_data."""
        if self._shutting_down:
            raise Error("UringBackend is shutting down: send_msg rejected")
        if target_ring_fd < 0:
            raise Error("UringBackend.send_msg: invalid target_ring_fd")
        if not self._ops.has_capacity():
            raise Error("UringBackend OpTable capacity exhausted")
        var sqe = self.get_sqe_or_submit()
        var tok = self._ops.allocate(OpKind.MSG_RING)
        var msg_ud = TokenCodec.encode(TokenCodec.MSG, gen_or_src_shard, tag)
        shim_prep_msg_ring(
            sqe, target_ring_fd, payload_len, msg_ud, UInt32(0)
        )
        uring_sqe_set_data64(sqe, tok.raw)
        return tok

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        """Submit `IORING_OP_WRITE_FIXED` at explicit file `offset` using `lease.index`."""
        return self.write(fd, lease^, length, offset, UInt32(0))

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        """Submit `IORING_OP_WRITE_FIXED` at explicit file `offset` and `buf_offset` in `lease`."""
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("UringBackend is shutting down: write rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("UringBackend OpTable capacity exhausted")
        if Int(buf_offset) + Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error("UringBackend.write: offset + length exceeds lease capacity")
        var sqe: Pointer[IoUringSqe, MutAnyOrigin]
        try:
            sqe = self.get_sqe_or_submit()
        except err:
            self._leases.release(lease^)
            raise err^

        var l_idx = lease.index
        var tok = self._ops.allocate(
            OpKind.WRITE_FIXED, lease^, buf_offset, length
        )
        var buf_ptr = OpaquePointer[ImmAnyOrigin](
            unsafe_from_address=Int(
                self._leases._storage.unsafe_ptr().unsafe_offset(
                    Int(l_idx) * self._leases.lease_size() + Int(buf_offset)
                )
            )
        )
        uring_prep_write_fixed(
            sqe,
            fd,
            buf_ptr,
            length,
            offset,
            Int32(l_idx),
        )
        uring_sqe_set_data64(sqe, tok.raw)
        self._total_file_ops += 1
        self._in_flight_file_ops += 1
        return tok

    def sync(
        mut self,
        fd: Int32,
        mode: SyncMode = SyncMode.FULL,
    ) raises -> OpToken:
        """Submit `IORING_OP_FSYNC` with `IORING_FSYNC_DATASYNC` (DATA_ONLY) or `0` (FULL)."""
        if self._shutting_down:
            raise Error("UringBackend is shutting down: sync rejected")
        if not self._ops.has_capacity():
            raise Error("UringBackend OpTable capacity exhausted")
        var sqe = self.get_sqe_or_submit()
        var tok = self._ops.allocate(OpKind.SYNC)
        uring_prep_fsync(sqe, fd, mode.fsync_flags())
        uring_sqe_set_data64(sqe, tok.raw)
        self._total_file_ops += 1
        self._in_flight_file_ops += 1
        return tok

    def submit(mut self) raises -> Int:
        if not self._initialized:
            return 0
        _ = self._buf_ring.flush_returns()
        var rc = uring_submit(self._ring_ptr())
        if rc < 0:
            raise Error("io_uring_submit failed with errno " + String(rc))
        return Int(rc)

    @staticmethod
    def process_cqe(
        mut ops: OpTable,
        mut buf_ring: ProvidedBufRing,
        ud: UInt64,
        res: Int32,
        flags: UInt32,
    ) -> Optional[Event]:
        """Translate a raw CQE into an `Event`, updating `OpTable` and `RecvRingTracker`.

        Cross-shard `TokenCodec.MSG` CQEs bypass `OpTable` entirely.
        """
        if TokenCodec.decode_kind(ud) == TokenCodec.MSG:
            return Event(
                token=OpToken(ud),
                res=res,
                flags=flags,
                buf_id=None,
                final=True,
                err=Int32(0),
                op_kind=OpKind.MSG_RING,
            )
        var err = res if res < 0 else Int32(0)
        var cqe_flags = flags & ~F_MORE if res == _ERRNO_ENOBUFS else flags
        var ev_opt = ops.on_completion(
            ud, Int(res), Int(err), cqe_flags
        )
        if not ev_opt:
            return None
        var ev = ev_opt.take()
        if (cqe_flags & F_BUFFER) != 0 and res > 0:
            var bid = UInt16((cqe_flags >> _CQE_BUFFER_SHIFT) & UInt32(0xFFFF))
            buf_ring.on_kernel_deliver(bid, ev)
        return ev^

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int:
        if not self._initialized or max_events <= 0:
            return 0
        var cap = max_events if max_events <= 64 else 64
        var n = uring_peek_batch_cqe(
            self._ring_ptr(),
            self._cqe_scratch.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
            UInt32(cap),
        )
        var delivered = 0
        for i in range(Int(n)):
            if self._cqe_scratch[i]:
                var cqe = self._cqe_scratch[i].unsafe_value()
                var ud = uring_cqe_get_data64(
                    cqe.unsafe_mut_cast[False]().unsafe_origin_cast[ImmAnyOrigin]()
                )
                var res = cqe[].res
                var flags = cqe[].flags
                var ev_opt = Self.process_cqe(
                    self._ops, self._buf_ring, ud, res, flags
                )
                if ev_opt:
                    var ev = ev_opt.take()
                    if ev.op_kind == OpKind.MSG_RING:
                        if self._has_msg_handler:
                            self._msg_handler(CrossShardMsg.from_event(ev))
                        else:
                            events.append(ev^)
                        delivered += 1
                        continue
                    if ev.op_kind == OpKind.ACCEPT and ev.res >= 0:
                        self.track_fd(ev.res)
                    elif (
                        ev.op_kind == OpKind.READ_FIXED
                        or ev.op_kind == OpKind.WRITE_FIXED
                        or ev.op_kind == OpKind.SYNC
                    ):
                        if self._in_flight_file_ops > 0:
                            self._in_flight_file_ops -= 1
                        var cur_threads = shim_count_task_threads()
                        if cur_threads > self._peak_task_threads:
                            self._peak_task_threads = cur_threads
                        if cur_threads > self._baseline_task_threads:
                            self._iowq_fallback_ops += 1
                    events.append(ev^)
                    delivered += 1
        if n > 0:
            uring_cq_advance(self._ring_ptr(), n)
        return delivered

    def now_ns(self) -> UInt64:
        return shim_monotonic_ns()

    def cq_overflow_count(self) -> Int:
        return self._cq_overflow_count

    def cq_has_overflow(mut self) -> Bool:
        if not self._initialized or not self._ring:
            return False
        return shim_cq_has_overflow(self._ring_ptr())

    def track_fd(mut self, fd: Int32):
        if fd < 0:
            return
        for i in range(len(self._tracked_fds)):
            if self._tracked_fds[i] == fd:
                return
        self._tracked_fds.append(fd)

    def untrack_fd(mut self, fd: Int32):
        for i in range(len(self._tracked_fds)):
            if self._tracked_fds[i] == fd:
                _ = self._tracked_fds.pop(i)
                return

    def wait(
        mut self,
        mut events: List[Event],
        timeout_ns: UInt64,
        max_events: Int = 64,
    ) raises -> Int:
        if not self._initialized:
            return 0
        # 1. Reclaim any untaken RecvChunks and flush returns to buf_ring before kernel entry.
        _ = self._buf_ring.reclaim_untaken()
        _ = self._buf_ring.flush_returns()

        var rptr = self._ring_ptr()

        # 2. Kernel entry: DEFER_TASKRUN requires submit_and_get_events when timeout_ns == 0;
        #    otherwise submit_and_wait_timeout up to timeout_ns.
        var rc: Int32
        if timeout_ns == 0:
            rc = uring_submit_and_get_events(rptr)
        else:
            rc = shim_submit_and_wait_timeout(rptr, timeout_ns)
        if rc < 0 and rc != _ERRNO_ETIME and rc != _ERRNO_EINTR:
            raise Error("UringBackend.wait failed with errno " + String(rc))

        # 3. Drain up to max_events CQEs in batches of 64 via peek_batch + cq_advance.
        var delivered = 0
        while delivered < max_events:
            var batch_cap = max_events - delivered
            var got = self.poll(events, batch_cap)
            delivered += got
            if got == 0 or shim_cq_ready(rptr) == 0:
                break

        # 4. Detect IORING_SQ_CQ_OVERFLOW and flush remaining CQEs so completions are not lost.
        if shim_cq_has_overflow(rptr):
            self._cq_overflow_count += 1
            while True:
                var more = self.poll(events, 64)
                delivered += more
                if not shim_cq_has_overflow(rptr) and shim_cq_ready(rptr) == 0:
                    break
                if more == 0:
                    _ = uring_submit_and_get_events(rptr)
                    var flushed = self.poll(events, 64)
                    delivered += flushed
                    if flushed == 0:
                        break
        return delivered

    def reclaim_untaken(mut self) -> Int:
        return self._buf_ring.reclaim_untaken()

    def take_chunk(mut self, event: Event) raises -> RecvChunk:
        return self._buf_ring.take_chunk(event)

    def return_chunk(mut self, var chunk: RecvChunk):
        self._buf_ring.return_chunk(chunk^)

    def chunk_bytes(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, origin_of(self, chunk)]:
        var inner = self._buf_ring.chunk_bytes_raw(chunk)
        return Span[UInt8, origin_of(self, chunk)](
            unsafe_ptr=inner.unsafe_ptr().unsafe_origin_cast[
                origin_of(self, chunk)
            ](),
            length=len(inner),
        )

    def chunk_bytes_raw(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, ImmutAnyOrigin]:
        return self._buf_ring.chunk_bytes_raw(chunk)

    def reclaim_all_chunks(mut self) -> Int:
        var n = self._buf_ring.reclaim_all()
        _ = self._buf_ring.flush_returns()
        return n

    def begin_shutdown(mut self):
        self._shutting_down = True

    def try_cancel_all(mut self) -> Bool:
        """Submit `IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL`, retrying on SQ-full."""
        if not self._initialized or not self._ring:
            return True
        var rptr = self._ring_ptr()
        var sqe_opt = uring_get_sqe(rptr)
        if not sqe_opt:
            _ = self._buf_ring.flush_returns()
            _ = uring_submit_and_get_events(rptr)
            sqe_opt = uring_get_sqe(rptr)
            if not sqe_opt:
                return False
        var sqe = sqe_opt.unsafe_value()
        shim_prep_cancel_all(sqe)
        uring_sqe_set_data64(
            sqe, TokenCodec.encode(TokenCodec.CANCEL, UInt32(0), UInt32(0))
        )
        _ = uring_submit_and_get_events(rptr)
        return True

    def close_fds(mut self) -> Int:
        """Close any remaining tracked file descriptors during clean shutdown."""
        var closed = 0
        for i in range(len(self._tracked_fds)):
            var fd = self._tracked_fds[i]
            if fd >= 0:
                _ = shim_close_fd(fd)
                closed += 1
        self._tracked_fds.clear()
        return closed

    def shutdown(
        mut self,
        timeout_ns: UInt64 = UInt64(1_000_000_000),
    ) raises -> Bool:
        """Execute 5-step real-kernel shutdown:
        1. Set `shutting_down = True` (rejects new submissions).
        2. Submit `IORING_ASYNC_CANCEL_ANY | IORING_ASYNC_CANCEL_ALL` (retrying on SQ-full).
        3. Drain `wait()` until `in_flight_count() == 0` or `now_ns() >= deadline`.
        4. On clean drain: discard `Completed` slots, reclaim chunks, close fds, free pools.
        5. On deadline expiry: skip unmap/free without touching active buffers.
        """
        self.begin_shutdown()
        var start_ns = self.now_ns()
        var deadline_ns = (
            UInt64.max
            if timeout_ns > UInt64.max - start_ns
            else start_ns + timeout_ns
        )
        var scratch_events = List[Event]()

        while not self.try_cancel_all():
            if self.now_ns() >= deadline_ns:
                break
            var remaining = deadline_ns - self.now_ns()
            _ = self.wait(scratch_events, remaining, 64)
            scratch_events.clear()

        while self.in_flight_count() > 0 and self.now_ns() < deadline_ns:
            var remaining = deadline_ns - self.now_ns()
            var polled = self.wait(scratch_events, remaining, 64)
            scratch_events.clear()
            if polled == 0 and self.now_ns() >= deadline_ns:
                break

        if self.in_flight_count() == 0:
            _ = self.discard_completed()
            _ = self.reclaim_all_chunks()
            _ = self.close_fds()
            self.free_pools()
            return True
        return False

    def in_flight_count(self) -> Int:
        return self._ops.in_flight_count()

    def in_flight_tokens(self) -> List[OpToken]:
        return self._ops.in_flight_tokens()

    def open_fds(self) -> List[Int32]:
        var out = List[Int32](capacity=len(self._tracked_fds))
        for i in range(len(self._tracked_fds)):
            out.append(self._tracked_fds[i])
        return out^

    def buffered_events_count(self) -> Int:
        if not self._initialized or not self._ring:
            return 0
        var rptr = self._ring.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()
        return Int(shim_cq_ready(rptr))

    def discard_completed(mut self) -> Int:
        return self._ops.discard_all_completed()

    def free_pools(mut self):
        """Only unregister buffers/buf_ring and unmap ring when drain has succeeded."""
        if self._ops.in_flight_count() != 0:
            return
        if self._ring and self._initialized:
            self._buf_ring.unregister(self._ring_ptr())
        Self._teardown_ring(
            self._ring,
            self._initialized,
            self._buffers_registered,
            self._buf_ring.is_registered(),
            self._buf_ring.bgid(),
            0,
        )
        self._ring = None
        self._initialized = False
        self._buffers_registered = False
        self._leases.free_pool()
        self._buf_ring.free_buffers()
        self._pools_freed = True

    @staticmethod
    def _teardown_ring(
        ring: Optional[OpaquePointer[MutUntrackedOrigin]],
        initialized: Bool,
        buffers_registered: Bool,
        buf_ring_registered: Bool,
        bgid: UInt16,
        in_flight: Int,
    ):
        # Never unregister/unmap if operations are still in flight (deadline exceeded).
        if in_flight > 0:
            return
        if ring:
            var raw = ring.unsafe_value()
            var rptr = raw.unsafe_origin_cast[MutAnyOrigin]()
            if initialized:
                if buf_ring_registered:
                    _ = shim_unregister_buf_ring(rptr, Int32(bgid))
                if buffers_registered:
                    _ = uring_unregister_buffers(rptr)
                uring_queue_exit(rptr)
            ring_free(raw)

    def __deinit__(deinit self):
        var in_flight = self._ops.in_flight_count()
        if in_flight > 0:
            self._buf_ring.detach_without_free()
        Self._teardown_ring(
            self._ring,
            self._initialized,
            self._buffers_registered,
            self._buf_ring.is_registered(),
            self._buf_ring.bgid(),
            in_flight,
        )

    def close(deinit self):
        var in_flight = self._ops.in_flight_count()
        if in_flight > 0:
            self._buf_ring.detach_without_free()
        Self._teardown_ring(
            self._ring,
            self._initialized,
            self._buffers_registered,
            self._buf_ring.is_registered(),
            self._buf_ring.bgid(),
            in_flight,
        )
