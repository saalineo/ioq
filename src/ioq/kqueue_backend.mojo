from std.memory import OpaquePointer, Pointer
from std.sys.info import CompilationTarget
from src.ioq.errors import (
    CANCELLED,
    EOF,
    NO_BUFS,
    OK,
    WOULD_BLOCK,
    IoqError,
    normalize_errno,
)
from src.ioq.lease_pool import LeasePool
from src.ioq.op_table import F_MORE, OpSlot, OpState, OpTable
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
from src.sys.kqueue import (
    IOQ_KQ_FILE_READ,
    IOQ_KQ_FILE_SYNC,
    IOQ_KQ_FILE_WRITE,
    IOQ_KQ_FILTER_READ,
    IOQ_KQ_FILTER_USER,
    IOQ_KQ_FILTER_WRITE,
    IOQ_KQ_FLAG_EOF,
    IOQ_KQ_FLAG_ERROR,
    KqEvent,
    KqFileCqe,
    shim_fd_set_nonblock,
    shim_kq_accept,
    shim_kq_close,
    shim_kq_create,
    shim_kq_delete_filter,
    shim_kq_file_pool_cancel_all_and_drain,
    shim_kq_file_pool_cancel_queued,
    shim_kq_file_pool_create,
    shim_kq_file_pool_destroy,
    shim_kq_file_pool_drain_cqes,
    shim_kq_file_pool_submit,
    shim_kq_fsync,
    shim_kq_pread,
    shim_kq_pwrite,
    shim_kq_recv,
    shim_kq_register_read,
    shim_kq_register_user_wakeup,
    shim_kq_register_write,
    shim_kq_send,
    shim_kq_trigger_user_wakeup,
    shim_kq_wait,
)
from src.sys.liburing import shim_close_fd, shim_monotonic_ns


@fieldwise_init
struct KqPendingOp(Copyable, Movable):
    """Per-slot readiness metadata for `KqueueBackend` (ownership stays in `OpTable`)."""

    var fd: Int32
    var op_kind: OpKind
    var filter: Int32
    var armed: Bool
    var length: UInt32
    var sent_or_done: UInt32
    var buf_offset: UInt32
    var file_offset: UInt64
    var is_chunk_send: Bool
    var chunk_id: UInt16

    def __init__(out self):
        self.fd = -1
        self.op_kind = OpKind.NONE
        self.filter = 0
        self.armed = False
        self.length = 0
        self.sent_or_done = 0
        self.buf_offset = 0
        self.file_offset = 0
        self.is_chunk_send = False
        self.chunk_id = 0

    def clear(mut self):
        self.fd = -1
        self.op_kind = OpKind.NONE
        self.filter = 0
        self.armed = False
        self.length = 0
        self.sent_or_done = 0
        self.buf_offset = 0
        self.file_offset = 0
        self.is_chunk_send = False
        self.chunk_id = 0


struct KqueueBackend(Backend, Movable):
    """macOS/BSD `kqueue` readiness-to-completion `Backend`.

    Reuses `OpTable`, `LeasePool`, and `RecvRingTracker` directly from M1:
      - `EVFILT_USER` (`WAKE_IDENT`) wakes `kevent()` on cancellations/wakeups.
      - `accept()` / `receive_stream()` emulate multishot completions from `EVFILT_READ`.
      - `send()` / `send_chunk()` attempt optimistic non-blocking `send()` and fall
        back to `EVFILT_WRITE` (`EV_ONESHOT`) on `EAGAIN` / partial writes.
      - `cancel(token)` transitions `InFlight -> Cancelling`, disarms the `kevent`
        filter if armed, pushes a synthetic `CANCELLED` `final=True` `Event` onto
        `_local_completions`, and triggers `EVFILT_USER`.
    """

    comptime WAKE_IDENT: UInt64 = 0x494F_5157_414B_4501
    comptime RAW_ECANCELED: Int = 125 if CompilationTarget.is_linux() else 89
    comptime RAW_ENOBUFS: Int = 105 if CompilationTarget.is_linux() else 55

    var _kq: Int32
    var _ops: OpTable
    var _leases: LeasePool
    var _tracker: RecvRingTracker
    var _recv_storage: List[UInt8]
    var _free_buf_ids: List[UInt16]
    var _chunk_size: Int
    var _pending: List[KqPendingOp]
    var _local_completions: List[Event]
    var _kq_scratch: List[KqEvent]
    var _file_cqe_scratch: List[KqFileCqe]
    var _file_pool: Optional[OpaquePointer[MutUntrackedOrigin]]
    var _tracked_fds: List[Int32]
    var _shutting_down: Bool
    var _pools_freed: Bool
    var _closed: Bool

    def __init__(
        out self,
        op_capacity: Int = 512,
        num_leases: Int = 128,
        lease_size: Int = 4096,
        num_recv_chunks: Int = 256,
        recv_chunk_size: Int = 4096,
        file_threads: Int = 4,
    ) raises:
        if op_capacity <= 0 or num_leases <= 0 or num_recv_chunks <= 0:
            raise Error("KqueueBackend capacities must be positive")
        if lease_size <= 0 or recv_chunk_size <= 0:
            raise Error("KqueueBackend buffer sizes must be positive")

        var kq = shim_kq_create()
        if kq < 0:
            raise Error(
                "ioq_kq_create failed with errno "
                + String(kq)
                + " (kqueue requires macOS/BSD)"
            )
        var wake_rc = shim_kq_register_user_wakeup(kq, Self.WAKE_IDENT)
        if wake_rc < 0:
            _ = shim_kq_close(kq)
            raise Error(
                "ioq_kq_register_user_wakeup failed with errno "
                + String(wake_rc)
            )
        var fpool = shim_kq_file_pool_create(
            kq, Self.WAKE_IDENT, Int32(file_threads), Int32(op_capacity)
        )
        if not fpool:
            _ = shim_kq_close(kq)
            raise Error("ioq_kq_file_pool_create failed")

        self._kq = kq
        self._ops = OpTable(op_capacity)
        self._leases = LeasePool(num_leases, lease_size)
        self._tracker = RecvRingTracker(num_recv_chunks)
        self._recv_storage = List[UInt8](
            length=num_recv_chunks * recv_chunk_size, fill=0
        )
        self._free_buf_ids = List[UInt16](capacity=num_recv_chunks)
        for i in range(num_recv_chunks - 1, -1, -1):
            self._free_buf_ids.append(UInt16(i))
        self._chunk_size = recv_chunk_size
        self._pending = List[KqPendingOp](capacity=op_capacity)
        for _ in range(op_capacity):
            self._pending.append(KqPendingOp())
        self._local_completions = List[Event](capacity=64)
        self._kq_scratch = List[KqEvent](capacity=64)
        for _ in range(64):
            self._kq_scratch.append(KqEvent())
        self._file_cqe_scratch = List[KqFileCqe](capacity=64)
        for _ in range(64):
            self._file_cqe_scratch.append(KqFileCqe())
        self._file_pool = fpool
        self._tracked_fds = List[Int32]()
        self._shutting_down = False
        self._pools_freed = False
        self._closed = False

    def __deinit__(deinit self):
        if not self._closed:
            self._teardown()

    def close(deinit self):
        if not self._closed:
            self._teardown()

    def _teardown(mut self):
        if self._file_pool:
            _ = shim_kq_file_pool_cancel_all_and_drain(
                self._file_pool.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
                UInt64(1_000_000_000),
            )
            shim_kq_file_pool_destroy(self._file_pool.unsafe_value())
            self._file_pool = None
        if self._kq >= 0:
            _ = shim_kq_close(self._kq)
            self._kq = -1
        self._closed = True

    def kq_fd(self) -> Int32:
        return self._kq

    def track_fd(mut self, fd: Int32):
        if fd >= 0:
            self._tracked_fds.append(fd)

    def has_capacity(self) -> Bool:
        return self._ops.has_capacity()

    def acquire_lease(mut self) -> Optional[Lease]:
        if self._shutting_down:
            return None
        return self._leases.acquire()

    def lease_bytes(
        self, ref lease: Lease
    ) -> Span[UInt8, origin_of(self, lease)]:
        return self._leases.lease_bytes(lease)

    def release_lease(mut self, var lease: Lease):
        self._leases.release(lease^)

    def take_lease(mut self, token: OpToken) raises -> Lease:
        return self._ops.take_lease(token)

    def _flush_tracker_returns(mut self):
        var ret_ids = self._tracker.drain_ring_returns()
        for i in range(len(ret_ids)):
            self._free_buf_ids.append(ret_ids[i])

    def _complete_slot(
        mut self,
        token: OpToken,
        res: Int,
        raw_errno: Int,
        final: Bool,
    ):
        var flags = UInt32(0) if final else F_MORE
        var ev_opt = self._ops.on_completion(
            token.raw, res, raw_errno, flags
        )
        if ev_opt:
            self._local_completions.append(ev_opt.take())

    def accept(mut self, listener: Int32) raises -> OpToken:
        if self._shutting_down:
            raise Error("KqueueBackend is shutting down: accept rejected")
        if not self._ops.has_capacity():
            raise Error("KqueueBackend OpTable capacity exhausted")
        _ = shim_fd_set_nonblock(listener)
        var tok = self._ops.allocate(OpKind.ACCEPT)
        var idx = Int(TokenCodec.decode_index(tok.raw))
        self._pending[idx] = KqPendingOp(
            fd=listener,
            op_kind=OpKind.ACCEPT,
            filter=IOQ_KQ_FILTER_READ,
            armed=True,
            length=0,
            sent_or_done=0,
            buf_offset=0,
            file_offset=0,
            is_chunk_send=False,
            chunk_id=0,
        )
        var rc = shim_kq_register_read(
            self._kq, listener, tok.raw, oneshot=False
        )
        if rc < 0:
            self._pending[idx].clear()
            self._complete_slot(tok, Int(rc), Int(-rc), True)
        return tok

    def receive_stream(mut self, socket: Int32) raises -> OpToken:
        if self._shutting_down:
            raise Error(
                "KqueueBackend is shutting down: receive_stream rejected"
            )
        if not self._ops.has_capacity():
            raise Error("KqueueBackend OpTable capacity exhausted")
        _ = shim_fd_set_nonblock(socket)
        var tok = self._ops.allocate(OpKind.RECV_MULTISHOT)
        var idx = Int(TokenCodec.decode_index(tok.raw))
        self._pending[idx] = KqPendingOp(
            fd=socket,
            op_kind=OpKind.RECV_MULTISHOT,
            filter=IOQ_KQ_FILTER_READ,
            armed=True,
            length=0,
            sent_or_done=0,
            buf_offset=0,
            file_offset=0,
            is_chunk_send=False,
            chunk_id=0,
        )
        var rc = shim_kq_register_read(
            self._kq, socket, tok.raw, oneshot=False
        )
        if rc < 0:
            self._pending[idx].clear()
            self._complete_slot(tok, Int(rc), Int(-rc), True)
        return tok

    def send(
        mut self,
        socket: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken:
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("KqueueBackend is shutting down: send rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("KqueueBackend OpTable capacity exhausted")
        if Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error("KqueueBackend.send: length exceeds lease capacity")

        var l_idx = Int(lease.index)
        var tok = self._ops.allocate(OpKind.SEND, lease^)
        var idx = Int(TokenCodec.decode_index(tok.raw))

        var buf_ptr = self._leases._storage.unsafe_ptr().unsafe_offset(
            l_idx * self._leases.lease_size()
        )
        if length > 0:
            var n = shim_kq_send(
                socket,
                OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(buf_ptr)),
                Int(length),
            )
            if n > 0:
                self._complete_slot(tok, n, 0, True)
                return tok
            if n == 0:
                self._complete_slot(tok, 0, 0, True)
                return tok
            var err = normalize_errno(Int32(-n))
            if err != WOULD_BLOCK:
                self._complete_slot(tok, n, -n, True)
                return tok
        else:
            self._complete_slot(tok, 0, 0, True)
            return tok

        self._pending[idx] = KqPendingOp(
            fd=socket,
            op_kind=OpKind.SEND,
            filter=IOQ_KQ_FILTER_WRITE,
            armed=True,
            length=length,
            sent_or_done=0,
            buf_offset=0,
            file_offset=0,
            is_chunk_send=False,
            chunk_id=0,
        )
        var rc = shim_kq_register_write(
            self._kq, socket, tok.raw, oneshot=True
        )
        if rc < 0:
            self._pending[idx].clear()
            self._complete_slot(tok, Int(rc), Int(-rc), True)
        return tok

    def send_chunk(
        mut self,
        socket: Int32,
        var chunk: RecvChunk,
        length: UInt32,
        offset: UInt32 = 0,
    ) raises -> OpToken:
        if self._shutting_down:
            self.return_chunk(chunk^)
            raise Error("KqueueBackend is shutting down: send_chunk rejected")
        if not self._ops.has_capacity():
            self.return_chunk(chunk^)
            raise Error("KqueueBackend OpTable capacity exhausted")
        if Int(offset) + Int(length) > chunk.length:
            self.return_chunk(chunk^)
            raise Error(
                "KqueueBackend.send_chunk: offset + length exceeds chunk.length"
            )

        var c_id = chunk.index
        var tok = self._ops.allocate(OpKind.SEND, chunk^)
        var idx = Int(TokenCodec.decode_index(tok.raw))

        var buf_ptr = self._recv_storage.unsafe_ptr().unsafe_offset(
            Int(c_id) * self._chunk_size + Int(offset)
        )
        if length > 0:
            var n = shim_kq_send(
                socket,
                OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(buf_ptr)),
                Int(length),
            )
            if n > 0:
                self._complete_slot(tok, n, 0, True)
                return tok
            if n == 0:
                self._complete_slot(tok, 0, 0, True)
                return tok
            var err = normalize_errno(Int32(-n))
            if err != WOULD_BLOCK:
                self._complete_slot(tok, n, -n, True)
                return tok
        else:
            self._complete_slot(tok, 0, 0, True)
            return tok

        self._pending[idx] = KqPendingOp(
            fd=socket,
            op_kind=OpKind.SEND,
            filter=IOQ_KQ_FILTER_WRITE,
            armed=True,
            length=length,
            sent_or_done=0,
            buf_offset=offset,
            file_offset=0,
            is_chunk_send=True,
            chunk_id=c_id,
        )
        var rc = shim_kq_register_write(
            self._kq, socket, tok.raw, oneshot=True
        )
        if rc < 0:
            self._pending[idx].clear()
            self._complete_slot(tok, Int(rc), Int(-rc), True)
        return tok

    def take_sent_chunk(mut self, token: OpToken) raises -> RecvChunk:
        return self._ops.take_chunk(token)

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        return self.read(fd, lease^, length, offset, UInt32(0))

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("KqueueBackend is shutting down: read rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("KqueueBackend OpTable capacity exhausted")
        if Int(buf_offset) + Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error("KqueueBackend.read: offset + length exceeds lease capacity")

        var l_idx = Int(lease.index)
        var tok = self._ops.allocate(OpKind.READ, lease^)
        var idx = Int(TokenCodec.decode_index(tok.raw))
        self._pending[idx] = KqPendingOp(
            fd=fd,
            op_kind=OpKind.READ,
            filter=0,
            armed=False,
            length=length,
            sent_or_done=0,
            buf_offset=buf_offset,
            file_offset=offset,
            is_chunk_send=False,
            chunk_id=0,
        )
        var buf_ptr = self._leases._storage.unsafe_ptr().unsafe_offset(
            l_idx * self._leases.lease_size() + Int(buf_offset)
        )
        var rc = shim_kq_file_pool_submit(
            self._file_pool.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
            tok.raw,
            IOQ_KQ_FILE_READ,
            fd,
            OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(buf_ptr)),
            Int(length),
            offset,
            False,
        )
        if rc < 0:
            self._pending[idx].clear()
            self._complete_slot(tok, Int(rc), Int(-rc), True)
        return tok

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        return self.write(fd, lease^, length, offset, UInt32(0))

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        if self._shutting_down:
            self._leases.release(lease^)
            raise Error("KqueueBackend is shutting down: write rejected")
        if not self._ops.has_capacity():
            self._leases.release(lease^)
            raise Error("KqueueBackend OpTable capacity exhausted")
        if Int(buf_offset) + Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error(
                "KqueueBackend.write: offset + length exceeds lease capacity"
            )

        var l_idx = Int(lease.index)
        var tok = self._ops.allocate(OpKind.WRITE, lease^)
        var idx = Int(TokenCodec.decode_index(tok.raw))
        self._pending[idx] = KqPendingOp(
            fd=fd,
            op_kind=OpKind.WRITE,
            filter=0,
            armed=False,
            length=length,
            sent_or_done=0,
            buf_offset=buf_offset,
            file_offset=offset,
            is_chunk_send=False,
            chunk_id=0,
        )
        var buf_ptr = self._leases._storage.unsafe_ptr().unsafe_offset(
            l_idx * self._leases.lease_size() + Int(buf_offset)
        )
        var rc = shim_kq_file_pool_submit(
            self._file_pool.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
            tok.raw,
            IOQ_KQ_FILE_WRITE,
            fd,
            OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(buf_ptr)),
            Int(length),
            offset,
            False,
        )
        if rc < 0:
            self._pending[idx].clear()
            self._complete_slot(tok, Int(rc), Int(-rc), True)
        return tok

    def sync(
        mut self,
        fd: Int32,
        mode: SyncMode = SyncMode.FULL,
    ) raises -> OpToken:
        if self._shutting_down:
            raise Error("KqueueBackend is shutting down: sync rejected")
        if not self._ops.has_capacity():
            raise Error("KqueueBackend OpTable capacity exhausted")
        var tok = self._ops.allocate(OpKind.SYNC)
        var idx = Int(TokenCodec.decode_index(tok.raw))
        self._pending[idx] = KqPendingOp(
            fd=fd,
            op_kind=OpKind.SYNC,
            filter=0,
            armed=False,
            length=0,
            sent_or_done=0,
            buf_offset=0,
            file_offset=0,
            is_chunk_send=False,
            chunk_id=0,
        )
        var rc = shim_kq_file_pool_submit(
            self._file_pool.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
            tok.raw,
            IOQ_KQ_FILE_SYNC,
            fd,
            None,
            0,
            UInt64(0),
            mode == SyncMode.DATA_ONLY,
        )
        if rc < 0:
            self._pending[idx].clear()
            self._complete_slot(tok, Int(rc), Int(-rc), True)
        return tok

    def cancel(mut self, token: OpToken) raises -> Bool:
        """Transition `InFlight -> Cancelling`, disarm `kevent` filter or
        cancel queued file-pool job, and trigger `EVFILT_USER`.
        """
        if not self._ops.request_cancel(token):
            return False
        var idx = Int(TokenCodec.decode_index(token.raw))
        if idx >= 0 and idx < len(self._pending):
            var kind = self._pending[idx].op_kind
            if (
                kind == OpKind.READ
                or kind == OpKind.WRITE
                or kind == OpKind.SYNC
            ):
                if self._file_pool:
                    _ = shim_kq_file_pool_cancel_queued(
                        self._file_pool.unsafe_value().unsafe_origin_cast[
                            MutAnyOrigin
                        ](),
                        token.raw,
                    )
                return True
            if self._pending[idx].armed:
                _ = shim_kq_delete_filter(
                    self._kq, self._pending[idx].fd, self._pending[idx].filter
                )
                self._pending[idx].armed = False
            self._pending[idx].clear()

        self._complete_slot(token, -Self.RAW_ECANCELED, Self.RAW_ECANCELED, True)
        _ = shim_kq_trigger_user_wakeup(self._kq, Self.WAKE_IDENT)
        return True

    def submit(mut self) raises -> Int:
        return 0

    def _handle_kq_event(
        mut self,
        kev: KqEvent,
        mut events: List[Event],
        max_events: Int,
    ):
        if kev.filter == IOQ_KQ_FILTER_USER:
            return

        var tok = OpToken(kev.udata)
        var idx = Int(TokenCodec.decode_index(tok.raw))
        if idx < 0 or idx >= len(self._pending):
            return

        var slot = self._ops.slot(idx)
        if (
            slot.state == OpState.Free
            or slot.state == OpState.Completed
            or slot.generation != TokenCodec.decode_generation(tok.raw)
        ):
            return

        var op_kind = self._pending[idx].op_kind
        if (kev.flags & IOQ_KQ_FLAG_ERROR) != 0:
            self._pending[idx].armed = False
            self._pending[idx].clear()
            var ev_opt = self._ops.on_completion(
                tok.raw, -Int(kev.err), Int(kev.err), UInt32(0)
            )
            if ev_opt:
                events.append(ev_opt.take())
            return

        if op_kind == OpKind.ACCEPT:
            var lfd = self._pending[idx].fd
            while len(events) < max_events:
                var cfd = shim_kq_accept(lfd)
                if cfd >= 0:
                    var ev_opt = self._ops.on_completion(
                        tok.raw, Int(cfd), 0, F_MORE
                    )
                    if ev_opt:
                        events.append(ev_opt.take())
                else:
                    var err = normalize_errno(-cfd)
                    if err == WOULD_BLOCK:
                        break
                    self._pending[idx].armed = False
                    self._pending[idx].clear()
                    var ev_opt = self._ops.on_completion(
                        tok.raw, Int(cfd), Int(-cfd), UInt32(0)
                    )
                    if ev_opt:
                        events.append(ev_opt.take())
                    break
        elif op_kind == OpKind.RECV_MULTISHOT:
            var sfd = self._pending[idx].fd
            while len(events) < max_events:
                if len(self._free_buf_ids) == 0:
                    _ = shim_kq_delete_filter(
                        self._kq, sfd, IOQ_KQ_FILTER_READ
                    )
                    self._pending[idx].armed = False
                    self._pending[idx].clear()
                    var ev_opt = self._ops.on_completion(
                        tok.raw, -Self.RAW_ENOBUFS, Self.RAW_ENOBUFS, UInt32(0)
                    )
                    if ev_opt:
                        events.append(ev_opt.take())
                    break

                var buf_id = self._free_buf_ids.pop()
                var ptr = self._recv_storage.unsafe_ptr().unsafe_offset(
                    Int(buf_id) * self._chunk_size
                )
                var n = shim_kq_recv(
                    sfd,
                    OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(ptr)),
                    self._chunk_size,
                )
                if n > 0:
                    var ev_opt = self._ops.on_completion(
                        tok.raw, n, 0, F_MORE
                    )
                    if ev_opt:
                        var ev = ev_opt.take()
                        self._tracker.on_kernel_deliver(buf_id, ev)
                        events.append(ev^)
                elif n == 0:
                    self._free_buf_ids.append(buf_id)
                    _ = shim_kq_delete_filter(
                        self._kq, sfd, IOQ_KQ_FILTER_READ
                    )
                    self._pending[idx].armed = False
                    self._pending[idx].clear()
                    var ev_opt = self._ops.on_completion(
                        tok.raw, 0, 0, UInt32(0)
                    )
                    if ev_opt:
                        events.append(ev_opt.take())
                    break
                else:
                    self._free_buf_ids.append(buf_id)
                    var err = normalize_errno(Int32(-n))
                    if err == WOULD_BLOCK:
                        if (kev.flags & IOQ_KQ_FLAG_EOF) != 0:
                            _ = shim_kq_delete_filter(
                                self._kq, sfd, IOQ_KQ_FILTER_READ
                            )
                            self._pending[idx].armed = False
                            self._pending[idx].clear()
                            var ev_opt = self._ops.on_completion(
                                tok.raw, 0, Int(EOF.code), UInt32(0)
                            )
                            if ev_opt:
                                events.append(ev_opt.take())
                        break
                    _ = shim_kq_delete_filter(
                        self._kq, sfd, IOQ_KQ_FILTER_READ
                    )
                    self._pending[idx].armed = False
                    self._pending[idx].clear()
                    var ev_opt = self._ops.on_completion(
                        tok.raw, n, -n, UInt32(0)
                    )
                    if ev_opt:
                        events.append(ev_opt.take())
                    break
        elif op_kind == OpKind.SEND:
            var sfd = self._pending[idx].fd
            var total_len = Int(self._pending[idx].length)
            var done = Int(self._pending[idx].sent_or_done)
            var rem = total_len - done
            var base_addr: Int
            if self._pending[idx].is_chunk_send:
                var c_id = Int(self._pending[idx].chunk_id)
                base_addr = Int(
                    self._recv_storage.unsafe_ptr().unsafe_offset(
                        c_id * self._chunk_size
                        + Int(self._pending[idx].buf_offset)
                        + done
                    )
                )
            else:
                var l_idx = Int(slot.lease_index)
                base_addr = Int(
                    self._leases._storage.unsafe_ptr().unsafe_offset(
                        l_idx * self._leases.lease_size() + done
                    )
                )

            var n = shim_kq_send(
                sfd,
                OpaquePointer[ImmAnyOrigin](unsafe_from_address=base_addr),
                rem,
            )
            if n >= 0:
                self._pending[idx].armed = False
                self._pending[idx].clear()
                var ev_opt = self._ops.on_completion(
                    tok.raw, n, 0, UInt32(0)
                )
                if ev_opt:
                    events.append(ev_opt.take())
            else:
                var err = normalize_errno(Int32(-n))
                if err == WOULD_BLOCK:
                    _ = shim_kq_register_write(
                        self._kq, sfd, tok.raw, oneshot=True
                    )
                else:
                    self._pending[idx].armed = False
                    self._pending[idx].clear()
                    var ev_opt = self._ops.on_completion(
                        tok.raw, n, -n, UInt32(0)
                    )
                    if ev_opt:
                        events.append(ev_opt.take())

    def _drain_file_pool_cqes(
        mut self, mut events: List[Event], max_events: Int
    ) -> Int:
        if not self._file_pool or max_events <= 0:
            return 0
        var cap = min(max_events, len(self._file_cqe_scratch))
        var n = shim_kq_file_pool_drain_cqes(
            self._file_pool.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
            self._file_cqe_scratch.unsafe_ptr().unsafe_origin_cast[
                MutAnyOrigin
            ](),
            Int32(cap),
        )
        var emitted = 0
        for i in range(Int(n)):
            var cqe = self._file_cqe_scratch[i].copy()
            var idx = Int(TokenCodec.decode_index(cqe.token))
            if idx >= 0 and idx < len(self._pending):
                self._pending[idx].clear()
            var ev_opt = self._ops.on_completion(
                cqe.token, Int(cqe.res), Int(cqe.err), UInt32(0)
            )
            if ev_opt:
                events.append(ev_opt.take())
                emitted += 1
        return emitted

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int:
        return self.wait(events, UInt64(0), max_events)

    def wait(
        mut self,
        mut events: List[Event],
        timeout_ns: UInt64,
        max_events: Int = 64,
    ) raises -> Int:
        if max_events <= 0:
            return 0
        _ = self.reclaim_untaken()

        var emitted = 0
        if len(self._local_completions) > 0:
            var take_n = min(max_events, len(self._local_completions))
            for i in range(take_n):
                events.append(self._local_completions[i].copy())
                emitted += 1
            if take_n == len(self._local_completions):
                self._local_completions.clear()
            else:
                var rem = len(self._local_completions) - take_n
                for j in range(rem):
                    self._local_completions[j] = self._local_completions[
                        take_n + j
                    ].copy()
                self._local_completions.resize(rem, Event(OpToken(0), Int32(0)))
            if emitted >= max_events:
                return emitted

        emitted += self._drain_file_pool_cqes(events, max_events - emitted)
        if emitted >= max_events:
            return emitted

        var eff_timeout = UInt64(0) if emitted > 0 else timeout_ns
        var kq_max = min(max_events - emitted, len(self._kq_scratch))
        var n = shim_kq_wait(
            self._kq,
            self._kq_scratch.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
            Int32(kq_max),
            eff_timeout,
        )
        if n < 0:
            return emitted

        var before = len(events)
        for i in range(Int(n)):
            var kev = self._kq_scratch[i].copy()
            self._handle_kq_event(kev, events, before + max_events - emitted)
        emitted += len(events) - before
        emitted += self._drain_file_pool_cqes(events, max_events - emitted)
        return emitted

    def now_ns(self) -> UInt64:
        return shim_monotonic_ns()

    def reclaim_untaken(mut self) -> Int:
        var n = self._tracker.reclaim_untaken()
        self._flush_tracker_returns()
        return n

    def take_chunk(mut self, event: Event) raises -> RecvChunk:
        return self._tracker.take_chunk(event)

    def return_chunk(mut self, var chunk: RecvChunk):
        self._tracker.return_chunk(chunk^)
        self._flush_tracker_returns()

    def chunk_bytes_raw(
        self, chunk: RecvChunk
    ) -> Span[UInt8, ImmAnyOrigin]:
        var id = Int(chunk.index)
        if id < 0 or id >= self._tracker.num_chunks():
            return Span[UInt8, ImmAnyOrigin]()
        var ptr = self._recv_storage.unsafe_ptr().unsafe_offset(
            id * self._chunk_size
        )
        return Span[UInt8, ImmAnyOrigin](
            unsafe_ptr=ptr.unsafe_origin_cast[ImmAnyOrigin](),
            length=chunk.length,
        )

    def begin_shutdown(mut self):
        self._shutting_down = True

    def try_cancel_all(mut self) -> Bool:
        if self._file_pool:
            _ = shim_kq_file_pool_cancel_all_and_drain(
                self._file_pool.unsafe_value().unsafe_origin_cast[MutAnyOrigin](),
                UInt64(0),
            )
        for i in range(len(self._pending)):
            var slot = self._ops.slot(i)
            if slot.state == OpState.InFlight:
                var kind = self._pending[i].op_kind
                if (
                    kind == OpKind.READ
                    or kind == OpKind.WRITE
                    or kind == OpKind.SYNC
                ):
                    continue
                var tok = OpToken(
                    TokenCodec.encode(
                        TokenCodec.OP, slot.generation, UInt32(i)
                    )
                )
                try:
                    _ = self.cancel(tok)
                except:
                    pass
        return True

    def in_flight_count(self) -> Int:
        return self._ops.in_flight_count()

    def in_flight_tokens(self) -> List[OpToken]:
        return self._ops.in_flight_tokens()

    def open_fds(self) -> List[Int32]:
        var out = List[Int32](capacity=len(self._tracked_fds))
        for i in range(len(self._tracked_fds)):
            out.append(self._tracked_fds[i])
        return out^

    def chunks_pending(self) -> Int:
        return self._tracker.count_in_state(RecvBufState.Pending)

    def chunks_taken(self) -> Int:
        return self._tracker.count_in_state(RecvBufState.Taken)

    def buffered_events_count(self) -> Int:
        return len(self._local_completions)

    def discard_completed(mut self) -> Int:
        return self._ops.discard_all_completed()

    def reclaim_all_chunks(mut self) -> Int:
        var n = self._tracker.reclaim_all()
        self._flush_tracker_returns()
        return n

    def close_fds(mut self) -> Int:
        var closed = 0
        for i in range(len(self._tracked_fds)):
            var fd = self._tracked_fds[i]
            if fd >= 0:
                _ = shim_close_fd(fd)
                closed += 1
        self._tracked_fds.clear()
        return closed

    def free_pools(mut self):
        if self._ops.in_flight_count() != 0:
            return
        self._leases.free_pool()
        self._tracker.free_pool()
        self._recv_storage.clear()
        self._free_buf_ids.clear()
        self._pools_freed = True
        self._teardown()

    def ring_fd(self) -> Int32:
        return self._kq
