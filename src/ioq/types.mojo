from src.ioq.errors import IoqError


struct OpToken(Copyable, Equatable, ImplicitlyCopyable, Movable):
    """Opaque token correlating a submitted I/O operation with its completion Event."""

    var raw: UInt64

    def __init__(out self, raw: UInt64 = 0):
        self.raw = raw

    def __eq__(self, other: Self) -> Bool:
        return self.raw == other.raw


struct Lease(Movable, not Deinitable):
    """Linear ownership token for a leased buffer slot.

    Cannot be copied or implicitly dropped (`not Deinitable`). Every `Lease`
    must be explicitly consumed via `into_index()`, `Backend.send()`,
    `Backend.read()`, or `Shard.return_lease()`.
    """

    var index: UInt16
    var capacity: Int
    var generation: UInt32

    def __init__(out self, index: UInt16, capacity: Int, generation: UInt32 = 0):
        self.index = index
        self.capacity = capacity
        self.generation = generation

    def into_index(deinit self) -> UInt16:
        """Consume this lease and return its underlying buffer slot index."""
        return self.index


struct RecvChunk(Movable, not Deinitable):
    """Linear ownership token for received bytes inside a Shard buffer.

    Cannot be copied or implicitly dropped (`not Deinitable`). Every `RecvChunk`
    must be explicitly returned via `Shard.return_chunk()` or consumed via
    `into_index()`.
    """

    var index: UInt16
    var offset: Int
    var length: Int
    var generation: UInt32

    def __init__(
        out self,
        index: UInt16,
        length: Int,
        offset: Int = 0,
        generation: UInt32 = 0,
    ):
        self.index = index
        self.offset = offset
        self.length = length
        self.generation = generation

    def into_index(deinit self) -> UInt16:
        """Consume this chunk token and return its underlying buffer slot index."""
        return self.index

    def into_id(deinit self) -> UInt16:
        """Consume this chunk token and return its underlying buffer ID."""
        return self.index


struct OpKind(Copyable, Equatable, ImplicitlyCopyable, Movable, Writable):
    """Operation kind stored in OpSlot and completion Events."""

    var code: UInt8

    comptime NONE = OpKind(0)
    comptime NOP = OpKind(1)
    comptime READ = OpKind(2)
    comptime WRITE = OpKind(3)
    comptime SEND = OpKind(4)
    comptime RECV = OpKind(5)
    comptime ACCEPT = OpKind(6)
    comptime CONNECT = OpKind(7)
    comptime CLOSE = OpKind(8)
    comptime TIMEOUT = OpKind(9)
    comptime CANCEL = OpKind(10)
    comptime SEND_ZC = OpKind(11)
    comptime RECV_MULTISHOT = OpKind(12)
    comptime READ_FIXED = OpKind(13)
    comptime WRITE_FIXED = OpKind(14)
    comptime SYNC = OpKind(15)
    comptime MSG_RING = OpKind(16)

    def __init__(out self, code: UInt8):
        self.code = code

    def __eq__(self, other: Self) -> Bool:
        return self.code == other.code

    def name(self) -> StaticString:
        if self.code == Self.NONE.code:
            return "NONE"
        if self.code == Self.NOP.code:
            return "NOP"
        if self.code == Self.READ.code:
            return "READ"
        if self.code == Self.WRITE.code:
            return "WRITE"
        if self.code == Self.SEND.code:
            return "SEND"
        if self.code == Self.RECV.code:
            return "RECV"
        if self.code == Self.ACCEPT.code:
            return "ACCEPT"
        if self.code == Self.CONNECT.code:
            return "CONNECT"
        if self.code == Self.CLOSE.code:
            return "CLOSE"
        if self.code == Self.TIMEOUT.code:
            return "TIMEOUT"
        if self.code == Self.CANCEL.code:
            return "CANCEL"
        if self.code == Self.SEND_ZC.code:
            return "SEND_ZC"
        if self.code == Self.RECV_MULTISHOT.code:
            return "RECV_MULTISHOT"
        if self.code == Self.READ_FIXED.code:
            return "READ_FIXED"
        if self.code == Self.WRITE_FIXED.code:
            return "WRITE_FIXED"
        if self.code == Self.SYNC.code:
            return "SYNC"
        if self.code == Self.MSG_RING.code:
            return "MSG_RING"
        return "UNKNOWN"

    def write_to(self, mut writer: Some[Writer]):
        writer.write(self.name())


struct Event(Copyable, Movable):
    """Completion event produced by polling an async I/O Backend."""

    var token: OpToken
    var res: Int32
    var err: Int32
    var flags: UInt32
    var buf_id: Optional[UInt16]
    var final: Bool
    var op_kind: OpKind
    var chunk_generation: UInt32

    def __init__(
        out self,
        token: OpToken,
        res: Int32,
        flags: UInt32 = 0,
        buf_id: Optional[UInt16] = None,
        final: Bool = True,
        err: Int32 = 0,
        op_kind: OpKind = OpKind.NONE,
        chunk_generation: UInt32 = 0,
    ):
        self.token = token
        self.res = res
        self.err = err
        self.flags = flags
        self.buf_id = buf_id
        self.final = final
        self.op_kind = op_kind
        self.chunk_generation = chunk_generation

    def is_err(self) -> Bool:
        return self.err != 0 or self.res < 0

    def error(self, zero_is_eof: Bool = False) -> IoqError:
        if self.err != 0:
            return IoqError.from_errno(self.err)
        return IoqError.from_cqe_res(self.res, zero_is_eof)

    def bytes_transferred(self) -> Int:
        return Int(self.res) if (self.err == 0 and self.res >= 0) else 0


struct SyncMode(Copyable, Equatable, ImplicitlyCopyable, Movable, Writable):
    """Explicit file durability mode for Backend.sync."""

    var code: UInt8

    comptime DATA_ONLY = SyncMode(0)
    comptime FULL = SyncMode(1)

    def __init__(out self, code: UInt8):
        self.code = code

    def __eq__(self, other: Self) -> Bool:
        return self.code == other.code

    def fsync_flags(self) -> UInt32:
        """Return Linux io_uring_prep_fsync flags (IORING_FSYNC_DATASYNC or 0)."""
        if self.code == Self.DATA_ONLY.code:
            return UInt32(1)
        return UInt32(0)

    def write_to[W: Writer](self, mut writer: W):
        if self.code == Self.DATA_ONLY.code:
            writer.write("DATA_ONLY")
        else:
            writer.write("FULL")


trait Backend:
    """Async I/O backend interface taking linear ownership of Lease on submit."""

    def has_capacity(self) -> Bool:
        """Return True if the backend has capacity for another in-flight op."""
        return True

    def acquire_lease(mut self) -> Optional[Lease]:
        """Acquire a buffer Lease from the backend's pool, if available."""
        return None

    def release_lease(mut self, var lease: Lease):
        """Return an unused Lease to the backend's pool."""
        _ = lease^.into_index()

    def take_lease(mut self, token: OpToken) raises -> Lease:
        """Reclaim the Lease from a completed operation token."""
        raise Error("Backend.take_lease not implemented")

    def accept(mut self, listener: Int32) raises -> OpToken:
        """Submit a multishot accept on listener."""
        raise Error("Backend.accept not implemented")

    def receive_stream(mut self, socket: Int32) raises -> OpToken:
        """Submit a multishot stream receive on socket."""
        raise Error("Backend.receive_stream not implemented")

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken: ...

    def send(
        mut self,
        socket: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt32,
    ) raises -> OpToken:
        """Submit SEND with an explicit byte offset into lease."""
        _ = offset
        return self.send(socket, lease^, length)

    def send_chunk(
        mut self,
        socket: Int32,
        var chunk: RecvChunk,
        length: UInt32,
        offset: UInt32 = 0,
    ) raises -> OpToken:
        """Submit SEND taking linear ownership of a `RecvChunk`."""
        _ = length
        _ = offset
        self.return_chunk(chunk^)
        raise Error("Backend.send_chunk not implemented")

    def take_sent_chunk(mut self, token: OpToken) raises -> RecvChunk:
        """Reclaim the `RecvChunk` from a completed `send_chunk` operation."""
        raise Error("Backend.take_sent_chunk not implemented")

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken: ...

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        """Submit a file read at explicit file offset and buf_offset in lease."""
        _ = buf_offset
        return self.read(fd, lease^, length, offset)

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        """Submit a file write at explicit offset taking linear ownership of lease."""
        _ = fd
        _ = length
        _ = offset
        self.release_lease(lease^)
        raise Error("Backend.write not implemented")

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        """Submit a file write at explicit file offset and buf_offset in lease."""
        _ = buf_offset
        return self.write(fd, lease^, length, offset)

    def sync(
        mut self,
        fd: Int32,
        mode: SyncMode = SyncMode.FULL,
    ) raises -> OpToken:
        """Submit a file durability sync (DATA_ONLY or FULL)."""
        _ = fd
        _ = mode
        raise Error("Backend.sync not implemented")

    def cancel(mut self, token: OpToken) raises -> Bool:
        """Request cancellation of an in-flight operation."""
        _ = token
        return False

    def submit(mut self) raises -> Int: ...

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int: ...

    def wait(
        mut self,
        mut events: List[Event],
        timeout_ns: UInt64,
        max_events: Int = 64,
    ) raises -> Int:
        """Flush submissions and wait up to `timeout_ns` for up to `max_events`."""
        _ = self.submit()
        return self.poll(events, max_events)

    def now_ns(self) -> UInt64:
        """Return the backend's current clock in nanoseconds."""
        return UInt64(0)

    def reclaim_untaken(mut self) -> Int:
        """Reclaim any untaken receive chunks from earlier waits."""
        return 0

    def take_chunk(mut self, event: Event) raises -> RecvChunk:
        """Claim a `RecvChunk` from a completion `Event`."""
        if not Bool(event.buf_id):
            raise Error("Backend.take_chunk: event has no buf_id")
        return RecvChunk(
            event.buf_id.unsafe_value(),
            event.bytes_transferred(),
            0,
            event.chunk_generation,
        )

    def return_chunk(mut self, var chunk: RecvChunk):
        """Return a consumed `RecvChunk` to the backend."""
        _ = chunk^.into_index()

    def chunk_bytes_raw(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, ImmutAnyOrigin]:
        """Borrow an unguarded byte `Span` for a `RecvChunk` (wrapped by `Shard.chunk_bytes`)."""
        return Span[UInt8, ImmutAnyOrigin](
            unsafe_ptr=Pointer[UInt8, ImmutAnyOrigin](unsafe_from_address=0),
            length=0,
        )

    def begin_shutdown(mut self):
        """Mark backend as shutting down to reject new submissions."""
        pass

    def try_cancel_all(mut self) -> Bool:
        """Attempt to submit a cancel-all (IORING_ASYNC_CANCEL_ANY) request.

        Returns False if the submission queue is full and the caller must retry.
        """
        return True

    def in_flight_count(self) -> Int:
        """Return number of operations currently in flight."""
        return 0

    def in_flight_tokens(self) -> List[OpToken]:
        """Return tokens of operations currently in flight."""
        return List[OpToken]()

    def open_fds(self) -> List[Int32]:
        """Return open/tracked file descriptors not yet closed."""
        return List[Int32]()

    def chunks_pending(self) -> Int:
        """Return number of receive chunks currently in Pending state."""
        return 0

    def chunks_taken(self) -> Int:
        """Return number of receive chunks currently in Taken state."""
        return 0

    def buffered_events_count(self) -> Int:
        """Return number of unprocessed completion events buffered in the backend."""
        return 0

    def discard_completed(mut self) -> Int:
        """Discard any Completed operation slots and return the count."""
        return 0

    def reclaim_all_chunks(mut self) -> Int:
        """Return/reclaim all receive chunks during clean shutdown."""
        return self.reclaim_untaken()

    def close_fds(mut self) -> Int:
        """Close any tracked file descriptors during clean shutdown."""
        return 0

    def free_pools(mut self):
        """Free backend buffer pools during clean shutdown."""
        pass

    def ring_fd(self) -> Int32:
        """Return the underlying io_uring file descriptor, or `-1` if unavailable."""
        return -1

    def send_msg(
        mut self,
        target_ring_fd: Int32,
        payload_len: UInt32,
        gen_or_src_shard: UInt32,
        tag: UInt32,
    ) raises -> OpToken:
        """Submit a cross-shard `IORING_OP_MSG_RING` notification."""
        raise Error("Backend.send_msg not implemented")
