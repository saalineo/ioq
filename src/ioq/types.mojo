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


struct Event(Copyable, Movable):
    """Completion event produced by polling an async I/O Backend."""

    var token: OpToken
    var res: Int32
    var flags: UInt32
    var buf_id: Optional[UInt16]

    def __init__(
        out self,
        token: OpToken,
        res: Int32,
        flags: UInt32 = 0,
        buf_id: Optional[UInt16] = None,
    ):
        self.token = token
        self.res = res
        self.flags = flags
        self.buf_id = buf_id

    def is_err(self) -> Bool:
        return self.res < 0

    def error(self, zero_is_eof: Bool = False) -> IoqError:
        return IoqError.from_cqe_res(self.res, zero_is_eof)

    def bytes_transferred(self) -> Int:
        return Int(self.res) if self.res >= 0 else 0


trait Backend:
    """Async I/O backend interface taking linear ownership of `Lease` on submit."""

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken: ...

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken: ...

    def submit(mut self) raises -> Int: ...

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int: ...
