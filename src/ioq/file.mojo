from src.ioq.errors import IO_ERROR, OK, IoqError
from src.ioq.types import Backend, Event, Lease, OpToken


struct FileIoOutcome(Copyable, Movable):
    """Result of processing a file read/write completion or full transfer."""

    var completed: Bool
    var resubmitted: Bool
    var eof: Bool
    var bytes_transferred: Int
    var total_transferred: Int
    var resubmits: Int
    var error: IoqError

    def __init__(
        out self,
        completed: Bool,
        resubmitted: Bool,
        eof: Bool,
        bytes_transferred: Int,
        total_transferred: Int,
        resubmits: Int,
        error: IoqError,
    ):
        self.completed = completed
        self.resubmitted = resubmitted
        self.eof = eof
        self.bytes_transferred = bytes_transferred
        self.total_transferred = total_transferred
        self.resubmits = resubmits
        self.error = error


struct FileTransfer(Copyable, Movable):
    """Upper file I/O loop state machine handling short reads and short writes.

    Advances `file_offset` (when `seekable=True`) and `buf_offset` on every
    partial completion, resubmitting with the reclaimed `Lease` until the full
    payload is transferred, EOF is reached, or a fatal error occurs.
    """

    var fd: Int32
    var token: Optional[OpToken]
    var completed_token: Optional[OpToken]
    var is_write: Bool
    var seekable: Bool
    var file_offset: UInt64
    var buf_offset: UInt32
    var remaining: UInt32
    var total_transferred: Int
    var resubmits: Int

    def __init__(out self, fd: Int32, seekable: Bool = True):
        self.fd = fd
        self.token = None
        self.completed_token = None
        self.is_write = False
        self.seekable = seekable
        self.file_offset = 0
        self.buf_offset = 0
        self.remaining = 0
        self.total_transferred = 0
        self.resubmits = 0

    def has_in_flight(self) -> Bool:
        return Bool(self.token)

    def _start[
        B: Backend
    ](
        mut self,
        mut backend: B,
        is_write: Bool,
        var lease: Lease,
        length: UInt32,
        file_offset: UInt64,
        buf_offset: UInt32 = 0,
    ) raises -> OpToken:
        if self.has_in_flight():
            backend.release_lease(lease^)
            raise Error("FileTransfer: operation already in flight")
        if not backend.has_capacity():
            backend.release_lease(lease^)
            raise Error("FileTransfer: backend OpTable capacity exhausted")
        if Int(buf_offset) + Int(length) > lease.capacity:
            backend.release_lease(lease^)
            raise Error("FileTransfer: buf_offset + length exceeds lease capacity")

        var tok = (
            backend.write(self.fd, lease^, length, file_offset, buf_offset)
            if is_write
            else backend.read(self.fd, lease^, length, file_offset, buf_offset)
        )
        self.token = tok
        self.completed_token = None
        self.is_write = is_write
        self.file_offset = file_offset
        self.buf_offset = buf_offset
        self.remaining = length
        self.total_transferred = 0
        self.resubmits = 0
        return tok

    def start_write[
        B: Backend
    ](
        mut self,
        mut backend: B,
        var lease: Lease,
        length: UInt32,
        file_offset: UInt64,
        buf_offset: UInt32 = 0,
    ) raises -> OpToken:
        """Start a `write_all` transfer at `file_offset` and `buf_offset`."""
        return self._start(
            backend, True, lease^, length, file_offset, buf_offset
        )

    def start_read[
        B: Backend
    ](
        mut self,
        mut backend: B,
        var lease: Lease,
        length: UInt32,
        file_offset: UInt64,
        buf_offset: UInt32 = 0,
    ) raises -> OpToken:
        """Start a `read_all` transfer at `file_offset` and `buf_offset`."""
        return self._start(
            backend, False, lease^, length, file_offset, buf_offset
        )

    def on_cqe[
        B: Backend
    ](mut self, mut backend: B, ev: Event) raises -> FileIoOutcome:
        """Process a completion `Event` for this transfer.

        On short I/O, reclaims the `Lease` from `backend.take_lease(ev.token)`
        and immediately resubmits with advanced `file_offset` and `buf_offset`.
        On completion, EOF, or error, leaves the `Lease` in `backend`'s
        completed slot (`self.completed_token`) for `take_lease` / `release_lease`.
        """
        if not self.token or ev.token != self.token.unsafe_value():
            raise Error("FileTransfer.on_cqe: unexpected event token")

        if ev.err != 0:
            self.completed_token = ev.token
            self.token = None
            var io_err = IoqError.from_cqe_res(Int32(ev.err), False)
            return FileIoOutcome(
                True,
                False,
                False,
                0,
                self.total_transferred,
                self.resubmits,
                io_err,
            )

        if ev.res <= 0:
            self.completed_token = ev.token
            self.token = None
            var is_eof = not self.is_write
            var err = OK if is_eof else IO_ERROR
            return FileIoOutcome(
                True,
                False,
                is_eof,
                0,
                self.total_transferred,
                self.resubmits,
                err,
            )

        var n = UInt32(ev.res)
        if n > self.remaining:
            n = self.remaining

        self.total_transferred += Int(n)
        if self.seekable:
            self.file_offset += UInt64(n)
        self.buf_offset += n
        self.remaining -= n

        if self.remaining == 0:
            self.completed_token = ev.token
            self.token = None
            return FileIoOutcome(
                True,
                False,
                False,
                Int(n),
                self.total_transferred,
                self.resubmits,
                OK,
            )

        if not backend.has_capacity():
            self.completed_token = ev.token
            self.token = None
            return FileIoOutcome(
                True,
                False,
                False,
                Int(n),
                self.total_transferred,
                self.resubmits,
                IO_ERROR,
            )

        var lease = backend.take_lease(ev.token)
        self.resubmits += 1
        var next_tok: OpToken
        try:
            next_tok = (
                backend.write(
                    self.fd,
                    lease^,
                    self.remaining,
                    self.file_offset,
                    self.buf_offset,
                )
                if self.is_write
                else backend.read(
                    self.fd,
                    lease^,
                    self.remaining,
                    self.file_offset,
                    self.buf_offset,
                )
            )
        except err:
            self.token = None
            raise err^

        self.token = next_tok
        return FileIoOutcome(
            False,
            True,
            False,
            Int(n),
            self.total_transferred,
            self.resubmits,
            OK,
        )

    def take_lease[B: Backend](mut self, mut backend: B) raises -> Lease:
        """Reclaim the `Lease` after `on_cqe` returned `completed=True`."""
        if not self.completed_token:
            raise Error("FileTransfer.take_lease: no completed token")
        var tok = self.completed_token.unsafe_value()
        self.completed_token = None
        return backend.take_lease(tok)


def _drive_transfer[
    B: Backend
](
    mut backend: B,
    mut xfer: FileTransfer,
    mut outcome: FileIoOutcome,
    wait_timeout_ns: UInt64,
) raises -> Lease:
    var events = List[Event]()
    while xfer.has_in_flight():
        events.clear()
        _ = backend.wait(events, wait_timeout_ns, 64)
        for i in range(len(events)):
            var ev = events[i].copy()
            if xfer.token and ev.token == xfer.token.unsafe_value():
                outcome = xfer.on_cqe(backend, ev)
                if outcome.completed:
                    return xfer.take_lease(backend)
    raise Error("FileTransfer exited without completion")


def _check_clean_backend[
    B: Backend
](mut backend: B, var lease: Lease, op_name: String) raises -> Lease:
    if backend.in_flight_count() != 0:
        backend.release_lease(lease^)
        raise Error(
            op_name
            + ": backend has in-flight operations; use FileTransfer inside"
            " Shard"
        )
    if backend.chunks_pending() != 0 or backend.chunks_taken() != 0:
        backend.release_lease(lease^)
        raise Error(
            op_name
            + ": backend has Pending/Taken RecvChunks; use FileTransfer inside"
            " Shard"
        )
    if backend.buffered_events_count() != 0:
        backend.release_lease(lease^)
        raise Error(
            op_name
            + ": backend has buffered unprocessed Events; use FileTransfer"
            " inside Shard"
        )
    return lease^


def write_all[
    B: Backend
](
    mut backend: B,
    fd: Int32,
    var lease: Lease,
    length: UInt32,
    file_offset: UInt64,
    mut outcome: FileIoOutcome,
    buf_offset: UInt32 = 0,
    seekable: Bool = True,
    wait_timeout_ns: UInt64 = UInt64(1_000_000_000),
) raises -> Lease:
    """Drive `FileTransfer.start_write` to completion, handling short writes."""
    var clean_lease = _check_clean_backend(backend, lease^, "write_all")
    var xfer = FileTransfer(fd, seekable=seekable)
    _ = xfer.start_write(
        backend, clean_lease^, length, file_offset, buf_offset
    )
    return _drive_transfer(backend, xfer, outcome, wait_timeout_ns)


def read_all[
    B: Backend
](
    mut backend: B,
    fd: Int32,
    var lease: Lease,
    length: UInt32,
    file_offset: UInt64,
    mut outcome: FileIoOutcome,
    buf_offset: UInt32 = 0,
    seekable: Bool = True,
    wait_timeout_ns: UInt64 = UInt64(1_000_000_000),
) raises -> Lease:
    """Drive `FileTransfer.start_read` to completion or EOF, handling short reads."""
    var clean_lease = _check_clean_backend(backend, lease^, "read_all")
    var xfer = FileTransfer(fd, seekable=seekable)
    _ = xfer.start_read(backend, clean_lease^, length, file_offset, buf_offset)
    return _drive_transfer(backend, xfer, outcome, wait_timeout_ns)
