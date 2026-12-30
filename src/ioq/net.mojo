from src.ioq.errors import NO_BUFS, OK, WOULD_BLOCK, IoqError
from src.ioq.token import TokenCodec
from src.ioq.types import Backend, Event, Lease, OpKind, OpToken, RecvChunk
from src.sys.liburing import shim_tcp_listen_reuseport


struct SendOutcome(Copyable, Movable):
    """Result of processing a `TcpStream` send completion CQE."""

    var completed: Bool
    var resubmitted: Bool
    var bytes_transferred: Int
    var total_sent: Int
    var error: IoqError

    def __init__(
        out self,
        completed: Bool,
        resubmitted: Bool,
        bytes_transferred: Int,
        total_sent: Int,
        error: IoqError,
    ):
        self.completed = completed
        self.resubmitted = resubmitted
        self.bytes_transferred = bytes_transferred
        self.total_sent = total_sent
        self.error = error


struct TcpStream(Copyable, Movable):
    """Application-facing TCP stream with partial-send state machine and recv tracking.

    Holds at most one in-flight `send_token` at a time. Partial writes advance
    `send_offset` / decrement `send_length` and resubmit automatically while
    `backend.has_capacity()` is True, returning the `Lease` once all bytes are
    sent or on fatal error.
    """

    var fd: Int32
    var send_token: Optional[OpToken]
    var send_is_chunk: Bool
    var send_offset: UInt32
    var send_length: UInt32
    var send_total_sent: Int
    var recv_token: Optional[OpToken]
    var recv_active: Bool
    var recv_paused: Bool
    var closed: Bool

    def __init__(out self, fd: Int32):
        self.fd = fd
        self.send_token = None
        self.send_is_chunk = False
        self.send_offset = 0
        self.send_length = 0
        self.send_total_sent = 0
        self.recv_token = None
        self.recv_active = False
        self.recv_paused = False
        self.closed = False

    def has_in_flight_send(self) -> Bool:
        return Bool(self.send_token)

    def start_send[
        B: Backend
    ](
        mut self,
        mut backend: B,
        var lease: Lease,
        length: UInt32,
        offset: UInt32 = 0,
    ) raises -> OpToken:
        """Submit a `SEND` if no send is currently in flight and backend has capacity."""
        if self.closed:
            backend.release_lease(lease^)
            raise Error("TcpStream.start_send: stream is closed")
        if self.has_in_flight_send():
            backend.release_lease(lease^)
            raise Error("TcpStream.start_send: send already in flight")
        if not backend.has_capacity():
            backend.release_lease(lease^)
            raise Error("TcpStream.start_send: backend OpTable capacity exhausted")

        var tok = backend.send(self.fd, lease^, length, offset)
        self.send_token = tok
        self.send_is_chunk = False
        self.send_offset = offset
        self.send_length = length
        self.send_total_sent = 0
        return tok

    def start_send_chunk[
        B: Backend
    ](
        mut self,
        mut backend: B,
        var chunk: RecvChunk,
        length: UInt32,
        offset: UInt32 = 0,
    ) raises -> OpToken:
        """Submit a `SEND` directly from a `RecvChunk` if no send is in flight."""
        if self.closed:
            backend.return_chunk(chunk^)
            raise Error("TcpStream.start_send_chunk: stream is closed")
        if self.has_in_flight_send():
            backend.return_chunk(chunk^)
            raise Error("TcpStream.start_send_chunk: send already in flight")
        if not backend.has_capacity():
            backend.return_chunk(chunk^)
            raise Error(
                "TcpStream.start_send_chunk: backend OpTable capacity exhausted"
            )

        var tok = backend.send_chunk(self.fd, chunk^, length, offset)
        self.send_token = tok
        self.send_is_chunk = True
        self.send_offset = offset
        self.send_length = length
        self.send_total_sent = 0
        return tok

    def on_send_completion[
        B: Backend
    ](mut self, mut backend: B, event: Event) raises -> SendOutcome:
        """Handle a final `SEND` CQE: resubmit partial writes or release `Lease`/`RecvChunk`."""
        self.send_token = None
        var is_chunk = self.send_is_chunk

        var err = event.error()
        if err != OK:
            var sent = self.send_total_sent
            self.send_offset = 0
            self.send_length = 0
            self.send_total_sent = 0
            self.send_is_chunk = False
            if is_chunk:
                var chunk = backend.take_sent_chunk(event.token)
                backend.return_chunk(chunk^)
            else:
                var lease = backend.take_lease(event.token)
                backend.release_lease(lease^)
            return SendOutcome(True, False, 0, sent, err)

        var n = event.bytes_transferred()
        self.send_total_sent += n

        if UInt32(n) < self.send_length:
            self.send_offset += UInt32(n)
            self.send_length -= UInt32(n)
            if backend.has_capacity():
                var next_tok: OpToken
                if is_chunk:
                    var chunk = backend.take_sent_chunk(event.token)
                    next_tok = backend.send_chunk(
                        self.fd, chunk^, self.send_length, self.send_offset
                    )
                else:
                    var lease = backend.take_lease(event.token)
                    next_tok = backend.send(
                        self.fd, lease^, self.send_length, self.send_offset
                    )
                self.send_token = next_tok
                return SendOutcome(False, True, n, self.send_total_sent, OK)

            # Overload backpressure: cannot resubmit without op capacity.
            var total = self.send_total_sent
            self.send_offset = 0
            self.send_length = 0
            self.send_total_sent = 0
            self.send_is_chunk = False
            if is_chunk:
                var chunk = backend.take_sent_chunk(event.token)
                backend.return_chunk(chunk^)
            else:
                var lease = backend.take_lease(event.token)
                backend.release_lease(lease^)
            return SendOutcome(True, False, n, total, WOULD_BLOCK)

        var total = self.send_total_sent
        self.send_offset = 0
        self.send_length = 0
        self.send_total_sent = 0
        self.send_is_chunk = False
        if is_chunk:
            var chunk = backend.take_sent_chunk(event.token)
            backend.return_chunk(chunk^)
        else:
            var lease = backend.take_lease(event.token)
            backend.release_lease(lease^)
        return SendOutcome(True, False, n, total, OK)

    def start_recv[
        B: Backend
    ](mut self, mut backend: B) raises -> Bool:
        """Arm multishot `receive_stream` if `backend.has_capacity()`; otherwise pause."""
        if self.closed or self.recv_active:
            return False
        if not backend.has_capacity():
            self.recv_paused = True
            return False
        var tok = backend.receive_stream(self.fd)
        self.recv_token = tok
        self.recv_active = True
        self.recv_paused = False
        return True

    def on_recv_event(mut self, event: Event) -> Bool:
        """Update recv state on a `RECV_MULTISHOT` event; return True if paused on `NO_BUFS`."""
        if not event.final:
            return False
        self.recv_active = False
        self.recv_token = None
        if event.error() == NO_BUFS:
            self.recv_paused = True
            return True
        self.recv_paused = False
        return False


struct TcpListener(Copyable, Movable):
    """Application-facing TCP listener with overload backpressure."""

    var fd: Int32
    var accept_token: Optional[OpToken]
    var accept_paused: Bool
    var closed: Bool

    def __init__(out self, fd: Int32):
        self.fd = fd
        self.accept_token = None
        self.accept_paused = False
        self.closed = False

    @staticmethod
    def listen_reuseport(
        ip: String,
        port: UInt16,
        mut out_port: Int32,
        backlog: Int32 = 128,
    ) raises -> TcpListener:
        """Bind a non-blocking TCP listener with `SO_REUSEADDR` and `SO_REUSEPORT`."""
        var fd = shim_tcp_listen_reuseport(ip, port, backlog, out_port)
        if fd < 0:
            raise Error(
                "TcpListener.listen_reuseport failed with errno " + String(fd)
            )
        return TcpListener(fd)

    def is_accepting(self) -> Bool:
        return Bool(self.accept_token)

    def start_accept[
        B: Backend
    ](mut self, mut backend: B) raises -> Bool:
        """Arm multishot `accept` if `backend.has_capacity()`; pause on overload."""
        if self.closed or self.is_accepting():
            return False
        if not backend.has_capacity():
            self.accept_paused = True
            return False
        var tok = backend.accept(self.fd)
        self.accept_token = tok
        self.accept_paused = False
        return True

    def on_accept_event(mut self, event: Event) -> Optional[TcpStream]:
        """Consume an `ACCEPT` completion, returning a new `TcpStream` if `res >= 0`."""
        if event.final:
            self.accept_token = None
        if not event.is_err() and event.res >= 0:
            return TcpStream(event.res)
        if event.final:
            self.accept_paused = True
        return None

    def resume_if_ready[
        B: Backend
    ](mut self, mut backend: B) raises -> Bool:
        """Re-arm multishot `accept` when paused and backend capacity is available."""
        if self.closed or not self.accept_paused or self.is_accepting():
            return False
        return self.start_accept(backend)


struct StreamDispatcher(Movable):
    """Coordinates `TcpListener`s, `TcpStream`s, `ENOBUFS` re-arming, and overload backpressure."""

    var listeners: List[TcpListener]
    var streams: List[TcpStream]
    var _free_streams: List[Int]
    var _token_to_stream: List[Int]
    var _token_to_gen: List[UInt32]
    var paused_recv: List[Int32]
    var paused_accept: List[Int32]
    var last_send_outcome: Optional[SendOutcome]

    def __init__(out self):
        self.listeners = List[TcpListener]()
        self.streams = List[TcpStream]()
        self._free_streams = List[Int]()
        self._token_to_stream = List[Int]()
        self._token_to_gen = List[UInt32]()
        self.paused_recv = List[Int32]()
        self.paused_accept = List[Int32]()
        self.last_send_outcome = None

    def _bind_token(mut self, token: OpToken, stream_idx: Int):
        var idx = Int(TokenCodec.decode_index(token.raw))
        var gen = TokenCodec.decode_generation(token.raw)
        while len(self._token_to_stream) <= idx:
            self._token_to_stream.append(-1)
            self._token_to_gen.append(0)
        self._token_to_stream[idx] = stream_idx
        self._token_to_gen[idx] = gen

    def _unbind_token(mut self, token: OpToken):
        var idx = Int(TokenCodec.decode_index(token.raw))
        if idx >= 0 and idx < len(self._token_to_stream):
            if self._token_to_gen[idx] == TokenCodec.decode_generation(token.raw):
                self._token_to_stream[idx] = -1

    def _lookup_stream(self, token: OpToken) -> Int:
        var idx = Int(TokenCodec.decode_index(token.raw))
        if idx < 0 or idx >= len(self._token_to_stream):
            return -1
        var s_idx = self._token_to_stream[idx]
        if s_idx < 0 or s_idx >= len(self.streams):
            return -1
        if self._token_to_gen[idx] != TokenCodec.decode_generation(token.raw):
            return -1
        return s_idx

    def active_stream_count(self) -> Int:
        return len(self.streams) - len(self._free_streams)

    def add_listener(mut self, fd: Int32) -> Int:
        self.listeners.append(TcpListener(fd))
        return len(self.listeners) - 1

    def _alloc_stream(mut self, var stream: TcpStream) -> Int:
        if len(self._free_streams) > 0:
            var idx = self._free_streams.pop()
            self.streams[idx] = stream^
            return idx
        self.streams.append(stream^)
        return len(self.streams) - 1

    def add_stream(mut self, fd: Int32) -> Int:
        return self._alloc_stream(TcpStream(fd))

    def release_stream(mut self, stream_idx: Int):
        """Mark stream closed, unbind any tokens, and return its slot to the free list."""
        if stream_idx < 0 or stream_idx >= len(self.streams):
            return
        if self.streams[stream_idx].recv_token:
            var rtok = self.streams[stream_idx].recv_token.unsafe_value()
            self._unbind_token(rtok)
            self.streams[stream_idx].recv_token = None
        if self.streams[stream_idx].send_token:
            var stok = self.streams[stream_idx].send_token.unsafe_value()
            self._unbind_token(stok)
            self.streams[stream_idx].send_token = None
        self.streams[stream_idx].recv_active = False
        self.streams[stream_idx].recv_paused = False
        self.streams[stream_idx].closed = True
        self._free_streams.append(stream_idx)

    def find_listener_by_token(self, token: OpToken) -> Int:
        for i in range(len(self.listeners)):
            if self.listeners[i].accept_token and (
                self.listeners[i].accept_token.unsafe_value() == token
            ):
                return i
        return -1

    def find_stream_by_fd(self, fd: Int32) -> Int:
        for i in range(len(self.streams)):
            if not self.streams[i].closed and self.streams[i].fd == fd:
                return i
        return -1

    def find_stream_by_send_token(self, token: OpToken) -> Int:
        var s_idx = self._lookup_stream(token)
        if s_idx >= 0 and self.streams[s_idx].send_token and (
            self.streams[s_idx].send_token.unsafe_value() == token
        ):
            return s_idx
        for i in range(len(self.streams)):
            if self.streams[i].send_token and (
                self.streams[i].send_token.unsafe_value() == token
            ):
                return i
        return -1

    def find_stream_by_recv_token(self, token: OpToken) -> Int:
        var s_idx = self._lookup_stream(token)
        if s_idx >= 0 and self.streams[s_idx].recv_token and (
            self.streams[s_idx].recv_token.unsafe_value() == token
        ):
            return s_idx
        for i in range(len(self.streams)):
            if self.streams[i].recv_token and (
                self.streams[i].recv_token.unsafe_value() == token
            ):
                return i
        return -1

    @staticmethod
    def _enqueue_unique(mut target: List[Int32], fd: Int32):
        for i in range(len(target)):
            if target[i] == fd:
                return
        target.append(fd)

    def paused_recv_count(self) -> Int:
        return len(self.paused_recv)

    def paused_accept_count(self) -> Int:
        return len(self.paused_accept)

    def start_accept[
        B: Backend
    ](mut self, listener_idx: Int, mut backend: B) raises -> Bool:
        if listener_idx < 0 or listener_idx >= len(self.listeners):
            raise Error("StreamDispatcher.start_accept: invalid listener_idx")
        var started = self.listeners[listener_idx].start_accept(backend)
        if not started and self.listeners[listener_idx].accept_paused:
            Self._enqueue_unique(
                self.paused_accept, self.listeners[listener_idx].fd
            )
        return started

    def start_recv[
        B: Backend
    ](mut self, stream_idx: Int, mut backend: B) raises -> Bool:
        if stream_idx < 0 or stream_idx >= len(self.streams):
            raise Error("StreamDispatcher.start_recv: invalid stream_idx")
        var started = self.streams[stream_idx].start_recv(backend)
        if started and self.streams[stream_idx].recv_token:
            var tok = self.streams[stream_idx].recv_token.unsafe_value()
            self._bind_token(tok, stream_idx)
        elif not started and self.streams[stream_idx].recv_paused:
            Self._enqueue_unique(self.paused_recv, self.streams[stream_idx].fd)
        return started

    def send[
        B: Backend
    ](
        mut self,
        stream_idx: Int,
        mut backend: B,
        var lease: Lease,
        length: UInt32,
        offset: UInt32 = 0,
    ) raises -> OpToken:
        if stream_idx < 0 or stream_idx >= len(self.streams):
            backend.release_lease(lease^)
            raise Error("StreamDispatcher.send: invalid stream_idx")
        var tok = self.streams[stream_idx].start_send(
            backend, lease^, length, offset
        )
        self._bind_token(tok, stream_idx)
        return tok

    def send_chunk[
        B: Backend
    ](
        mut self,
        stream_idx: Int,
        mut backend: B,
        var chunk: RecvChunk,
        length: UInt32,
        offset: UInt32 = 0,
    ) raises -> OpToken:
        if stream_idx < 0 or stream_idx >= len(self.streams):
            backend.return_chunk(chunk^)
            raise Error("StreamDispatcher.send_chunk: invalid stream_idx")
        var tok = self.streams[stream_idx].start_send_chunk(
            backend, chunk^, length, offset
        )
        self._bind_token(tok, stream_idx)
        return tok

    def on_event[
        B: Backend
    ](mut self, mut backend: B, event: Event) raises -> Optional[Int]:
        """Route a completion `Event` to its `TcpListener` or `TcpStream`.

        Returns the new `stream_idx` if an `ACCEPT` produced a `TcpStream`.
        """
        if event.op_kind == OpKind.ACCEPT:
            var l_idx = self.find_listener_by_token(event.token)
            if l_idx < 0:
                return None
            var accepted = self.listeners[l_idx].on_accept_event(event)
            if self.listeners[l_idx].accept_paused:
                Self._enqueue_unique(
                    self.paused_accept, self.listeners[l_idx].fd
                )
            if accepted:
                return self._alloc_stream(accepted.take())
            return None

        if event.op_kind == OpKind.RECV_MULTISHOT:
            var s_idx = self.find_stream_by_recv_token(event.token)
            if s_idx < 0:
                return None
            if self.streams[s_idx].on_recv_event(event):
                Self._enqueue_unique(self.paused_recv, self.streams[s_idx].fd)
            if event.final:
                self._unbind_token(event.token)
            return None

        if event.op_kind == OpKind.SEND or event.op_kind == OpKind.SEND_ZC:
            if not event.final:
                return None
            var s_idx = self.find_stream_by_send_token(event.token)
            if s_idx < 0:
                return None
            self._unbind_token(event.token)
            var outcome = self.streams[s_idx].on_send_completion(
                backend, event
            )
            if outcome.resubmitted and self.streams[s_idx].send_token:
                var next_tok = self.streams[s_idx].send_token.unsafe_value()
                self._bind_token(next_tok, s_idx)
            self.last_send_outcome = outcome^
            return None

        return None

    def rearm_paused[B: Backend](mut self, mut backend: B) raises -> Int:
        """Re-arm paused `receive_stream` and `accept` operations while backend has capacity."""
        if len(self.paused_recv) == 0 and len(self.paused_accept) == 0:
            return 0
        var rearmed = 0

        if len(self.paused_recv) > 0:
            var remaining_recv = List[Int32]()
            for i in range(len(self.paused_recv)):
                var fd = self.paused_recv[i]
                var s_idx = self.find_stream_by_fd(fd)
                if s_idx < 0 or self.streams[s_idx].closed:
                    continue
                if backend.has_capacity():
                    if self.streams[s_idx].start_recv(backend):
                        if self.streams[s_idx].recv_token:
                            var tok = self.streams[s_idx].recv_token.unsafe_value()
                            self._bind_token(tok, s_idx)
                        rearmed += 1
                    elif self.streams[s_idx].recv_paused:
                        remaining_recv.append(fd)
                else:
                    remaining_recv.append(fd)
            self.paused_recv = remaining_recv^

        if len(self.paused_accept) > 0:
            var remaining_accept = List[Int32]()
            for i in range(len(self.paused_accept)):
                var fd = self.paused_accept[i]
                var l_idx = -1
                for j in range(len(self.listeners)):
                    if self.listeners[j].fd == fd:
                        l_idx = j
                        break
                if l_idx < 0 or self.listeners[l_idx].closed:
                    continue
                if backend.has_capacity():
                    if self.listeners[l_idx].resume_if_ready(backend):
                        rearmed += 1
                    elif self.listeners[l_idx].accept_paused:
                        remaining_accept.append(fd)
                else:
                    remaining_accept.append(fd)
            self.paused_accept = remaining_accept^

        return rearmed

    def return_chunk[
        B: Backend
    ](mut self, mut backend: B, var chunk: RecvChunk) raises -> Int:
        """Return a consumed `RecvChunk` and re-arm any `ENOBUFS`-paused streams."""
        backend.return_chunk(chunk^)
        return self.rearm_paused(backend)
