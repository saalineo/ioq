from std.ffi import c_size_t, external_call
from std.memory import OpaquePointer, Pointer
from std.os import abort
from src.ioq.errors import CANCELLED, NO_BUFS, OK
from src.ioq.net import StreamDispatcher
from src.ioq.op_table import F_BUFFER
from src.ioq.token import TokenCodec
from src.ioq.types import Event, Lease, OpKind, OpToken, RecvChunk
from src.ioq.uring_backend import UringBackend
from src.sys.liburing import (
    shim_close_fd,
    shim_count_open_fds,
    shim_install_sigint_handler,
    shim_reset_sigint,
    shim_sigint_received,
    shim_tcp_listen,
)


struct EchoConn(Copyable, Movable):
    """Per-connection state for `EchoServer`."""

    var outbox: List[UInt8]
    var outbox_offset: Int
    var eof_received: Bool
    var error_seen: Bool
    var closing: Bool
    var closed: Bool
    var in_dirty: Bool
    var close_token: Optional[OpToken]
    var last_progress_ns: UInt64

    def __init__(out self):
        self.outbox = List[UInt8]()
        self.outbox_offset = 0
        self.eof_received = False
        self.error_seen = False
        self.closing = False
        self.closed = False
        self.in_dirty = False
        self.close_token = None
        self.last_progress_ns = 0

    def reset(mut self):
        self.outbox.clear()
        self.outbox_offset = 0
        self.eof_received = False
        self.error_seen = False
        self.closing = False
        self.closed = False
        self.in_dirty = False
        self.close_token = None
        self.last_progress_ns = 0

    def remaining(self) -> Int:
        return len(self.outbox) - self.outbox_offset

    def clear_outbox(mut self):
        self.outbox.clear()
        self.outbox_offset = 0


struct EchoServer(Movable):
    """Single-shard `io_uring` TCP echo server built on `UringBackend` + `StreamDispatcher`."""

    var backend: UringBackend
    var disp: StreamDispatcher
    var conns: List[EchoConn]
    var _events: List[Event]
    var _dirty_conns: List[Int]
    var _close_to_stream: List[Int]
    var _close_to_gen: List[UInt32]
    var listener_fd: Int32
    var listener_idx: Int
    var port: Int32
    var total_accepted: Int
    var total_bytes_echoed: Int
    var total_send_errors: Int
    var total_cancelled: Int
    var total_closed: Int
    var total_send_timeouts: Int
    var total_enobufs: Int
    var send_timeout_ns: UInt64
    var debug_checks: Bool
    var _baseline_fd_count: Int32
    var _min_free_chunks: Int

    def __init__(
        out self,
        ip: String = "127.0.0.1",
        port: UInt16 = 0,
        backlog: Int32 = 256,
        sq_entries: UInt32 = 512,
        op_capacity: Int = 512,
        num_leases: Int = 128,
        lease_size: Int = 4096,
        num_recv_chunks: Int = 512,
        recv_chunk_size: Int = 4096,
        send_timeout_ns: UInt64 = 0,
        debug_checks: Bool = False,
        existing_listener_fd: Int32 = -1,
        existing_port: Int32 = 0,
    ) raises:
        var bound_port: Int32 = existing_port
        var lfd = existing_listener_fd
        if lfd < 0:
            lfd = shim_tcp_listen(ip, port, backlog, bound_port)
            if lfd < 0:
                raise Error(
                    "EchoServer: ioq_tcp_listen failed with errno " + String(lfd)
                )

        var backend: UringBackend
        try:
            backend = UringBackend(
                sq_entries=sq_entries,
                op_capacity=op_capacity,
                num_leases=num_leases,
                lease_size=lease_size,
                num_recv_chunks=num_recv_chunks,
                recv_chunk_size=recv_chunk_size,
            )
        except err:
            if existing_listener_fd < 0:
                _ = shim_close_fd(lfd)
            raise err^

        backend.track_fd(lfd)
        var disp = StreamDispatcher()
        var l_idx = disp.add_listener(lfd)
        _ = disp.start_accept(l_idx, backend)

        self.backend = backend^
        self.disp = disp^
        self.conns = List[EchoConn]()
        self._events = List[Event](capacity=256)
        self._dirty_conns = List[Int]()
        self._close_to_stream = List[Int]()
        self._close_to_gen = List[UInt32]()
        self.listener_fd = lfd
        self.listener_idx = l_idx
        self.port = bound_port
        self.total_accepted = 0
        self.total_bytes_echoed = 0
        self.total_send_errors = 0
        self.total_cancelled = 0
        self.total_closed = 0
        self.total_send_timeouts = 0
        self.total_enobufs = 0
        self.send_timeout_ns = send_timeout_ns
        self.debug_checks = debug_checks
        self._baseline_fd_count = shim_count_open_fds()
        self._min_free_chunks = num_recv_chunks // 4

    def active_connections(self) -> Int:
        var count = 0
        for i in range(len(self.conns)):
            if not self.conns[i].closed:
                count += 1
        return count

    def cancel_recv(mut self, stream_idx: Int) raises -> Bool:
        """Initiate server-side `IORING_OP_ASYNC_CANCEL` on an active stream's recv."""
        if stream_idx < 0 or stream_idx >= len(self.disp.streams):
            return False
        if not self.disp.streams[stream_idx].recv_token:
            return False
        var tok = self.disp.streams[stream_idx].recv_token.unsafe_value()
        return self.backend.cancel(tok)

    def _copy_to_lease(
        mut self,
        mut lease: Lease,
        src_ptr: Pointer[UInt8, ImmAnyOrigin],
        count: Int,
    ):
        if count <= 0:
            return
        var dst = self.backend.lease_bytes(lease)
        _ = external_call["memcpy", OpaquePointer[MutAnyOrigin]](
            OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(dst.unsafe_ptr())),
            OpaquePointer[ImmAnyOrigin](unsafe_from_address=Int(src_ptr)),
            c_size_t(count),
        )

    def _mark_dirty(mut self, stream_idx: Int):
        if not self.conns[stream_idx].in_dirty:
            self.conns[stream_idx].in_dirty = True
            self._dirty_conns.append(stream_idx)

    def _bind_close_token(mut self, token: OpToken, stream_idx: Int):
        var idx = Int(TokenCodec.decode_index(token.raw))
        var gen = TokenCodec.decode_generation(token.raw)
        while len(self._close_to_stream) <= idx:
            self._close_to_stream.append(-1)
            self._close_to_gen.append(0)
        self._close_to_stream[idx] = stream_idx
        self._close_to_gen[idx] = gen

    def _append_outbox(
        mut self,
        stream_idx: Int,
        src_ptr: Pointer[UInt8, ImmAnyOrigin],
        offset: Int,
        count: Int,
    ):
        if count <= 0:
            return
        var old_len = len(self.conns[stream_idx].outbox)
        self.conns[stream_idx].outbox.resize(old_len + count, UInt8(0))
        var dst_ptr = self.conns[stream_idx].outbox.unsafe_ptr().unsafe_offset(old_len)
        _ = external_call["memcpy", OpaquePointer[MutAnyOrigin]](
            OpaquePointer[MutAnyOrigin](unsafe_from_address=Int(dst_ptr)),
            OpaquePointer[ImmAnyOrigin](
                unsafe_from_address=Int(src_ptr.unsafe_offset(offset))
            ),
            c_size_t(count),
        )
        self._mark_dirty(stream_idx)

    def _handle_recv_chunk(
        mut self,
        stream_idx: Int,
        var chunk: RecvChunk,
    ) raises:
        var src = self.backend.chunk_bytes_raw(chunk)
        var n = len(src)
        if n <= 0 or self.conns[stream_idx].error_seen or self.conns[stream_idx].closing:
            _ = self.disp.return_chunk(self.backend, chunk^)
            return

        if (
            not self.disp.streams[stream_idx].has_in_flight_send()
            and self.conns[stream_idx].remaining() == 0
            and self.backend.has_capacity()
        ):
            if self.backend.available_recv_chunks() > self._min_free_chunks:
                var off = UInt32(chunk.offset)
                _ = self.disp.send_chunk(
                    stream_idx, self.backend, chunk^, UInt32(n), off
                )
                _ = self.disp.rearm_paused(self.backend)
                return
            if self.backend.available_leases() > 0:
                var lease: Lease
                try:
                    lease = self.backend.acquire_lease_or_raise()
                except err:
                    self.backend.return_chunk(chunk^)
                    raise err^
                var send_len = n if n <= lease.capacity else lease.capacity
                self._copy_to_lease(
                    lease,
                    src.unsafe_ptr().unsafe_origin_cast[ImmAnyOrigin](),
                    send_len,
                )
                if n > send_len:
                    self._append_outbox(
                        stream_idx,
                        src.unsafe_ptr().unsafe_origin_cast[ImmAnyOrigin](),
                        send_len,
                        n - send_len,
                    )
                self.backend.return_chunk(chunk^)
                _ = self.disp.send(
                    stream_idx, self.backend, lease^, UInt32(send_len)
                )
                _ = self.disp.rearm_paused(self.backend)
                return

        self._append_outbox(
            stream_idx,
            src.unsafe_ptr().unsafe_origin_cast[ImmAnyOrigin](),
            0,
            n,
        )
        _ = self.disp.return_chunk(self.backend, chunk^)

    def _flush_outbox(mut self, stream_idx: Int) raises:
        if (
            self.conns[stream_idx].closed
            or self.conns[stream_idx].closing
            or self.conns[stream_idx].error_seen
        ):
            return
        if self.disp.streams[stream_idx].has_in_flight_send():
            return
        var rem = self.conns[stream_idx].remaining()
        if rem <= 0:
            self.conns[stream_idx].clear_outbox()
            return
        if not self.backend.has_capacity() or self.backend.available_leases() <= 0:
            self._mark_dirty(stream_idx)
            return
        var lease = self.backend.acquire_lease_or_raise()
        var send_len = rem if rem <= lease.capacity else lease.capacity
        var off = self.conns[stream_idx].outbox_offset
        var src_ptr = (
            self.conns[stream_idx]
            .outbox.unsafe_ptr()
            .unsafe_offset(off)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )
        self._copy_to_lease(lease, src_ptr, send_len)
        self.conns[stream_idx].outbox_offset += send_len
        if self.conns[stream_idx].remaining() == 0:
            self.conns[stream_idx].clear_outbox()
        else:
            self._mark_dirty(stream_idx)
        _ = self.disp.send(
            stream_idx, self.backend, lease^, UInt32(send_len)
        )

    def _maybe_finish_stream(mut self, stream_idx: Int) raises:
        if self.conns[stream_idx].closed or self.conns[stream_idx].closing:
            return
        if (
            not self.conns[stream_idx].eof_received
            and not self.conns[stream_idx].error_seen
        ):
            return
        if self.disp.streams[stream_idx].has_in_flight_send():
            return
        if (
            not self.conns[stream_idx].error_seen
            and self.conns[stream_idx].remaining() > 0
        ):
            return
        if self.disp.streams[stream_idx].recv_active:
            if (
                self.disp.streams[stream_idx].recv_token
                and self.backend.has_capacity()
            ):
                _ = self.backend.cancel(
                    self.disp.streams[stream_idx].recv_token.unsafe_value()
                )
            else:
                self._mark_dirty(stream_idx)
            return
        if self.backend.has_capacity():
            var tok = self.backend.close(self.disp.streams[stream_idx].fd)
            self.conns[stream_idx].close_token = tok
            self._bind_close_token(tok, stream_idx)
            self.conns[stream_idx].closing = True
            self.disp.streams[stream_idx].closed = True
        else:
            self._mark_dirty(stream_idx)

    def _find_stream_by_close_token(self, token: OpToken) -> Int:
        var idx = Int(TokenCodec.decode_index(token.raw))
        if idx < 0 or idx >= len(self._close_to_stream):
            return -1
        if self._close_to_gen[idx] != TokenCodec.decode_generation(token.raw):
            return -1
        var s_idx = self._close_to_stream[idx]
        if s_idx >= 0 and s_idx < len(self.conns) and self.conns[s_idx].close_token:
            if self.conns[s_idx].close_token.unsafe_value() == token:
                return s_idx
        return -1

    def debug_assert_invariants(mut self):
        """Assert zero leaked Leases, RecvChunks, OpTable slots, and FDs."""
        if self.backend.is_shutting_down():
            return

        var expected_lease_sends = 0
        var expected_chunk_sends = 0
        var expected_ops = (
            1 if self.disp.listeners[self.listener_idx].is_accepting() else 0
        )
        var active_conns = 0

        for i in range(len(self.conns)):
            if not self.conns[i].closed:
                active_conns += 1
                if self.disp.streams[i].recv_active:
                    expected_ops += 1
                if self.disp.streams[i].has_in_flight_send():
                    expected_ops += 1
                    if self.disp.streams[i].send_is_chunk:
                        expected_chunk_sends += 1
                    else:
                        expected_lease_sends += 1
                if self.conns[i].closing and Bool(self.conns[i].close_token):
                    expected_ops += 1

        var leases_in_use = self.backend.leases_in_use()
        var op_leases = self.backend.op_leases_held()
        if leases_in_use != expected_lease_sends or leases_in_use != op_leases:
            abort(
                "EchoServer Lease leak: leases_in_use="
                + String(leases_in_use)
                + " op_leases="
                + String(op_leases)
                + " expected="
                + String(expected_lease_sends)
            )

        var chunks_taken = self.backend.chunks_taken()
        var op_chunks = self.backend.op_chunks_held()
        if chunks_taken != expected_chunk_sends or chunks_taken != op_chunks:
            abort(
                "EchoServer RecvChunk leak: chunks_taken="
                + String(chunks_taken)
                + " op_chunks="
                + String(op_chunks)
                + " expected="
                + String(expected_chunk_sends)
            )

        var total_chunks = (
            self.backend.available_recv_chunks()
            + self.backend.chunks_pending()
            + chunks_taken
        )
        if total_chunks != self.backend.recv_chunk_capacity():
            abort(
                "EchoServer RecvChunk accounting mismatch: total="
                + String(total_chunks)
                + " cap="
                + String(self.backend.recv_chunk_capacity())
            )

        var op_active = self.backend.op_active_count()
        var op_completed = self.backend.op_completed_count()
        if op_active != expected_ops or op_completed != 0:
            abort(
                "EchoServer OpTable leak: active="
                + String(op_active)
                + " expected="
                + String(expected_ops)
                + " completed="
                + String(op_completed)
            )

        if self._baseline_fd_count >= 0:
            var open_fds = shim_count_open_fds()
            if open_fds >= 0:
                if open_fds > self._baseline_fd_count + Int32(active_conns):
                    abort(
                        "EchoServer FD leak: open_fds="
                        + String(open_fds)
                        + " baseline="
                        + String(self._baseline_fd_count)
                        + " active_conns="
                        + String(active_conns)
                    )
                if active_conns == 0 and open_fds != self._baseline_fd_count:
                    abort(
                        "EchoServer FD leak at idle: open_fds="
                        + String(open_fds)
                        + " baseline="
                        + String(self._baseline_fd_count)
                    )

    def step(mut self, timeout_ns: UInt64 = UInt64(10_000_000)) raises -> Int:
        """Run one `wait()` + event dispatch + flush cycle; returns events processed."""
        self._events.clear()
        var n = self.backend.wait(self._events, timeout_ns, 1024)
        var now = self.backend.now_ns()

        for i in range(len(self._events)):
            var ev = self._events[i].copy()
            if ev.op_kind == OpKind.ACCEPT:
                var s_idx_opt = self.disp.on_event(self.backend, ev)
                if s_idx_opt:
                    var s_idx = s_idx_opt.unsafe_value()
                    if s_idx < len(self.conns):
                        self.conns[s_idx].reset()
                    else:
                        while len(self.conns) <= s_idx:
                            self.conns.append(EchoConn())
                    self.conns[s_idx].last_progress_ns = now
                    self.total_accepted += 1
                    _ = self.disp.start_recv(s_idx, self.backend)
                elif (
                    self.disp.listeners[self.listener_idx].accept_paused
                    and self.backend.has_capacity()
                ):
                    _ = self.disp.rearm_paused(self.backend)
            elif ev.op_kind == OpKind.RECV_MULTISHOT:
                var s_idx = self.disp.find_stream_by_recv_token(ev.token)
                if s_idx < 0:
                    continue
                if (ev.flags & F_BUFFER) != 0 and ev.res > 0:
                    if (
                        not self.disp.streams[s_idx].has_in_flight_send()
                        and self.conns[s_idx].remaining() == 0
                    ):
                        self.conns[s_idx].last_progress_ns = now
                    var chunk = self.backend.take_chunk(ev)
                    self._handle_recv_chunk(s_idx, chunk^)
                _ = self.disp.on_event(self.backend, ev)
                if ev.final:
                    var err = ev.error()
                    if err == NO_BUFS:
                        self.total_enobufs += 1
                        if (
                            self.conns[s_idx].error_seen
                            or self.conns[s_idx].closing
                        ):
                            self.disp.streams[s_idx].recv_paused = False
                            self._maybe_finish_stream(s_idx)
                        continue
                    if err == CANCELLED:
                        self.total_cancelled += 1
                    elif ev.res < 0:
                        self.conns[s_idx].error_seen = True
                    self.conns[s_idx].eof_received = True
                    self._maybe_finish_stream(s_idx)
            elif ev.op_kind == OpKind.SEND or ev.op_kind == OpKind.SEND_ZC:
                if not ev.final:
                    continue
                var s_idx = self.disp.find_stream_by_send_token(ev.token)
                _ = self.disp.on_event(self.backend, ev)
                if s_idx >= 0 and self.disp.last_send_outcome:
                    var outcome = self.disp.last_send_outcome.unsafe_value().copy()
                    if outcome.bytes_transferred > 0:
                        self.conns[s_idx].last_progress_ns = now
                    if outcome.completed:
                        if outcome.error != OK:
                            self.total_send_errors += 1
                            self.conns[s_idx].clear_outbox()
                            self.conns[s_idx].error_seen = True
                            self._maybe_finish_stream(s_idx)
                        else:
                            self.total_bytes_echoed += outcome.total_sent
                            self._flush_outbox(s_idx)
                            self._maybe_finish_stream(s_idx)
            elif ev.op_kind == OpKind.CLOSE:
                var s_idx = self._find_stream_by_close_token(ev.token)
                if s_idx >= 0:
                    var c_idx = Int(TokenCodec.decode_index(ev.token.raw))
                    if c_idx >= 0 and c_idx < len(self._close_to_stream):
                        self._close_to_stream[c_idx] = -1
                    self.conns[s_idx].close_token = None
                    self.conns[s_idx].closing = False
                    self.conns[s_idx].closed = True
                    self.conns[s_idx].clear_outbox()
                    self.disp.release_stream(s_idx)
                    self.total_closed += 1

        _ = self.disp.rearm_paused(self.backend)
        var n_dirty = len(self._dirty_conns)
        if n_dirty > 0:
            for idx in range(n_dirty):
                var s_idx = self._dirty_conns[idx]
                self.conns[s_idx].in_dirty = False
                if not self.conns[s_idx].closed and not self.conns[s_idx].closing:
                    if self.conns[s_idx].remaining() > 0:
                        self._flush_outbox(s_idx)
                    self._maybe_finish_stream(s_idx)
            if len(self._dirty_conns) == n_dirty:
                self._dirty_conns.clear()
            else:
                var rem = len(self._dirty_conns) - n_dirty
                for j in range(rem):
                    self._dirty_conns[j] = self._dirty_conns[n_dirty + j]
                self._dirty_conns.resize(rem, 0)

        if self.send_timeout_ns > 0:
            var check_now = self.backend.now_ns()
            for s_idx in range(len(self.conns)):
                if (
                    not self.conns[s_idx].closed
                    and not self.conns[s_idx].closing
                    and not self.conns[s_idx].error_seen
                    and (
                        self.disp.streams[s_idx].has_in_flight_send()
                        or self.conns[s_idx].remaining() > 0
                    )
                    and check_now >= self.conns[s_idx].last_progress_ns
                    and (check_now - self.conns[s_idx].last_progress_ns)
                    >= self.send_timeout_ns
                ):
                    if self.disp.streams[s_idx].send_token:
                        if self.backend.has_capacity():
                            self.total_send_timeouts += 1
                            self.conns[s_idx].error_seen = True
                            self.conns[s_idx].clear_outbox()
                            _ = self.backend.cancel(
                                self.disp.streams[s_idx].send_token.unsafe_value()
                            )
                            self._maybe_finish_stream(s_idx)
                    else:
                        self.total_send_timeouts += 1
                        self.conns[s_idx].error_seen = True
                        self.conns[s_idx].clear_outbox()
                        self._maybe_finish_stream(s_idx)

        if self.debug_checks:
            self.debug_assert_invariants()

        return n

    def shutdown(
        mut self, timeout_ns: UInt64 = UInt64(1_000_000_000)
    ) raises -> Bool:
        """Execute clean `UringBackend.shutdown()` cancelling all ops and freeing pools."""
        return self.backend.shutdown(timeout_ns)

    def run_until_sigint(
        mut self, wait_timeout_ns: UInt64 = UInt64(50_000_000)
    ) raises -> Bool:
        """Run the echo loop until `SIGINT`, then perform clean shutdown."""
        shim_reset_sigint()
        var sig_rc = shim_install_sigint_handler()
        if sig_rc < 0:
            raise Error(
                "EchoServer: failed to install SIGINT handler: "
                + String(sig_rc)
            )
        while not shim_sigint_received():
            _ = self.step(wait_timeout_ns)
        return self.shutdown()
