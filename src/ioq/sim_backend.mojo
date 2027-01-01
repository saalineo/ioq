from std.os import abort
from std.sys.info import CompilationTarget
from src.ioq.lease_pool import LeasePool
from src.ioq.op_table import (
    F_BUFFER,
    F_MORE,
    F_NOTIF,
    OpSlot,
    OpState,
    OpTable,
)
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


comptime _SIM_ERR_NOENT: Int32 = -2
comptime _SIM_ERR_IO: Int32 = -5
comptime _SIM_ERR_BAD_FD: Int32 = -9
comptime _SIM_ERR_INVALID_ARG: Int32 = -22
comptime _SIM_ERR_BROKEN_PIPE: Int32 = -32


def _sim_err_would_block() -> Int32:
    comptime if CompilationTarget.is_linux():
        return -11
    else:
        return -35


def _sim_err_no_bufs() -> Int32:
    comptime if CompilationTarget.is_linux():
        return -105
    else:
        return -55


def _sim_err_conn_reset() -> Int32:
    comptime if CompilationTarget.is_linux():
        return -104
    else:
        return -54


def _sim_err_cancelled() -> Int32:
    comptime if CompilationTarget.is_linux():
        return -125
    else:
        return -89


def _sim_err_already() -> Int32:
    comptime if CompilationTarget.is_linux():
        return -114
    else:
        return -37


struct SimRng(Copyable, Movable):
    """Deterministic SplitMix64-seeded PCG32 PRNG for simulated I/O scheduling."""

    var state: UInt64
    var inc: UInt64

    @staticmethod
    def _splitmix64(mut x: UInt64) -> UInt64:
        x += UInt64(0x9E37_79B9_7F4A_7C15)
        var z = x
        z = (z ^ (z >> 30)) * UInt64(0xBF58_476D_1CE4_E5B9)
        z = (z ^ (z >> 27)) * UInt64(0x94D0_49BB_1331_11EB)
        return z ^ (z >> 31)

    def __init__(out self, seed: UInt64):
        var sm = seed
        var s0 = Self._splitmix64(sm)
        var s1 = Self._splitmix64(sm)
        self.inc = (s1 << 1) | UInt64(1)
        self.state = UInt64(0)
        _ = self.next_u32()
        self.state += s0
        _ = self.next_u32()

    def next_u32(mut self) -> UInt32:
        var old = self.state
        self.state = old * UInt64(6364136223846793005) + self.inc
        var xorshifted = UInt32(((old >> 18) ^ old) >> 27)
        var rot = UInt32(old >> 59)
        return (xorshifted >> rot) | (
            xorshifted << ((~rot + UInt32(1)) & UInt32(31))
        )

    def next_u64(mut self) -> UInt64:
        var hi = UInt64(self.next_u32())
        var lo = UInt64(self.next_u32())
        return (hi << 32) | lo

    def next_range(mut self, bound: Int) -> Int:
        if bound <= 1:
            return 0
        var ubound = UInt32(bound)
        var threshold = (~ubound + UInt32(1)) % ubound
        while True:
            var r = self.next_u32()
            if r >= threshold:
                return Int(r % ubound)

    def next_inclusive(mut self, lo: Int, hi: Int) -> Int:
        if hi <= lo:
            return lo
        return lo + self.next_range(hi - lo + 1)


@fieldwise_init
struct SimCqe(Copyable, Movable):
    """Scheduled synthetic completion entry awaiting virtual delivery."""

    var deliver_at: UInt64
    var seq: UInt64
    var user_data: UInt64
    var res: Int32
    var err: Int32
    var flags: UInt32
    var is_recv_data: Bool
    var is_cancel_cqe: Bool
    var op_kind: OpKind
    var success_res: Int32


def _cqe_less(a: SimCqe, b: SimCqe) -> Bool:
    if a.deliver_at != b.deliver_at:
        return a.deliver_at < b.deliver_at
    return a.seq < b.seq


struct SimBackend(Backend, Movable):
    """Deterministic chaos-testing `Backend` built on OpTable, LeasePool,
    RecvRingTracker, and a SplitMix64-seeded PCG32 PRNG.

    Schedules completions onto a virtual-time min-heap to exercise short I/O,
    out-of-order completions, SEND_ZC F_MORE/F_NOTIF pairs, multishot
    receive_stream buffer consumption/ENOBUFS, and before/between/after cancel races.
    """

    var _ops: OpTable
    var _leases: LeasePool
    var _recv: RecvRingTracker
    var _recv_storage: List[UInt8]
    var _recv_chunk_size: Int
    var _ring_available: List[UInt16]
    var _rng: SimRng
    var _clock: UInt64
    var _next_seq: UInt64
    var _next_fd: Int32
    var _staged_cqes: List[SimCqe]
    var _cq_heap: List[SimCqe]
    var _unsubmitted_ops: Int
    var _simulate_zc: Bool
    var _max_delay: Int
    var _max_recv_chunks: Int
    var _shutting_down: Bool
    var _pools_freed: Bool
    var _cancel_all_sq_full_remaining: Int
    var _cancel_all_sq_full_count: Int
    var _open_fds: List[Int32]
    var _closed_fds_count: Int

    def __init__(
        out self,
        capacity: Int = 64,
        num_leases: Int = 64,
        lease_size: Int = 4096,
        num_recv_chunks: Int = 64,
        recv_chunk_size: Int = 4096,
        seed: UInt64 = 0x51A7_E001_CAFE_BEEF,
        simulate_zc: Bool = True,
        max_delay: Int = 8,
        max_recv_chunks: Int = 4,
        cancel_all_sq_full_retries: Int = 2,
    ):
        if recv_chunk_size <= 0:
            abort("SimBackend recv_chunk_size must be positive")
        if max_delay <= 0:
            abort("SimBackend max_delay must be positive")
        if max_recv_chunks < 0:
            abort("SimBackend max_recv_chunks must be non-negative")

        self._ops = OpTable(capacity)
        self._leases = LeasePool(num_leases, lease_size)
        self._recv = RecvRingTracker(num_recv_chunks)
        self._recv_storage = List[UInt8](
            length=num_recv_chunks * recv_chunk_size, fill=0
        )
        self._recv_chunk_size = recv_chunk_size
        self._ring_available = List[UInt16](capacity=num_recv_chunks)
        for i in range(num_recv_chunks - 1, -1, -1):
            self._ring_available.append(UInt16(i))

        self._rng = SimRng(seed)
        self._clock = 0
        self._next_seq = 1
        self._next_fd = 10
        self._staged_cqes = List[SimCqe]()
        self._cq_heap = List[SimCqe]()
        self._unsubmitted_ops = 0
        self._simulate_zc = simulate_zc
        self._max_delay = max_delay
        self._max_recv_chunks = max_recv_chunks
        self._shutting_down = False
        self._pools_freed = False
        self._cancel_all_sq_full_remaining = (
            cancel_all_sq_full_retries if cancel_all_sq_full_retries > 0 else 0
        )
        self._cancel_all_sq_full_count = 0
        self._open_fds = List[Int32]()
        self._closed_fds_count = 0

    def has_capacity(self) -> Bool:
        return self._ops.has_capacity()

    def active_ops(self) -> Int:
        return self._ops.active_count()

    def in_flight_count(self) -> Int:
        return self._ops.in_flight_count()

    def in_flight_tokens(self) -> List[OpToken]:
        return self._ops.in_flight_tokens()

    def open_fds(self) -> List[Int32]:
        var out = List[Int32](capacity=len(self._open_fds))
        for i in range(len(self._open_fds)):
            out.append(self._open_fds[i])
        return out^

    def chunks_pending(self) -> Int:
        return self._recv.count_in_state(RecvBufState.Pending)

    def chunks_taken(self) -> Int:
        return self._recv.count_in_state(RecvBufState.Taken)

    def buffered_events_count(self) -> Int:
        return self.pending_completions()

    def completed_count(self) -> Int:
        return self._ops.completed_count()

    def is_shutting_down(self) -> Bool:
        return self._shutting_down

    def pools_freed(self) -> Bool:
        return self._pools_freed

    def open_fd_count(self) -> Int:
        return len(self._open_fds)

    def closed_fds_count(self) -> Int:
        return self._closed_fds_count

    def track_fd(mut self, fd: Int32):
        for i in range(len(self._open_fds)):
            if self._open_fds[i] == fd:
                return
        self._open_fds.append(fd)

    def inject_cancel_all_sq_full(mut self, retries: Int):
        self._cancel_all_sq_full_remaining = retries if retries > 0 else 0

    def cancel_all_sq_full_count(self) -> Int:
        return self._cancel_all_sq_full_count

    def free_ops(self) -> Int:
        return self._ops.free_count()

    def available_leases(self) -> Int:
        return self._leases.available()

    def in_use_leases(self) -> Int:
        return self._leases.in_use_count()

    def available_ring_buffers(self) -> Int:
        return len(self._ring_available)

    def pending_completions(self) -> Int:
        return len(self._staged_cqes) + len(self._cq_heap)

    def clock(self) -> UInt64:
        return self._clock

    def op_slot(self, index: Int) -> OpSlot:
        return self._ops.slot(index)

    def is_op_completed(self, token: OpToken) -> Bool:
        return self._ops.is_completed(token)

    def recv_state(self, id: UInt16) -> RecvBufState:
        return self._recv.state(id)

    def recv_generation(self, id: UInt16) -> UInt32:
        return self._recv.generation(id)

    def acquire_lease(mut self) -> Optional[Lease]:
        if self._shutting_down or self._pools_freed:
            return None
        return self._leases.acquire()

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

    def take_sent_chunk(mut self, token: OpToken) -> RecvChunk:
        return self._ops.take_chunk(token)

    def take_chunk(mut self, event: Event) -> RecvChunk:
        return self._recv.take_chunk(event)

    def return_chunk(mut self, var chunk: RecvChunk):
        self._recv.return_chunk(chunk^)

    def chunk_bytes(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, origin_of(self, chunk)]:
        var slot = Int(chunk.index)
        if (
            slot < 0
            or slot >= self._recv.num_chunks()
            or chunk.offset < 0
            or chunk.length <= 0
            or chunk.offset >= self._recv_chunk_size
        ):
            return Span[UInt8, origin_of(self, chunk)](
                unsafe_ptr=self._recv_storage.unsafe_ptr()
                .unsafe_mut_cast[False]()
                .unsafe_origin_cast[origin_of(self, chunk)](),
                length=0,
            )
        var avail = self._recv_chunk_size - chunk.offset
        var length = chunk.length if chunk.length <= avail else avail
        var base_offset = slot * self._recv_chunk_size + chunk.offset
        return Span[UInt8, origin_of(self, chunk)](
            unsafe_ptr=self._recv_storage.unsafe_ptr()
            .unsafe_offset(base_offset)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[origin_of(self, chunk)](),
            length=length,
        )

    def chunk_bytes_raw(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, ImmutAnyOrigin]:
        var s = self.chunk_bytes(chunk)
        return Span[UInt8, ImmutAnyOrigin](
            unsafe_ptr=s.unsafe_ptr().unsafe_origin_cast[ImmutAnyOrigin](),
            length=len(s),
        )

    def _ensure_capacity(self, op_name: StaticString):
        if self._shutting_down:
            abort("SimBackend " + String(op_name) + " rejected: shutting down")
        if self._pools_freed:
            abort("SimBackend " + String(op_name) + " rejected: pools freed")
        if not self._ops.has_capacity():
            abort("SimBackend OpTable capacity exhausted in " + String(op_name))

    def _next_seq_id(mut self) -> UInt64:
        var s = self._next_seq
        self._next_seq += 1
        return s

    def _rand_delay(mut self) -> UInt64:
        return UInt64(self._rng.next_inclusive(1, self._max_delay))

    def _stage_cqe(
        mut self,
        deliver_at: UInt64,
        user_data: UInt64,
        res: Int32,
        err: Int32,
        flags: UInt32,
        is_recv_data: Bool,
        is_cancel_cqe: Bool,
        op_kind: OpKind,
        success_res: Int32,
    ):
        self._staged_cqes.append(
            SimCqe(
                deliver_at,
                self._next_seq_id(),
                user_data,
                res,
                err,
                flags,
                is_recv_data,
                is_cancel_cqe,
                op_kind,
                success_res,
            )
        )

    def _heap_sift_up(mut self, start_idx: Int):
        var idx = start_idx
        while idx > 0:
            var parent = (idx - 1) // 2
            if _cqe_less(self._cq_heap[idx], self._cq_heap[parent]):
                self._cq_heap.swap_elements(idx, parent)
                idx = parent
            else:
                break

    def _heap_sift_down(mut self, start_idx: Int):
        var idx = start_idx
        var n = len(self._cq_heap)
        while True:
            var left = 2 * idx + 1
            var right = 2 * idx + 2
            var smallest = idx
            if left < n and _cqe_less(
                self._cq_heap[left], self._cq_heap[smallest]
            ):
                smallest = left
            if right < n and _cqe_less(
                self._cq_heap[right], self._cq_heap[smallest]
            ):
                smallest = right
            if smallest == idx:
                break
            self._cq_heap.swap_elements(idx, smallest)
            idx = smallest

    def _heap_push(mut self, var item: SimCqe):
        self._cq_heap.append(item^)
        self._heap_sift_up(len(self._cq_heap) - 1)

    def _heap_pop(mut self) -> SimCqe:
        var top = self._cq_heap[0].copy()
        var last = self._cq_heap.pop()
        if len(self._cq_heap) > 0:
            self._cq_heap[0] = last^
            self._heap_sift_down(0)
        return top^

    def _heap_rebuild(mut self):
        var n = len(self._cq_heap)
        for i in range(n // 2 - 1, -1, -1):
            self._heap_sift_down(i)

    def _replenish_recv_ring(mut self):
        var returned = self._recv.drain_ring_returns()
        for i in range(len(returned)):
            self._ring_available.append(returned[i])

    def _is_op_live(self, user_data: UInt64) -> Bool:
        var decoded = TokenCodec.decode(user_data)
        if decoded.kind != TokenCodec.OP:
            return False
        var idx = Int(decoded.index)
        if idx < 0 or idx >= self._ops.capacity():
            return False
        var sl = self._ops.slot(idx)
        if sl.generation != decoded.generation:
            return False
        return sl.state == OpState.InFlight or sl.state == OpState.Cancelling

    def _effective_len(self, length: UInt32, capacity: Int) -> Int32:
        if capacity <= 0 or length == 0:
            return Int32(0)
        var req = Int(length)
        var clamped = req if req <= capacity else capacity
        return Int32(clamped)

    def _short_or_full_len(mut self, eff_len: Int32) -> Int32:
        if eff_len <= Int32(1):
            return eff_len
        return Int32(self._rng.next_inclusive(1, Int(eff_len) - 1))

    def accept(mut self, fd: Int32) -> OpToken:
        """Queue a simulated `ACCEPT` operation."""
        self._ensure_capacity("accept")
        var tok = self._ops.allocate(OpKind.ACCEPT)
        self._unsubmitted_ops += 1

        var t = self._clock + self._rand_delay()
        var new_fd = self._next_fd
        self._next_fd += 1

        var roll = self._rng.next_range(10)
        if roll < 7:
            self._open_fds.append(new_fd)
            self._stage_cqe(
                t, tok.raw, new_fd, Int32(0), UInt32(0), False, False, OpKind.ACCEPT, new_fd
            )
        elif roll == 7:
            var err = _sim_err_would_block()
            self._stage_cqe(
                t, tok.raw, err, err, UInt32(0), False, False, OpKind.ACCEPT, new_fd
            )
        elif roll == 8:
            var err = _sim_err_conn_reset()
            self._stage_cqe(
                t, tok.raw, err, err, UInt32(0), False, False, OpKind.ACCEPT, new_fd
            )
        else:
            self._stage_cqe(
                t,
                tok.raw,
                _SIM_ERR_BAD_FD,
                _SIM_ERR_BAD_FD,
                UInt32(0),
                False,
                False,
                OpKind.ACCEPT,
                new_fd,
            )
        return tok

    def receive_stream(mut self, fd: Int32) -> OpToken:
        """Queue a simulated multishot `RECV_MULTISHOT` stream operation."""
        self._ensure_capacity("receive_stream")
        var tok = self._ops.allocate(OpKind.RECV_MULTISHOT)
        self._unsubmitted_ops += 1

        var n_chunks = self._rng.next_inclusive(0, self._max_recv_chunks)
        var t = self._clock
        for _ in range(n_chunks):
            t += self._rand_delay()
            var chunk_len = Int32(
                self._rng.next_inclusive(1, self._recv_chunk_size)
            )
            self._stage_cqe(
                t,
                tok.raw,
                chunk_len,
                Int32(0),
                F_MORE,
                True,
                False,
                OpKind.RECV_MULTISHOT,
                chunk_len,
            )

        t += self._rand_delay()
        var term_roll = self._rng.next_range(4)
        if term_roll <= 1:
            # Clean EOF (!F_MORE)
            self._stage_cqe(
                t,
                tok.raw,
                Int32(0),
                Int32(0),
                UInt32(0),
                False,
                False,
                OpKind.RECV_MULTISHOT,
                Int32(0),
            )
        elif term_roll == 2:
            # Kernel buffer ring exhaustion (-ENOBUFS, !F_MORE)
            var err = _sim_err_no_bufs()
            self._stage_cqe(
                t,
                tok.raw,
                err,
                err,
                UInt32(0),
                False,
                False,
                OpKind.RECV_MULTISHOT,
                Int32(0),
            )
        else:
            # Connection reset (!F_MORE)
            var err = _sim_err_conn_reset()
            self._stage_cqe(
                t,
                tok.raw,
                err,
                err,
                UInt32(0),
                False,
                False,
                OpKind.RECV_MULTISHOT,
                Int32(0),
            )
        return tok

    def _schedule_send(
        mut self,
        var lease: Lease,
        length: UInt32,
        force_zc: Bool,
    ) -> OpToken:
        self._ensure_capacity("send")
        var eff_len = self._effective_len(length, lease.capacity)
        var use_zc = force_zc or (
            self._simulate_zc and self._rng.next_range(4) == 0
        )
        var kind = OpKind.SEND_ZC if use_zc else OpKind.SEND
        var tok = self._ops.allocate(kind, lease^, UInt32(0), length)
        self._unsubmitted_ops += 1

        var t1 = self._clock + self._rand_delay()
        if use_zc:
            var sent = (
                eff_len
                if (eff_len <= Int32(1) or self._rng.next_range(4) != 0)
                else self._short_or_full_len(eff_len)
            )
            self._stage_cqe(
                t1,
                tok.raw,
                sent,
                Int32(0),
                F_MORE,
                False,
                False,
                OpKind.SEND_ZC,
                sent,
            )
            var t2 = t1 + self._rand_delay()
            self._stage_cqe(
                t2,
                tok.raw,
                Int32(0),
                Int32(0),
                F_NOTIF,
                False,
                False,
                OpKind.SEND_ZC,
                sent,
            )
            return tok

        var roll = self._rng.next_range(10)
        if roll < 5:
            # Full write
            self._stage_cqe(
                t1, tok.raw, eff_len, Int32(0), UInt32(0), False, False, kind, eff_len
            )
        elif roll < 8:
            # Short write
            var short_len = self._short_or_full_len(eff_len)
            self._stage_cqe(
                t1,
                tok.raw,
                short_len,
                Int32(0),
                UInt32(0),
                False,
                False,
                kind,
                short_len,
            )
        elif roll == 8:
            self._stage_cqe(
                t1,
                tok.raw,
                _SIM_ERR_BROKEN_PIPE,
                _SIM_ERR_BROKEN_PIPE,
                UInt32(0),
                False,
                False,
                kind,
                eff_len,
            )
        else:
            var err = _sim_err_conn_reset()
            self._stage_cqe(
                t1, tok.raw, err, err, UInt32(0), False, False, kind, eff_len
            )
        return tok

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) -> OpToken:
        """Submit a simulated `SEND` (or `SEND_ZC` when `simulate_zc` is active)."""
        return self._schedule_send(lease^, length, False)

    def send(
        mut self,
        socket: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt32,
    ) -> OpToken:
        """Submit a simulated `SEND` with byte `offset`."""
        _ = socket
        _ = offset
        return self._schedule_send(lease^, length, False)

    def send_chunk(
        mut self,
        socket: Int32,
        var chunk: RecvChunk,
        length: UInt32,
        offset: UInt32 = 0,
    ) -> OpToken:
        """Submit a simulated `SEND` taking linear ownership of a `RecvChunk`."""
        _ = socket
        if self._shutting_down:
            self._recv.return_chunk(chunk^)
            abort("SimBackend.send_chunk rejected: shutting down")
        if not self._ops.has_capacity():
            self._recv.return_chunk(chunk^)
            abort("SimBackend.send_chunk OpTable capacity exhausted")

        var eff_len = Int32(length) if length > 0 else Int32(chunk.length)
        var tok = self._ops.allocate(OpKind.SEND, chunk^, offset, UInt32(eff_len))
        self._unsubmitted_ops += 1
        var t1 = self._clock + self._rand_delay()
        var roll = self._rng.next_range(10)
        if roll < 5:
            self._stage_cqe(
                t1, tok.raw, eff_len, Int32(0), UInt32(0), False, False, OpKind.SEND, eff_len
            )
        elif roll < 8:
            var short_len = self._short_or_full_len(eff_len)
            self._stage_cqe(
                t1, tok.raw, short_len, Int32(0), UInt32(0), False, False, OpKind.SEND, short_len
            )
        elif roll == 8:
            self._stage_cqe(
                t1, tok.raw, _SIM_ERR_BROKEN_PIPE, _SIM_ERR_BROKEN_PIPE, UInt32(0), False, False, OpKind.SEND, eff_len
            )
        else:
            var err = _sim_err_conn_reset()
            self._stage_cqe(
                t1, tok.raw, err, err, UInt32(0), False, False, OpKind.SEND, eff_len
            )
        return tok

    def send_zc(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) -> OpToken:
        """Submit a simulated zero-copy `SEND_ZC` emitting `F_MORE` then `F_NOTIF`."""
        return self._schedule_send(lease^, length, True)

    def _make_cancel_cqe(
        mut self,
        deliver_at: UInt64,
        cancel_ud: UInt64,
        code: Int32,
    ) -> SimCqe:
        return SimCqe(
            deliver_at,
            self._next_seq_id(),
            cancel_ud,
            code,
            code,
            UInt32(0),
            False,
            True,
            OpKind.CANCEL,
            Int32(0),
        )

    def _make_cancelled_target_cqe(
        mut self,
        deliver_at: UInt64,
        user_data: UInt64,
        kind: OpKind,
    ) -> SimCqe:
        var err = _sim_err_cancelled()
        return SimCqe(
            deliver_at,
            self._next_seq_id(),
            user_data,
            err,
            err,
            UInt32(0),
            False,
            False,
            kind,
            Int32(0),
        )

    def _append_targets_with_cancel(
        mut self,
        mut targets: List[SimCqe],
        cancel_ud: UInt64,
        cancel_before: Bool,
        mut out: List[SimCqe],
    ):
        if cancel_before:
            var t_cancel = self._clock + UInt64(1)
            if targets[0].deliver_at <= t_cancel:
                targets[0].deliver_at = t_cancel + UInt64(1)
            out.append(self._make_cancel_cqe(t_cancel, cancel_ud, Int32(0)))
            for i in range(len(targets)):
                out.append(targets[i].copy())
        else:
            for i in range(len(targets)):
                out.append(targets[i].copy())
            var t_after = (
                targets[len(targets) - 1].deliver_at + self._rand_delay()
            )
            out.append(
                self._make_cancel_cqe(t_after, cancel_ud, _sim_err_already())
            )

    def _schedule_rw(
        mut self,
        op_name: StaticString,
        kind: OpKind,
        var lease: Lease,
        length: UInt32,
        allow_eof_short: Bool,
        alt_err: Int32,
        buf_offset: UInt32 = 0,
    ) -> OpToken:
        self._ensure_capacity(op_name)
        var avail = lease.capacity - Int(buf_offset)
        var eff_len = self._effective_len(length, avail if avail > 0 else 0)
        var tok = self._ops.allocate(kind, lease^, buf_offset, length)
        self._unsubmitted_ops += 1

        var t = self._clock + self._rand_delay()
        var roll = self._rng.next_range(10)
        var res = eff_len
        var err = Int32(0)
        if roll < 5:
            pass
        elif roll < 8:
            if allow_eof_short and (
                eff_len == Int32(0) or self._rng.next_range(4) == 0
            ):
                res = Int32(0)
            else:
                res = self._short_or_full_len(eff_len)
        elif roll == 8:
            res = _SIM_ERR_IO
            err = _SIM_ERR_IO
        else:
            res = alt_err
            err = alt_err

        self._stage_cqe(
            t, tok.raw, res, err, UInt32(0), False, False, kind, eff_len
        )
        return tok

    def _schedule_status_op(
        mut self,
        op_name: StaticString,
        kind: OpKind,
        ok_weight: Int,
        err1: Int32,
        err2: Int32,
    ) -> OpToken:
        self._ensure_capacity(op_name)
        var tok = self._ops.allocate(kind)
        self._unsubmitted_ops += 1

        var t = self._clock + self._rand_delay()
        var roll = self._rng.next_range(10)
        var res = Int32(0)
        var err = Int32(0)
        if roll < ok_weight:
            pass
        elif roll == ok_weight:
            res = err1
            err = err1
        else:
            res = err2
            err = err2

        self._stage_cqe(
            t, tok.raw, res, err, UInt32(0), False, False, kind, Int32(0)
        )
        return tok

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) -> OpToken:
        """Submit a simulated `READ` consuming linear `Lease` ownership."""
        return self._schedule_rw(
            "read", OpKind.READ, lease^, length, True, _SIM_ERR_BAD_FD
        )

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) -> OpToken:
        """Submit a simulated `READ` at `buf_offset` consuming linear `Lease` ownership."""
        return self._schedule_rw(
            "read", OpKind.READ, lease^, length, True, _SIM_ERR_BAD_FD, buf_offset
        )

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) -> OpToken:
        """Submit a simulated `WRITE` consuming linear `Lease` ownership."""
        return self._schedule_rw(
            "write", OpKind.WRITE, lease^, length, False, _SIM_ERR_INVALID_ARG
        )

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) -> OpToken:
        """Submit a simulated `WRITE` at `buf_offset` consuming linear `Lease` ownership."""
        return self._schedule_rw(
            "write",
            OpKind.WRITE,
            lease^,
            length,
            False,
            _SIM_ERR_INVALID_ARG,
            buf_offset,
        )

    def sync(mut self, fd: Int32, mode: SyncMode = SyncMode.FULL) -> OpToken:
        """Queue a simulated `SYNC` (fsync/fdatasync) operation."""
        _ = mode
        return self._schedule_status_op(
            "sync", OpKind.SYNC, 8, _SIM_ERR_IO, _SIM_ERR_BAD_FD
        )

    def close(mut self, fd: Int32) -> OpToken:
        """Queue a simulated async `CLOSE` operation."""
        return self._schedule_status_op(
            "close", OpKind.CLOSE, 9, _SIM_ERR_BAD_FD, _SIM_ERR_IO
        )

    def _sort_cqes(mut self, mut items: List[SimCqe]):
        var n = len(items)
        for i in range(1, n):
            var key = items[i].copy()
            var j = i - 1
            while j >= 0 and _cqe_less(key, items[j]):
                items[j + 1] = items[j].copy()
                j -= 1
            items[j + 1] = key^

    def cancel(mut self, token: OpToken) -> Bool:
        """Request cancellation of `token`, enqueue a `CANCEL` CQE, and race it
        before, between, or after the target op's completions (including disk I/O
        ignoring cancel and still succeeding).
        """
        var ok = self._ops.request_cancel(token)
        var cancel_ud = OpTable.cancel_user_data(token)

        var targets = List[SimCqe]()
        var kept_staged = List[SimCqe]()
        for i in range(len(self._staged_cqes)):
            var item = self._staged_cqes[i].copy()
            if item.user_data == token.raw and not item.is_cancel_cqe:
                targets.append(item^)
            else:
                kept_staged.append(item^)
        self._staged_cqes = kept_staged^

        var had_heap = False
        var kept_heap = List[SimCqe]()
        for i in range(len(self._cq_heap)):
            var item = self._cq_heap[i].copy()
            if item.user_data == token.raw and not item.is_cancel_cqe:
                targets.append(item^)
                had_heap = True
            else:
                kept_heap.append(item^)
        if had_heap:
            self._cq_heap = kept_heap^
            self._heap_rebuild()

        if len(targets) == 0:
            var c_cqe = self._make_cancel_cqe(
                self._clock + self._rand_delay(), cancel_ud, _SIM_ERR_NOENT
            )
            self._heap_push(c_cqe^)
            return ok

        self._sort_cqes(targets)
        var kind = targets[0].op_kind
        var is_disk = (
            kind == OpKind.READ
            or kind == OpKind.WRITE
            or kind == OpKind.SYNC
        )
        var is_trailing_notif = (
            kind == OpKind.SEND_ZC
            and len(targets) == 1
            and (targets[0].flags & F_NOTIF) != 0
        )

        var result_cqes = List[SimCqe]()

        if is_disk and self._rng.next_range(3) == 0:
            # Disk I/O ignores cancel and still succeeds.
            var last_idx = len(targets) - 1
            targets[last_idx].res = targets[last_idx].success_res
            targets[last_idx].err = Int32(0)
            self._append_targets_with_cancel(
                targets, cancel_ud, self._rng.next_range(2) == 0, result_cqes
            )
        elif is_trailing_notif:
            # F_MORE already delivered; F_NOTIF must still fire to release lease.
            self._append_targets_with_cancel(
                targets, cancel_ud, self._rng.next_range(2) == 0, result_cqes
            )
        else:
            var mode = self._rng.next_range(3 if len(targets) >= 2 else 2)
            if mode == 0:
                # Race BEFORE target completions: CANCEL arrives, target completes with -ECANCELED.
                var t_cancel = self._clock + self._rand_delay()
                result_cqes.append(
                    self._make_cancel_cqe(t_cancel, cancel_ud, Int32(0))
                )
                result_cqes.append(
                    self._make_cancelled_target_cqe(t_cancel, token.raw, kind)
                )
            elif mode == 1:
                # Race AFTER target completions: target finishes normally, trailing CANCEL ignored.
                self._append_targets_with_cancel(
                    targets, cancel_ud, False, result_cqes
                )
            else:
                # Race BETWEEN target completions (split in 1..len(targets)-1).
                var split = 1 + self._rng.next_range(len(targets) - 1)
                for i in range(split):
                    result_cqes.append(targets[i].copy())

                var t_cancel = targets[split - 1].deliver_at + UInt64(1)
                result_cqes.append(
                    self._make_cancel_cqe(t_cancel, cancel_ud, Int32(0))
                )

                if kind == OpKind.SEND_ZC:
                    # Preserve trailing F_NOTIF after CANCEL so zero-copy buffer is returned.
                    for i in range(split, len(targets)):
                        var tail = targets[i].copy()
                        if tail.deliver_at <= t_cancel:
                            tail.deliver_at = t_cancel + UInt64(i - split + 1)
                        result_cqes.append(tail^)
                else:
                    result_cqes.append(
                        self._make_cancelled_target_cqe(
                            t_cancel, token.raw, kind
                        )
                    )

        if had_heap:
            for i in range(len(result_cqes)):
                self._heap_push(result_cqes[i].copy())
        else:
            for i in range(len(result_cqes)):
                self._staged_cqes.append(result_cqes[i].copy())

        return ok

    def submit(mut self) -> Int:
        """Flush staged SQEs to the virtual completion queue and replenish recv buffers."""
        self._replenish_recv_ring()
        var count = self._unsubmitted_ops
        self._unsubmitted_ops = 0

        for i in range(len(self._staged_cqes)):
            var item = self._staged_cqes[i].copy()
            if item.deliver_at < self._clock:
                item.deliver_at = self._clock
            self._heap_push(item^)
        self._staged_cqes.clear()
        return count

    def _deliver_one(mut self, cqe: SimCqe, mut events: List[Event]) -> Bool:
        if cqe.deliver_at > self._clock:
            self._clock = cqe.deliver_at

        if cqe.is_cancel_cqe:
            _ = self._ops.on_completion(
                cqe.user_data, Int(cqe.res), Int(cqe.err), cqe.flags
            )
            return False

        if TokenCodec.decode_kind(cqe.user_data) == TokenCodec.MSG:
            events.append(
                Event(
                    token=OpToken(cqe.user_data),
                    res=cqe.res,
                    flags=cqe.flags,
                    buf_id=None,
                    final=True,
                    err=cqe.err,
                    op_kind=OpKind.MSG_RING,
                )
            )
            return True

        if cqe.is_recv_data:
            if not self._is_op_live(cqe.user_data):
                _ = self._ops.on_completion(
                    cqe.user_data, Int(cqe.res), Int(cqe.err), cqe.flags
                )
                return False

            if len(self._ring_available) == 0:
                var enobufs = _sim_err_no_bufs()
                var ev_opt = self._ops.on_completion(
                    cqe.user_data, Int(enobufs), Int(enobufs), UInt32(0)
                )
                if ev_opt:
                    events.append(ev_opt.take())
                    return True
                return False

            var buf_id = self._ring_available.pop()
            var nbytes = Int(cqe.res)
            if nbytes > self._recv_chunk_size:
                nbytes = self._recv_chunk_size
            var base = Int(buf_id) * self._recv_chunk_size
            for b in range(nbytes):
                self._recv_storage[base + b] = UInt8(
                    (self._rng.next_u32() ^ UInt32(b)) & UInt32(0xFF)
                )

            var flags = cqe.flags | F_BUFFER | (UInt32(buf_id) << 16)
            var ev_opt = self._ops.on_completion(
                cqe.user_data, nbytes, Int(cqe.err), flags
            )
            if ev_opt:
                var ev = ev_opt.take()
                self._recv.on_kernel_deliver(buf_id, ev)
                events.append(ev^)
                return True
            return False

        if TokenCodec.decode_kind(cqe.user_data) == TokenCodec.MSG:
            events.append(
                Event(
                    token=OpToken(cqe.user_data),
                    res=cqe.res,
                    flags=cqe.flags,
                    buf_id=None,
                    final=True,
                    err=cqe.err,
                    op_kind=OpKind.MSG_RING,
                )
            )
            return True

        var ev_opt = self._ops.on_completion(
            cqe.user_data, Int(cqe.res), Int(cqe.err), cqe.flags
        )
        if ev_opt:
            events.append(ev_opt.take())
            return True
        return False

    def poll(mut self, mut events: List[Event], max_events: Int) -> Int:
        """Deliver up to `max_events` submitted completions in virtual-time order."""
        if max_events <= 0:
            return 0
        var delivered = 0
        while delivered < max_events and len(self._cq_heap) > 0:
            var cqe = self._heap_pop()
            if self._deliver_one(cqe, events):
                delivered += 1
        return delivered

    def poll_ready(mut self, mut events: List[Event], max_events: Int) -> Int:
        """Deliver submitted completions with `deliver_at <= clock()` without advancing time."""
        if max_events <= 0:
            return 0
        var delivered = 0
        while (
            delivered < max_events
            and len(self._cq_heap) > 0
            and self._cq_heap[0].deliver_at <= self._clock
        ):
            var cqe = self._heap_pop()
            if self._deliver_one(cqe, events):
                delivered += 1
        return delivered

    def advance_clock(mut self, ticks: UInt64 = 1):
        self._clock += ticks

    def now_ns(self) -> UInt64:
        return self._clock

    def reclaim_untaken(mut self) -> Int:
        return self._recv.reclaim_untaken()

    def begin_shutdown(mut self):
        """Mark SimBackend as shutting down to reject new submissions."""
        self._shutting_down = True

    def try_cancel_all(mut self) -> Bool:
        """Simulate `IORING_ASYNC_CANCEL_ANY` with SQ-full retry fault injection."""
        if self._cancel_all_sq_full_remaining > 0:
            self._cancel_all_sq_full_remaining -= 1
            self._cancel_all_sq_full_count += 1
            return False

        for idx in range(self._ops.capacity()):
            var slot = self._ops.slot(idx)
            if slot.state == OpState.InFlight:
                var tok = TokenCodec.encode_token(
                    TokenCodec.OP, slot.generation, UInt32(idx)
                )
                _ = self.cancel(tok)

        var cancel_any_ud = TokenCodec.encode(TokenCodec.CANCEL, 0, 0)
        self._stage_cqe(
            self._clock + UInt64(1),
            cancel_any_ud,
            Int32(0),
            Int32(0),
            UInt32(0),
            False,
            True,
            OpKind.CANCEL,
            Int32(0),
        )
        self._unsubmitted_ops += 1
        return True

    def discard_completed(mut self) -> Int:
        """Discard all `Completed` slots in `OpTable`."""
        return self._ops.discard_all_completed()

    def reclaim_all_chunks(mut self) -> Int:
        """Reclaim all `RecvChunk`s and replenish the simulated buffer ring."""
        var reclaimed = self._recv.reclaim_all()
        self._replenish_recv_ring()
        return reclaimed

    def close_fds(mut self) -> Int:
        """Close all tracked simulated file descriptors."""
        var count = len(self._open_fds)
        self._open_fds.clear()
        self._closed_fds_count += count
        return count

    def free_pools(mut self):
        """Free simulated lease and receive-ring pools."""
        self._leases.free_pool()
        self._recv.free_pool()
        self._recv_storage.clear()
        self._ring_available.clear()
        self._staged_cqes.clear()
        self._cq_heap.clear()
        self._pools_freed = True

    def ring_fd(self) -> Int32:
        return Int32(0)

    def send_msg(
        mut self,
        target_ring_fd: Int32,
        payload_len: UInt32,
        gen_or_src_shard: UInt32,
        tag: UInt32,
    ) raises -> OpToken:
        if self._shutting_down:
            raise Error("SimBackend is shutting down: send_msg rejected")
        if target_ring_fd < 0:
            raise Error("SimBackend.send_msg: invalid target_ring_fd")
        if not self._ops.has_capacity():
            raise Error("SimBackend OpTable capacity exhausted")
        var tok = self._ops.allocate(OpKind.MSG_RING)
        self._stage_cqe(
            self._clock + UInt64(1),
            tok.raw,
            Int32(0),
            Int32(0),
            UInt32(0),
            False,
            False,
            OpKind.MSG_RING,
            Int32(0),
        )
        self._unsubmitted_ops += 1
        return tok

    def inject_msg(
        mut self,
        payload_len: UInt32,
        gen_or_src_shard: UInt32,
        tag: UInt32,
        delay_ns: UInt64 = 1,
    ):
        """Stage an incoming `TokenCodec.MSG` CQE on this simulated ring."""
        var ud = TokenCodec.encode(TokenCodec.MSG, gen_or_src_shard, tag)
        self._stage_cqe(
            self._clock + delay_ns,
            ud,
            Int32(payload_len),
            Int32(0),
            UInt32(0),
            False,
            False,
            OpKind.MSG_RING,
            Int32(0),
        )

    def wait(
        mut self,
        mut events: List[Event],
        timeout_ns: UInt64,
        max_events: Int = 64,
    ) -> Int:
        """Reclaim untaken pending recv chunks, flush submissions, and wait up to `timeout_ns`."""
        _ = self._recv.reclaim_untaken()
        _ = self.submit()
        if max_events <= 0:
            return 0

        if timeout_ns > UInt64(0):
            var target_clock = (
                UInt64.MAX
                if timeout_ns > UInt64.MAX - self._clock
                else self._clock + timeout_ns
            )
            if len(self._cq_heap) > 0:
                if self._cq_heap[0].deliver_at > self._clock:
                    if self._cq_heap[0].deliver_at <= target_clock:
                        self._clock = self._cq_heap[0].deliver_at
                    else:
                        self._clock = target_clock
                        return 0
            elif timeout_ns < UInt64.MAX:
                self._clock = target_clock
                return 0

        var delivered = 0
        while (
            delivered < max_events
            and len(self._cq_heap) > 0
            and self._cq_heap[0].deliver_at <= self._clock
        ):
            var cqe = self._heap_pop()
            if self._deliver_one(cqe, events):
                delivered += 1
        return delivered

    def wait(
        mut self,
        mut events: List[Event],
        min_events: Int = 1,
        max_events: Int = 64,
    ) -> Int:
        """Reclaim any untaken pending recv chunks, replenish ring returns, flush
        pending submissions, and deliver at least `min_events` (up to `max_events`).
        """
        _ = self._recv.reclaim_untaken()
        _ = self.submit()
        if max_events <= 0:
            return 0

        var target = min_events if min_events <= max_events else max_events
        if target < 0:
            target = 0

        var delivered = 0
        while delivered < target and len(self._cq_heap) > 0:
            var cqe = self._heap_pop()
            if self._deliver_one(cqe, events):
                delivered += 1

        while (
            delivered < max_events
            and len(self._cq_heap) > 0
            and self._cq_heap[0].deliver_at <= self._clock
        ):
            var cqe = self._heap_pop()
            if self._deliver_one(cqe, events):
                delivered += 1

        return delivered
