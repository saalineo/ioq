from src.ioq.lease_pool import LeasePool
from src.ioq.msg_ring import CrossShardMsg, MsgHandler, ShardRingDirectory
from src.ioq.sim_backend import SimBackend
from src.ioq.timer import TimerCallback, TimerEntry, TimerQueue
from src.ioq.token import TokenCodec
from src.ioq.types import Backend, Event, Lease, OpToken, RecvChunk, SyncMode
from src.ioq.uring_backend import UringBackend


comptime TaskCallback = def(UInt64) thin -> None
comptime OpHandler = def(Event) thin -> None
comptime SYSTEM_MSG_TAG_MIN: UInt32 = 0xFFFF_FFF0
comptime SYSTEM_MSG_TAG_MAX: UInt32 = 0xFFFF_FFFF


def _noop_task_cb(task_id: UInt64):
    pass


def _noop_op_handler(event: Event):
    pass


def _noop_shard_msg_handler(msg: CrossShardMsg):
    pass


struct ReadyTask(Copyable, Movable):
    """Task entry queued in `Shard`'s ready queue."""

    var task_id: UInt64
    var token: OpToken
    var has_callback: Bool
    var callback: TaskCallback

    def __init__(
        out self,
        task_id: UInt64,
        token: OpToken = OpToken(0),
    ):
        self.task_id = task_id
        self.token = token
        self.has_callback = False
        self.callback = _noop_task_cb

    def __init__(
        out self,
        task_id: UInt64,
        callback: TaskCallback,
        token: OpToken = OpToken(0),
    ):
        self.task_id = task_id
        self.token = token
        self.has_callback = True
        self.callback = callback

    def run(self):
        if self.has_callback:
            self.callback(self.task_id)


struct OpRegistration(Copyable, Movable):
    """Completion handler / task wakeup registered for an in-flight `OpToken`."""

    var token: OpToken
    var task_id: UInt64
    var has_handler: Bool
    var handler: OpHandler

    def __init__(out self, token: OpToken, task_id: UInt64):
        self.token = token
        self.task_id = task_id
        self.has_handler = False
        self.handler = _noop_op_handler

    def __init__(out self, token: OpToken, handler: OpHandler):
        self.token = token
        self.task_id = 0
        self.has_handler = True
        self.handler = handler

    def __init__(
        out self,
        token: OpToken,
        task_id: UInt64,
        handler: OpHandler,
    ):
        self.token = token
        self.task_id = task_id
        self.has_handler = True
        self.handler = handler


struct TickStats(Copyable, Equatable, Movable):
    """Summary of work performed in a single 4-step `Shard.tick()`."""

    var tasks_run: Int
    var tasks_remaining: Int
    var wait_timeout_ns: UInt64
    var events_polled: Int
    var completions_dispatched: Int
    var timers_fired: Int

    def __init__(
        out self,
        tasks_run: Int = 0,
        tasks_remaining: Int = 0,
        wait_timeout_ns: UInt64 = 0,
        events_polled: Int = 0,
        completions_dispatched: Int = 0,
        timers_fired: Int = 0,
    ):
        self.tasks_run = tasks_run
        self.tasks_remaining = tasks_remaining
        self.wait_timeout_ns = wait_timeout_ns
        self.events_polled = events_polled
        self.completions_dispatched = completions_dispatched
        self.timers_fired = timers_fired

    def __eq__(self, other: Self) -> Bool:
        return (
            self.tasks_run == other.tasks_run
            and self.tasks_remaining == other.tasks_remaining
            and self.wait_timeout_ns == other.wait_timeout_ns
            and self.events_polled == other.events_polled
            and self.completions_dispatched == other.completions_dispatched
            and self.timers_fired == other.timers_fired
        )


struct ShutdownReport(Copyable, Equatable, Movable):
    """Summary of an ordered `Shard.shutdown()` sequence."""

    var completed_cleanly: Bool
    var cancel_all_retries: Int
    var wait_iterations: Int
    var completions_dispatched: Int
    var remaining_in_flight: Int
    var discarded_completed: Int
    var reclaimed_chunks: Int
    var closed_fds: Int
    var pools_freed: Bool
    var stuck_tokens: List[OpToken]
    var stuck_fds: List[Int32]

    def __init__(
        out self,
        completed_cleanly: Bool = False,
        cancel_all_retries: Int = 0,
        wait_iterations: Int = 0,
        completions_dispatched: Int = 0,
        remaining_in_flight: Int = 0,
        discarded_completed: Int = 0,
        reclaimed_chunks: Int = 0,
        closed_fds: Int = 0,
        pools_freed: Bool = False,
        var stuck_tokens: List[OpToken] = List[OpToken](),
        var stuck_fds: List[Int32] = List[Int32](),
    ):
        self.completed_cleanly = completed_cleanly
        self.cancel_all_retries = cancel_all_retries
        self.wait_iterations = wait_iterations
        self.completions_dispatched = completions_dispatched
        self.remaining_in_flight = remaining_in_flight
        self.discarded_completed = discarded_completed
        self.reclaimed_chunks = reclaimed_chunks
        self.closed_fds = closed_fds
        self.pools_freed = pools_freed
        self.stuck_tokens = stuck_tokens^
        self.stuck_fds = stuck_fds^

    def __eq__(self, other: Self) -> Bool:
        return (
            self.completed_cleanly == other.completed_cleanly
            and self.cancel_all_retries == other.cancel_all_retries
            and self.wait_iterations == other.wait_iterations
            and self.completions_dispatched == other.completions_dispatched
            and self.remaining_in_flight == other.remaining_in_flight
            and self.discarded_completed == other.discarded_completed
            and self.reclaimed_chunks == other.reclaimed_chunks
            and self.closed_fds == other.closed_fds
            and self.pools_freed == other.pools_freed
            and self.stuck_tokens == other.stuck_tokens
            and self.stuck_fds == other.stuck_fds
        )


struct Shard[B: Backend & Movable & Deinitable](Movable):
    """Single-threaded event-loop shard owning a `Backend`, buffer pools,
    `TimerQueue`, and ready task queue.
    """

    comptime TASK_BUDGET: Int = 64
    comptime COMPLETION_BUDGET: Int = 64

    var backend: Self.B
    var _leases: LeasePool
    var _local_chunk_active: List[Bool]
    var _timers: TimerQueue
    var _ready_tasks: List[ReadyTask]
    var _ready_head: Int
    var _executed_tasks: List[UInt64]
    var _events: List[Event]
    var _event_head: Int
    var _op_regs: List[OpRegistration]
    var _timer_wake_tasks: List[Tuple[UInt64, UInt64]]
    var shutting_down: Bool
    var _pools_freed: Bool
    var _record_dispatched_events: Bool
    var _dispatched_events: List[Event]
    var _shard_id: Int
    var _ring_dir: Optional[Pointer[ShardRingDirectory, MutUntrackedOrigin]]
    var _inbox: List[CrossShardMsg]
    var _has_msg_handler: Bool
    var _msg_handler: MsgHandler

    def __init__(
        out self,
        var backend: Self.B,
        num_buffers: Int = 16,
        buffer_size: Int = 4096,
    ) raises:
        if num_buffers <= 0 or num_buffers > 65536:
            raise Error("num_buffers must be in 1..65536")
        if buffer_size <= 0:
            raise Error("buffer_size must be positive")

        self.backend = backend^
        self._leases = LeasePool(num_buffers, buffer_size)
        self._local_chunk_active = List[Bool](length=num_buffers, fill=False)
        self._timers = TimerQueue()
        self._ready_tasks = List[ReadyTask](capacity=64)
        self._ready_head = 0
        self._executed_tasks = List[UInt64](capacity=64)
        self._events = List[Event](capacity=64)
        self._event_head = 0
        self._op_regs = List[OpRegistration](capacity=64)
        self._timer_wake_tasks = List[Tuple[UInt64, UInt64]](capacity=16)
        self.shutting_down = False
        self._pools_freed = False
        self._record_dispatched_events = False
        self._dispatched_events = List[Event]()
        self._shard_id = 0
        self._ring_dir = None
        self._inbox = List[CrossShardMsg](capacity=16)
        self._has_msg_handler = False
        self._msg_handler = _noop_shard_msg_handler

    def __init__(
        out self: Shard[SimBackend],
        num_buffers: Int = 16,
        buffer_size: Int = 4096,
        op_capacity: Int = 64,
        seed: UInt64 = 0x1234_5678_9ABC_DEF0,
    ) raises:
        if num_buffers <= 0 or num_buffers > 65536:
            raise Error("num_buffers must be in 1..65536")
        if buffer_size <= 0:
            raise Error("buffer_size must be positive")

        self.backend = SimBackend(
            capacity=op_capacity,
            num_leases=num_buffers,
            lease_size=buffer_size,
            num_recv_chunks=num_buffers,
            recv_chunk_size=buffer_size,
            seed=seed,
        )
        self._leases = LeasePool(num_buffers, buffer_size)
        self._local_chunk_active = List[Bool](length=num_buffers, fill=False)
        self._timers = TimerQueue()
        self._ready_tasks = List[ReadyTask](capacity=64)
        self._ready_head = 0
        self._executed_tasks = List[UInt64](capacity=64)
        self._events = List[Event](capacity=64)
        self._event_head = 0
        self._op_regs = List[OpRegistration](capacity=64)
        self._timer_wake_tasks = List[Tuple[UInt64, UInt64]](capacity=16)
        self.shutting_down = False
        self._pools_freed = False
        self._record_dispatched_events = False
        self._dispatched_events = List[Event]()
        self._shard_id = 0
        self._ring_dir = None
        self._inbox = List[CrossShardMsg](capacity=16)
        self._has_msg_handler = False
        self._msg_handler = _noop_shard_msg_handler

    @staticmethod
    def sim(
        num_buffers: Int = 16,
        buffer_size: Int = 4096,
        op_capacity: Int = 64,
        seed: UInt64 = 0x1234_5678_9ABC_DEF0,
    ) raises -> Shard[SimBackend]:
        """Create a `Shard[SimBackend]` with deterministic simulator defaults."""
        return Shard[SimBackend](
            num_buffers=num_buffers,
            buffer_size=buffer_size,
            op_capacity=op_capacity,
            seed=seed,
        )

    @staticmethod
    def uring(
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
    ) raises -> Shard[UringBackend]:
        """Create a `Shard[UringBackend]` backed by a real Linux io_uring instance."""
        var backend = UringBackend(
            sq_entries=sq_entries,
            cq_entries=cq_entries,
            flags=flags,
            op_capacity=op_capacity,
            num_leases=num_leases,
            lease_size=lease_size,
            num_recv_chunks=num_recv_chunks,
            recv_chunk_size=recv_chunk_size,
            recv_bgid=recv_bgid,
            iowq_max_bounded=iowq_max_bounded,
            iowq_max_unbounded=iowq_max_unbounded,
        )
        return Shard[UringBackend](
            backend^,
            num_buffers=num_leases,
            buffer_size=lease_size,
        )

    # --- Lease & RecvChunk ownership ---

    def is_shutting_down(self) -> Bool:
        return self.shutting_down

    def pools_freed(self) -> Bool:
        return self._pools_freed

    def enable_event_recording(mut self, enabled: Bool = True):
        self._record_dispatched_events = enabled

    def drain_dispatched_events(mut self) -> List[Event]:
        var out = self._dispatched_events^
        self._dispatched_events = List[Event]()
        return out^

    def available_leases(self) -> Int:
        return self._leases.available()

    def acquire_lease(mut self) raises -> Lease:
        if self.shutting_down or self._pools_freed:
            raise Error("Shard is shutting down: cannot acquire lease")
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

    def return_lease(mut self, var lease: Lease):
        self._leases.release(lease^)

    def make_recv_chunk(
        mut self,
        index: UInt16,
        length: Int,
        offset: Int = 0,
    ) raises -> RecvChunk:
        var slot = Int(index)
        var num_buffers = self._leases.capacity()
        var buffer_size = self._leases.lease_size()
        if slot < 0 or slot >= num_buffers:
            raise Error("recv chunk index out of range")
        if offset < 0 or length < 0 or offset + length > buffer_size:
            raise Error("recv chunk slice out of buffer bounds")
        self._local_chunk_active[slot] = True
        return RecvChunk(index, length, offset, self._leases.generation(slot))

    def take_chunk(mut self, event: Event) raises -> RecvChunk:
        return self.backend.take_chunk(event)

    def chunk_bytes(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, origin_of(self, chunk)]:
        var slot = Int(chunk.index)
        if (
            slot >= 0
            and slot < len(self._local_chunk_active)
            and self._local_chunk_active[slot]
        ):
            var num_bufs = self._leases.capacity()
            var buf_size = self._leases.lease_size()
            if (
                slot >= num_bufs
                or chunk.offset < 0
                or chunk.length <= 0
                or chunk.offset >= buf_size
            ):
                return Span[UInt8, origin_of(self, chunk)](
                    unsafe_ptr=self._leases._storage.unsafe_ptr()
                    .unsafe_mut_cast[False]()
                    .unsafe_origin_cast[origin_of(self, chunk)](),
                    length=0,
                )
            var avail = buf_size - chunk.offset
            var length = chunk.length if chunk.length <= avail else avail
            var base_offset = slot * buf_size + chunk.offset
            return Span[UInt8, origin_of(self, chunk)](
                unsafe_ptr=self._leases._storage.unsafe_ptr()
                .unsafe_offset(base_offset)
                .unsafe_mut_cast[False]()
                .unsafe_origin_cast[origin_of(self, chunk)](),
                length=length,
            )

        var inner = self.backend.chunk_bytes_raw(chunk)
        return Span[UInt8, origin_of(self, chunk)](
            unsafe_ptr=inner.unsafe_ptr().unsafe_origin_cast[
                origin_of(self, chunk)
            ](),
            length=len(inner),
        )

    def return_chunk(mut self, var chunk: RecvChunk):
        var slot = Int(chunk.index)
        if (
            slot >= 0
            and slot < len(self._local_chunk_active)
            and self._local_chunk_active[slot]
        ):
            _ = chunk^.into_index()
            self._local_chunk_active[slot] = False
            return
        self.backend.return_chunk(chunk^)

    # --- Ready Task Queue ---

    def ready_task_count(self) -> Int:
        return len(self._ready_tasks) - self._ready_head

    def enqueue_task(
        mut self,
        task_id: UInt64,
        token: OpToken = OpToken(0),
    ):
        self._ready_tasks.append(ReadyTask(task_id, token))

    def enqueue_task(
        mut self,
        task_id: UInt64,
        callback: TaskCallback,
        token: OpToken = OpToken(0),
    ):
        self._ready_tasks.append(ReadyTask(task_id, callback, token))

    def _pop_ready_task(mut self) -> Optional[ReadyTask]:
        if self._ready_head >= len(self._ready_tasks):
            return None
        var task = self._ready_tasks[self._ready_head].copy()
        self._ready_head += 1
        if self._ready_head == len(self._ready_tasks):
            self._ready_tasks.clear()
            self._ready_head = 0
        elif self._ready_head >= 64 and self._ready_head * 2 >= len(
            self._ready_tasks
        ):
            var rem = len(self._ready_tasks) - self._ready_head
            var compacted = List[ReadyTask](capacity=rem)
            for i in range(self._ready_head, len(self._ready_tasks)):
                compacted.append(self._ready_tasks[i].copy())
            self._ready_tasks = compacted^
            self._ready_head = 0
        return task^

    def drain_executed_tasks(mut self) -> List[UInt64]:
        var out = self._executed_tasks^
        self._executed_tasks = List[UInt64](capacity=64)
        return out^

    # --- Op Handler / Task Registration ---

    def register_op_task(mut self, token: OpToken, task_id: UInt64):
        self._op_regs.append(OpRegistration(token, task_id))

    def register_op_handler(mut self, token: OpToken, handler: OpHandler):
        self._op_regs.append(OpRegistration(token, handler))

    def register_op_handler(
        mut self,
        token: OpToken,
        task_id: UInt64,
        handler: OpHandler,
    ):
        self._op_regs.append(OpRegistration(token, task_id, handler))

    def submit_send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        task_id: UInt64 = 0,
    ) raises -> OpToken:
        if self.shutting_down:
            self.return_lease(lease^)
            raise Error("Shard is shutting down: new submissions rejected")
        var tok = self.backend.send(fd, lease^, length)
        if task_id != 0:
            self.register_op_task(tok, task_id)
        return tok

    def submit_read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        task_id: UInt64 = 0,
        buf_offset: UInt32 = 0,
    ) raises -> OpToken:
        if self.shutting_down:
            self.return_lease(lease^)
            raise Error("Shard is shutting down: new submissions rejected")
        var tok = self.backend.read(fd, lease^, length, offset, buf_offset)
        if task_id != 0:
            self.register_op_task(tok, task_id)
        return tok

    def submit_write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        task_id: UInt64 = 0,
        buf_offset: UInt32 = 0,
    ) raises -> OpToken:
        if self.shutting_down:
            self.return_lease(lease^)
            raise Error("Shard is shutting down: new submissions rejected")
        var tok = self.backend.write(fd, lease^, length, offset, buf_offset)
        if task_id != 0:
            self.register_op_task(tok, task_id)
        return tok

    def submit_sync(
        mut self,
        fd: Int32,
        mode: SyncMode = SyncMode.FULL,
        task_id: UInt64 = 0,
    ) raises -> OpToken:
        if self.shutting_down:
            raise Error("Shard is shutting down: new submissions rejected")
        var tok = self.backend.sync(fd, mode)
        if task_id != 0:
            self.register_op_task(tok, task_id)
        return tok

    def cancel(mut self, token: OpToken) raises -> Bool:
        """Request cancellation of an in-flight operation."""
        return self.backend.cancel(token)

    # --- Cross-Shard MSG_RING Channel ---

    def ring_fd(self) -> Int32:
        return self.backend.ring_fd()

    def shard_id(self) -> Int:
        return self._shard_id

    def set_shard_id(mut self, shard_id: Int):
        self._shard_id = shard_id

    def set_ring_directory(
        mut self, dir_ptr: Pointer[ShardRingDirectory, ImmAnyOrigin]
    ):
        """Attach the read-only `ShardRingDirectory` published at startup barrier."""
        self._ring_dir = (
            dir_ptr.unsafe_mut_cast[True]()
            .unsafe_origin_cast[MutUntrackedOrigin]()
        )

    def set_msg_handler(mut self, handler: MsgHandler):
        """Register the shard's cross-shard inbox handler."""
        self._has_msg_handler = True
        self._msg_handler = handler

    def clear_msg_handler(mut self):
        self._has_msg_handler = False
        self._msg_handler = _noop_shard_msg_handler

    def inbox_count(self) -> Int:
        return len(self._inbox)

    def drain_inbox(mut self) -> List[CrossShardMsg]:
        var out = self._inbox^
        self._inbox = List[CrossShardMsg](capacity=16)
        return out^

    def _send_msg_fd_unchecked(
        mut self,
        target_ring_fd: Int32,
        payload_len: UInt32,
        tag: UInt32,
        gen_or_src_shard: Optional[UInt32] = None,
        task_id: UInt64 = 0,
    ) raises -> OpToken:
        if self.shutting_down:
            raise Error("Shard is shutting down: send_msg rejected")
        var src = (
            gen_or_src_shard.unsafe_value()
            if gen_or_src_shard
            else UInt32(self._shard_id)
        )
        var tok = self.backend.send_msg(target_ring_fd, payload_len, src, tag)
        if task_id != 0:
            self.register_op_task(tok, task_id)
        return tok

    def send_msg_fd(
        mut self,
        target_ring_fd: Int32,
        payload_len: UInt32,
        tag: UInt32,
        gen_or_src_shard: Optional[UInt32] = None,
        task_id: UInt64 = 0,
    ) raises -> OpToken:
        if tag >= SYSTEM_MSG_TAG_MIN:
            raise Error(
                "Shard.send_msg_fd: tag in reserved system range"
                " 0xFFFF_FFF0..0xFFFF_FFFF"
            )
        return self._send_msg_fd_unchecked(
            target_ring_fd, payload_len, tag, gen_or_src_shard, task_id
        )

    def send_msg(
        mut self,
        target_shard_id: Int,
        payload_len: UInt32,
        tag: UInt32,
        gen_or_src_shard: Optional[UInt32] = None,
        task_id: UInt64 = 0,
    ) raises -> OpToken:
        if tag >= SYSTEM_MSG_TAG_MIN:
            raise Error(
                "Shard.send_msg: tag in reserved system range"
                " 0xFFFF_FFF0..0xFFFF_FFFF"
            )
        if not self._ring_dir:
            raise Error("Shard.send_msg: ring directory not attached")
        var target_fd = self._ring_dir.unsafe_value()[].ring_fd(
            target_shard_id
        )
        return self._send_msg_fd_unchecked(
            target_fd, payload_len, tag, gen_or_src_shard, task_id
        )

    def _send_system_msg(
        mut self,
        target_shard_id: Int,
        payload_len: UInt32,
        tag: UInt32,
        gen_or_src_shard: Optional[UInt32] = None,
        task_id: UInt64 = 0,
    ) raises -> OpToken:
        """Internal system message helper for `MultiShardCoordinator`."""
        if tag < SYSTEM_MSG_TAG_MIN:
            raise Error(
                "Shard._send_system_msg: tag must be in reserved system range"
                " 0xFFFF_FFF0..0xFFFF_FFFF"
            )
        if not self._ring_dir:
            raise Error("Shard._send_system_msg: ring directory not attached")
        var target_fd = self._ring_dir.unsafe_value()[].ring_fd(
            target_shard_id
        )
        return self._send_msg_fd_unchecked(
            target_fd, payload_len, tag, gen_or_src_shard, task_id
        )

    # --- Timers ---

    def after(
        mut self,
        duration_ns: UInt64,
        callback: TimerCallback,
    ) -> UInt64:
        """Schedule a timer to fire after `duration_ns` nanoseconds with `callback`."""
        return self._timers.schedule_after(
            self.now_ns(), duration_ns, OpToken(0), callback
        )

    def now_ns(self) -> UInt64:
        return self.backend.now_ns()

    def timer_count(self) -> Int:
        return self._timers.len()

    def next_timer_deadline_ns(self) -> Optional[UInt64]:
        return self._timers.next_deadline_ns()

    def schedule_timer(
        mut self,
        deadline_ns: UInt64,
        token: OpToken = OpToken(0),
    ) -> UInt64:
        return self._timers.schedule(deadline_ns, token)

    def schedule_timer(
        mut self,
        deadline_ns: UInt64,
        token: OpToken,
        callback: TimerCallback,
    ) -> UInt64:
        return self._timers.schedule(deadline_ns, token, callback)

    def schedule_timer_after(
        mut self,
        delay_ns: UInt64,
        token: OpToken = OpToken(0),
    ) -> UInt64:
        return self._timers.schedule_after(self.now_ns(), delay_ns, token)

    def schedule_timer_after(
        mut self,
        delay_ns: UInt64,
        token: OpToken,
        callback: TimerCallback,
    ) -> UInt64:
        return self._timers.schedule_after(
            self.now_ns(), delay_ns, token, callback
        )

    def schedule_timer_task(
        mut self,
        deadline_ns: UInt64,
        task_id: UInt64,
    ) -> UInt64:
        var tid = self._timers.schedule(deadline_ns, OpToken(task_id))
        self._timer_wake_tasks.append((tid, task_id))
        return tid

    def cancel_timer(mut self, timer_id: UInt64) -> Bool:
        var removed = self._timers.cancel(timer_id)
        if removed:
            for i in range(len(self._timer_wake_tasks)):
                if self._timer_wake_tasks[i][0] == timer_id:
                    var last = len(self._timer_wake_tasks) - 1
                    if i != last:
                        self._timer_wake_tasks[i] = self._timer_wake_tasks[last]
                    _ = self._timer_wake_tasks.pop()
                    break
        return removed

    def _compute_wait_timeout_ns(self, tasks_remaining: Int) -> UInt64:
        if tasks_remaining > 0:
            return UInt64(0)
        var next_dl = self._timers.next_deadline_ns()
        if not next_dl:
            return UInt64.MAX
        var dl = next_dl.unsafe_value()
        var now = self.now_ns()
        return (dl - now) if dl > now else UInt64(0)

    def _dispatch_event(mut self, event: Event):
        if self._record_dispatched_events:
            self._dispatched_events.append(event.copy())
        if TokenCodec.decode_kind(event.token.raw) == TokenCodec.MSG:
            var msg = CrossShardMsg.from_event(event)
            self._inbox.append(msg)
            if self._has_msg_handler:
                self._msg_handler(msg)
            return
        var i = 0
        while i < len(self._op_regs):
            if self._op_regs[i].token == event.token:
                var reg = self._op_regs[i].copy()
                if reg.has_handler:
                    reg.handler(event)
                if reg.task_id != 0:
                    self.enqueue_task(reg.task_id, event.token)
                if event.final:
                    var last = len(self._op_regs) - 1
                    if i != last:
                        self._op_regs[i] = self._op_regs[last].copy()
                    _ = self._op_regs.pop()
                    continue
            i += 1

    def _take_timer_wake_task(mut self, timer_id: UInt64) -> Optional[UInt64]:
        for i in range(len(self._timer_wake_tasks)):
            if self._timer_wake_tasks[i][0] == timer_id:
                var task_id = self._timer_wake_tasks[i][1]
                var last = len(self._timer_wake_tasks) - 1
                if i != last:
                    self._timer_wake_tasks[i] = self._timer_wake_tasks[last]
                _ = self._timer_wake_tasks.pop()
                return task_id
        return None

    def pending_events(self) -> Int:
        return len(self._events) - self._event_head

    # --- 4-Step Event Loop Tick ---

    def tick(
        mut self,
        task_budget: Int = Self.TASK_BUDGET,
        completion_budget: Int = Self.COMPLETION_BUDGET,
    ) raises -> TickStats:
        """Execute one 4-step event-loop tick:
        1. Drain ready tasks up to `task_budget` (default 64).
        2. Compute `timeout_ns` from `TimerQueue.next_deadline_ns()` (or `0` if
           tasks remain ready after budget) and call `backend.wait(events, timeout_ns)`.
        3. Dispatch up to `completion_budget` (default 64) completions from `events`
           to task/op handlers.
        4. Pop and fire all timers with `deadline_ns <= now_ns`.
        """
        # Step 1: Drain ready tasks up to task_budget
        var tasks_run = 0
        while tasks_run < task_budget:
            var opt = self._pop_ready_task()
            if not opt:
                break
            var task = opt.take()
            task.run()
            self._executed_tasks.append(task.task_id)
            tasks_run += 1

        var tasks_remaining = self.ready_task_count()

        # Step 2: Compute timeout_ns and wait on backend
        var timeout_ns = self._compute_wait_timeout_ns(tasks_remaining)
        var polled = self.backend.wait(
            self._events,
            timeout_ns,
            completion_budget,
        )

        # Step 3: Dispatch up to completion_budget completions
        var dispatched = 0
        while (
            dispatched < completion_budget
            and self._event_head < len(self._events)
        ):
            var ev = self._events[self._event_head].copy()
            self._event_head += 1
            self._dispatch_event(ev)
            dispatched += 1

        if self._event_head == len(self._events):
            self._events.clear()
            self._event_head = 0
        elif self._event_head >= 64 and self._event_head * 2 >= len(
            self._events
        ):
            var rem = len(self._events) - self._event_head
            var compacted = List[Event](capacity=rem)
            for i in range(self._event_head, len(self._events)):
                compacted.append(self._events[i].copy())
            self._events = compacted^
            self._event_head = 0

        # Step 4: Pop and fire all expired timers
        var now = self.now_ns()
        var expired = List[TimerEntry]()
        var fired = self._timers.pop_expired(now, expired)
        for i in range(len(expired)):
            expired[i].fire()
            var wake_task = self._take_timer_wake_task(expired[i].timer_id)
            if wake_task:
                self.enqueue_task(wake_task.unsafe_value(), expired[i].token)

        return TickStats(
            tasks_run=tasks_run,
            tasks_remaining=tasks_remaining,
            wait_timeout_ns=timeout_ns,
            events_polled=polled,
            completions_dispatched=dispatched,
            timers_fired=fired,
        )

    def _drain_pending_events(mut self) -> Int:
        var dispatched = 0
        while self._event_head < len(self._events):
            var ev = self._events[self._event_head].copy()
            self._event_head += 1
            self._dispatch_event(ev)
            dispatched += 1
        self._events.clear()
        self._event_head = 0
        return dispatched

    def shutdown(
        mut self,
        timeout_ns: UInt64 = UInt64(1_000_000_000),
    ) raises -> ShutdownReport:
        """Execute the 5-step ordered shutdown sequence:
        1. Set `shutting_down = True` (rejects new submissions).
        2. Submit `cancel_all` (`IORING_ASYNC_CANCEL_ANY`), retrying on SQ-full.
        3. Loop `wait` + dispatch until `in_flight_count() == 0` or `now_ns >= deadline`.
        4. If completed within deadline: `discard` Completed slots, reclaim all
           `RecvChunk`s, close simulated fds, and free pools.
        5. If deadline exceeded: skip unmap/free and exit cleanly without
           touching active buffers.
        """
        # Step 1: Reject new submissions.
        self.shutting_down = True
        self.backend.begin_shutdown()

        var start_ns = self.now_ns()
        var shutdown_deadline_ns = (
            UInt64.max
            if timeout_ns > UInt64.max - start_ns
            else start_ns + timeout_ns
        )

        # Step 2: Submit cancel_all with SQ-full retry loop.
        var cancel_retries = 0
        var dispatched_total = 0
        while not self.backend.try_cancel_all():
            cancel_retries += 1
            if self.now_ns() >= shutdown_deadline_ns:
                break
            var remaining = shutdown_deadline_ns - self.now_ns()
            var step_ns = UInt64(1) if remaining > UInt64(0) else UInt64(0)
            _ = self.backend.wait(self._events, step_ns, Self.COMPLETION_BUDGET)
            dispatched_total += self._drain_pending_events()

        # Step 3: Loop wait + dispatch until in_flight_count == 0 or deadline reached.
        var wait_iters = 0
        while (
            self.backend.in_flight_count() > 0
            and self.now_ns() < shutdown_deadline_ns
        ):
            wait_iters += 1
            var remaining = shutdown_deadline_ns - self.now_ns()
            var polled = self.backend.wait(
                self._events, remaining, Self.COMPLETION_BUDGET
            )
            dispatched_total += self._drain_pending_events()
            if polled == 0 and self.now_ns() >= shutdown_deadline_ns:
                break

        # Step 4 vs Step 5:
        var remaining_in_flight = self.backend.in_flight_count()
        if remaining_in_flight == 0:
            var discarded = self.backend.discard_completed()
            var reclaimed = self.backend.reclaim_all_chunks()
            for i in range(len(self._local_chunk_active)):
                self._local_chunk_active[i] = False
            var closed = self.backend.close_fds()

            self._leases.free_pool()
            self._local_chunk_active.clear()
            self._ready_tasks.clear()
            self._ready_head = 0
            self._events.clear()
            self._event_head = 0
            self._op_regs.clear()
            self._timer_wake_tasks.clear()
            self._inbox.clear()
            self.backend.free_pools()
            self._pools_freed = True

            return ShutdownReport(
                completed_cleanly=True,
                cancel_all_retries=cancel_retries,
                wait_iterations=wait_iters,
                completions_dispatched=dispatched_total,
                remaining_in_flight=0,
                discarded_completed=discarded,
                reclaimed_chunks=reclaimed,
                closed_fds=closed,
                pools_freed=True,
            )

        # Step 5: Deadline exceeded - skip unmap/free, exit cleanly.
        var stuck_tokens = self.backend.in_flight_tokens()
        var stuck_fds = self.backend.open_fds()
        return ShutdownReport(
            completed_cleanly=False,
            cancel_all_retries=cancel_retries,
            wait_iterations=wait_iters,
            completions_dispatched=dispatched_total,
            remaining_in_flight=remaining_in_flight,
            discarded_completed=0,
            reclaimed_chunks=0,
            closed_fds=0,
            pools_freed=False,
            stuck_tokens=stuck_tokens^,
            stuck_fds=stuck_fds^,
        )

    def close(deinit self):
        pass
