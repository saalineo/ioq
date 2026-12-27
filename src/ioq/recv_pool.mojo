from std.os import abort
from src.ioq.token import next_generation
from src.ioq.types import Event, OpKind, OpToken, RecvChunk


struct RecvBufState(Copyable, Equatable, ImplicitlyCopyable, Movable, Writable):
    """Lifecycle state of a provided receive-ring buffer."""

    var code: UInt8

    comptime Idle = RecvBufState(0)
    comptime Pending = RecvBufState(1)
    comptime Taken = RecvBufState(2)

    def __init__(out self, code: UInt8):
        self.code = code

    def __eq__(self, other: Self) -> Bool:
        return self.code == other.code

    def name(self) -> StaticString:
        if self.code == Self.Idle.code:
            return "Idle"
        if self.code == Self.Pending.code:
            return "Pending"
        if self.code == Self.Taken.code:
            return "Taken"
        return "Unknown"

    def write_to(self, mut writer: Some[Writer]):
        writer.write(self.name())


@fieldwise_init
struct RecvBufEntry(Copyable, Equatable, ImplicitlyCopyable, Movable):
    """Per-buffer state and generation counter in `RecvRingTracker`."""

    var state: RecvBufState
    var gen: UInt32

    def __init__(out self):
        self.state = RecvBufState.Idle
        self.gen = 0

    def __eq__(self, other: Self) -> Bool:
        return self.state == other.state and self.gen == other.gen


struct RecvRingTracker(Movable):
    """Tracks provided receive-ring buffer states (`Idle`, `Pending`, `Taken`)
    and per-buffer `generation` counters across kernel deliveries, user takes,
    chunk returns, and per-wait reclamation.
    """

    var _num_chunks: Int
    var _idle_count: Int
    var _entries: List[RecvBufEntry]
    var _ring_returns: List[UInt16]

    def __init__(out self, num_chunks: Int):
        if num_chunks <= 0 or num_chunks > 65536:
            abort("RecvRingTracker num_chunks must be in 1..65536")

        self._num_chunks = num_chunks
        self._idle_count = num_chunks
        self._entries = List[RecvBufEntry](length=num_chunks, fill=RecvBufEntry())
        self._ring_returns = List[UInt16](capacity=num_chunks)

    def num_chunks(self) -> Int:
        return self._num_chunks

    def idle_count(self) -> Int:
        return self._idle_count

    def entry(self, id: UInt16) -> RecvBufEntry:
        var idx = Int(id)
        if idx < 0 or idx >= self._num_chunks:
            abort("RecvRingTracker.entry buffer id out of bounds")
        return self._entries[idx]

    def state(self, id: UInt16) -> RecvBufState:
        return self.entry(id).state

    def generation(self, id: UInt16) -> UInt32:
        return self.entry(id).gen

    def pending_ring_return_count(self) -> Int:
        return len(self._ring_returns)

    def count_in_state(self, target: RecvBufState) -> Int:
        var count = 0
        for i in range(self._num_chunks):
            if self._entries[i].state == target:
                count += 1
        return count

    def on_kernel_deliver(mut self, id: UInt16, mut event: Event):
        """Record kernel delivery of chunk `id`: Idle -> Pending, bump gen, attach to Event."""
        var idx = Int(id)
        if idx < 0 or idx >= self._num_chunks:
            abort("RecvRingTracker.on_kernel_deliver buffer id out of bounds")
        if self._entries[idx].state != RecvBufState.Idle:
            abort("RecvRingTracker.on_kernel_deliver buffer is not Idle")

        self._entries[idx].state = RecvBufState.Pending
        self._idle_count -= 1
        self._entries[idx].gen = next_generation(self._entries[idx].gen)
        event.buf_id = id
        event.chunk_generation = self._entries[idx].gen

    def deliver_event(
        mut self,
        id: UInt16,
        token: OpToken,
        length: Int32,
        flags: UInt32 = 0,
        op_kind: OpKind = OpKind.RECV_MULTISHOT,
    ) -> Event:
        """Create a completion `Event` and stamp it via `on_kernel_deliver`."""
        var ev = Event(
            token=token,
            res=length,
            flags=flags,
            buf_id=id,
            final=False,
            err=0,
            op_kind=op_kind,
        )
        self.on_kernel_deliver(id, ev)
        return ev^

    def take_chunk(mut self, event: Event) -> RecvChunk:
        """Claim a Pending chunk from an `Event`, transitioning Pending -> Taken.

        Aborts if `event.buf_id` is missing/out-of-bounds, `event.res < 0`,
        buffer state is not `Pending`, or `event.chunk_generation != gen`.
        """
        if not Bool(event.buf_id):
            abort("RecvRingTracker.take_chunk event has no buf_id")

        var id = event.buf_id.unsafe_value()
        var idx = Int(id)
        if idx < 0 or idx >= self._num_chunks:
            abort("RecvRingTracker.take_chunk buffer id out of bounds")
        if event.res < 0:
            abort("RecvRingTracker.take_chunk negative event result")
        if event.err != 0:
            abort("RecvRingTracker.take_chunk error event")
        if self._entries[idx].state != RecvBufState.Pending:
            abort("RecvRingTracker.take_chunk buffer is not Pending")
        if event.chunk_generation != self._entries[idx].gen:
            abort("RecvRingTracker.take_chunk stale chunk_generation")

        self._entries[idx].state = RecvBufState.Taken
        return RecvChunk(id, Int(event.res), 0, self._entries[idx].gen)

    def return_chunk(mut self, var chunk: RecvChunk):
        """Consume a `RecvChunk`, transition Taken -> Idle, and queue id for ring return."""
        var gen = chunk.generation
        var id = chunk^.into_id()
        var idx = Int(id)
        if idx < 0 or idx >= self._num_chunks:
            abort("RecvRingTracker.return_chunk buffer id out of bounds")
        if self._entries[idx].state != RecvBufState.Taken:
            abort("RecvRingTracker.return_chunk buffer is not Taken")
        if gen != self._entries[idx].gen:
            abort("RecvRingTracker.return_chunk generation mismatch")

        self._entries[idx].state = RecvBufState.Idle
        self._idle_count += 1
        self._ring_returns.append(id)

    def reclaim_untaken(mut self) -> Int:
        """Reclaim all `Pending` buffers back to `Idle` and bump their generations.

        Called at the start of `wait()` so untaken chunks are returned to the ring
        and stale `Event` copies can no longer call `take_chunk`.
        """
        var reclaimed = 0
        for idx in range(self._num_chunks):
            if self._entries[idx].state == RecvBufState.Pending:
                self._entries[idx].state = RecvBufState.Idle
                self._idle_count += 1
                self._entries[idx].gen = next_generation(
                    self._entries[idx].gen
                )
                self._ring_returns.append(UInt16(idx))
                reclaimed += 1
        return reclaimed

    def drain_ring_returns(mut self) -> List[UInt16]:
        """Drain all buffer IDs queued to be returned to the kernel buffer ring."""
        var drained = self._ring_returns^
        self._ring_returns = List[UInt16](capacity=self._num_chunks)
        return drained^

    def reclaim_all(mut self) -> Int:
        """Reclaim all `Pending` and `Taken` buffers back to `Idle` and bump generations."""
        var reclaimed = 0
        for idx in range(self._num_chunks):
            if self._entries[idx].state != RecvBufState.Idle:
                self._entries[idx].state = RecvBufState.Idle
                self._idle_count += 1
                self._entries[idx].gen = next_generation(
                    self._entries[idx].gen
                )
                self._ring_returns.append(UInt16(idx))
                reclaimed += 1
        return reclaimed

    def free_pool(mut self):
        """Release tracker metadata during clean shutdown."""
        self._entries.clear()
        self._ring_returns.clear()
        self._num_chunks = 0
        self._idle_count = 0

    def close(deinit self):
        pass
