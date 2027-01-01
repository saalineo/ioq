from std.os import abort
from src.ioq.token import TokenCodec, next_generation
from src.ioq.types import Event, Lease, OpKind, OpToken, RecvChunk


comptime F_BUFFER: UInt32 = 1 << 0
comptime F_MORE: UInt32 = 1 << 1
comptime F_SOCK_NONEMPTY: UInt32 = 1 << 2
comptime F_NOTIF: UInt32 = 1 << 3


struct OpState(Copyable, Equatable, ImplicitlyCopyable, Movable, Writable):
    """Lifecycle state of an OpTable slot."""

    var code: UInt8

    comptime Free = OpState(0)
    comptime InFlight = OpState(1)
    comptime Cancelling = OpState(2)
    comptime Completed = OpState(3)

    def __init__(out self, code: UInt8):
        self.code = code

    def __eq__(self, other: Self) -> Bool:
        return self.code == other.code

    def name(self) -> StaticString:
        if self.code == Self.Free.code:
            return "Free"
        if self.code == Self.InFlight.code:
            return "InFlight"
        if self.code == Self.Cancelling.code:
            return "Cancelling"
        if self.code == Self.Completed.code:
            return "Completed"
        return "Unknown"

    def write_to(self, mut writer: Some[Writer]):
        writer.write(self.name())


struct OpSlot(Copyable, Movable):
    """Per-operation slot stored in OpTable."""

    var state: OpState
    var generation: UInt32
    var op_kind: OpKind
    var has_lease: Bool
    var lease_index: UInt32
    var lease_offset: UInt32
    var lease_length: UInt32
    var saved_result: Int
    var saved_error: Int
    var has_result: Bool
    var _lease_capacity: Int
    var _lease_generation: UInt32
    var has_chunk: Bool
    var chunk_index: UInt16
    var chunk_offset: UInt32
    var chunk_length: UInt32
    var _chunk_generation: UInt32

    def __init__(out self):
        self.state = OpState.Free
        self.generation = 0
        self.op_kind = OpKind.NONE
        self.has_lease = False
        self.lease_index = 0
        self.lease_offset = 0
        self.lease_length = 0
        self.saved_result = 0
        self.saved_error = 0
        self.has_result = False
        self._lease_capacity = 0
        self._lease_generation = 0
        self.has_chunk = False
        self.chunk_index = 0
        self.chunk_offset = 0
        self.chunk_length = 0
        self._chunk_generation = 0

    def _clear_payload(mut self):
        self.op_kind = OpKind.NONE
        self.has_lease = False
        self.lease_index = 0
        self.lease_offset = 0
        self.lease_length = 0
        self.saved_result = 0
        self.saved_error = 0
        self.has_result = False
        self._lease_capacity = 0
        self._lease_generation = 0
        self.has_chunk = False
        self.chunk_index = 0
        self.chunk_offset = 0
        self.chunk_length = 0
        self._chunk_generation = 0


struct OpTable(Movable):
    """Fixed-capacity operation slot table with generation-validated tokens.

    Manages the full lifecycle of in-flight io_uring operations:
      Free -> InFlight -> [Cancelling] -> Completed -> Free (with lease)
      Free -> InFlight -> [Cancelling] -> Free              (without lease)
    """

    var _capacity: Int
    var _slots: List[OpSlot]
    var _free_list: List[UInt32]
    var _abort_on_stale: Bool
    var _stale_dropped: Int

    def __init__(out self, capacity: Int, abort_on_stale: Bool = False):
        if capacity <= 0 or capacity > Int(0xFFFF_FFFF):
            abort("OpTable capacity must be in 1..0xFFFFFFFF")

        self._capacity = capacity
        self._slots = List[OpSlot](length=capacity, fill=OpSlot())
        self._free_list = List[UInt32](capacity=capacity)
        self._abort_on_stale = abort_on_stale
        self._stale_dropped = 0

        # Push in reverse order so slot 0 is allocated first.
        for i in range(capacity - 1, -1, -1):
            self._free_list.append(UInt32(i))

    def capacity(self) -> Int:
        return self._capacity

    def free_count(self) -> Int:
        return len(self._free_list)

    def active_count(self) -> Int:
        return self._capacity - len(self._free_list)

    def in_flight_count(self) -> Int:
        """Return count of slots currently in InFlight or Cancelling state."""
        var count = 0
        for i in range(self._capacity):
            var st = self._slots[i].state
            if st == OpState.InFlight or st == OpState.Cancelling:
                count += 1
        return count

    def in_flight_tokens(self) -> List[OpToken]:
        """Return tokens for all slots currently in InFlight or Cancelling state."""
        var out = List[OpToken]()
        for i in range(self._capacity):
            var st = self._slots[i].state
            if st == OpState.InFlight or st == OpState.Cancelling:
                out.append(
                    TokenCodec.encode_token(
                        TokenCodec.OP,
                        self._slots[i].generation,
                        UInt32(i),
                    )
                )
        return out^

    def completed_count(self) -> Int:
        """Return count of slots currently in Completed state."""
        var count = 0
        for i in range(self._capacity):
            if self._slots[i].state == OpState.Completed:
                count += 1
        return count

    def leases_held_count(self) -> Int:
        """Return count of non-Free slots currently holding a Lease."""
        var count = 0
        for i in range(self._capacity):
            if self._slots[i].state != OpState.Free and self._slots[i].has_lease:
                count += 1
        return count

    def chunks_held_count(self) -> Int:
        """Return count of non-Free slots currently holding a RecvChunk."""
        var count = 0
        for i in range(self._capacity):
            if self._slots[i].state != OpState.Free and self._slots[i].has_chunk:
                count += 1
        return count

    def has_capacity(self) -> Bool:
        return len(self._free_list) > 0

    def stale_dropped_count(self) -> Int:
        return self._stale_dropped

    def slot(self, index: Int) -> OpSlot:
        if index < 0 or index >= self._capacity:
            abort("OpTable.slot index out of bounds")
        return self._slots[index].copy()

    def _free_slot(mut self, idx: Int):
        self._slots[idx]._clear_payload()
        self._slots[idx].state = OpState.Free
        self._slots[idx].generation = next_generation(
            self._slots[idx].generation
        )
        self._free_list.append(UInt32(idx))

    def _alloc_slot(
        mut self,
        op_kind: OpKind,
        has_lease: Bool,
        lease_index: UInt32,
        lease_offset: UInt32,
        lease_length: UInt32,
        lease_capacity: Int,
        lease_generation: UInt32,
    ) -> OpToken:
        if len(self._free_list) == 0:
            abort("OpTable.allocate called with empty free list")

        var slot_idx = self._free_list.pop()
        var idx = Int(slot_idx)
        if self._slots[idx].state != OpState.Free:
            abort("OpTable free list corrupted: popped non-Free slot")

        self._slots[idx].state = OpState.InFlight
        self._slots[idx].op_kind = op_kind
        self._slots[idx].saved_result = 0
        self._slots[idx].saved_error = 0
        self._slots[idx].has_result = False

        if has_lease:
            self._slots[idx].has_lease = True
            self._slots[idx].lease_index = lease_index
            self._slots[idx].lease_offset = lease_offset
            self._slots[idx].lease_length = lease_length
            self._slots[idx]._lease_capacity = (
                lease_capacity if lease_capacity > 0 else Int(lease_length)
            )
            self._slots[idx]._lease_generation = lease_generation
        else:
            self._slots[idx].has_lease = False
            self._slots[idx].lease_index = 0
            self._slots[idx].lease_offset = 0
            self._slots[idx].lease_length = 0
            self._slots[idx]._lease_capacity = 0
            self._slots[idx]._lease_generation = 0

        return TokenCodec.encode_token(
            TokenCodec.OP, self._slots[idx].generation, slot_idx
        )

    def allocate(
        mut self,
        op_kind: OpKind = OpKind.NOP,
        has_lease: Bool = False,
        lease_index: UInt32 = 0,
        lease_offset: UInt32 = 0,
        lease_length: UInt32 = 0,
        lease_capacity: Int = 0,
        lease_generation: UInt32 = 0,
    ) -> OpToken:
        """Allocate a Free slot and transition it to InFlight. Aborts if full."""
        return self._alloc_slot(
            op_kind,
            has_lease,
            lease_index,
            lease_offset,
            lease_length,
            lease_capacity,
            lease_generation,
        )

    def allocate(
        mut self,
        op_kind: OpKind,
        var lease: Lease,
        lease_offset: UInt32 = 0,
        lease_length: UInt32 = 0,
    ) -> OpToken:
        """Allocate a Free slot taking linear ownership of a Lease."""
        var l_cap = lease.capacity
        var l_gen = lease.generation
        var l_idx = UInt32(lease^.into_index())
        var l_len = (
            lease_length
            if lease_length > 0
            else (UInt32(l_cap) if l_cap > 0 else UInt32(0))
        )
        return self._alloc_slot(
            op_kind,
            True,
            l_idx,
            lease_offset,
            l_len,
            l_cap,
            l_gen,
        )

    def allocate(
        mut self,
        op_kind: OpKind,
        var chunk: RecvChunk,
        chunk_offset: UInt32 = 0,
        chunk_length: UInt32 = 0,
    ) -> OpToken:
        """Allocate a Free slot taking linear ownership of a RecvChunk."""
        var c_gen = chunk.generation
        var c_len = chunk.length
        var c_idx = chunk^.into_index()
        var tok = self._alloc_slot(
            op_kind,
            False,
            0,
            0,
            0,
            0,
            0,
        )
        var idx = Int(TokenCodec.decode_index(tok.raw))
        self._slots[idx].has_chunk = True
        self._slots[idx].chunk_index = c_idx
        self._slots[idx].chunk_offset = chunk_offset
        self._slots[idx].chunk_length = (
            chunk_length if chunk_length > 0 else UInt32(c_len)
        )
        self._slots[idx]._chunk_generation = c_gen
        return tok

    @staticmethod
    def cancel_user_data(token: OpToken) -> UInt64:
        """Encode a TokenCodec.CANCEL user_data matching a target OP token."""
        var decoded = TokenCodec.decode_token(token)
        return TokenCodec.encode(
            TokenCodec.CANCEL, decoded.generation, decoded.index
        )

    def request_cancel(mut self, token: OpToken) -> Bool:
        """Transition InFlight -> Cancelling if token is current and InFlight."""
        var decoded = TokenCodec.decode_token(token)
        if decoded.kind != TokenCodec.OP:
            return False
        var idx = Int(decoded.index)
        if idx < 0 or idx >= self._capacity:
            return False
        if self._slots[idx].generation != decoded.generation:
            return False
        if self._slots[idx].state != OpState.InFlight:
            return False

        self._slots[idx].state = OpState.Cancelling
        return True

    def on_completion(
        mut self,
        user_data: UInt64,
        res: Int,
        err: Int = 0,
        flags: UInt32 = 0,
    ) -> Optional[Event]:
        """Process a CQE completion against the slot state machine."""
        var decoded = TokenCodec.decode(user_data)
        if decoded.kind == TokenCodec.CANCEL:
            return None

        if decoded.kind != TokenCodec.OP:
            self._stale_dropped += 1
            if self._abort_on_stale:
                abort("OpTable.on_completion received non-OP token kind")
            return None

        var idx = Int(decoded.index)
        if idx < 0 or idx >= self._capacity:
            self._stale_dropped += 1
            if self._abort_on_stale:
                abort("OpTable.on_completion index out of bounds")
            return None

        if self._slots[idx].generation != decoded.generation:
            self._stale_dropped += 1
            if self._abort_on_stale:
                abort("OpTable.on_completion stale generation mismatch")
            return None

        var state = self._slots[idx].state
        if state != OpState.InFlight and state != OpState.Cancelling:
            self._stale_dropped += 1
            if self._abort_on_stale:
                abort("OpTable.on_completion invalid slot state")
            return None

        var is_notif = (flags & F_NOTIF) != 0
        if not is_notif or not self._slots[idx].has_result:
            self._slots[idx].saved_result = res
            self._slots[idx].saved_error = err
            self._slots[idx].has_result = True

        var has_more = (flags & F_MORE) != 0
        var buf_id: Optional[UInt16] = None
        if (flags & F_BUFFER) != 0:
            buf_id = UInt16((flags >> 16) & 0xFFFF)

        var ev = Event(
            OpToken(user_data),
            Int32(self._slots[idx].saved_result),
            flags,
            buf_id,
            not has_more,
            Int32(self._slots[idx].saved_error),
            self._slots[idx].op_kind,
        )

        if not has_more:
            if self._slots[idx].has_lease or self._slots[idx].has_chunk:
                self._slots[idx].state = OpState.Completed
            else:
                self._free_slot(idx)

        return ev^

    def is_completed(self, token: OpToken) -> Bool:
        """Return True iff token matches a slot currently in Completed state."""
        var decoded = TokenCodec.decode_token(token)
        if decoded.kind != TokenCodec.OP:
            return False
        var idx = Int(decoded.index)
        if idx < 0 or idx >= self._capacity:
            return False
        return (
            self._slots[idx].generation == decoded.generation
            and self._slots[idx].state == OpState.Completed
        )

    def _validate_completed(self, token: OpToken, op_name: String) -> Int:
        var decoded = TokenCodec.decode_token(token)
        if decoded.kind != TokenCodec.OP:
            abort(op_name + ": token kind must be OP")
        var idx = Int(decoded.index)
        if idx < 0 or idx >= self._capacity:
            abort(op_name + ": token index out of bounds")
        if self._slots[idx].generation != decoded.generation:
            abort(op_name + ": token generation mismatch")
        if self._slots[idx].state != OpState.Completed:
            abort(op_name + ": slot is not in Completed state")
        return idx

    def take_lease(mut self, token: OpToken) -> Lease:
        """Reclaim the Lease from a Completed slot and free the slot."""
        var idx = self._validate_completed(token, "OpTable.take_lease")
        if not self._slots[idx].has_lease:
            abort("OpTable.take_lease: slot does not hold a lease")

        var lease = Lease(
            UInt16(self._slots[idx].lease_index),
            self._slots[idx]._lease_capacity,
            self._slots[idx]._lease_generation,
        )
        self._free_slot(idx)
        return lease^

    def take_chunk(mut self, token: OpToken) -> RecvChunk:
        """Reclaim the RecvChunk from a Completed slot and free the slot."""
        var idx = self._validate_completed(token, "OpTable.take_chunk")
        if not self._slots[idx].has_chunk:
            abort("OpTable.take_chunk: slot does not hold a chunk")

        var chunk = RecvChunk(
            self._slots[idx].chunk_index,
            Int(self._slots[idx].chunk_length),
            Int(self._slots[idx].chunk_offset),
            self._slots[idx]._chunk_generation,
        )
        self._free_slot(idx)
        return chunk^

    def discard(mut self, token: OpToken):
        """Discard a Completed slot's lease/metadata and free the slot."""
        var idx = self._validate_completed(token, "OpTable.discard")
        self._free_slot(idx)

    def discard_all_completed(mut self) -> Int:
        """Call `discard` on every slot in `Completed` state and return the count."""
        var discarded = 0
        for idx in range(self._capacity):
            if self._slots[idx].state == OpState.Completed:
                var tok = TokenCodec.encode_token(
                    TokenCodec.OP, self._slots[idx].generation, UInt32(idx)
                )
                self.discard(tok)
                discarded += 1
        return discarded
