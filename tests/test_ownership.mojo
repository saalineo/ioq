from std.testing import assert_equal, assert_true
from src.ioq import OpToken, Lease, RecvChunk, Event, Backend, Shard, SimBackend


struct MockBackend(Backend, Movable):
    var next_id: UInt64
    var last_send_index: UInt16
    var last_read_index: UInt16
    var pending: List[Event]

    def __init__(out self):
        self.next_id = 1
        self.last_send_index = 0
        self.last_read_index = 0
        self.pending = List[Event]()

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken:
        var idx = lease^.into_index()
        self.last_send_index = idx
        var tok = OpToken(self.next_id)
        self.next_id += 1
        self.pending.append(Event(tok, Int32(length)))
        return tok

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        var idx = lease^.into_index()
        self.last_read_index = idx
        var tok = OpToken(self.next_id)
        self.next_id += 1
        self.pending.append(Event(tok, Int32(length)))
        return tok

    def submit(mut self) raises -> Int:
        return len(self.pending)

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int:
        var count = 0
        while len(self.pending) > 0 and count < max_events:
            events.append(self.pending.pop(0))
            count += 1
        return count


def submit_via_trait[
    B: Backend
](mut backend: B, var lease: Lease) raises -> OpToken:
    return backend.send(Int32(3), lease^, UInt32(4))


def main() raises:
    var shard = Shard[SimBackend].sim(num_buffers=4, buffer_size=64)
    assert_equal(shard.available_leases(), 4)

    # 1. Lease -> lease_bytes -> return_lease
    var l1 = shard.acquire_lease()
    var avail_during = shard.available_leases()
    var span1 = shard.lease_bytes(l1)
    span1[0] = 0xAA
    span1[1] = 0xBB
    var b0 = span1[0]
    shard.return_lease(l1^)
    assert_equal(avail_during, 3)
    assert_equal(b0, UInt8(0xAA))
    assert_equal(shard.available_leases(), 4)

    # 2. Lease -> lease_bytes -> Backend.send + Backend.read
    var backend = MockBackend()
    var l2 = shard.acquire_lease()
    var l2_idx = l2.index
    var span2 = shard.lease_bytes(l2)
    span2[0] = 0x11
    span2[1] = 0x22
    var send_tok = submit_via_trait(backend, l2^)

    var l3 = shard.acquire_lease()
    var read_tok = backend.read(Int32(4), l3^, UInt32(16), UInt64(0))
    assert_true(send_tok != read_tok)

    var submitted = backend.submit()
    assert_equal(submitted, 2)
    var events = List[Event]()
    var n = backend.poll(events, 8)
    assert_equal(n, 2)
    assert_equal(events[0].token.raw, send_tok.raw)
    assert_equal(events[0].bytes_transferred(), 4)
    assert_equal(events[1].token.raw, read_tok.raw)
    assert_equal(events[1].bytes_transferred(), 16)

    # 3. RecvChunk -> chunk_bytes -> return_chunk
    var chunk = shard.make_recv_chunk(l2_idx, 2)
    var cspan = shard.chunk_bytes(chunk)
    var c_len = len(cspan)
    var c0 = cspan[0]
    var c1 = cspan[1]
    shard.return_chunk(chunk^)
    assert_equal(c_len, 2)
    assert_equal(c0, UInt8(0x11))
    assert_equal(c1, UInt8(0x22))

    # 4. Direct into_index consumption
    var l4 = shard.acquire_lease()
    var idx4 = l4^.into_index()
    assert_true(idx4 < UInt16(4))

    shard^.close()
    print("[PASS] Positive ownership lifecycle test")
