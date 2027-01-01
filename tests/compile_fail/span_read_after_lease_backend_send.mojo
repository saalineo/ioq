from src.ioq import Backend, Event, Lease, OpToken, Shard, SimBackend


struct StubBackend(Backend, Movable):
    def __init__(out self):
        pass

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken:
        _ = lease^.into_index()
        return OpToken(1)

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        _ = lease^.into_index()
        return OpToken(2)

    def submit(mut self) raises -> Int:
        return 0

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int:
        return 0


def send_and_read_span[B: Backend, SB: Backend & Movable & Deinitable](mut backend: B, mut shard: Shard[SB]) raises:
    var lease = shard.acquire_lease()
    var span = shard.lease_bytes(lease)
    span[0] = 0x7F
    _ = backend.send(Int32(3), lease^, UInt32(1))
    # ERROR: reading `span` after `lease` was consumed by Backend.send.
    _ = span[0]


def main() raises:
    var backend = StubBackend()
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    send_and_read_span(backend, shard)
