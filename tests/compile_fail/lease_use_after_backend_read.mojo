from src.ioq import Backend, Event, Lease, OpToken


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


def do_read[B: Backend](mut backend: B, var lease: Lease) raises:
    _ = backend.read(Int32(3), lease^, UInt32(16), UInt64(0))
    # ERROR: `lease` was moved into Backend.read and is uninitialized here.
    _ = lease.capacity


def main() raises:
    var b = StubBackend()
    var l = Lease(UInt16(0), 64)
    do_read(b, l^)
