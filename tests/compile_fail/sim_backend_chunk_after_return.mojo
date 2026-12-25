from src.ioq import Event, SimBackend


def main():
    var sim = SimBackend(capacity=4, num_recv_chunks=2, recv_chunk_size=64)
    _ = sim.receive_stream(Int32(3))
    var events = List[Event]()
    _ = sim.wait(events, min_events=1, max_events=8)
    var chunk = sim.take_chunk(events[0])
    var span = sim.chunk_bytes(chunk)
    sim.return_chunk(chunk^)
    # ERROR: reading `span` after `chunk` was consumed by SimBackend.return_chunk.
    _ = span[0]
