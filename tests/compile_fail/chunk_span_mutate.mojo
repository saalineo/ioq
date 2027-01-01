from src.ioq import Shard, SimBackend


def main() raises:
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    var chunk = shard.make_recv_chunk(UInt16(0), 16)
    var span = shard.chunk_bytes(chunk)
    # ERROR: chunk_bytes returns an immutable Span; mutation must fail.
    span[0] = 0xAA
    shard.return_chunk(chunk^)
