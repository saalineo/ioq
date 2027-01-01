from src.ioq import Shard, SimBackend


def main() raises:
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    var chunk = shard.make_recv_chunk(UInt16(0), 16)
    var span = shard.chunk_bytes(chunk)
    shard^.close()
    # ERROR: reading `span` after `shard` was destroyed.
    _ = span[0]
    _ = chunk^.into_index()
