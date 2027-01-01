from src.ioq import Shard, SimBackend


def main() raises:
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    var chunk = shard.make_recv_chunk(UInt16(0), 16)
    var bytes = shard.chunk_bytes(chunk)
    _ = bytes[0]
    # ERROR: `chunk` is dropped without calling return_chunk / into_index.
