from src.ioq import Shard, SimBackend


def test_escape(cond: Bool) raises:
    var outer_shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    var outer_chunk = outer_shard.make_recv_chunk(UInt16(0), 16)
    var span = outer_shard.chunk_bytes(outer_chunk)
    if cond:
        var inner_shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
        var inner_chunk = inner_shard.make_recv_chunk(UInt16(0), 16)
        # ERROR: cannot assign Span bound to inner_shard (which goes out of scope)
        # into outer `span`.
        span = inner_shard.chunk_bytes(inner_chunk)
        inner_shard.return_chunk(inner_chunk^)
    _ = span[0]
    outer_shard.return_chunk(outer_chunk^)


def main() raises:
    test_escape(True)
