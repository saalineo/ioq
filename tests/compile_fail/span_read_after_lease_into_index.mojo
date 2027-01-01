from src.ioq import Shard, SimBackend


def main() raises:
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    var lease = shard.acquire_lease()
    var span = shard.lease_bytes(lease)
    _ = lease^.into_index()
    # ERROR: reading `span` after `lease` was consumed by into_index.
    _ = span[0]
