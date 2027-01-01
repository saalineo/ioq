from src.ioq import Shard, SimBackend


def main() raises:
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    var lease = shard.acquire_lease()
    var span = shard.lease_bytes(lease)
    span[0] = 0x55
    shard.return_lease(lease^)
    # ERROR: reading `span` after `lease` was consumed by return_lease.
    _ = span[0]
