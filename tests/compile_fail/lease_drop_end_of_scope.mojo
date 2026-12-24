from src.ioq import Shard


def main() raises:
    var shard = Shard(num_buffers=2, buffer_size=64)
    var lease = shard.acquire_lease()
    var bytes = shard.lease_bytes(lease)
    bytes[0] = 42
    # ERROR: `lease` is dropped at end of scope without into_index / send / read / return_lease.
