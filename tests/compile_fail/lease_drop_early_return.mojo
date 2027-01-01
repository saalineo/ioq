from src.ioq import Shard, SimBackend


def check(flag: Bool) raises -> Int:
    var shard = Shard[SimBackend].sim(num_buffers=2, buffer_size=64)
    var lease = shard.acquire_lease()
    if flag:
        # ERROR: `lease` is abandoned on early return without being consumed.
        return -1
    shard.return_lease(lease^)
    return 0


def main() raises:
    _ = check(True)
