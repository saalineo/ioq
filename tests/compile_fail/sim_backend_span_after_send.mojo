from src.ioq import Lease, SimBackend


def main():
    var sim = SimBackend(capacity=4, num_leases=2, lease_size=64)
    var lease = sim.acquire_lease()^._unsafe_take_element()
    var span = sim.lease_bytes(lease)
    span[0] = 0xAA
    _ = sim.send(Int32(3), lease^, UInt32(1))
    # ERROR: reading `span` after `lease` was consumed by SimBackend.send.
    _ = span[0]
