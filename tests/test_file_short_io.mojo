from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    Backend,
    Event,
    FileIoOutcome,
    FileTransfer,
    Lease,
    LeasePool,
    OK,
    OpKind,
    OpTable,
    OpToken,
    Shard,
    SimBackend,
    SyncMode,
    read_all,
    write_all,
)


struct ShortIoMemBackend(Backend, Movable):
    """In-memory file `Backend` that injects deterministic short reads/writes.

    Backs a byte array `storage` so tests can verify exact payload bytes at
    arbitrary/unaligned file offsets while forcing the upper `FileTransfer`
    loop to advance `file_offset` and `buf_offset` across many short ops.
    """

    var _leases: LeasePool
    var _ops: OpTable
    var storage: List[UInt8]
    var max_write_chunk: Int
    var max_read_chunk: Int
    var _pending: List[Event]

    def __init__(
        out self,
        file_size: Int = 8192,
        num_leases: Int = 8,
        lease_size: Int = 4096,
        max_write_chunk: Int = 7,
        max_read_chunk: Int = 11,
    ):
        self._leases = LeasePool(num_leases, lease_size)
        self._ops = OpTable(64)
        self.storage = List[UInt8](length=file_size, fill=UInt8(0))
        self.max_write_chunk = max_write_chunk
        self.max_read_chunk = max_read_chunk
        self._pending = List[Event]()

    def leases_in_use(self) -> Int:
        return self._leases.in_use_count()

    def has_capacity(self) -> Bool:
        return self._ops.has_capacity()

    def acquire_lease(mut self) -> Optional[Lease]:
        return self._leases.acquire()

    def release_lease(mut self, var lease: Lease):
        self._leases.release(lease^)

    def lease_bytes(mut self, mut lease: Lease) -> Span[UInt8, origin_of(self, lease)]:
        return self._leases.lease_bytes(lease).unsafe_origin_cast[origin_of(self, lease)]()

    def take_lease(mut self, token: OpToken) raises -> Lease:
        return self._ops.take_lease(token)

    def send(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
    ) raises -> OpToken:
        self._leases.release(lease^)
        raise Error("ShortIoMemBackend: send not used")

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        return self.read(fd, lease^, length, offset, UInt32(0))

    def read(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        if Int(buf_offset) + Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error("ShortIoMemBackend.read: out of lease bounds")
        var l_idx = Int(lease.index)
        var tok = self._ops.allocate(OpKind.READ, lease^, buf_offset, length)

        var file_off = Int(offset)
        var avail = len(self.storage) - file_off
        if avail < 0:
            avail = 0
        var n = Int(length)
        if n > avail:
            n = avail
        if n > self.max_read_chunk:
            n = self.max_read_chunk

        var dst_base = l_idx * self._leases.lease_size() + Int(buf_offset)
        for i in range(n):
            self._leases._storage[dst_base + i] = self.storage[file_off + i]

        var ev_opt = self._ops.on_completion(tok.raw, n, 0, UInt32(0))
        if ev_opt:
            self._pending.append(ev_opt.take())
        return tok

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
    ) raises -> OpToken:
        return self.write(fd, lease^, length, offset, UInt32(0))

    def write(
        mut self,
        fd: Int32,
        var lease: Lease,
        length: UInt32,
        offset: UInt64,
        buf_offset: UInt32,
    ) raises -> OpToken:
        if Int(buf_offset) + Int(length) > lease.capacity:
            self._leases.release(lease^)
            raise Error("ShortIoMemBackend.write: out of lease bounds")
        var l_idx = Int(lease.index)
        var tok = self._ops.allocate(OpKind.WRITE, lease^, buf_offset, length)

        var file_off = Int(offset)
        var n = Int(length)
        if n > self.max_write_chunk:
            n = self.max_write_chunk
        var needed = file_off + n
        while len(self.storage) < needed:
            self.storage.append(UInt8(0))

        var src_base = l_idx * self._leases.lease_size() + Int(buf_offset)
        for i in range(n):
            self.storage[file_off + i] = self._leases._storage[src_base + i]

        var ev_opt = self._ops.on_completion(tok.raw, n, 0, UInt32(0))
        if ev_opt:
            self._pending.append(ev_opt.take())
        return tok

    def submit(mut self) raises -> Int:
        return len(self._pending)

    def poll(mut self, mut events: List[Event], max_events: Int) raises -> Int:
        var count = 0
        while len(self._pending) > 0 and count < max_events:
            events.append(self._pending.pop(0))
            count += 1
        return count

    def wait(
        mut self,
        mut events: List[Event],
        timeout_ns: UInt64,
        max_events: Int = 64,
    ) raises -> Int:
        _ = timeout_ns
        return self.poll(events, max_events)


def test_short_io_mem_unaligned_payload_and_eof() raises:
    var backend = ShortIoMemBackend(
        file_size=4096,
        num_leases=4,
        lease_size=2048,
        max_write_chunk=7,
        max_read_chunk=11,
    )

    # 1) Write 1000 bytes at unaligned offset 37 with max_write_chunk = 7.
    var w_lease = backend.acquire_lease()._unsafe_take_element()
    var w_span = backend.lease_bytes(w_lease)
    for i in range(1000):
        w_span[i] = UInt8((i * 17 + 5) & 0xFF)

    var w_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
    var ret_w = write_all(
        backend, Int32(10), w_lease^, UInt32(1000), UInt64(37), w_out
    )
    backend.release_lease(ret_w^)

    assert_true(w_out.completed)
    assert_false(w_out.eof)
    assert_equal(w_out.error, OK)
    assert_equal(w_out.total_transferred, 1000)
    assert_true(w_out.resubmits > 100)
    assert_equal(backend.leases_in_use(), 0)

    for i in range(1000):
        assert_equal(backend.storage[37 + i], UInt8((i * 17 + 5) & 0xFF))

    # 2) Read 1000 bytes back from unaligned offset 37 with max_read_chunk = 11.
    var r_lease = backend.acquire_lease()._unsafe_take_element()
    var r_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
    var ret_r = read_all(
        backend, Int32(10), r_lease^, UInt32(1000), UInt64(37), r_out
    )

    var r_span = backend.lease_bytes(ret_r)
    var r_ok = True
    for i in range(1000):
        if r_span[i] != UInt8((i * 17 + 5) & 0xFF):
            r_ok = False
    backend.release_lease(ret_r^)

    assert_true(r_out.completed)
    assert_false(r_out.eof)
    assert_equal(r_out.error, OK)
    assert_equal(r_out.total_transferred, 1000)
    assert_true(r_out.resubmits > 80)
    assert_true(r_ok)
    assert_equal(backend.leases_in_use(), 0)

    # 3) Short read hitting EOF (file_size=4096, offset=3950, length=300 -> 146 bytes + EOF).
    var eof_lease = backend.acquire_lease()._unsafe_take_element()
    var eof_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
    var ret_eof = read_all(
        backend, Int32(10), eof_lease^, UInt32(300), UInt64(3950), eof_out
    )
    backend.release_lease(ret_eof^)

    assert_true(eof_out.completed)
    assert_true(eof_out.eof)
    assert_equal(eof_out.error, OK)
    assert_equal(eof_out.total_transferred, 146)
    assert_equal(backend.leases_in_use(), 0)


def test_sim_backend_file_transfer_lease_conservation() raises:
    # Drive FileTransfer across 50 SimBackend seeds (injecting random short R/W,
    # EOF, and -EIO/-EBADF/-EINVAL) and verify Lease is NEVER leaked.
    for seed in range(1, 51):
        var sim = SimBackend(
            capacity=16,
            num_leases=4,
            lease_size=256,
            num_recv_chunks=4,
            recv_chunk_size=64,
            seed=UInt64(seed * 9973),
            max_delay=3,
        )
        var wl = sim.acquire_lease()._unsafe_take_element()
        var w_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
        var ret_w = write_all(
            sim, Int32(5), wl^, UInt32(128), UInt64(13), w_out
        )
        sim.release_lease(ret_w^)
        assert_true(w_out.completed)
        if w_out.error == OK:
            assert_equal(w_out.total_transferred, 128)
        assert_equal(sim._leases.in_use_count(), 0)

        var rl = sim.acquire_lease()._unsafe_take_element()
        var r_out = FileIoOutcome(False, False, False, 0, 0, 0, OK)
        var ret_r = read_all(
            sim, Int32(5), rl^, UInt32(128), UInt64(13), r_out
        )
        sim.release_lease(ret_r^)
        assert_true(r_out.completed)
        if r_out.error == OK and not r_out.eof:
            assert_equal(r_out.total_transferred, 128)
        assert_equal(sim._leases.in_use_count(), 0)


def test_sim_disk_uncancellable_shutdown_deadline() raises:
    # Submit slow disk ops (READ, WRITE, SYNC) that exceed short shutdown deadline
    # and verify Shard.shutdown skips unmap/free without touching active buffers.
    var sim = SimBackend(
        capacity=16,
        num_leases=4,
        lease_size=128,
        num_recv_chunks=4,
        recv_chunk_size=64,
        seed=0x1234_5678,
        max_delay=500,
    )
    sim.track_fd(Int32(88))
    var shard = Shard(sim^, num_buffers=4, buffer_size=128)

    var l1 = shard.acquire_lease()
    var slot1 = Int(l1.index)
    var s1 = shard.lease_bytes(l1)
    s1[0] = 0xCA
    s1[1] = 0xFE
    _ = shard.submit_write(Int32(88), l1^, UInt32(64), UInt64(4096))

    var l2 = shard.acquire_lease()
    _ = shard.submit_read(Int32(88), l2^, UInt32(64), UInt64(0))
    _ = shard.submit_sync(Int32(88), SyncMode.FULL)

    var report = shard.shutdown(timeout_ns=UInt64(0))
    assert_false(report.completed_cleanly)
    assert_true(report.remaining_in_flight > 0)
    assert_false(report.pools_freed)
    assert_false(shard.pools_freed())
    assert_false(shard.backend.pools_freed())
    assert_equal(shard._leases.in_use_count(), 2)
    var base = slot1 * shard._leases.lease_size()
    assert_equal(shard._leases._storage[base], UInt8(0xCA))
    assert_equal(shard._leases._storage[base + 1], UInt8(0xFE))
    shard^.close()


def test_read_write_all_reject_busy_or_dirty_backend() raises:
    from src.ioq.file import read_all, write_all

    # Busy backend (in_flight_count > 0)
    var sim1 = SimBackend(
        capacity=8,
        num_leases=4,
        lease_size=64,
        num_recv_chunks=4,
        recv_chunk_size=64,
        max_delay=50,
    )
    from src.ioq.types import SyncMode
    var fd1 = Int32(10)
    _ = sim1.sync(fd1, SyncMode.FULL)
    assert_equal(sim1.in_flight_count(), 1)

    var l1 = sim1.acquire_lease()._unsafe_take_element()
    var out1 = FileIoOutcome(False, False, False, 0, 0, 0, OK)
    var rejected1 = False
    try:
        var ret1 = write_all(sim1, fd1, l1^, UInt32(16), UInt64(0), out1)
        sim1.release_lease(ret1^)
    except:
        rejected1 = True
    assert_true(rejected1)
    assert_equal(sim1.in_use_leases(), 0)

    # Buffered unprocessed events (in_flight_count == 0, but buffered events > 0)
    var sim2 = SimBackend(
        capacity=8,
        num_leases=4,
        lease_size=64,
        num_recv_chunks=4,
        recv_chunk_size=64,
    )
    sim2.inject_msg(UInt32(8), UInt32(0), UInt32(1))
    assert_equal(sim2.in_flight_count(), 0)
    assert_true(sim2.buffered_events_count() > 0)

    var l2 = sim2.acquire_lease()._unsafe_take_element()
    var out2 = FileIoOutcome(False, False, False, 0, 0, 0, OK)
    var rejected2 = False
    try:
        var ret2 = read_all(sim2, Int32(11), l2^, UInt32(16), UInt64(0), out2)
        sim2.release_lease(ret2^)
    except:
        rejected2 = True
    assert_true(rejected2)
    assert_equal(sim2.in_use_leases(), 0)

    # Taken RecvChunk (in_flight_count == 0, buffered_events == 0, chunks_taken == 1)
    var sim3 = SimBackend(
        capacity=8,
        num_leases=4,
        lease_size=64,
        num_recv_chunks=4,
        recv_chunk_size=64,
        max_delay=1,
    )
    var tok_r = sim3.receive_stream(Int32(12))
    var evs3 = List[Event]()
    _ = sim3.wait(evs3, UInt64(10), 16)
    var chunk3 = sim3.take_chunk(evs3[0])
    _ = sim3.cancel(tok_r)
    var cancel_evs = List[Event]()
    _ = sim3.wait(cancel_evs, UInt64(10), 16)
    var inf3 = sim3.in_flight_count()
    var buf3 = sim3.buffered_events_count()
    var tak3 = sim3.chunks_taken()

    var l3 = sim3.acquire_lease()._unsafe_take_element()
    var out3 = FileIoOutcome(False, False, False, 0, 0, 0, OK)
    var rejected3 = False
    try:
        var ret3 = read_all(sim3, Int32(12), l3^, UInt32(16), UInt64(0), out3)
        sim3.release_lease(ret3^)
    except:
        rejected3 = True
    var l4 = sim3.acquire_lease()._unsafe_take_element()
    var rejected4 = False
    try:
        var ret4 = write_all(sim3, Int32(12), l4^, UInt32(16), UInt64(0), out3)
        sim3.release_lease(ret4^)
    except:
        rejected4 = True
    sim3.return_chunk(chunk3^)
    assert_equal(inf3, 0)
    assert_equal(buf3, 0)
    assert_equal(tak3, 1)
    assert_true(rejected3)
    assert_true(rejected4)
    assert_equal(sim3.in_use_leases(), 0)


def main() raises:
    test_short_io_mem_unaligned_payload_and_eof()
    print("[PASS] ShortIoMemBackend unaligned short writes/reads + EOF without losing Lease")
    test_sim_backend_file_transfer_lease_conservation()
    print("[PASS] SimBackend FileTransfer 50-seed short-I/O + error Lease conservation")
    test_sim_disk_uncancellable_shutdown_deadline()
    print("[PASS] Shard/SimBackend slow disk ops + short shutdown deadline skips unmap/free")
    test_read_write_all_reject_busy_or_dirty_backend()
    print("[PASS] read_all / write_all reject busy or dirty backends and conserve Lease")
