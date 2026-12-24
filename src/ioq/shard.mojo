from src.ioq.types import Lease, RecvChunk
from src.ioq.token import next_generation


struct Shard(Movable):
    """Minimal Shard ownership skeleton backing buffer leases and recv chunks.

    Owns the underlying byte slab and ties borrowed `Span` lifetimes to both
    `self` and the linear `Lease` / `RecvChunk` token via `origin_of(...)`.
    """

    var _storage: List[UInt8]
    var _num_buffers: Int
    var _buffer_size: Int
    var _free_leases: List[UInt16]
    var _generations: List[UInt32]
    var _lease_active: List[Bool]
    var _chunk_active: List[Bool]

    def __init__(
        out self,
        num_buffers: Int = 16,
        buffer_size: Int = 4096,
    ) raises:
        if num_buffers <= 0 or num_buffers > 65536:
            raise Error("num_buffers must be in 1..65536")
        if buffer_size <= 0:
            raise Error("buffer_size must be positive")

        self._num_buffers = num_buffers
        self._buffer_size = buffer_size
        self._storage = List[UInt8](length=num_buffers * buffer_size, fill=0)
        self._free_leases = List[UInt16](capacity=num_buffers)
        self._generations = List[UInt32](length=num_buffers, fill=1)
        self._lease_active = List[Bool](length=num_buffers, fill=False)
        self._chunk_active = List[Bool](length=num_buffers, fill=False)

        # Push in reverse order so index 0 is acquired first.
        for i in range(num_buffers - 1, -1, -1):
            self._free_leases.append(UInt16(i))

    def available_leases(self) -> Int:
        return len(self._free_leases)

    def acquire_lease(mut self) raises -> Lease:
        if len(self._free_leases) == 0:
            raise Error("no free buffer leases available")
        var idx = self._free_leases.pop()
        var slot = Int(idx)
        self._lease_active[slot] = True
        return Lease(idx, self._buffer_size, self._generations[slot])

    def lease_bytes(
        mut self,
        mut lease: Lease,
    ) -> Span[UInt8, origin_of(self, lease)]:
        var slot = Int(lease.index)
        if slot < 0 or slot >= self._num_buffers or lease.capacity <= 0:
            return Span[UInt8, origin_of(self, lease)](
                unsafe_ptr=self._storage.unsafe_ptr().unsafe_origin_cast[
                    origin_of(self, lease)
                ](),
                length=0,
            )
        var length = (
            lease.capacity
            if lease.capacity <= self._buffer_size
            else self._buffer_size
        )
        var base_offset = slot * self._buffer_size
        return Span[UInt8, origin_of(self, lease)](
            unsafe_ptr=self._storage.unsafe_ptr()
            .unsafe_offset(base_offset)
            .unsafe_origin_cast[origin_of(self, lease)](),
            length=length,
        )

    def return_lease(mut self, var lease: Lease):
        var slot = Int(lease.index)
        var gen = lease.generation
        var idx = lease^.into_index()
        if (
            slot >= 0
            and slot < self._num_buffers
            and self._lease_active[slot]
            and self._generations[slot] == gen
        ):
            self._lease_active[slot] = False
            self._generations[slot] = next_generation(self._generations[slot])
            self._free_leases.append(idx)

    def make_recv_chunk(
        mut self,
        index: UInt16,
        length: Int,
        offset: Int = 0,
    ) raises -> RecvChunk:
        var slot = Int(index)
        if slot < 0 or slot >= self._num_buffers:
            raise Error("recv chunk index out of range")
        if offset < 0 or length < 0 or offset + length > self._buffer_size:
            raise Error("recv chunk slice out of buffer bounds")
        self._chunk_active[slot] = True
        return RecvChunk(index, length, offset, self._generations[slot])

    def chunk_bytes(
        self,
        chunk: RecvChunk,
    ) -> Span[UInt8, origin_of(self, chunk)]:
        var slot = Int(chunk.index)
        if (
            slot < 0
            or slot >= self._num_buffers
            or chunk.offset < 0
            or chunk.length <= 0
            or chunk.offset >= self._buffer_size
        ):
            return Span[UInt8, origin_of(self, chunk)](
                unsafe_ptr=self._storage.unsafe_ptr()
                .unsafe_mut_cast[False]()
                .unsafe_origin_cast[origin_of(self, chunk)](),
                length=0,
            )
        var avail = self._buffer_size - chunk.offset
        var length = chunk.length if chunk.length <= avail else avail
        var base_offset = slot * self._buffer_size + chunk.offset
        return Span[UInt8, origin_of(self, chunk)](
            unsafe_ptr=self._storage.unsafe_ptr()
            .unsafe_offset(base_offset)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[origin_of(self, chunk)](),
            length=length,
        )

    def return_chunk(mut self, var chunk: RecvChunk):
        var slot = Int(chunk.index)
        _ = chunk^.into_index()
        if slot >= 0 and slot < self._num_buffers:
            self._chunk_active[slot] = False

    def close(deinit self):
        pass
