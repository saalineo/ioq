from std.ffi import c_size_t
from std.memory import OpaquePointer
from std.os import abort
from src.ioq.token import next_generation
from src.ioq.types import Lease
from src.sys.liburing import Iovec


struct LeasePool(Movable):
    """Fixed-slot slab allocator handing out linear Lease tokens.

    Pre-allocates a contiguous num_leases * lease_size byte slab, tracks
    free indices in a UInt32 stack, and maintains an in_use debug bitset
    to catch double-acquire, double-release, or foreign-lease bugs.
    """

    var _storage: List[UInt8]
    var _num_leases: Int
    var _lease_size: Int
    var _free_list: List[UInt32]
    var _in_use: List[Bool]
    var _generations: List[UInt32]

    def __init__(out self, num_leases: Int, lease_size: Int):
        if num_leases <= 0 or num_leases > 65536:
            abort("LeasePool num_leases must be in 1..65536")
        if lease_size <= 0:
            abort("LeasePool lease_size must be positive")

        self._num_leases = num_leases
        self._lease_size = lease_size
        self._storage = List[UInt8](length=num_leases * lease_size, fill=0)
        self._free_list = List[UInt32](capacity=num_leases)
        self._in_use = List[Bool](length=num_leases, fill=False)
        self._generations = List[UInt32](length=num_leases, fill=0)

        # Push in reverse order so slot 0 is acquired first.
        for i in range(num_leases - 1, -1, -1):
            self._free_list.append(UInt32(i))

    def capacity(self) -> Int:
        return self._num_leases

    def lease_size(self) -> Int:
        return self._lease_size

    def available(self) -> Int:
        return len(self._free_list)

    def in_use_count(self) -> Int:
        return self._num_leases - len(self._free_list)

    def is_in_use(self, index: Int) -> Bool:
        if index < 0 or index >= self._num_leases:
            abort("LeasePool.is_in_use index out of bounds")
        return self._in_use[index]

    def generation(self, index: Int) -> UInt32:
        if index < 0 or index >= self._num_leases:
            abort("LeasePool.generation index out of bounds")
        return self._generations[index]

    def acquire(mut self) -> Optional[Lease]:
        """Acquire a free slot as a linear `Lease`, or `None` if exhausted."""
        if len(self._free_list) == 0:
            return None

        var idx = self._free_list.pop()
        var slot = Int(idx)
        if self._in_use[slot]:
            abort("LeasePool free list corrupted: slot already marked in_use")

        self._in_use[slot] = True
        return Lease(
            UInt16(idx),
            self._lease_size,
            self._generations[slot],
        )

    def acquire_or_raise(mut self) raises -> Lease:
        """Acquire a free slot as a linear `Lease`, or raise if exhausted."""
        if len(self._free_list) == 0:
            raise Error("no free buffer leases available")

        var idx = self._free_list.pop()
        var slot = Int(idx)
        if self._in_use[slot]:
            abort("LeasePool free list corrupted: slot already marked in_use")

        self._in_use[slot] = True
        return Lease(
            UInt16(idx),
            self._lease_size,
            self._generations[slot],
        )

    def lease_bytes(
        mut self,
        mut lease: Lease,
    ) -> Span[UInt8, origin_of(self, lease)]:
        """Borrow a mutable byte `Span` for an active `Lease`."""
        var slot = Int(lease.index)
        if slot < 0 or slot >= self._num_leases:
            abort("LeasePool.lease_bytes index out of bounds")
        if not self._in_use[slot]:
            abort("LeasePool.lease_bytes called for slot not in_use")
        if lease.generation != self._generations[slot]:
            abort("LeasePool.lease_bytes generation mismatch")

        var length = (
            lease.capacity
            if lease.capacity <= self._lease_size
            else self._lease_size
        )
        if length <= 0:
            length = 0
        var base_offset = slot * self._lease_size
        return Span[UInt8, origin_of(self, lease)](
            unsafe_ptr=self._storage.unsafe_ptr()
            .unsafe_offset(base_offset)
            .unsafe_origin_cast[origin_of(self, lease)](),
            length=length,
        )

    def release(mut self, var lease: Lease):
        """Consume a `Lease`, verify it is in_use, clear bit, and push index back."""
        var gen = lease.generation
        var idx = UInt32(lease^.into_index())
        var slot = Int(idx)
        if slot < 0 or slot >= self._num_leases:
            abort("LeasePool.release index out of bounds")
        if not self._in_use[slot]:
            abort("LeasePool.release double-release or unacquired slot")
        if gen != self._generations[slot]:
            abort("LeasePool.release generation mismatch")

        self._in_use[slot] = False
        self._generations[slot] = next_generation(self._generations[slot])
        self._free_list.append(idx)

    def free_pool(mut self):
        """Release all slab storage and metadata during clean shutdown."""
        self._storage.clear()
        self._free_list.clear()
        self._in_use.clear()
        self._generations.clear()
        self._num_leases = 0
        self._lease_size = 0

    def build_iovecs(self) -> List[Iovec]:
        """Build struct iovec entries for every slot in the pool."""
        var out = List[Iovec](capacity=self._num_leases)
        if self._num_leases <= 0 or self._lease_size <= 0:
            return out^
        var base_ptr = self._storage.unsafe_ptr()
        for slot in range(self._num_leases):
            var p = base_ptr.unsafe_offset(slot * self._lease_size)
            out.append(
                Iovec(
                    OpaquePointer[MutUntrackedOrigin](
                        unsafe_from_address=Int(p)
                    ),
                    c_size_t(self._lease_size),
                )
            )
        return out^

    def close(deinit self):
        pass
