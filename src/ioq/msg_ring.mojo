from std.memory import OpaquePointer
from src.ioq.token import TokenCodec
from src.ioq.types import Event
from src.sys.liburing import (
    shim_atomic_i32_alloc,
    shim_atomic_i32_free,
    shim_atomic_i32_load,
    shim_atomic_i32_store,
)


@fieldwise_init
struct CrossShardMsg(Copyable, Equatable, ImplicitlyCopyable, Movable, Writable):
    """Decoded cross-shard `IORING_OP_MSG_RING` notification."""

    var src_shard_or_gen: UInt32
    var tag: UInt32
    var payload_len: UInt32
    var res: Int32
    var flags: UInt32
    var raw_user_data: UInt64

    @staticmethod
    def from_cqe(
        user_data: UInt64, res: Int32, flags: UInt32 = 0
    ) -> CrossShardMsg:
        var decoded = TokenCodec.decode(user_data)
        var plen = UInt32(res) if res >= 0 else UInt32(0)
        return CrossShardMsg(
            src_shard_or_gen=decoded.generation,
            tag=decoded.index,
            payload_len=plen,
            res=res,
            flags=flags,
            raw_user_data=user_data,
        )

    @staticmethod
    def from_event(event: Event) -> CrossShardMsg:
        return Self.from_cqe(event.token.raw, event.res, event.flags)

    def __eq__(self, other: Self) -> Bool:
        return (
            self.src_shard_or_gen == other.src_shard_or_gen
            and self.tag == other.tag
            and self.payload_len == other.payload_len
            and self.res == other.res
            and self.flags == other.flags
            and self.raw_user_data == other.raw_user_data
        )

    def write_to(self, mut writer: Some[Writer]):
        writer.write(
            "CrossShardMsg(src_shard_or_gen=",
            self.src_shard_or_gen,
            ", tag=",
            self.tag,
            ", payload_len=",
            self.payload_len,
            ", res=",
            self.res,
            ")",
        )


comptime MsgHandler = def(CrossShardMsg) thin -> None


struct ShardRingDirectory(Movable):
    """Read-only table of per-shard `ring_fd`s published at startup barrier.

    Pre-allocates a fixed-size array of `Int32` ring FDs (`-1` initially) before
    worker threads start. Each shard writes its own slot `shard_id` before
    the startup barrier, then `freeze()` marks the directory read-only for the
    remainder of the event loops.
    """

    var _ring_fds: List[Int32]
    var _frozen_flag: Optional[OpaquePointer[MutUntrackedOrigin]]

    def __init__(out self, num_shards: Int) raises:
        if num_shards <= 0:
            raise Error("ShardRingDirectory num_shards must be positive")
        var flag_ptr = shim_atomic_i32_alloc(0)
        if not flag_ptr:
            raise Error("ShardRingDirectory: ioq_atomic_i32_alloc failed")
        self._ring_fds = List[Int32](length=num_shards, fill=-1)
        self._frozen_flag = flag_ptr

    def __deinit__(deinit self):
        if self._frozen_flag:
            shim_atomic_i32_free(self._frozen_flag.unsafe_value())

    def num_shards(self) -> Int:
        return len(self._ring_fds)

    def is_frozen(self) -> Bool:
        if not self._frozen_flag:
            return True
        return (
            shim_atomic_i32_load(
                self._frozen_flag.unsafe_value().unsafe_origin_cast[
                    MutAnyOrigin
                ]()
            )
            != 0
        )

    def publish_ring_fd(mut self, shard_id: Int, fd: Int32) raises:
        """Publish `fd` for `shard_id` before the startup barrier."""
        if self.is_frozen():
            raise Error("ShardRingDirectory is frozen (read-only)")
        if shard_id < 0 or shard_id >= len(self._ring_fds):
            raise Error(
                "ShardRingDirectory shard_id out of range: " + String(shard_id)
            )
        if fd < 0:
            raise Error(
                "ShardRingDirectory invalid ring_fd: " + String(fd)
            )
        self._ring_fds[shard_id] = fd

    def freeze(mut self):
        """Mark the directory read-only after all shards hit the startup barrier."""
        if self._frozen_flag:
            shim_atomic_i32_store(
                self._frozen_flag.unsafe_value().unsafe_origin_cast[
                    MutAnyOrigin
                ](),
                Int32(1),
            )

    def ring_fd(self, target_shard_id: Int) raises -> Int32:
        """Return the published `ring_fd` for `target_shard_id`."""
        if target_shard_id < 0 or target_shard_id >= len(self._ring_fds):
            raise Error(
                "ShardRingDirectory target_shard_id out of range: "
                + String(target_shard_id)
            )
        var fd = self._ring_fds[target_shard_id]
        if fd < 0:
            raise Error(
                "ShardRingDirectory target_shard_id not published: "
                + String(target_shard_id)
            )
        return fd

    def ring_fds_span(
        self,
    ) -> Span[Int32, origin_of(self)]:
        """Return a read-only Span view over the published ring FDs."""
        return Span[Int32, origin_of(self)](
            unsafe_ptr=self._ring_fds.unsafe_ptr()
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[origin_of(self)](),
            length=len(self._ring_fds),
        )
