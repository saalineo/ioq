from std.memory import OpaquePointer, Pointer
from src.ioq.msg_ring import CrossShardMsg, ShardRingDirectory
from src.ioq.shard import Shard
from src.ioq.token import TokenCodec
from src.ioq.types import Backend
from src.sys import (
    StartupBarrier,
    shim_atomic_i32_alloc,
    shim_atomic_i32_free,
    shim_atomic_i32_load,
    shim_atomic_i32_store,
    shim_msg_ring_broadcast,
    shim_tcp_listen_reuseport,
)
from src.sys.liburing import shim_close_fd


comptime SHUTDOWN_MSG_TAG: UInt32 = 0xFFFF_FFFE


struct MultiShardCoordinator(Movable):
    """Coordinates per-shard `SO_REUSEPORT` listeners, startup barrier, and
    cross-shard shutdown broadcast.

    Startup:
      1. Optionally call `bind_listeners(ip, port, backlog)` to bind one
         `SO_REUSEPORT` + `SO_REUSEADDR` listener fd per shard (resolving
         ephemeral port 0 on shard 0 and reusing it across all shards).
      2. Each shard publishes its `ring_fd` via `publish_ring_fd(shard_id, fd)`
         and waits on `wait_startup_barrier()`, which freezes `ring_dir`.

    Shutdown:
      - `broadcast_shutdown()` sets the atomic shutdown flag and broadcasts
        `IORING_OP_MSG_RING` (`SHUTDOWN_MSG_TAG`) to all published `ring_fd`s so
        sleeping `DEFER_TASKRUN` shards wake immediately, run their own
        independent 5-step `Shard.shutdown()`, and join back to main.
      - `broadcast_shutdown_from_shard(shard)` performs the same broadcast
        using an existing `Shard[B]` (supporting both `SimBackend` and
        `UringBackend`).
    """

    var num_shards: Int
    var ring_dir: ShardRingDirectory
    var startup_barrier: StartupBarrier
    var _shutdown_flag: Optional[OpaquePointer[MutUntrackedOrigin]]
    var _listener_fds: List[Int32]
    var _bound_port: Int

    def __init__(
        out self,
        num_shards: Int,
        include_main_in_barrier: Bool = False,
    ) raises:
        if num_shards <= 0:
            raise Error("MultiShardCoordinator num_shards must be positive")
        var barrier_count = num_shards + 1 if include_main_in_barrier else num_shards
        self.num_shards = num_shards
        self.ring_dir = ShardRingDirectory(num_shards)
        self.startup_barrier = StartupBarrier(barrier_count)
        var flag_ptr = shim_atomic_i32_alloc(0)
        if not flag_ptr:
            raise Error("MultiShardCoordinator: ioq_atomic_i32_alloc failed")
        self._shutdown_flag = flag_ptr
        self._listener_fds = List[Int32](length=num_shards, fill=-1)
        self._bound_port = 0

    def bind_listeners(
        mut self,
        ip: String,
        port: UInt16,
        backlog: Int32 = 128,
    ) raises -> Int:
        """Bind one `SO_REUSEPORT` + `SO_REUSEADDR` listener socket per shard."""
        var target_port = port
        var resolved_port: Int32 = Int32(port)

        for i in range(self.num_shards):
            var out_p: Int32 = 0
            var fd = shim_tcp_listen_reuseport(ip, target_port, backlog, out_p)
            if fd < 0:
                _ = self.close_listeners()
                raise Error(
                    "MultiShardCoordinator.bind_listeners failed on shard "
                    + String(i)
                    + " with errno "
                    + String(fd)
                )
            self._listener_fds[i] = fd
            if i == 0:
                resolved_port = out_p
                if port == 0:
                    target_port = UInt16(out_p)

        self._bound_port = Int(resolved_port)
        return self._bound_port

    def bound_port(self) -> Int:
        return self._bound_port

    def listener_fd(self, shard_id: Int) raises -> Int32:
        if shard_id < 0 or shard_id >= self.num_shards:
            raise Error(
                "MultiShardCoordinator.listener_fd: shard_id out of range: "
                + String(shard_id)
            )
        var fd = self._listener_fds[shard_id]
        if fd < 0:
            raise Error(
                "MultiShardCoordinator.listener_fd: listener not bound for shard "
                + String(shard_id)
            )
        return fd

    def take_listener_fd(mut self, shard_id: Int) raises -> Int32:
        """Transfer ownership of `shard_id`'s listener fd to the shard."""
        var fd = self.listener_fd(shard_id)
        self._listener_fds[shard_id] = -1
        return fd

    def close_listeners(mut self) -> Int:
        """Close all open per-shard listener FDs managed by the coordinator."""
        var closed = 0
        for i in range(len(self._listener_fds)):
            var fd = self._listener_fds[i]
            if fd >= 0:
                _ = shim_close_fd(fd)
                self._listener_fds[i] = -1
                closed += 1
        return closed

    def publish_ring_fd(mut self, shard_id: Int, fd: Int32) raises:
        self.ring_dir.publish_ring_fd(shard_id, fd)

    def wait_startup_barrier(mut self) raises -> Bool:
        """Wait for all shards at the startup barrier and freeze `ring_dir`."""
        var is_serial = self.startup_barrier.wait()
        if is_serial:
            self.ring_dir.freeze()
        return is_serial

    def ring_directory_ptr(self) -> Pointer[ShardRingDirectory, ImmAnyOrigin]:
        return (
            Pointer(to=self.ring_dir)
            .unsafe_mut_cast[False]()
            .unsafe_origin_cast[ImmAnyOrigin]()
        )

    def is_shutdown_requested(self) -> Bool:
        if not self._shutdown_flag:
            return True
        return (
            shim_atomic_i32_load(
                self._shutdown_flag.unsafe_value().unsafe_origin_cast[
                    MutAnyOrigin
                ]()
            )
            != 0
        )

    def request_shutdown(self):
        """Set the atomic shutdown flag so all shards observe shutdown."""
        if self._shutdown_flag:
            shim_atomic_i32_store(
                self._shutdown_flag.unsafe_value().unsafe_origin_cast[
                    MutAnyOrigin
                ](),
                Int32(1),
            )

    def broadcast_shutdown(self) raises:
        """Set the atomic shutdown flag and wake all shards via `MSG_RING`."""
        self.request_shutdown()
        var ud = TokenCodec.encode(
            TokenCodec.MSG, UInt32(0), SHUTDOWN_MSG_TAG
        )
        var span = self.ring_dir.ring_fds_span()
        var rc = shim_msg_ring_broadcast(
            span.unsafe_ptr().unsafe_origin_cast[ImmAnyOrigin](),
            Int32(len(span)),
            ud,
            UInt32(0),
        )
        if rc < 0:
            raise Error(
                "MultiShardCoordinator.broadcast_shutdown failed with errno "
                + String(rc)
            )

    def broadcast_shutdown_from_shard[
        B: Backend & Movable & Deinitable
    ](self, mut shard: Shard[B]) raises:
        """Set atomic shutdown flag and send `SHUTDOWN_MSG_TAG` to all other shards."""
        self.request_shutdown()
        var self_id = shard.shard_id()
        for i in range(self.num_shards):
            if i != self_id:
                _ = shard.send_msg(
                    target_shard_id=i,
                    payload_len=UInt32(0),
                    tag=SHUTDOWN_MSG_TAG,
                )

    @staticmethod
    def is_shutdown_msg(msg: CrossShardMsg) -> Bool:
        return msg.tag == SHUTDOWN_MSG_TAG

    def __deinit__(deinit self):
        for i in range(len(self._listener_fds)):
            var fd = self._listener_fds[i]
            if fd >= 0:
                _ = shim_close_fd(fd)
        if self._shutdown_flag:
            shim_atomic_i32_free(self._shutdown_flag.unsafe_value())
