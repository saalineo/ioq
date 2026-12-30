from std.memory import OpaquePointer, Pointer
from std.sys import argv
from src.ioq import EchoServer, MultiShardCoordinator
from src.sys import thread_join, thread_spawn_pinned
from src.sys.liburing import (
    shim_install_sigint_handler,
    shim_reset_sigint,
    shim_sigint_received,
    shim_sleep_ms,
    shim_tcp_set_nodelay,
)


def _parse_int_arg(idx: Int, default_val: Int) -> Int:
    var args = argv()
    if len(args) <= idx:
        return default_val
    try:
        return Int(args[idx])
    except:
        return default_val


struct EchoShardCtx(Copyable, Movable):
    var coord_addr: Int
    var shard_id: Int
    var port: Int32
    var listener_fd: Int32
    var sq_entries: UInt32
    var num_chunks: Int
    var clean: Bool
    var accepted: Int
    var echoed_bytes: Int
    var closed: Int
    var err_msg: String

    def __init__(
        out self,
        coord_addr: Int,
        shard_id: Int,
        port: Int32,
        listener_fd: Int32,
        sq_entries: UInt32,
        num_chunks: Int,
    ):
        self.coord_addr = coord_addr
        self.shard_id = shard_id
        self.port = port
        self.listener_fd = listener_fd
        self.sq_entries = sq_entries
        self.num_chunks = num_chunks
        self.clean = False
        self.accepted = 0
        self.echoed_bytes = 0
        self.closed = 0
        self.err_msg = ""


def _echo_shard_worker(
    arg: OpaquePointer[MutAnyOrigin],
) -> OpaquePointer[MutAnyOrigin]:
    var ctx = Pointer[EchoShardCtx, MutAnyOrigin](unsafe_from_address=Int(arg))
    var coord = Pointer[MultiShardCoordinator, MutAnyOrigin](
        unsafe_from_address=ctx[].coord_addr
    )
    var sid = ctx[].shard_id
    try:
        var server = EchoServer(
            ip="127.0.0.1",
            port=UInt16(ctx[].port),
            backlog=1024,
            sq_entries=ctx[].sq_entries,
            op_capacity=2048,
            num_leases=512,
            lease_size=4096,
            num_recv_chunks=ctx[].num_chunks,
            recv_chunk_size=4096,
            existing_listener_fd=ctx[].listener_fd,
            existing_port=ctx[].port,
        )
        _ = shim_tcp_set_nodelay(server.listener_fd, True)
        coord[].publish_ring_fd(sid, server.backend.ring_fd())
        _ = coord[].wait_startup_barrier()

        while not coord[].is_shutdown_requested():
            _ = server.step(UInt64(5_000_000_000))

        ctx[].clean = server.shutdown()
        ctx[].accepted = server.total_accepted
        ctx[].echoed_bytes = server.total_bytes_echoed
        ctx[].closed = server.total_closed
    except err:
        ctx[].err_msg = String(err)
        try:
            _ = coord[].wait_startup_barrier()
        except:
            pass
    return arg


def main() raises:
    var num_shards = _parse_int_arg(1, 1)
    var port = UInt16(_parse_int_arg(2, 17010))
    var sq_entries = UInt32(_parse_int_arg(3, 1024))
    var num_chunks = _parse_int_arg(4, 1024)
    var base_core = _parse_int_arg(5, 0)

    if num_shards <= 0:
        raise Error("num_shards must be positive")

    shim_reset_sigint()
    var sig_rc = shim_install_sigint_handler()
    if sig_rc < 0:
        raise Error("failed to install SIGINT handler: " + String(sig_rc))

    var coord = MultiShardCoordinator(
        num_shards, include_main_in_barrier=True
    )
    var bound_port = coord.bind_listeners("127.0.0.1", port, Int32(1024))

    var ctxs = List[EchoShardCtx]()
    for i in range(num_shards):
        var lfd = coord.take_listener_fd(i)
        ctxs.append(
            EchoShardCtx(
                Int(Pointer(to=coord)),
                i,
                Int32(bound_port),
                lfd,
                sq_entries,
                num_chunks,
            )
        )

    var tids = List[UInt64]()
    for i in range(num_shards):
        var tid = thread_spawn_pinned(
            _echo_shard_worker,
            OpaquePointer[MutAnyOrigin](
                unsafe_from_address=Int(Pointer(to=ctxs[i]))
            ),
            base_core + i,
        )
        tids.append(tid)

    _ = coord.wait_startup_barrier()
    for i in range(num_shards):
        if ctxs[i].err_msg != "":
            var first_err = ctxs[i].err_msg
            coord.request_shutdown()
            for j in range(num_shards):
                _ = thread_join(tids[j])
            raise Error("shard " + String(i) + " init failed: " + first_err)
    print(
        "mojo_multi_echo_server listening on 127.0.0.1:"
        + String(bound_port)
        + " shards="
        + String(num_shards)
        + " base_core="
        + String(base_core)
        + " (sq="
        + String(sq_entries)
        + " chunks="
        + String(num_chunks)
        + ")"
    )

    while not shim_sigint_received():
        shim_sleep_ms(20)

    coord.broadcast_shutdown()

    for i in range(num_shards):
        _ = thread_join(tids[i])

    var all_clean = True
    var total_accepted = 0
    var total_echoed = 0
    var total_closed = 0
    for i in range(num_shards):
        if ctxs[i].err_msg != "":
            print("shard", i, "error:", ctxs[i].err_msg)
            all_clean = False
        if not ctxs[i].clean:
            all_clean = False
        total_accepted += ctxs[i].accepted
        total_echoed += ctxs[i].echoed_bytes
        total_closed += ctxs[i].closed

    print(
        "mojo_multi_echo_server shutdown clean="
        + String(all_clean)
        + " shards="
        + String(num_shards)
        + " accepted="
        + String(total_accepted)
        + " echoed_bytes="
        + String(total_echoed)
        + " closed="
        + String(total_closed)
    )
