from std.benchmark import keep
from std.ffi import c_size_t
from std.memory import Pointer, OpaquePointer
from std.time import perf_counter_ns
from src.sys.liburing import (
    IoUringCqe,
    Iovec,
    verify_uring_abi,
    ring_alloc,
    ring_free,
    ring_init,
    uring_queue_exit,
    uring_register_buffers,
    uring_unregister_buffers,
    uring_get_sqe,
    uring_prep_nop,
    uring_prep_read_fixed,
    uring_sqe_set_data64,
    uring_cqe_get_data64,
    uring_submit,
    uring_wait_cqe,
    uring_peek_batch_cqe,
    uring_cq_advance,
    shim_alloc_aligned,
    shim_free_aligned,
    shim_open_rw_create_trunc,
    shim_open_rdonly,
    shim_write_fd,
    shim_close_fd,
    shim_unlink_path,
)


def sort_5(mut arr: Array[Float64, 5]):
    for i in range(5):
        for j in range(i + 1, 5):
            if arr[j] < arr[i]:
                var tmp = arr[i]
                arr[i] = arr[j]
                arr[j] = tmp


def print_stats(
    name: String, batch: Int, ops: Int, mut samples: Array[Float64, 5]
):
    sort_5(samples)
    var median_ns = samples[2]
    var min_ns = samples[0]
    var max_ns = samples[4]
    var mops = 1000.0 / median_ns
    print(
        name,
        "batch=" + String(batch),
        "ops=" + String(ops),
        "median=" + String(median_ns) + " ns/op",
        "(min=" + String(min_ns),
        "max=" + String(max_ns) + ")",
        String(mops) + " Mops/s",
    )


def run_nop_batch(
    rptr: OpaquePointer[MutAnyOrigin], batches: Int, batch_size: Int
) raises -> UInt64:
    var sink: UInt64 = 0
    var cqes = Array[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]], 64](
        fill=None
    )

    for b in range(batches):
        for i in range(batch_size):
            var sqe_opt = uring_get_sqe(rptr)
            if not sqe_opt:
                raise Error("SQ full in nop benchmark")
            var sqe = sqe_opt.unsafe_value()
            uring_prep_nop(sqe)
            uring_sqe_set_data64(sqe, UInt64(b * batch_size + i))

        var sub = uring_submit(rptr)
        if sub != Int32(batch_size):
            raise Error("io_uring_submit failed: " + String(sub))

        var done = 0
        while done < batch_size:
            var n = Int(
                uring_peek_batch_cqe(
                    rptr,
                    cqes.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
                    UInt32(batch_size - done),
                )
            )
            if n == 0:
                var cqe_opt: Optional[Pointer[IoUringCqe, MutAnyOrigin]] = None
                var wrc = uring_wait_cqe(
                    rptr,
                    Pointer(to=cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
                )
                if wrc < 0:
                    raise Error("io_uring_wait_cqe failed: " + String(wrc))
                continue
            for j in range(n):
                var cqe = cqes[j].unsafe_value()
                sink ^= uring_cqe_get_data64(
                    cqe.unsafe_mut_cast[False]().unsafe_origin_cast[
                        ImmAnyOrigin
                    ]()
                )
                if cqe[].res < 0:
                    raise Error("nop CQE failed: " + String(cqe[].res))
            uring_cq_advance(rptr, UInt32(n))
            done += n

    return sink


def run_read_fixed_batch(
    rptr: OpaquePointer[MutAnyOrigin],
    fd: Int32,
    reg_buf: OpaquePointer[MutUntrackedOrigin],
    batches: Int,
    batch_size: Int,
) raises -> UInt64:
    var sink: UInt64 = 0
    var cqes = Array[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]], 64](
        fill=None
    )
    var base_addr = Int(reg_buf)
    var buf_bytes = Pointer[UInt8, MutUntrackedOrigin](
        unsafe_from_address=base_addr
    )

    for _ in range(batches):
        for i in range(batch_size):
            var sqe_opt = uring_get_sqe(rptr)
            if not sqe_opt:
                raise Error("SQ full in read_fixed benchmark")
            var sqe = sqe_opt.unsafe_value()
            var buf_ptr = OpaquePointer[MutAnyOrigin](
                unsafe_from_address=base_addr + i * 4096
            )
            uring_prep_read_fixed(
                sqe, fd, buf_ptr, UInt32(4096), UInt64(0), Int32(0)
            )
            uring_sqe_set_data64(sqe, UInt64(i))

        var sub = uring_submit(rptr)
        if sub != Int32(batch_size):
            raise Error("io_uring_submit failed: " + String(sub))

        var done = 0
        while done < batch_size:
            var n = Int(
                uring_peek_batch_cqe(
                    rptr,
                    cqes.unsafe_ptr().unsafe_origin_cast[MutAnyOrigin](),
                    UInt32(batch_size - done),
                )
            )
            if n == 0:
                var cqe_opt: Optional[Pointer[IoUringCqe, MutAnyOrigin]] = None
                var wrc = uring_wait_cqe(
                    rptr,
                    Pointer(to=cqe_opt).unsafe_origin_cast[MutAnyOrigin](),
                )
                if wrc < 0:
                    raise Error("io_uring_wait_cqe failed: " + String(wrc))
                continue
            for j in range(n):
                var cqe = cqes[j].unsafe_value()
                if cqe[].res != 4096:
                    raise Error("read_fixed CQE res=" + String(cqe[].res))
                var idx = Int(
                    uring_cqe_get_data64(
                        cqe.unsafe_mut_cast[False]().unsafe_origin_cast[
                            ImmAnyOrigin
                        ]()
                    )
                )
                sink += UInt64(buf_bytes[unsafe_offset=idx * 4096])
            uring_cq_advance(rptr, UInt32(n))
            done += n

    return sink


def main() raises:
    verify_uring_abi()

    var path = String("/dev/shm/ioq_m0_mojo_4k.bin")
    var page = List[UInt8](length=4096, fill=0)
    for i in range(4096):
        page[i] = UInt8((i * 17 + 3) & 0xFF)

    var wfd = shim_open_rw_create_trunc(path)
    if wfd < 0:
        raise Error("failed to create bench file")
    var written = shim_write_fd(
        wfd,
        page.unsafe_ptr().unsafe_mut_cast[False]().unsafe_origin_cast[
            ImmAnyOrigin
        ](),
        4096,
    )
    if written != 4096:
        raise Error("failed to write bench file")
    _ = shim_close_fd(wfd)

    var rfd = shim_open_rdonly(path)
    if rfd < 0:
        raise Error("failed to open bench file")

    var raw_ring = ring_alloc()
    if not raw_ring:
        raise Error("ioq_ring_alloc failed")
    var ring_untracked = raw_ring.unsafe_value()
    var rptr = ring_untracked.unsafe_origin_cast[MutAnyOrigin]()
    var init_rc = ring_init(rptr, UInt32(256), UInt32(0), UInt32(512))
    if init_rc < 0:
        ring_free(ring_untracked)
        raise Error("ioq_ring_init failed: " + String(init_rc))

    comptime REG_SIZE = 32 * 4096
    var reg_opt = shim_alloc_aligned(4096, REG_SIZE)
    if not reg_opt:
        uring_queue_exit(rptr)
        ring_free(ring_untracked)
        raise Error("ioq_alloc_aligned failed")
    var reg_buf = reg_opt.unsafe_value()

    var iov = Iovec(reg_buf, c_size_t(REG_SIZE))
    var reg_rc = uring_register_buffers(
        rptr,
        Pointer(to=iov).unsafe_mut_cast[False]().unsafe_origin_cast[
            ImmAnyOrigin
        ](),
        UInt32(1),
    )
    if reg_rc < 0:
        shim_free_aligned(reg_buf)
        uring_queue_exit(rptr)
        ring_free(ring_untracked)
        raise Error("io_uring_register_buffers failed: " + String(reg_rc))

    var sink: UInt64 = 0
    var samples = Array[Float64, 5](fill=0.0)

    # 1,000,000 batched no-ops (15,625 batches of 64 SQEs)
    comptime NOP_BATCHES = 15625
    comptime NOP_BATCH = 64
    comptime NOP_OPS = NOP_BATCHES * NOP_BATCH
    sink ^= run_nop_batch(rptr, 500, NOP_BATCH)
    for r in range(5):
        var t0 = perf_counter_ns()
        sink ^= run_nop_batch(rptr, NOP_BATCHES, NOP_BATCH)
        var t1 = perf_counter_ns()
        samples[r] = Float64(t1 - t0) / Float64(NOP_OPS)
    print_stats("mojo_nop_batched", NOP_BATCH, NOP_OPS, samples)

    # 100,000 4 KB read_fixed calls on cached tmpfs (3,125 batches of 32 SQEs)
    comptime RF_BATCHES = 3125
    comptime RF_BATCH = 32
    comptime RF_OPS = RF_BATCHES * RF_BATCH
    sink ^= run_read_fixed_batch(rptr, rfd, reg_buf, 200, RF_BATCH)
    for r in range(5):
        var t0 = perf_counter_ns()
        sink ^= run_read_fixed_batch(rptr, rfd, reg_buf, RF_BATCHES, RF_BATCH)
        var t1 = perf_counter_ns()
        samples[r] = Float64(t1 - t0) / Float64(RF_OPS)
    print_stats("mojo_read_fixed_4k_batched", RF_BATCH, RF_OPS, samples)

    # 100,000 4 KB read_fixed calls single-op (100,000 batches of 1 SQE)
    comptime RF_SINGLE_OPS = 100000
    sink ^= run_read_fixed_batch(rptr, rfd, reg_buf, 2000, 1)
    for r in range(5):
        var t0 = perf_counter_ns()
        sink ^= run_read_fixed_batch(rptr, rfd, reg_buf, RF_SINGLE_OPS, 1)
        var t1 = perf_counter_ns()
        samples[r] = Float64(t1 - t0) / Float64(RF_SINGLE_OPS)
    print_stats("mojo_read_fixed_4k_single", 1, RF_SINGLE_OPS, samples)

    keep(sink)
    _ = uring_unregister_buffers(rptr)
    shim_free_aligned(reg_buf)
    uring_queue_exit(rptr)
    ring_free(ring_untracked)
    _ = shim_close_fd(rfd)
    _ = shim_unlink_path(path)
