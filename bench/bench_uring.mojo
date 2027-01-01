from std.benchmark import keep
from std.memory import Pointer, OpaquePointer
from std.time import perf_counter_ns
from bench.m0_proto.uring_ffi import (
    IoUringCqe,
    uring_get_sqe,
    uring_prep_nop,
    uring_prep_read_fixed,
    uring_sqe_set_data64,
    uring_cqe_get_data64,
    uring_submit,
    uring_wait_cqe,
    uring_peek_batch_cqe,
    uring_cq_advance,
    shim_open_rw_create_trunc,
    shim_open_rdonly,
    shim_write_fd,
    shim_close_fd,
    shim_unlink_path,
)
from bench.m0_proto.ring import Uring, BufferHandle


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


def run_nop_batch(mut ring: Uring, batches: Int, batch_size: Int) raises -> UInt64:
    var sink: UInt64 = 0
    var cqes = Array[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]], 64](
        fill=None
    )
    var rptr = ring.ring_ptr()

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
    mut ring: Uring,
    fd: Int32,
    mut handle: BufferHandle,
    batches: Int,
    batch_size: Int,
) raises -> UInt64:
    var sink: UInt64 = 0
    var cqes = Array[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]], 64](
        fill=None
    )
    var rptr = ring.ring_ptr()
    var base_addr = Int(handle.ptr)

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
                sink += UInt64(handle.ptr[unsafe_offset=idx * 4096])
            uring_cq_advance(rptr, UInt32(n))
            done += n

    return sink


def main() raises:
    var path = String("/tmp/ioq_bench_mojo_4k.bin")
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

    var ring = Uring(256)
    var handle = BufferHandle(32 * 4096, buf_index=0)
    ring.register_buffer(handle)

    var sink: UInt64 = 0
    var samples = Array[Float64, 5](fill=0.0)

    # NOP batch=1
    sink ^= run_nop_batch(ring, 5000, 1)
    for r in range(5):
        var t0 = perf_counter_ns()
        sink ^= run_nop_batch(ring, 50000, 1)
        var t1 = perf_counter_ns()
        samples[r] = Float64(t1 - t0) / 50000.0
    print_stats("mojo_nop_single", 1, 50000, samples)

    # NOP batch=64
    sink ^= run_nop_batch(ring, 500, 64)
    for r in range(5):
        var t0 = perf_counter_ns()
        sink ^= run_nop_batch(ring, 5000, 64)
        var t1 = perf_counter_ns()
        samples[r] = Float64(t1 - t0) / Float64(5000 * 64)
    print_stats("mojo_nop_batched", 64, 5000 * 64, samples)

    # READ_FIXED 4KB batch=1
    sink ^= run_read_fixed_batch(ring, rfd, handle, 2000, 1)
    for r in range(5):
        var t0 = perf_counter_ns()
        sink ^= run_read_fixed_batch(ring, rfd, handle, 20000, 1)
        var t1 = perf_counter_ns()
        samples[r] = Float64(t1 - t0) / 20000.0
    print_stats("mojo_read_fixed_4k_single", 1, 20000, samples)

    # READ_FIXED 4KB batch=32
    sink ^= run_read_fixed_batch(ring, rfd, handle, 500, 32)
    for r in range(5):
        var t0 = perf_counter_ns()
        sink ^= run_read_fixed_batch(ring, rfd, handle, 5000, 32)
        var t1 = perf_counter_ns()
        samples[r] = Float64(t1 - t0) / Float64(5000 * 32)
    print_stats("mojo_read_fixed_4k_batched", 32, 5000 * 32, samples)

    keep(sink)
    ring.unregister_buffers()
    handle^.close()
    ring^.close()
    _ = shim_close_fd(rfd)
    _ = shim_unlink_path(path)
