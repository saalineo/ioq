from std.ffi import c_int, external_call
from std.sys import argv
from src.ioq import Event, SyncMode, UringBackend
from src.sys.liburing import (
    shim_count_task_threads,
    shim_fadvise_dontneed,
    shim_monotonic_ns,
)


def _parse_int_arg(args: List[String], flag: String, default_val: Int) -> Int:
    for i in range(1, len(args) - 1):
        if args[i] == flag:
            try:
                return Int(args[i + 1])
            except:
                return default_val
    return default_val


def _sort_u64(mut vals: List[UInt64]):
    var n = len(vals)
    for i in range(1, n):
        var key = vals[i]
        var j = i - 1
        while j >= 0 and vals[j] > key:
            vals[j + 1] = vals[j]
            j -= 1
        vals[j + 1] = key


def _run_read_phase(
    mut ub: UringBackend,
    fd: Int32,
    num_blocks: Int,
    block_size: Int,
    cold_cache: Bool,
    file_bytes: Int64,
    label: String,
) raises:
    if cold_cache:
        var frc = shim_fadvise_dontneed(fd, Int64(0), file_bytes)
        if frc < 0:
            raise Error("posix_fadvise(POSIX_FADV_DONTNEED) failed: " + String(frc))

    ub.reset_iowq_stats()
    var latencies_ns = List[UInt64](capacity=num_blocks)
    var events = List[Event]()
    var max_threads = ub.task_thread_count()

    var t_phase_start = shim_monotonic_ns()
    for i in range(num_blocks):
        if cold_cache and (i % 16 == 0):
            # Re-evict remaining window so kernel cannot rely on readahead
            var off = Int64(i) * Int64(block_size)
            _ = shim_fadvise_dontneed(fd, off, file_bytes - off)

        var lease = ub.acquire_lease()._unsafe_take_element()
        var offset = UInt64(i) * UInt64(block_size)
        var t0 = shim_monotonic_ns()
        var tok = ub.read(fd, lease^, UInt32(block_size), offset)

        var done = False
        while not done:
            _ = ub.wait(events, UInt64(5_000_000_000), 64)
            var cur_t = Int(shim_count_task_threads())
            if cur_t > max_threads:
                max_threads = cur_t
            for j in range(len(events)):
                var ev = events[j].copy()
                if ev.token == tok:
                    if ev.err != 0 or ev.res != Int32(block_size):
                        var ret = ub.take_lease(tok)
                        ub.release_lease(ret^)
                        raise Error(
                            label
                            + " read error err="
                            + String(ev.err)
                            + " res="
                            + String(ev.res)
                        )
                    done = True
            events.clear()
        var t1 = shim_monotonic_ns()
        latencies_ns.append(t1 - t0)
        var ret = ub.take_lease(tok)
        ub.release_lease(ret^)

    var total_ns = shim_monotonic_ns() - t_phase_start
    _sort_u64(latencies_ns)
    var n = len(latencies_ns)
    var p50_us = latencies_ns[n // 2] // 1000
    var p95_us = latencies_ns[(n * 95) // 100] // 1000
    var p99_us = latencies_ns[(n * 99) // 100] // 1000
    var max_us = latencies_ns[n - 1] // 1000
    var total_ms = total_ns // 1_000_000

    print(
        "["
        + label
        + "] blocks="
        + String(num_blocks)
        + " total_ms="
        + String(total_ms)
        + " p50_us="
        + String(p50_us)
        + " p95_us="
        + String(p95_us)
        + " p99_us="
        + String(p99_us)
        + " max_us="
        + String(max_us)
        + " peak_threads="
        + String(max_threads)
        + " iowq_fallbacks="
        + String(ub.iowq_fallback_count())
        + "/"
        + String(ub.file_op_count())
    )


def main() raises:
    var raw_args = argv()
    var args = List[String](capacity=len(raw_args))
    for i in range(len(raw_args)):
        args.append(String(raw_args[i]))

    var bounded = _parse_int_arg(args, "--bounded", 2)
    var unbounded = _parse_int_arg(args, "--unbounded", 1)
    var size_mb = _parse_int_arg(args, "--size-mb", 8)
    var block_size = _parse_int_arg(args, "--block-size", 4096)

    var num_blocks = (size_mb * 1024 * 1024) // block_size
    var file_bytes = Int64(num_blocks) * Int64(block_size)

    var ub = UringBackend(
        sq_entries=256,
        op_capacity=64,
        num_leases=8,
        lease_size=block_size,
        iowq_max_bounded=bounded,
        iowq_max_unbounded=unbounded,
    )

    var path = String("/tmp/ioq_iowq_probe.bin\0")
    var path_c = path.unsafe_ptr()
    # O_RDWR (2) | O_CREAT (0x40) | O_TRUNC (0x200) = 0x242
    var fd = external_call["open", c_int](path_c, c_int(0x242), c_int(0o644))
    if fd < 0:
        raise Error("open(/tmp/ioq_iowq_probe.bin) failed")

    # Populate test file and sync to disk
    var events = List[Event]()
    for i in range(num_blocks):
        var l = ub.acquire_lease()._unsafe_take_element()
        var s = ub.lease_bytes(l)
        s[0] = UInt8(i & 0xFF)
        s[block_size - 1] = UInt8((i * 7) & 0xFF)
        var tok = ub.write(Int32(fd), l^, UInt32(block_size), UInt64(i) * UInt64(block_size))
        var done = False
        while not done:
            _ = ub.wait(events, UInt64(5_000_000_000), 64)
            for j in range(len(events)):
                if events[j].token == tok:
                    done = True
            events.clear()
        var ret = ub.take_lease(tok)
        ub.release_lease(ret^)

    var sync_tok = ub.sync(Int32(fd), SyncMode.FULL)
    var synced = False
    while not synced:
        _ = ub.wait(events, UInt64(5_000_000_000), 64)
        for j in range(len(events)):
            if events[j].token == sync_tok:
                synced = True
        events.clear()

    print(
        "[iowq_probe] size_mb="
        + String(size_mb)
        + " block_size="
        + String(block_size)
        + " iowq_cap=("
        + String(bounded)
        + ","
        + String(unbounded)
        + ") baseline_threads="
        + String(ub.task_thread_count())
    )

    _run_read_phase(ub, Int32(fd), num_blocks, block_size, False, file_bytes, "HOT_CACHE")
    _run_read_phase(ub, Int32(fd), num_blocks, block_size, True, file_bytes, "COLD_CACHE")

    _ = external_call["close", c_int](fd)
    _ = external_call["unlink", c_int](path_c)
    _ = ub.shutdown(UInt64(100_000_000))
    ub^.close()
