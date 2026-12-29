from std.ffi import c_int, c_uint, external_call
from std.memory import OpaquePointer


comptime PthreadFn = def (OpaquePointer[MutAnyOrigin]) thin -> OpaquePointer[MutAnyOrigin]


def shim_cpu_count() -> Int32:
    """Return online CPU count via `sysconf(_SC_NPROCESSORS_ONLN)` or `-errno`."""
    return external_call["ioq_cpu_count", c_int]()


def shim_current_cpu() -> Int32:
    """Return the current CPU core index via `sched_getcpu()` or `-errno`."""
    return external_call["ioq_current_cpu", c_int]()


def shim_thread_set_affinity(core_id: Int32) -> Int32:
    """Pin the calling thread to `core_id` via `pthread_setaffinity_np`."""
    return external_call["ioq_thread_set_affinity", c_int](c_int(core_id))


def shim_thread_is_pinned_to(core_id: Int32) -> Int32:
    """Return 1 if calling thread's affinity mask is solely `core_id`, 0 otherwise, or `-errno`."""
    return external_call["ioq_thread_is_pinned_to", c_int](c_int(core_id))


def shim_thread_spawn(
    func: PthreadFn,
    arg_addr: Int,
    out_tid: Pointer[UInt64, MutAnyOrigin],
) -> Int32:
    """Spawn a thread via `pthread_create` and write its handle to `out_tid`."""
    return external_call["ioq_thread_spawn", c_int](func, arg_addr, out_tid)


def shim_thread_spawn_pinned(
    func: PthreadFn,
    arg_addr: Int,
    core_id: Int32,
) -> UInt64:
    """Spawn a thread pinned to `core_id` via `pthread_attr_setaffinity_np` + `pthread_setaffinity_np`."""
    return external_call["ioq_thread_spawn_pinned", UInt64](
        func, arg_addr, c_int(core_id)
    )


def shim_thread_join(
    tid: UInt64,
    out_ret_addr: Pointer[Int, MutAnyOrigin],
) -> Int32:
    """Join thread `tid` via `pthread_join`, returning 0 or `-errno`."""
    return external_call["ioq_thread_join", c_int](tid, out_ret_addr)


def cpu_count() raises -> Int:
    """Return the number of online CPUs (`sysconf(_SC_NPROCESSORS_ONLN)`)."""
    var n = shim_cpu_count()
    if n < 1:
        raise Error("ioq_cpu_count failed with errno " + String(n))
    return Int(n)


def current_cpu() raises -> Int:
    """Return the CPU core ID the calling thread is currently executing on."""
    var cpu = shim_current_cpu()
    if cpu < 0:
        raise Error("ioq_current_cpu failed with errno " + String(cpu))
    return Int(cpu)


def thread_set_affinity(core_id: Int) raises:
    """Pin the calling thread to `core_id`."""
    var rc = shim_thread_set_affinity(Int32(core_id))
    if rc < 0:
        raise Error(
            "pthread_setaffinity_np(core="
            + String(core_id)
            + ") failed with errno "
            + String(rc)
        )


def thread_is_pinned_to(core_id: Int) raises -> Bool:
    """Return True if the calling thread's CPU affinity mask contains only `core_id`."""
    var rc = shim_thread_is_pinned_to(Int32(core_id))
    if rc < 0:
        raise Error("pthread_getaffinity_np failed with errno " + String(rc))
    return rc == 1


def thread_spawn(
    func: PthreadFn,
    arg: Optional[OpaquePointer[MutAnyOrigin]] = None,
) raises -> UInt64:
    """Create a new OS thread via `pthread_create` and return its thread handle."""
    var tid: UInt64 = 0
    var tid_ptr = Pointer[UInt64, MutAnyOrigin](
        unsafe_from_address=Int(Pointer(to=tid))
    )
    var arg_addr = Int(arg.unsafe_value()) if arg else 0
    var rc = shim_thread_spawn(func, arg_addr, tid_ptr)
    if rc < 0:
        raise Error("pthread_create failed with errno " + String(rc))
    return tid


def thread_spawn_pinned(
    func: PthreadFn,
    arg: Optional[OpaquePointer[MutAnyOrigin]],
    core_id: Int,
) raises -> UInt64:
    """Spawn a worker thread pinned to `core_id` before `func(arg)` runs."""
    var arg_addr = Int(arg.unsafe_value()) if arg else 0
    var tid = shim_thread_spawn_pinned(func, arg_addr, Int32(core_id))
    if tid == 0:
        raise Error(
            "ioq_thread_spawn_pinned(core=" + String(core_id) + ") failed"
        )
    return tid


def thread_join(tid: UInt64) raises -> Optional[OpaquePointer[MutAnyOrigin]]:
    """Join thread `tid` via `pthread_join` and return its exit pointer."""
    var ret_addr: Int = 0
    var ret_ptr = Pointer[Int, MutAnyOrigin](
        unsafe_from_address=Int(Pointer(to=ret_addr))
    )
    var rc = shim_thread_join(tid, ret_ptr)
    if rc < 0:
        raise Error("pthread_join failed with errno " + String(rc))
    if ret_addr == 0:
        return None
    return OpaquePointer[MutAnyOrigin](unsafe_from_address=ret_addr)


def shim_barrier_alloc(
    count: UInt32,
) -> Optional[OpaquePointer[MutUntrackedOrigin]]:
    return external_call[
        "ioq_barrier_alloc", Optional[OpaquePointer[MutUntrackedOrigin]]
    ](c_uint(count))


def shim_barrier_free(barrier: OpaquePointer[MutUntrackedOrigin]):
    external_call["ioq_barrier_free", NoneType](barrier)


def shim_barrier_wait(barrier: OpaquePointer[MutAnyOrigin]) -> Int32:
    return external_call["ioq_barrier_wait", c_int](barrier)


struct StartupBarrier(Movable):
    """POSIX `pthread_barrier_t` wrapper for synchronizing shard startup."""

    var _ptr: Optional[OpaquePointer[MutUntrackedOrigin]]

    def __init__(out self, count: Int) raises:
        if count <= 0:
            raise Error("StartupBarrier count must be positive")
        var p = shim_barrier_alloc(UInt32(count))
        if not p:
            raise Error("ioq_barrier_alloc failed")
        self._ptr = p

    def wait(self) raises -> Bool:
        """Block until `count` threads reach the barrier. Returns True on one thread."""
        if not self._ptr:
            raise Error("StartupBarrier is uninitialized")
        var rc = shim_barrier_wait(
            self._ptr.unsafe_value().unsafe_origin_cast[MutAnyOrigin]()
        )
        if rc < 0:
            raise Error("pthread_barrier_wait failed with errno " + String(rc))
        return rc == 1

    def __deinit__(deinit self):
        if self._ptr:
            shim_barrier_free(self._ptr.unsafe_value())
