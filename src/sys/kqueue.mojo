from std.ffi import c_int, external_call
from std.memory import OpaquePointer, Pointer


comptime IOQ_KQ_FILTER_READ: Int32 = -1
comptime IOQ_KQ_FILTER_WRITE: Int32 = -2
comptime IOQ_KQ_FILTER_USER: Int32 = -10
comptime IOQ_KQ_FLAG_EOF: UInt32 = 0x8000
comptime IOQ_KQ_FLAG_ERROR: UInt32 = 0x4000


@fieldwise_init
struct KqEvent(Copyable, Movable):
    """Flat C-ABI `struct ioq_kq_event` returned by `ioq_kq_wait`."""

    var ident: UInt64
    var udata: UInt64
    var data: Int64
    var filter: Int32
    var flags: UInt32
    var fflags: UInt32
    var err: Int32

    def __init__(out self):
        self.ident = 0
        self.udata = 0
        self.data = 0
        self.filter = 0
        self.flags = 0
        self.fflags = 0
        self.err = 0


def shim_kq_is_supported() -> Bool:
    return external_call["ioq_kq_is_supported", c_int]() != 0


def shim_kq_create() -> Int32:
    return external_call["ioq_kq_create", c_int]()


def shim_kq_close(kq: Int32) -> Int32:
    return external_call["ioq_kq_close", c_int](c_int(kq))


def shim_fd_set_nonblock(fd: Int32) -> Int32:
    return external_call["ioq_fd_set_nonblock", c_int](c_int(fd))


def shim_kq_register_read(
    kq: Int32, fd: Int32, udata: UInt64, oneshot: Bool = False
) -> Int32:
    return external_call["ioq_kq_register_read", c_int](
        c_int(kq), c_int(fd), udata, c_int(1 if oneshot else 0)
    )


def shim_kq_register_write(
    kq: Int32, fd: Int32, udata: UInt64, oneshot: Bool = True
) -> Int32:
    return external_call["ioq_kq_register_write", c_int](
        c_int(kq), c_int(fd), udata, c_int(1 if oneshot else 0)
    )


def shim_kq_delete_filter(kq: Int32, fd: Int32, filter: Int32) -> Int32:
    return external_call["ioq_kq_delete_filter", c_int](
        c_int(kq), c_int(fd), c_int(filter)
    )


def shim_kq_register_user_wakeup(kq: Int32, ident: UInt64) -> Int32:
    return external_call["ioq_kq_register_user_wakeup", c_int](
        c_int(kq), ident
    )


def shim_kq_trigger_user_wakeup(kq: Int32, ident: UInt64) -> Int32:
    return external_call["ioq_kq_trigger_user_wakeup", c_int](
        c_int(kq), ident
    )


def shim_kq_wait(
    kq: Int32,
    out_events: Pointer[KqEvent, MutAnyOrigin],
    max_events: Int32,
    timeout_ns: UInt64,
) -> Int32:
    return external_call["ioq_kq_wait", c_int](
        c_int(kq), out_events, c_int(max_events), timeout_ns
    )


def shim_kq_accept(listener_fd: Int32) -> Int32:
    return external_call["ioq_kq_accept", c_int](c_int(listener_fd))


def shim_kq_recv(
    fd: Int32, buf: OpaquePointer[MutAnyOrigin], length: Int
) -> Int:
    return external_call["ioq_kq_recv", Int](c_int(fd), buf, length)


def shim_kq_send(
    fd: Int32, buf: OpaquePointer[ImmAnyOrigin], length: Int
) -> Int:
    return external_call["ioq_kq_send", Int](c_int(fd), buf, length)


def shim_kq_pread(
    fd: Int32, buf: OpaquePointer[MutAnyOrigin], length: Int, offset: UInt64
) -> Int:
    return external_call["ioq_kq_pread", Int](c_int(fd), buf, length, offset)


def shim_kq_pwrite(
    fd: Int32, buf: OpaquePointer[ImmAnyOrigin], length: Int, offset: UInt64
) -> Int:
    return external_call["ioq_kq_pwrite", Int](c_int(fd), buf, length, offset)


def shim_kq_fsync(fd: Int32, datasync: Bool = False) -> Int32:
    return external_call["ioq_kq_fsync", c_int](
        c_int(fd), c_int(1 if datasync else 0)
    )
