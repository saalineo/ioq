from std.ffi import external_call, c_int, c_uint, c_size_t, c_ssize_t
from std.memory import Pointer, OpaquePointer
from std.sys.info import size_of, align_of


@fieldwise_init
struct IoUringSqe(Copyable, Movable):
    """Exact ABI mirror of C `struct io_uring_sqe` (64 bytes)."""

    var opcode: UInt8
    var flags: UInt8
    var ioprio: UInt16
    var fd: Int32
    var off_or_addr2: UInt64
    var addr_or_splice: UInt64
    var len: UInt32
    var op_flags: UInt32
    var user_data: UInt64
    var buf_index: UInt16
    var personality: UInt16
    var splice_fd_in: Int32
    var addr3: UInt64
    var pad2: UInt64

    def __init__(out self):
        self.opcode = 0
        self.flags = 0
        self.ioprio = 0
        self.fd = 0
        self.off_or_addr2 = 0
        self.addr_or_splice = 0
        self.len = 0
        self.op_flags = 0
        self.user_data = 0
        self.buf_index = 0
        self.personality = 0
        self.splice_fd_in = 0
        self.addr3 = 0
        self.pad2 = 0


@fieldwise_init
struct IoUringCqe(Copyable, Movable):
    """Exact ABI mirror of C `struct io_uring_cqe` (16 bytes)."""

    var user_data: UInt64
    var res: Int32
    var flags: UInt32

    def __init__(out self):
        self.user_data = 0
        self.res = 0
        self.flags = 0


@fieldwise_init
struct IoSqringOffsets(Copyable, Movable):
    """Exact ABI mirror of C `struct io_sqring_offsets` (40 bytes)."""

    var head: UInt32
    var tail: UInt32
    var ring_mask: UInt32
    var ring_entries: UInt32
    var flags: UInt32
    var dropped: UInt32
    var array: UInt32
    var resv1: UInt32
    var user_addr: UInt64

    def __init__(out self):
        self.head = 0
        self.tail = 0
        self.ring_mask = 0
        self.ring_entries = 0
        self.flags = 0
        self.dropped = 0
        self.array = 0
        self.resv1 = 0
        self.user_addr = 0


@fieldwise_init
struct IoCqringOffsets(Copyable, Movable):
    """Exact ABI mirror of C `struct io_cqring_offsets` (40 bytes)."""

    var head: UInt32
    var tail: UInt32
    var ring_mask: UInt32
    var ring_entries: UInt32
    var overflow: UInt32
    var cqes: UInt32
    var flags: UInt32
    var resv1: UInt32
    var user_addr: UInt64

    def __init__(out self):
        self.head = 0
        self.tail = 0
        self.ring_mask = 0
        self.ring_entries = 0
        self.overflow = 0
        self.cqes = 0
        self.flags = 0
        self.resv1 = 0
        self.user_addr = 0


@fieldwise_init
struct IoUringParams(Copyable, Movable):
    """Exact ABI mirror of C `struct io_uring_params` (120 bytes)."""

    var sq_entries: UInt32
    var cq_entries: UInt32
    var flags: UInt32
    var sq_thread_cpu: UInt32
    var sq_thread_idle: UInt32
    var features: UInt32
    var wq_fd: UInt32
    var resv: Array[UInt32, 3]
    var sq_off: IoSqringOffsets
    var cq_off: IoCqringOffsets

    def __init__(out self):
        self.sq_entries = 0
        self.cq_entries = 0
        self.flags = 0
        self.sq_thread_cpu = 0
        self.sq_thread_idle = 0
        self.features = 0
        self.wq_fd = 0
        self.resv = Array[UInt32, 3](fill=0)
        self.sq_off = IoSqringOffsets()
        self.cq_off = IoCqringOffsets()


@fieldwise_init
struct Iovec(Copyable, Movable):
    """Exact ABI mirror of POSIX `struct iovec` (16 bytes)."""

    var iov_base: Optional[OpaquePointer[MutUntrackedOrigin]]
    var iov_len: c_size_t

    def __init__(out self):
        self.iov_base = None
        self.iov_len = 0


@fieldwise_init
struct IoqLayoutInfo(Copyable, Movable):
    """Mirror of C `struct ioq_layout_info` returned by `ioq_layout_check`."""

    var sqe_size: c_size_t
    var sqe_align: c_size_t
    var sqe_off_opcode: c_size_t
    var sqe_off_flags: c_size_t
    var sqe_off_ioprio: c_size_t
    var sqe_off_fd: c_size_t
    var sqe_off_off: c_size_t
    var sqe_off_addr: c_size_t
    var sqe_off_len: c_size_t
    var sqe_off_rw_flags: c_size_t
    var sqe_off_user_data: c_size_t
    var sqe_off_buf_index: c_size_t
    var sqe_off_personality: c_size_t
    var sqe_off_splice_fd_in: c_size_t
    var sqe_off_addr3: c_size_t
    var sqe_off_pad2: c_size_t

    var cqe_size: c_size_t
    var cqe_align: c_size_t
    var cqe_off_user_data: c_size_t
    var cqe_off_res: c_size_t
    var cqe_off_flags: c_size_t

    var sqring_off_size: c_size_t
    var sqring_off_align: c_size_t
    var sqring_off_head: c_size_t
    var sqring_off_tail: c_size_t
    var sqring_off_ring_mask: c_size_t
    var sqring_off_ring_entries: c_size_t
    var sqring_off_flags: c_size_t
    var sqring_off_dropped: c_size_t
    var sqring_off_array: c_size_t
    var sqring_off_resv1: c_size_t
    var sqring_off_user_addr: c_size_t

    var cqring_off_size: c_size_t
    var cqring_off_align: c_size_t
    var cqring_off_head: c_size_t
    var cqring_off_tail: c_size_t
    var cqring_off_ring_mask: c_size_t
    var cqring_off_ring_entries: c_size_t
    var cqring_off_overflow: c_size_t
    var cqring_off_cqes: c_size_t
    var cqring_off_flags: c_size_t
    var cqring_off_resv1: c_size_t
    var cqring_off_user_addr: c_size_t

    var params_size: c_size_t
    var params_align: c_size_t
    var params_off_sq_entries: c_size_t
    var params_off_cq_entries: c_size_t
    var params_off_flags: c_size_t
    var params_off_sq_thread_cpu: c_size_t
    var params_off_sq_thread_idle: c_size_t
    var params_off_features: c_size_t
    var params_off_wq_fd: c_size_t
    var params_off_resv: c_size_t
    var params_off_sq_off: c_size_t
    var params_off_cq_off: c_size_t

    var iovec_size: c_size_t
    var iovec_align: c_size_t
    var iovec_off_base: c_size_t
    var iovec_off_len: c_size_t

    def __init__(out self):
        self.sqe_size = 0
        self.sqe_align = 0
        self.sqe_off_opcode = 0
        self.sqe_off_flags = 0
        self.sqe_off_ioprio = 0
        self.sqe_off_fd = 0
        self.sqe_off_off = 0
        self.sqe_off_addr = 0
        self.sqe_off_len = 0
        self.sqe_off_rw_flags = 0
        self.sqe_off_user_data = 0
        self.sqe_off_buf_index = 0
        self.sqe_off_personality = 0
        self.sqe_off_splice_fd_in = 0
        self.sqe_off_addr3 = 0
        self.sqe_off_pad2 = 0

        self.cqe_size = 0
        self.cqe_align = 0
        self.cqe_off_user_data = 0
        self.cqe_off_res = 0
        self.cqe_off_flags = 0

        self.sqring_off_size = 0
        self.sqring_off_align = 0
        self.sqring_off_head = 0
        self.sqring_off_tail = 0
        self.sqring_off_ring_mask = 0
        self.sqring_off_ring_entries = 0
        self.sqring_off_flags = 0
        self.sqring_off_dropped = 0
        self.sqring_off_array = 0
        self.sqring_off_resv1 = 0
        self.sqring_off_user_addr = 0

        self.cqring_off_size = 0
        self.cqring_off_align = 0
        self.cqring_off_head = 0
        self.cqring_off_tail = 0
        self.cqring_off_ring_mask = 0
        self.cqring_off_ring_entries = 0
        self.cqring_off_overflow = 0
        self.cqring_off_cqes = 0
        self.cqring_off_flags = 0
        self.cqring_off_resv1 = 0
        self.cqring_off_user_addr = 0

        self.params_size = 0
        self.params_align = 0
        self.params_off_sq_entries = 0
        self.params_off_cq_entries = 0
        self.params_off_flags = 0
        self.params_off_sq_thread_cpu = 0
        self.params_off_sq_thread_idle = 0
        self.params_off_features = 0
        self.params_off_wq_fd = 0
        self.params_off_resv = 0
        self.params_off_sq_off = 0
        self.params_off_cq_off = 0

        self.iovec_size = 0
        self.iovec_align = 0
        self.iovec_off_base = 0
        self.iovec_off_len = 0

    @staticmethod
    def from_mojo() -> IoqLayoutInfo:
        var info = IoqLayoutInfo()

        var sqe = IoUringSqe()
        var sqe_base = Int(Pointer(to=sqe))
        info.sqe_size = c_size_t(size_of[IoUringSqe]())
        info.sqe_align = c_size_t(align_of[IoUringSqe]())
        info.sqe_off_opcode = c_size_t(Int(Pointer(to=sqe.opcode)) - sqe_base)
        info.sqe_off_flags = c_size_t(Int(Pointer(to=sqe.flags)) - sqe_base)
        info.sqe_off_ioprio = c_size_t(Int(Pointer(to=sqe.ioprio)) - sqe_base)
        info.sqe_off_fd = c_size_t(Int(Pointer(to=sqe.fd)) - sqe_base)
        info.sqe_off_off = c_size_t(Int(Pointer(to=sqe.off_or_addr2)) - sqe_base)
        info.sqe_off_addr = c_size_t(Int(Pointer(to=sqe.addr_or_splice)) - sqe_base)
        info.sqe_off_len = c_size_t(Int(Pointer(to=sqe.len)) - sqe_base)
        info.sqe_off_rw_flags = c_size_t(Int(Pointer(to=sqe.op_flags)) - sqe_base)
        info.sqe_off_user_data = c_size_t(Int(Pointer(to=sqe.user_data)) - sqe_base)
        info.sqe_off_buf_index = c_size_t(Int(Pointer(to=sqe.buf_index)) - sqe_base)
        info.sqe_off_personality = c_size_t(Int(Pointer(to=sqe.personality)) - sqe_base)
        info.sqe_off_splice_fd_in = c_size_t(Int(Pointer(to=sqe.splice_fd_in)) - sqe_base)
        info.sqe_off_addr3 = c_size_t(Int(Pointer(to=sqe.addr3)) - sqe_base)
        info.sqe_off_pad2 = c_size_t(Int(Pointer(to=sqe.pad2)) - sqe_base)

        var cqe = IoUringCqe()
        var cqe_base = Int(Pointer(to=cqe))
        info.cqe_size = c_size_t(size_of[IoUringCqe]())
        info.cqe_align = c_size_t(align_of[IoUringCqe]())
        info.cqe_off_user_data = c_size_t(Int(Pointer(to=cqe.user_data)) - cqe_base)
        info.cqe_off_res = c_size_t(Int(Pointer(to=cqe.res)) - cqe_base)
        info.cqe_off_flags = c_size_t(Int(Pointer(to=cqe.flags)) - cqe_base)

        var sqo = IoSqringOffsets()
        var sqo_base = Int(Pointer(to=sqo))
        info.sqring_off_size = c_size_t(size_of[IoSqringOffsets]())
        info.sqring_off_align = c_size_t(align_of[IoSqringOffsets]())
        info.sqring_off_head = c_size_t(Int(Pointer(to=sqo.head)) - sqo_base)
        info.sqring_off_tail = c_size_t(Int(Pointer(to=sqo.tail)) - sqo_base)
        info.sqring_off_ring_mask = c_size_t(Int(Pointer(to=sqo.ring_mask)) - sqo_base)
        info.sqring_off_ring_entries = c_size_t(Int(Pointer(to=sqo.ring_entries)) - sqo_base)
        info.sqring_off_flags = c_size_t(Int(Pointer(to=sqo.flags)) - sqo_base)
        info.sqring_off_dropped = c_size_t(Int(Pointer(to=sqo.dropped)) - sqo_base)
        info.sqring_off_array = c_size_t(Int(Pointer(to=sqo.array)) - sqo_base)
        info.sqring_off_resv1 = c_size_t(Int(Pointer(to=sqo.resv1)) - sqo_base)
        info.sqring_off_user_addr = c_size_t(Int(Pointer(to=sqo.user_addr)) - sqo_base)

        var cqo = IoCqringOffsets()
        var cqo_base = Int(Pointer(to=cqo))
        info.cqring_off_size = c_size_t(size_of[IoCqringOffsets]())
        info.cqring_off_align = c_size_t(align_of[IoCqringOffsets]())
        info.cqring_off_head = c_size_t(Int(Pointer(to=cqo.head)) - cqo_base)
        info.cqring_off_tail = c_size_t(Int(Pointer(to=cqo.tail)) - cqo_base)
        info.cqring_off_ring_mask = c_size_t(Int(Pointer(to=cqo.ring_mask)) - cqo_base)
        info.cqring_off_ring_entries = c_size_t(Int(Pointer(to=cqo.ring_entries)) - cqo_base)
        info.cqring_off_overflow = c_size_t(Int(Pointer(to=cqo.overflow)) - cqo_base)
        info.cqring_off_cqes = c_size_t(Int(Pointer(to=cqo.cqes)) - cqo_base)
        info.cqring_off_flags = c_size_t(Int(Pointer(to=cqo.flags)) - cqo_base)
        info.cqring_off_resv1 = c_size_t(Int(Pointer(to=cqo.resv1)) - cqo_base)
        info.cqring_off_user_addr = c_size_t(Int(Pointer(to=cqo.user_addr)) - cqo_base)

        var p = IoUringParams()
        var p_base = Int(Pointer(to=p))
        info.params_size = c_size_t(size_of[IoUringParams]())
        info.params_align = c_size_t(align_of[IoUringParams]())
        info.params_off_sq_entries = c_size_t(Int(Pointer(to=p.sq_entries)) - p_base)
        info.params_off_cq_entries = c_size_t(Int(Pointer(to=p.cq_entries)) - p_base)
        info.params_off_flags = c_size_t(Int(Pointer(to=p.flags)) - p_base)
        info.params_off_sq_thread_cpu = c_size_t(Int(Pointer(to=p.sq_thread_cpu)) - p_base)
        info.params_off_sq_thread_idle = c_size_t(Int(Pointer(to=p.sq_thread_idle)) - p_base)
        info.params_off_features = c_size_t(Int(Pointer(to=p.features)) - p_base)
        info.params_off_wq_fd = c_size_t(Int(Pointer(to=p.wq_fd)) - p_base)
        info.params_off_resv = c_size_t(Int(Pointer(to=p.resv)) - p_base)
        info.params_off_sq_off = c_size_t(Int(Pointer(to=p.sq_off)) - p_base)
        info.params_off_cq_off = c_size_t(Int(Pointer(to=p.cq_off)) - p_base)

        var iov = Iovec()
        var iov_base_addr = Int(Pointer(to=iov))
        info.iovec_size = c_size_t(size_of[Iovec]())
        info.iovec_align = c_size_t(align_of[Iovec]())
        info.iovec_off_base = c_size_t(Int(Pointer(to=iov.iov_base)) - iov_base_addr)
        info.iovec_off_len = c_size_t(Int(Pointer(to=iov.iov_len)) - iov_base_addr)

        return info^


def _assert_field(name: String, mojo_val: c_size_t, c_val: c_size_t) raises:
    if Int(mojo_val) != Int(c_val):
        raise Error(
            "ABI mismatch for "
            + name
            + ": mojo="
            + String(Int(mojo_val))
            + " c="
            + String(Int(c_val))
        )


def _check_compile_time_layouts() -> Bool:
    comptime assert size_of[IoUringSqe]() == 64
    comptime assert align_of[IoUringSqe]() == 8
    comptime assert size_of[IoUringCqe]() == 16
    comptime assert align_of[IoUringCqe]() == 8
    comptime assert size_of[IoSqringOffsets]() == 40
    comptime assert align_of[IoSqringOffsets]() == 8
    comptime assert size_of[IoCqringOffsets]() == 40
    comptime assert align_of[IoCqringOffsets]() == 8
    comptime assert size_of[IoUringParams]() == 120
    comptime assert align_of[IoUringParams]() == 8
    comptime assert size_of[Iovec]() == 16
    comptime assert align_of[Iovec]() == 8

    var info = IoqLayoutInfo.from_mojo()
    if Int(info.sqe_off_opcode) != 0 or Int(info.sqe_off_flags) != 1:
        return False
    if Int(info.sqe_off_ioprio) != 2 or Int(info.sqe_off_fd) != 4:
        return False
    if Int(info.sqe_off_off) != 8 or Int(info.sqe_off_addr) != 16:
        return False
    if Int(info.sqe_off_len) != 24 or Int(info.sqe_off_rw_flags) != 28:
        return False
    if Int(info.sqe_off_user_data) != 32 or Int(info.sqe_off_buf_index) != 40:
        return False
    if Int(info.sqe_off_personality) != 42 or Int(info.sqe_off_splice_fd_in) != 44:
        return False
    if Int(info.sqe_off_addr3) != 48 or Int(info.sqe_off_pad2) != 56:
        return False
    if Int(info.cqe_off_user_data) != 0 or Int(info.cqe_off_res) != 8 or Int(info.cqe_off_flags) != 12:
        return False
    if Int(info.params_off_sq_off) != 40 or Int(info.params_off_cq_off) != 80:
        return False
    if Int(info.iovec_off_base) != 0 or Int(info.iovec_off_len) != 8:
        return False
    return True


def verify_uring_abi() raises:
    """Asserts compile-time and startup C ABI parity via `ioq_layout_check`."""
    comptime assert _check_compile_time_layouts(), "Compile-time io_uring layout mismatch"

    var c_info = IoqLayoutInfo()
    var rc = external_call["ioq_layout_check", c_int](Pointer(to=c_info))
    if rc != 0:
        raise Error("ioq_layout_check failed: " + String(rc))

    var m_info = IoqLayoutInfo.from_mojo()

    _assert_field("sqe.size", m_info.sqe_size, c_info.sqe_size)
    _assert_field("sqe.align", m_info.sqe_align, c_info.sqe_align)
    _assert_field("sqe.opcode", m_info.sqe_off_opcode, c_info.sqe_off_opcode)
    _assert_field("sqe.flags", m_info.sqe_off_flags, c_info.sqe_off_flags)
    _assert_field("sqe.ioprio", m_info.sqe_off_ioprio, c_info.sqe_off_ioprio)
    _assert_field("sqe.fd", m_info.sqe_off_fd, c_info.sqe_off_fd)
    _assert_field("sqe.off", m_info.sqe_off_off, c_info.sqe_off_off)
    _assert_field("sqe.addr", m_info.sqe_off_addr, c_info.sqe_off_addr)
    _assert_field("sqe.len", m_info.sqe_off_len, c_info.sqe_off_len)
    _assert_field("sqe.rw_flags", m_info.sqe_off_rw_flags, c_info.sqe_off_rw_flags)
    _assert_field("sqe.user_data", m_info.sqe_off_user_data, c_info.sqe_off_user_data)
    _assert_field("sqe.buf_index", m_info.sqe_off_buf_index, c_info.sqe_off_buf_index)
    _assert_field("sqe.personality", m_info.sqe_off_personality, c_info.sqe_off_personality)
    _assert_field("sqe.splice_fd_in", m_info.sqe_off_splice_fd_in, c_info.sqe_off_splice_fd_in)
    _assert_field("sqe.addr3", m_info.sqe_off_addr3, c_info.sqe_off_addr3)
    _assert_field("sqe.pad2", m_info.sqe_off_pad2, c_info.sqe_off_pad2)

    _assert_field("cqe.size", m_info.cqe_size, c_info.cqe_size)
    _assert_field("cqe.align", m_info.cqe_align, c_info.cqe_align)
    _assert_field("cqe.user_data", m_info.cqe_off_user_data, c_info.cqe_off_user_data)
    _assert_field("cqe.res", m_info.cqe_off_res, c_info.cqe_off_res)
    _assert_field("cqe.flags", m_info.cqe_off_flags, c_info.cqe_off_flags)

    _assert_field("sqring_offsets.size", m_info.sqring_off_size, c_info.sqring_off_size)
    _assert_field("sqring_offsets.align", m_info.sqring_off_align, c_info.sqring_off_align)
    _assert_field("sqring_offsets.head", m_info.sqring_off_head, c_info.sqring_off_head)
    _assert_field("sqring_offsets.tail", m_info.sqring_off_tail, c_info.sqring_off_tail)
    _assert_field("sqring_offsets.ring_mask", m_info.sqring_off_ring_mask, c_info.sqring_off_ring_mask)
    _assert_field("sqring_offsets.ring_entries", m_info.sqring_off_ring_entries, c_info.sqring_off_ring_entries)
    _assert_field("sqring_offsets.flags", m_info.sqring_off_flags, c_info.sqring_off_flags)
    _assert_field("sqring_offsets.dropped", m_info.sqring_off_dropped, c_info.sqring_off_dropped)
    _assert_field("sqring_offsets.array", m_info.sqring_off_array, c_info.sqring_off_array)
    _assert_field("sqring_offsets.resv1", m_info.sqring_off_resv1, c_info.sqring_off_resv1)
    _assert_field("sqring_offsets.user_addr", m_info.sqring_off_user_addr, c_info.sqring_off_user_addr)

    _assert_field("cqring_offsets.size", m_info.cqring_off_size, c_info.cqring_off_size)
    _assert_field("cqring_offsets.align", m_info.cqring_off_align, c_info.cqring_off_align)
    _assert_field("cqring_offsets.head", m_info.cqring_off_head, c_info.cqring_off_head)
    _assert_field("cqring_offsets.tail", m_info.cqring_off_tail, c_info.cqring_off_tail)
    _assert_field("cqring_offsets.ring_mask", m_info.cqring_off_ring_mask, c_info.cqring_off_ring_mask)
    _assert_field("cqring_offsets.ring_entries", m_info.cqring_off_ring_entries, c_info.cqring_off_ring_entries)
    _assert_field("cqring_offsets.overflow", m_info.cqring_off_overflow, c_info.cqring_off_overflow)
    _assert_field("cqring_offsets.cqes", m_info.cqring_off_cqes, c_info.cqring_off_cqes)
    _assert_field("cqring_offsets.flags", m_info.cqring_off_flags, c_info.cqring_off_flags)
    _assert_field("cqring_offsets.resv1", m_info.cqring_off_resv1, c_info.cqring_off_resv1)
    _assert_field("cqring_offsets.user_addr", m_info.cqring_off_user_addr, c_info.cqring_off_user_addr)

    _assert_field("params.size", m_info.params_size, c_info.params_size)
    _assert_field("params.align", m_info.params_align, c_info.params_align)
    _assert_field("params.sq_entries", m_info.params_off_sq_entries, c_info.params_off_sq_entries)
    _assert_field("params.cq_entries", m_info.params_off_cq_entries, c_info.params_off_cq_entries)
    _assert_field("params.flags", m_info.params_off_flags, c_info.params_off_flags)
    _assert_field("params.sq_thread_cpu", m_info.params_off_sq_thread_cpu, c_info.params_off_sq_thread_cpu)
    _assert_field("params.sq_thread_idle", m_info.params_off_sq_thread_idle, c_info.params_off_sq_thread_idle)
    _assert_field("params.features", m_info.params_off_features, c_info.params_off_features)
    _assert_field("params.wq_fd", m_info.params_off_wq_fd, c_info.params_off_wq_fd)
    _assert_field("params.resv", m_info.params_off_resv, c_info.params_off_resv)
    _assert_field("params.sq_off", m_info.params_off_sq_off, c_info.params_off_sq_off)
    _assert_field("params.cq_off", m_info.params_off_cq_off, c_info.params_off_cq_off)

    _assert_field("iovec.size", m_info.iovec_size, c_info.iovec_size)
    _assert_field("iovec.align", m_info.iovec_align, c_info.iovec_align)
    _assert_field("iovec.iov_base", m_info.iovec_off_base, c_info.iovec_off_base)
    _assert_field("iovec.iov_len", m_info.iovec_off_len, c_info.iovec_off_len)

    var shim_ver = external_call["ioq_shim_version", c_int]()
    if shim_ver != 1:
        raise Error("Unexpected ioq_uring_shim version: " + String(shim_ver))


# --- C shim opaque ring lifecycle ---


def ring_alloc() -> Optional[OpaquePointer[MutUntrackedOrigin]]:
    return external_call[
        "ioq_ring_alloc", Optional[OpaquePointer[MutUntrackedOrigin]]
    ]()


def ring_free(ring: OpaquePointer[MutUntrackedOrigin]):
    external_call["ioq_ring_free", NoneType](ring)


def ring_init(
    ring: OpaquePointer[MutAnyOrigin],
    entries: UInt32,
    flags: UInt32 = 0,
    cq_entries: UInt32 = 0,
) -> Int32:
    return external_call["ioq_ring_init", c_int](
        ring, c_uint(entries), c_uint(flags), c_uint(cq_entries)
    )


def shim_ring_fd(ring: OpaquePointer[MutAnyOrigin]) -> Int32:
    return external_call["ioq_ring_fd", c_int](ring)


# --- liburing-ffi FFI bindings (taking opaque ring pointer) ---


def uring_queue_exit(ring: OpaquePointer[MutAnyOrigin]):
    external_call["io_uring_queue_exit", NoneType](ring)


def uring_register_buffers(
    ring: OpaquePointer[MutAnyOrigin],
    iovecs: Pointer[Iovec, ImmAnyOrigin],
    nr_iovecs: UInt32,
) -> Int32:
    return external_call["io_uring_register_buffers", c_int](
        ring, iovecs, c_uint(nr_iovecs)
    )


def uring_unregister_buffers(ring: OpaquePointer[MutAnyOrigin]) -> Int32:
    return external_call["io_uring_unregister_buffers", c_int](ring)


def uring_get_sqe(
    ring: OpaquePointer[MutAnyOrigin],
) -> Optional[Pointer[IoUringSqe, MutAnyOrigin]]:
    return external_call[
        "io_uring_get_sqe", Optional[Pointer[IoUringSqe, MutAnyOrigin]]
    ](ring)


def uring_prep_nop(sqe: Pointer[IoUringSqe, MutAnyOrigin]):
    external_call["io_uring_prep_nop", NoneType](sqe)


def uring_prep_read_fixed(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    fd: Int32,
    buf: OpaquePointer[MutAnyOrigin],
    nbytes: UInt32,
    offset: UInt64,
    buf_index: Int32,
):
    external_call["io_uring_prep_read_fixed", NoneType](
        sqe, c_int(fd), buf, c_uint(nbytes), offset, c_int(buf_index)
    )


comptime IORING_FSYNC_DATASYNC: UInt32 = 1


def uring_prep_write_fixed(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    fd: Int32,
    buf: OpaquePointer[ImmAnyOrigin],
    nbytes: UInt32,
    offset: UInt64,
    buf_index: Int32,
):
    external_call["io_uring_prep_write_fixed", NoneType](
        sqe, c_int(fd), buf, c_uint(nbytes), offset, c_int(buf_index)
    )


def uring_prep_fsync(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    fd: Int32,
    fsync_flags: UInt32,
):
    external_call["io_uring_prep_fsync", NoneType](
        sqe, c_int(fd), c_uint(fsync_flags)
    )


def uring_sqe_set_data64(
    sqe: Pointer[IoUringSqe, MutAnyOrigin], data: UInt64
):
    external_call["io_uring_sqe_set_data64", NoneType](sqe, data)


def uring_cqe_get_data64(cqe: Pointer[IoUringCqe, ImmAnyOrigin]) -> UInt64:
    return external_call["io_uring_cqe_get_data64", UInt64](cqe)


def uring_submit(ring: OpaquePointer[MutAnyOrigin]) -> Int32:
    return external_call["io_uring_submit", c_int](ring)


def uring_submit_and_get_events(ring: OpaquePointer[MutAnyOrigin]) -> Int32:
    return external_call["io_uring_submit_and_get_events", c_int](ring)


def uring_peek_cqe(
    ring: OpaquePointer[MutAnyOrigin],
    cqe_ptr: Pointer[Optional[Pointer[IoUringCqe, MutAnyOrigin]], MutAnyOrigin],
) -> Int32:
    return external_call["io_uring_peek_cqe", c_int](ring, cqe_ptr)


def uring_wait_cqe(
    ring: OpaquePointer[MutAnyOrigin],
    cqe_ptr: Pointer[Optional[Pointer[IoUringCqe, MutAnyOrigin]], MutAnyOrigin],
) -> Int32:
    return external_call["io_uring_wait_cqe", c_int](ring, cqe_ptr)


def uring_peek_batch_cqe(
    ring: OpaquePointer[MutAnyOrigin],
    cqes: Pointer[Optional[Pointer[IoUringCqe, MutUntrackedOrigin]], MutAnyOrigin],
    count: UInt32,
) -> UInt32:
    return external_call["io_uring_peek_batch_cqe", c_uint](
        ring, cqes, c_uint(count)
    )


def uring_cqe_seen(
    ring: OpaquePointer[MutAnyOrigin],
    cqe: Pointer[IoUringCqe, MutAnyOrigin],
):
    external_call["io_uring_cqe_seen", NoneType](ring, cqe)


def uring_cq_advance(ring: OpaquePointer[MutAnyOrigin], nr: UInt32):
    external_call["io_uring_cq_advance", NoneType](ring, c_uint(nr))


# --- libc & C shim OS helpers ---


def c_aligned_alloc(
    alignment: Int, size: Int
) -> Optional[OpaquePointer[MutUntrackedOrigin]]:
    return external_call[
        "aligned_alloc", Optional[OpaquePointer[MutUntrackedOrigin]]
    ](c_size_t(alignment), c_size_t(size))


def c_free(ptr: OpaquePointer[MutUntrackedOrigin]):
    external_call["free", NoneType](ptr)


def shim_alloc_aligned(
    alignment: Int, size: Int
) -> Optional[OpaquePointer[MutUntrackedOrigin]]:
    return external_call[
        "ioq_alloc_aligned", Optional[OpaquePointer[MutUntrackedOrigin]]
    ](c_size_t(alignment), c_size_t(size))


def shim_free_aligned(ptr: OpaquePointer[MutUntrackedOrigin]):
    external_call["ioq_free_aligned", NoneType](ptr)


def shim_open_rdonly(path: String) -> Int32:
    var path_z = path + "\0"
    var rc = external_call["ioq_open_rdonly", c_int](
        path_z.as_bytes().unsafe_ptr()
    )
    _ = path_z^
    return rc


def shim_open_rw_create_trunc(path: String, mode: Int32 = 0o644) -> Int32:
    var path_z = path + "\0"
    var rc = external_call["ioq_open_rw_create_trunc", c_int](
        path_z.as_bytes().unsafe_ptr(), c_int(mode)
    )
    _ = path_z^
    return rc


def shim_write_fd(
    fd: Int32, buf: Pointer[UInt8, ImmAnyOrigin], length: Int
) -> Int:
    var n = external_call["ioq_write_fd", c_ssize_t](
        c_int(fd), buf, c_size_t(length)
    )
    return Int(n)


def shim_close_fd(fd: Int32) -> Int32:
    return external_call["ioq_close_fd", c_int](c_int(fd))


def shim_unlink_path(path: String) -> Int32:
    var path_z = path + "\0"
    var rc = external_call["ioq_unlink_path", c_int](
        path_z.as_bytes().unsafe_ptr()
    )
    _ = path_z^
    return rc


def shim_buf_ring_bytes(entries: UInt32) -> Int:
    return Int(external_call["ioq_buf_ring_bytes", c_size_t](c_uint(entries)))


def shim_buf_ring_init(br: OpaquePointer[MutAnyOrigin]):
    external_call["ioq_buf_ring_init", NoneType](br)


def shim_buf_ring_add(
    br: OpaquePointer[MutAnyOrigin],
    addr: OpaquePointer[MutAnyOrigin],
    length: UInt32,
    bid: UInt16,
    mask: Int32,
    buf_offset: Int32,
):
    external_call["ioq_buf_ring_add", NoneType](
        br,
        addr,
        c_uint(length),
        bid,
        c_int(mask),
        c_int(buf_offset),
    )


def shim_buf_ring_advance(br: OpaquePointer[MutAnyOrigin], count: Int32):
    external_call["ioq_buf_ring_advance", NoneType](br, c_int(count))


def shim_buf_ring_tail(br: OpaquePointer[ImmAnyOrigin]) -> UInt16:
    return external_call["ioq_buf_ring_tail", UInt16](br)


def shim_register_buf_ring(
    ring: OpaquePointer[MutAnyOrigin],
    br: OpaquePointer[MutAnyOrigin],
    entries: UInt32,
    bgid: UInt16,
    flags: UInt32 = 0,
) -> Int32:
    return external_call["ioq_register_buf_ring", c_int](
        ring,
        br,
        c_uint(entries),
        bgid,
        c_uint(flags),
    )


def shim_unregister_buf_ring(
    ring: OpaquePointer[MutAnyOrigin],
    bgid: Int32,
) -> Int32:
    return external_call["ioq_unregister_buf_ring", c_int](ring, c_int(bgid))


def shim_sock_nonblock_cloexec() -> Int32:
    return external_call["ioq_sock_nonblock_cloexec", c_int]()


def shim_prep_multishot_accept(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    fd: Int32,
    flags: Int32,
):
    external_call["ioq_prep_multishot_accept", NoneType](
        sqe, c_int(fd), c_int(flags)
    )


def shim_prep_recv_multishot(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    sockfd: Int32,
    bgid: UInt16,
):
    external_call["ioq_prep_recv_multishot", NoneType](
        sqe, c_int(sockfd), bgid
    )


def shim_msg_nosignal() -> Int32:
    return external_call["ioq_msg_nosignal", c_int]()


def shim_prep_send(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    sockfd: Int32,
    buf: OpaquePointer[ImmAnyOrigin],
    length: UInt32,
    flags: Int32,
):
    external_call["ioq_prep_send", NoneType](
        sqe, c_int(sockfd), buf, c_size_t(length), c_int(flags)
    )


def shim_prep_cancel64(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    user_data: UInt64,
    flags: Int32 = 0,
):
    external_call["ioq_prep_cancel64", NoneType](sqe, user_data, c_int(flags))


def shim_prep_cancel_all(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
):
    external_call["ioq_prep_cancel_all", NoneType](sqe)


def shim_prep_close(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    fd: Int32,
):
    external_call["ioq_prep_close", NoneType](sqe, c_int(fd))


def shim_prep_msg_ring(
    sqe: Pointer[IoUringSqe, MutAnyOrigin],
    target_ring_fd: Int32,
    length: UInt32,
    data: UInt64,
    flags: UInt32 = 0,
):
    external_call["ioq_prep_msg_ring", NoneType](
        sqe, c_int(target_ring_fd), c_uint(length), data, c_uint(flags)
    )


def shim_monotonic_ns() -> UInt64:
    return external_call["ioq_monotonic_ns", UInt64]()


def shim_submit_and_wait_timeout(
    ring: OpaquePointer[MutAnyOrigin],
    timeout_ns: UInt64,
) -> Int32:
    var cqe_out = Optional[OpaquePointer[MutAnyOrigin]](None)
    return external_call["ioq_submit_and_wait_timeout", c_int](
        ring, Pointer(to=cqe_out), timeout_ns
    )


def shim_cq_has_overflow(ring: OpaquePointer[MutAnyOrigin]) -> Bool:
    return external_call["ioq_cq_has_overflow", c_int](ring) != 0


def shim_cq_ready(ring: OpaquePointer[MutAnyOrigin]) -> UInt32:
    return external_call["ioq_cq_ready", c_uint](ring)


def shim_tcp_listen(
    ip: String,
    port: UInt16,
    backlog: Int32,
    mut out_port: Int32,
) -> Int32:
    var s_z = ip + "\0"
    var rc = external_call["ioq_tcp_listen", c_int](
        s_z.as_bytes().unsafe_ptr(), port, c_int(backlog), Pointer(to=out_port)
    )
    _ = s_z^
    return rc


def shim_tcp_listen_reuseport(
    ip: String,
    port: UInt16,
    backlog: Int32,
    mut out_port: Int32,
) -> Int32:
    var s_z = ip + "\0"
    var rc = external_call["ioq_tcp_listen_reuseport", c_int](
        s_z.as_bytes().unsafe_ptr(), port, c_int(backlog), Pointer(to=out_port)
    )
    _ = s_z^
    return rc


def shim_sock_get_reuseaddr(fd: Int32) -> Int32:
    return external_call["ioq_sock_get_reuseaddr", c_int](c_int(fd))


def shim_sock_get_reuseport(fd: Int32) -> Int32:
    return external_call["ioq_sock_get_reuseport", c_int](c_int(fd))


def shim_tcp_connect(
    ip: String,
    port: UInt16,
    nonblock: Bool = False,
) -> Int32:
    var s_z = ip + "\0"
    var rc = external_call["ioq_tcp_connect", c_int](
        s_z.as_bytes().unsafe_ptr(), port, c_int(1 if nonblock else 0)
    )
    _ = s_z^
    return rc


def shim_tcp_set_nodelay(fd: Int32, enable: Bool = True) -> Int32:
    return external_call["ioq_tcp_set_nodelay", c_int](
        c_int(fd), c_int(1 if enable else 0)
    )


def shim_tcp_set_linger_rst(fd: Int32) -> Int32:
    return external_call["ioq_tcp_set_linger_rst", c_int](c_int(fd))


def shim_fd_set_sndbuf(fd: Int32, size: Int32) -> Int32:
    return external_call["ioq_fd_set_sndbuf", c_int](c_int(fd), c_int(size))


def shim_fd_set_rcvbuf(fd: Int32, size: Int32) -> Int32:
    return external_call["ioq_fd_set_rcvbuf", c_int](c_int(fd), c_int(size))


def shim_fd_send(
    fd: Int32,
    buf: OpaquePointer[ImmAnyOrigin],
    length: Int,
    flags: Int32 = 0,
) -> Int:
    return Int(
        external_call["ioq_fd_send", c_ssize_t](
            c_int(fd), buf, c_size_t(length), c_int(flags)
        )
    )


def shim_fd_recv(
    fd: Int32,
    buf: OpaquePointer[MutAnyOrigin],
    length: Int,
    flags: Int32 = 0,
) -> Int:
    return Int(
        external_call["ioq_fd_recv", c_ssize_t](
            c_int(fd), buf, c_size_t(length), c_int(flags)
        )
    )


def shim_fd_shutdown_wr(fd: Int32) -> Int32:
    return external_call["ioq_fd_shutdown_wr", c_int](c_int(fd))


def shim_install_sigint_handler() -> Int32:
    return external_call["ioq_install_sigint_handler", c_int]()


def shim_sigint_received() -> Bool:
    return external_call["ioq_sigint_received", c_int]() != 0


def shim_reset_sigint():
    external_call["ioq_reset_sigint", NoneType]()


def shim_send_sigint_self() -> Int32:
    return external_call["ioq_send_sigint_self", c_int]()


def shim_register_iowq_max_workers(
    ring: OpaquePointer[MutAnyOrigin],
    bounded: UInt32,
    unbounded: UInt32,
) -> Int32:
    return external_call["ioq_register_iowq_max_workers", c_int](
        ring, c_uint(bounded), c_uint(unbounded)
    )


def shim_fadvise_dontneed(fd: Int32, offset: Int64, length: Int64) -> Int32:
    return external_call["ioq_fadvise_dontneed", c_int](
        c_int(fd), offset, length
    )


def shim_count_task_threads() -> Int32:
    return external_call["ioq_count_task_threads", c_int]()


def shim_poll_rw(fd: Int32, events: Int32, timeout_ms: Int32) -> Int32:
    return external_call["ioq_poll_rw", c_int](
        c_int(fd), c_int(events), c_int(timeout_ms)
    )


def shim_sleep_ms(ms: Int32):
    external_call["ioq_sleep_ms", NoneType](c_int(ms))


def shim_count_open_fds() -> Int32:
    return external_call["ioq_count_open_fds", c_int]()


def shim_atomic_i32_alloc(
    initial: Int32,
) -> Optional[OpaquePointer[MutUntrackedOrigin]]:
    return external_call[
        "ioq_atomic_i32_alloc", Optional[OpaquePointer[MutUntrackedOrigin]]
    ](c_int(initial))


def shim_atomic_i32_free(ptr: OpaquePointer[MutUntrackedOrigin]):
    external_call["ioq_atomic_i32_free", NoneType](ptr)


def shim_atomic_i32_load(ptr: OpaquePointer[MutAnyOrigin]) -> Int32:
    return external_call["ioq_atomic_i32_load", c_int](ptr)


def shim_atomic_i32_store(ptr: OpaquePointer[MutAnyOrigin], val: Int32):
    external_call["ioq_atomic_i32_store", NoneType](ptr, c_int(val))


def shim_atomic_i32_exchange(
    ptr: OpaquePointer[MutAnyOrigin], val: Int32
) -> Int32:
    return external_call["ioq_atomic_i32_exchange", c_int](ptr, c_int(val))


def shim_msg_ring_broadcast(
    ring_fds: Pointer[Int32, ImmAnyOrigin],
    count: Int32,
    user_data: UInt64,
    payload_len: UInt32,
) -> Int32:
    return external_call["ioq_msg_ring_broadcast", c_int](
        ring_fds, c_int(count), user_data, c_uint(payload_len)
    )
