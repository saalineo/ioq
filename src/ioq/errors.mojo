from std.sys.info import CompilationTarget


struct IoqError(Copyable, Equatable, ImplicitlyCopyable, Movable, Writable):
    """Platform-neutral normalized error codes for ioq (never exposes raw errno)."""

    var code: UInt8

    comptime OK = IoqError(0)
    comptime CANCELLED = IoqError(1)
    comptime WOULD_BLOCK = IoqError(2)
    comptime EOF = IoqError(3)
    comptime BAD_FD = IoqError(4)
    comptime NO_BUFS = IoqError(5)
    comptime CONN_RESET = IoqError(6)
    comptime BROKEN_PIPE = IoqError(7)
    comptime TIMED_OUT = IoqError(8)
    comptime INVALID_ARG = IoqError(9)
    comptime IO_ERROR = IoqError(10)

    def __init__(out self, code: UInt8):
        self.code = code

    def __eq__(self, other: Self) -> Bool:
        return self.code == other.code

    def is_ok(self) -> Bool:
        return self.code == Self.OK.code

    def is_err(self) -> Bool:
        return self.code != Self.OK.code

    def name(self) -> StaticString:
        if self.code == Self.OK.code:
            return "OK"
        if self.code == Self.CANCELLED.code:
            return "CANCELLED"
        if self.code == Self.WOULD_BLOCK.code:
            return "WOULD_BLOCK"
        if self.code == Self.EOF.code:
            return "EOF"
        if self.code == Self.BAD_FD.code:
            return "BAD_FD"
        if self.code == Self.NO_BUFS.code:
            return "NO_BUFS"
        if self.code == Self.CONN_RESET.code:
            return "CONN_RESET"
        if self.code == Self.BROKEN_PIPE.code:
            return "BROKEN_PIPE"
        if self.code == Self.TIMED_OUT.code:
            return "TIMED_OUT"
        if self.code == Self.INVALID_ARG.code:
            return "INVALID_ARG"
        return "IO_ERROR"

    def write_to(self, mut writer: Some[Writer]):
        writer.write(self.name())

    @staticmethod
    def from_errno(raw_errno: Int32) -> IoqError:
        """Map an OS errno (positive or negative) to a normalized IoqError."""
        if raw_errno == 0:
            return Self.OK

        var err = -raw_errno if raw_errno < 0 else raw_errno

        comptime if CompilationTarget.is_linux():
            # Linux asm-generic/errno-base.h & asm-generic/errno.h
            if err == 9:  # EBADF
                return Self.BAD_FD
            if err == 11:  # EAGAIN / EWOULDBLOCK
                return Self.WOULD_BLOCK
            if err == 12 or err == 105:  # ENOMEM / ENOBUFS
                return Self.NO_BUFS
            if err == 22:  # EINVAL
                return Self.INVALID_ARG
            if err == 32:  # EPIPE
                return Self.BROKEN_PIPE
            if err == 103 or err == 104:  # ECONNABORTED / ECONNRESET
                return Self.CONN_RESET
            if err == 110:  # ETIMEDOUT
                return Self.TIMED_OUT
            if err == 125:  # ECANCELED
                return Self.CANCELLED
            return Self.IO_ERROR
        else:
            # Darwin / BSD errno values
            if err == 9:  # EBADF
                return Self.BAD_FD
            if err == 12 or err == 55:  # ENOMEM / ENOBUFS
                return Self.NO_BUFS
            if err == 22:  # EINVAL
                return Self.INVALID_ARG
            if err == 32:  # EPIPE
                return Self.BROKEN_PIPE
            if err == 35:  # EAGAIN / EWOULDBLOCK
                return Self.WOULD_BLOCK
            if err == 53 or err == 54:  # ECONNABORTED / ECONNRESET
                return Self.CONN_RESET
            if err == 60:  # ETIMEDOUT
                return Self.TIMED_OUT
            if err == 89:  # ECANCELED
                return Self.CANCELLED
            return Self.IO_ERROR

    @staticmethod
    def from_cqe_res(res: Int32, zero_is_eof: Bool = False) -> IoqError:
        """Normalize an io_uring CQE `res` value into an IoqError."""
        if res > 0:
            return Self.OK
        if res == 0:
            return Self.EOF if zero_is_eof else Self.OK
        return Self.from_errno(res)


comptime OK = IoqError.OK
comptime CANCELLED = IoqError.CANCELLED
comptime WOULD_BLOCK = IoqError.WOULD_BLOCK
comptime EOF = IoqError.EOF
comptime BAD_FD = IoqError.BAD_FD
comptime NO_BUFS = IoqError.NO_BUFS
comptime CONN_RESET = IoqError.CONN_RESET
comptime BROKEN_PIPE = IoqError.BROKEN_PIPE
comptime TIMED_OUT = IoqError.TIMED_OUT
comptime INVALID_ARG = IoqError.INVALID_ARG
comptime IO_ERROR = IoqError.IO_ERROR


def normalize_errno(raw_errno: Int32) -> IoqError:
    """Normalize a raw OS errno (positive or negative) into an IoqError."""
    return IoqError.from_errno(raw_errno)
