from src.ioq import Lease


def main():
    var a = Lease(UInt16(0), 64)
    # ERROR: Lease is non-Copyable; implicit copy must fail.
    var b = a
    _ = a^.into_index()
    _ = b^.into_index()
