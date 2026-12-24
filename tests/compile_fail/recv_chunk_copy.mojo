from src.ioq import RecvChunk


def main():
    var a = RecvChunk(UInt16(0), 32)
    # ERROR: RecvChunk is non-Copyable; implicit copy must fail.
    var b = a
    _ = a^.into_index()
    _ = b^.into_index()
