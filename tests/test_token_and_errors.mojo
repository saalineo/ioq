from std.testing import assert_equal, assert_false, assert_true
from src.ioq import (
    IoqError,
    OK,
    CANCELLED,
    WOULD_BLOCK,
    EOF,
    BAD_FD,
    NO_BUFS,
    CONN_RESET,
    BROKEN_PIPE,
    TIMED_OUT,
    INVALID_ARG,
    IO_ERROR,
    normalize_errno,
    TokenCodec,
    DecodedToken,
    next_generation,
    OpToken,
    Event,
    Shard,
    SimBackend,
)


def test_error_constants_and_normalization() raises:
    # Distinctness of all 11 normalized error constants
    var all_errs = List[IoqError]()
    all_errs.append(OK)
    all_errs.append(CANCELLED)
    all_errs.append(WOULD_BLOCK)
    all_errs.append(EOF)
    all_errs.append(BAD_FD)
    all_errs.append(NO_BUFS)
    all_errs.append(CONN_RESET)
    all_errs.append(BROKEN_PIPE)
    all_errs.append(TIMED_OUT)
    all_errs.append(INVALID_ARG)
    all_errs.append(IO_ERROR)

    for i in range(len(all_errs)):
        for j in range(i + 1, len(all_errs)):
            assert_true(all_errs[i] != all_errs[j])

    assert_true(OK.is_ok())
    assert_false(OK.is_err())
    assert_false(IO_ERROR.is_ok())
    assert_true(IO_ERROR.is_err())

    # Both positive errno and negative CQE -errno map to normalized IoqError
    assert_equal(IoqError.from_errno(Int32(0)), OK)
    assert_equal(IoqError.from_errno(Int32(125)), CANCELLED)
    assert_equal(IoqError.from_errno(Int32(-125)), CANCELLED)
    assert_equal(IoqError.from_errno(Int32(-11)), WOULD_BLOCK)
    assert_equal(IoqError.from_errno(Int32(11)), WOULD_BLOCK)
    assert_equal(IoqError.from_errno(Int32(-9)), BAD_FD)
    assert_equal(IoqError.from_errno(Int32(-105)), NO_BUFS)
    assert_equal(IoqError.from_errno(Int32(-12)), NO_BUFS)
    assert_equal(IoqError.from_errno(Int32(-104)), CONN_RESET)
    assert_equal(IoqError.from_errno(Int32(-103)), CONN_RESET)
    assert_equal(IoqError.from_errno(Int32(-32)), BROKEN_PIPE)
    assert_equal(IoqError.from_errno(Int32(-110)), TIMED_OUT)
    assert_equal(IoqError.from_errno(Int32(-22)), INVALID_ARG)

    # Zero raw errno leakage: unknown errnos collapse to IO_ERROR (code <= 10)
    var unknown_pos = normalize_errno(Int32(9999))
    var unknown_neg = normalize_errno(Int32(-9999))
    assert_equal(unknown_pos, IO_ERROR)
    assert_equal(unknown_neg, IO_ERROR)
    assert_true(unknown_pos.code <= IO_ERROR.code)

    # CQE res normalization & Event.error()
    assert_equal(IoqError.from_cqe_res(Int32(4096)), OK)
    assert_equal(IoqError.from_cqe_res(Int32(0), zero_is_eof=False), OK)
    assert_equal(IoqError.from_cqe_res(Int32(0), zero_is_eof=True), EOF)
    assert_equal(IoqError.from_cqe_res(Int32(-104)), CONN_RESET)

    var ev_ok = Event(OpToken(1), Int32(64))
    assert_equal(ev_ok.error(), OK)
    var ev_eof = Event(OpToken(2), Int32(0))
    assert_equal(ev_eof.error(zero_is_eof=True), EOF)
    var ev_cancel = Event(OpToken(3), Int32(-125))
    assert_equal(ev_cancel.error(), CANCELLED)


def test_token_codec_packing_and_roundtrip() raises:
    assert_equal(TokenCodec.OP, UInt8(1))
    assert_equal(TokenCodec.CANCEL, UInt8(2))
    assert_equal(TokenCodec.MSG, UInt8(3))

    var kinds = List[UInt8]()
    kinds.append(TokenCodec.OP)
    kinds.append(TokenCodec.CANCEL)
    kinds.append(TokenCodec.MSG)

    var indices = List[UInt32]()
    indices.append(UInt32(0))
    indices.append(UInt32(1))
    indices.append(UInt32(0x1234_5678))
    indices.append(UInt32(0xFFFF_FFFF))

    var gens = List[UInt32]()
    gens.append(UInt32(0))
    gens.append(UInt32(1))
    gens.append(UInt32(0x00AB_CDEF))
    gens.append(UInt32(0x00FF_FFFF))

    for ki in range(len(kinds)):
        var k = kinds[ki]
        assert_true(TokenCodec.is_valid_kind(k))
        for gi in range(len(gens)):
            var g = gens[gi]
            for ii in range(len(indices)):
                var idx = indices[ii]
                var raw = TokenCodec.encode(k, g, idx)
                assert_equal(TokenCodec.decode_kind(raw), k)
                assert_equal(TokenCodec.decode_generation(raw), g)
                assert_equal(TokenCodec.decode_index(raw), idx)

                var expected_raw = (
                    (UInt64(k) << 56) | (UInt64(g) << 32) | UInt64(idx)
                )
                assert_equal(raw, expected_raw)

                var tok = TokenCodec.encode_token(k, g, idx)
                var decoded = TokenCodec.decode_token(tok)
                assert_equal(decoded, DecodedToken(k, g, idx))


def test_generation_wraparound_and_bit_boundary_isolation() raises:
    # next_generation enforces 24-bit wraparound: (g + 1) & 0x00FF_FFFF
    assert_equal(next_generation(UInt32(0)), UInt32(1))
    assert_equal(next_generation(UInt32(0x00FF_FFFE)), UInt32(0x00FF_FFFF))
    assert_equal(next_generation(UInt32(0x00FF_FFFF)), UInt32(0))
    assert_equal(
        TokenCodec.next_generation(UInt32(0x00FF_FFFF)), UInt32(0)
    )
    assert_equal(next_generation(UInt32(0xFF00_0000)), UInt32(1))

    # Max generation 0x00FF_FFFF + max index 0xFFFF_FFFF must never bleed into kind
    var max_op = TokenCodec.encode(
        TokenCodec.OP, UInt32(0x00FF_FFFF), UInt32(0xFFFF_FFFF)
    )
    assert_equal(max_op, UInt64(0x01FF_FFFF_FFFF_FFFF))
    assert_equal(TokenCodec.decode_kind(max_op), TokenCodec.OP)
    assert_equal(TokenCodec.decode_generation(max_op), UInt32(0x00FF_FFFF))
    assert_equal(TokenCodec.decode_index(max_op), UInt32(0xFFFF_FFFF))

    var max_cancel = TokenCodec.encode(
        TokenCodec.CANCEL, UInt32(0x00FF_FFFF), UInt32(0xFFFF_FFFF)
    )
    assert_equal(max_cancel, UInt64(0x02FF_FFFF_FFFF_FFFF))
    assert_equal(TokenCodec.decode_kind(max_cancel), TokenCodec.CANCEL)
    assert_equal(TokenCodec.decode_generation(max_cancel), UInt32(0x00FF_FFFF))
    assert_equal(TokenCodec.decode_index(max_cancel), UInt32(0xFFFF_FFFF))

    var max_msg = TokenCodec.encode(
        TokenCodec.MSG, UInt32(0x00FF_FFFF), UInt32(0xFFFF_FFFF)
    )
    assert_equal(max_msg, UInt64(0x03FF_FFFF_FFFF_FFFF))
    assert_equal(TokenCodec.decode_kind(max_msg), TokenCodec.MSG)
    assert_equal(TokenCodec.decode_generation(max_msg), UInt32(0x00FF_FFFF))
    assert_equal(TokenCodec.decode_index(max_msg), UInt32(0xFFFF_FFFF))

    # Even if an unmasked >24-bit generation is passed to encode, bits 56..63 stay isolated
    var unmasked = TokenCodec.encode(
        TokenCodec.OP, UInt32(0xFFFF_FFFF), UInt32(42)
    )
    assert_equal(TokenCodec.decode_kind(unmasked), TokenCodec.OP)
    assert_equal(TokenCodec.decode_generation(unmasked), UInt32(0x00FF_FFFF))
    assert_equal(TokenCodec.decode_index(unmasked), UInt32(42))

    # Advancing generation from max wraps to 0 and keeps kind/index intact
    var g_next = next_generation(TokenCodec.decode_generation(max_msg))
    assert_equal(g_next, UInt32(0))
    var wrapped = TokenCodec.encode(
        TokenCodec.MSG, g_next, TokenCodec.decode_index(max_msg)
    )
    assert_equal(wrapped, UInt64(0x0300_0000_FFFF_FFFF))
    assert_equal(TokenCodec.decode_kind(wrapped), TokenCodec.MSG)
    assert_equal(TokenCodec.decode_generation(wrapped), UInt32(0))
    assert_equal(TokenCodec.decode_index(wrapped), UInt32(0xFFFF_FFFF))

    # Verify Shard enforces next_generation wraparound at 0x00FF_FFFF -> 0
    var shard = Shard[SimBackend].sim(num_buffers=1, buffer_size=64)
    shard._leases._generations[0] = UInt32(0x00FF_FFFF)
    var lease = shard.acquire_lease()
    var g1 = lease.generation
    shard.return_lease(lease^)
    var lease_wrapped = shard.acquire_lease()
    var g2 = lease_wrapped.generation
    shard.return_lease(lease_wrapped^)
    shard^.close()
    assert_equal(g1, UInt32(0x00FF_FFFF))
    assert_equal(g2, UInt32(0))


def main() raises:
    test_error_constants_and_normalization()
    print("[PASS] Platform-neutral IoqError constants and errno normalization")
    test_token_codec_packing_and_roundtrip()
    print("[PASS] TokenCodec 64-bit user_data packing and roundtrip")
    test_generation_wraparound_and_bit_boundary_isolation()
    print("[PASS] next_generation wraparound and bit-boundary isolation")
