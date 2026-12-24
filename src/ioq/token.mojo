from src.ioq.types import OpToken


def next_generation(gen: UInt32) -> UInt32:
    """Advance a 24-bit slot generation counter with strict wraparound."""
    return (gen + 1) & UInt32(0x00FF_FFFF)


@fieldwise_init
struct DecodedToken(Copyable, Equatable, ImplicitlyCopyable, Movable, Writable):
    """Unpacked 64-bit user_data fields: kind (8b), generation (24b), index (32b)."""

    var kind: UInt8
    var generation: UInt32
    var index: UInt32

    def __eq__(self, other: Self) -> Bool:
        return (
            self.kind == other.kind
            and self.generation == other.generation
            and self.index == other.index
        )

    def write_to(self, mut writer: Some[Writer]):
        writer.write(
            "DecodedToken(kind=",
            self.kind,
            ", generation=",
            self.generation,
            ", index=",
            self.index,
            ")",
        )


struct TokenCodec:
    """Bit-packing codec for 64-bit io_uring `user_data` tokens.

    Layout:
      - bits 31..0  (32 bits): `index`
      - bits 55..32 (24 bits): `generation`
      - bits 63..56  (8 bits): `kind` (OP = 1, CANCEL = 2, MSG = 3)
    """

    comptime OP: UInt8 = 1
    comptime CANCEL: UInt8 = 2
    comptime MSG: UInt8 = 3

    comptime INDEX_MASK: UInt64 = 0xFFFF_FFFF
    comptime GENERATION_MASK: UInt32 = 0x00FF_FFFF
    comptime GENERATION_MASK_U64: UInt64 = 0x00FF_FFFF
    comptime KIND_MASK: UInt64 = 0xFF
    comptime MAX_GENERATION: UInt32 = 0x00FF_FFFF

    @staticmethod
    def next_generation(gen: UInt32) -> UInt32:
        return (gen + 1) & Self.GENERATION_MASK

    @staticmethod
    def is_valid_kind(kind: UInt8) -> Bool:
        return kind == Self.OP or kind == Self.CANCEL or kind == Self.MSG

    @staticmethod
    def encode(kind: UInt8, generation: UInt32, index: UInt32) -> UInt64:
        var k = UInt64(kind) & Self.KIND_MASK
        var g = UInt64(generation) & Self.GENERATION_MASK_U64
        var i = UInt64(index) & Self.INDEX_MASK
        return (k << 56) | (g << 32) | i

    @staticmethod
    def encode_token(
        kind: UInt8, generation: UInt32, index: UInt32
    ) -> OpToken:
        return OpToken(Self.encode(kind, generation, index))

    @staticmethod
    def decode_index(user_data: UInt64) -> UInt32:
        return UInt32(user_data & Self.INDEX_MASK)

    @staticmethod
    def decode_generation(user_data: UInt64) -> UInt32:
        return UInt32((user_data >> 32) & Self.GENERATION_MASK_U64)

    @staticmethod
    def decode_kind(user_data: UInt64) -> UInt8:
        return UInt8((user_data >> 56) & Self.KIND_MASK)

    @staticmethod
    def decode(user_data: UInt64) -> DecodedToken:
        return DecodedToken(
            Self.decode_kind(user_data),
            Self.decode_generation(user_data),
            Self.decode_index(user_data),
        )

    @staticmethod
    def decode_token(token: OpToken) -> DecodedToken:
        return Self.decode(token.raw)
