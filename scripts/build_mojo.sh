#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 ]]; then
    echo "Usage: $0 <source.mojo> <output-binary>" >&2
    exit 1
fi

SRC="$1"
OUT="$2"

mkdir -p build "$(dirname "$OUT")"

# Compile C shims into static library (libioq_shim.a) and shared library (libioq_shim.so)
cc -O2 -Wall -Wextra -Werror -fPIC -c c/ioq_uring_shim.c -o build/ioq_uring_shim.o
cc -O2 -Wall -Wextra -Werror -fPIC -c c/ioq_kqueue_shim.c -o build/ioq_kqueue_shim.o
ar rcs build/libioq_shim.a build/ioq_uring_shim.o build/ioq_kqueue_shim.o
cc -shared -o build/libioq_shim.so build/ioq_uring_shim.o build/ioq_kqueue_shim.o $(pkg-config --libs liburing-ffi)

# Convert pkg-config --libs liburing-ffi into -Xlinker args for mojo build
LINKER_ARGS=(-Xlinker build/libioq_shim.a)
for flag in $(pkg-config --libs liburing-ffi); do
    LINKER_ARGS+=(-Xlinker "$flag")
done

mojo build -I . "$SRC" -o "$OUT" "${LINKER_ARGS[@]}"
