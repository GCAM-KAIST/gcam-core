#!/bin/bash
# Builds the static Arrow C++ and Parquet libraries that the Parquet output of GCAM needs
# (parquetdb-location in the configuration), and installs them in <gcam-core>/libs/arrow.
# Then build GCAM with the Parquet output on, e.g. from cvs/objects/build/linux:
#   export ARROW_INCLUDE=$PWD/../../../../libs/arrow/include
#   export ARROW_LIB=$PWD/../../../../libs/arrow/lib64
#   make gcam HAVE_PARQUETDB=1 -j 4
# (see configure.gcam). Without HAVE_PARQUETDB=1 GCAM builds as before, without the Parquet output.
#
# Arrow 26.0.1, minimal build: Parquet with ZSTD only, static libraries, Release. Boost comes from
# the system (BOOST_INCLUDE, as GCAM's own build uses, when it is set); Arrow downloads its other
# bundled dependencies itself. Needs cmake 3.25 or later, a C++17 compiler, the Boost headers, curl
# and about 0.4 GB of disk. Checked on RHEL 9.9 with gcc 11.5 and cmake 3.31: 1.8 min with 4 jobs.
#
# Usage: build_arrow.sh [jobs]          (default 4 jobs)
# Environment: ARROW_PREFIX (install folder, default <gcam-core>/libs/arrow),
#              ARROW_SRC (download and build folder, default <gcam-core>/libs/arrow-build).
set -euo pipefail

VERSION=26.0.1
SHA512=2ee7efc6ae5b1a2d2c4f2daa52110d16d2e64c02f27f341b462459341528bdcdc796c043c4834baa80dbcb4bac0219d1c705741485973e9207656124f83e74dd
URL=https://archive.apache.org/dist/arrow/arrow-$VERSION/apache-arrow-$VERSION.tar.gz

JOBS=${1:-4}
ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../../../.." && pwd)
PREFIX=${ARROW_PREFIX:-$ROOT/libs/arrow}
SRC=${ARROW_SRC:-$ROOT/libs/arrow-build}
TARBALL=$SRC/apache-arrow-$VERSION.tar.gz

mkdir -p "$SRC"
if [ ! -f "$TARBALL" ]; then
    curl -fL --retry 3 -o "$TARBALL.part" "$URL"
    mv "$TARBALL.part" "$TARBALL"
fi
echo "$SHA512  $TARBALL" | sha512sum -c -
if [ ! -d "$SRC/apache-arrow-$VERSION" ]; then
    tar -xzf "$TARBALL" -C "$SRC"
fi

BOOST_OPTS=(-DBoost_SOURCE=SYSTEM)
if [ -n "${BOOST_INCLUDE:-}" ]; then BOOST_OPTS+=("-DBoost_INCLUDE_DIR=$BOOST_INCLUDE"); fi

cmake -S "$SRC/apache-arrow-$VERSION/cpp" -B "$SRC/build" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$PREFIX" \
    -DARROW_BUILD_STATIC=ON -DARROW_BUILD_SHARED=OFF \
    -DARROW_PARQUET=ON -DARROW_IPC=ON -DARROW_WITH_ZSTD=ON \
    -DARROW_WITH_SNAPPY=OFF -DARROW_WITH_LZ4=OFF -DARROW_WITH_ZLIB=OFF -DARROW_WITH_BROTLI=OFF -DARROW_WITH_BZ2=OFF \
    -DARROW_COMPUTE=OFF -DARROW_CSV=OFF -DARROW_JSON=OFF -DARROW_DATASET=OFF -DARROW_FILESYSTEM=OFF \
    -DARROW_JEMALLOC=OFF -DARROW_MIMALLOC=OFF -DARROW_WITH_UTF8PROC=OFF -DARROW_WITH_RE2=OFF \
    -DARROW_BUILD_TESTS=OFF -DARROW_BUILD_BENCHMARKS=OFF -DARROW_BUILD_EXAMPLES=OFF \
    -DARROW_BUILD_UTILITIES=OFF -DARROW_BUILD_INTEGRATION=OFF -DARROW_TESTING=OFF \
    -DPARQUET_BUILD_EXECUTABLES=OFF -DPARQUET_BUILD_EXAMPLES=OFF -DPARQUET_REQUIRE_ENCRYPTION=OFF \
    -DARROW_DEPENDENCY_SOURCE=BUNDLED "${BOOST_OPTS[@]}"
cmake --build "$SRC/build" -j "$JOBS"
cmake --install "$SRC/build"

for lib in libparquet.a libarrow.a libarrow_bundled_dependencies.a; do
    if [ ! -f "$PREFIX/lib64/$lib" ] && [ ! -f "$PREFIX/lib/$lib" ]; then
        echo "Missing $lib in $PREFIX/lib64 and $PREFIX/lib" >&2
        exit 1
    fi
done
LIBDIR=$PREFIX/lib64; [ -f "$LIBDIR/libarrow.a" ] || LIBDIR=$PREFIX/lib
echo "Arrow $VERSION installed in $PREFIX. Build GCAM with the Parquet output:"
echo "  export ARROW_INCLUDE=$PREFIX/include"
echo "  export ARROW_LIB=$LIBDIR"
echo "  make gcam HAVE_PARQUETDB=1"
echo "The download and build folder $SRC may be removed."
