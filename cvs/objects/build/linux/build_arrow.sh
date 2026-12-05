#!/bin/bash
# Builds the static Arrow C++ and Parquet libraries that the Parquet output of GCAM needs
# (parquetdb-location in the configuration), and installs them in <gcam-core>/libs/arrow.
# Then build GCAM with ARROW_HOME set to that folder, e.g.
#   export ARROW_HOME=$PWD/../../../../libs/arrow    # from cvs/objects/build/linux
#   make gcam -j 4
# (see configure.gcam). Without ARROW_HOME GCAM builds as before, without the Parquet output.
#
# Arrow 26.0.1: static only, Parquet with ZSTD, jemalloc, all dependencies built from Arrow's
# own bundled sources (no system Arrow, Boost or Thrift needed). Needs cmake 3.25 or later,
# a C++17 compiler, curl and about 3 GB of disk. Checked on RHEL 9.6 with gcc 11.5 and
# cmake 3.31: 2.2 min with 4 jobs.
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

cmake -S "$SRC/apache-arrow-$VERSION/cpp" -B "$SRC/build" \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$PREFIX" \
    -DARROW_BUILD_STATIC=ON -DARROW_BUILD_SHARED=OFF \
    -DARROW_PARQUET=ON -DARROW_WITH_ZSTD=ON \
    -DARROW_JEMALLOC=ON \
    -DARROW_DEPENDENCY_SOURCE=BUNDLED \
    -DARROW_BUILD_TESTS=OFF -DARROW_BUILD_BENCHMARKS=OFF -DARROW_BUILD_EXAMPLES=OFF \
    -DPARQUET_REQUIRE_ENCRYPTION=OFF
cmake --build "$SRC/build" -j "$JOBS"
cmake --install "$SRC/build"

for lib in libparquet.a libarrow.a libarrow_bundled_dependencies.a; do
    if [ ! -f "$PREFIX/lib64/$lib" ] && [ ! -f "$PREFIX/lib/$lib" ]; then
        echo "Missing $lib in $PREFIX/lib64 and $PREFIX/lib" >&2
        exit 1
    fi
done
echo "Arrow $VERSION installed in $PREFIX. Build GCAM with: export ARROW_HOME=$PREFIX"
echo "The download and build folder $SRC may be removed."
