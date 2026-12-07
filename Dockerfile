# Dockerfile to build Imposm releases for Linux
# ---------------------------------------------
#
# It compiles the local checkout and creates a .tar.gz with the
# imposm binary and the GEOS, LevelDB, and Snappy shared libraries.
#
# The Linux amd64 release is built against Debian 12 system libraries.
#
# Release tar.gz is copied to /imposm/dist, use mounts to get the file.
# Example:
#  podman build --platform=linux/amd64 -t imposm-build-debian12 .
#  mkdir -p dist
#  podman run --platform=linux/amd64 --rm -v "$PWD/dist:/imposm/dist" imposm-build-debian12

FROM debian:12

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
    build-essential \
    bzip2 \
    ca-certificates \
    cmake \
    curl \
    git \
    libsnappy-dev \
    patchelf && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /imposm

ARG PREFIX=/imposm/local

ENV CGO_CFLAGS=-I$PREFIX/include
ENV CGO_LDFLAGS=-L$PREFIX/lib
ENV LD_LIBRARY_PATH=$PREFIX/lib

RUN mkdir -p $PREFIX/lib && mkdir -p $PREFIX/include

ARG GOLANG_VERSION=1.26.11
RUN curl -fL -O https://go.dev/dl/go$GOLANG_VERSION.linux-amd64.tar.gz && \
    rm -rf /usr/local/go && tar -C /usr/local -xzf go$GOLANG_VERSION.linux-amd64.tar.gz && \
    rm go$GOLANG_VERSION.linux-amd64.tar.gz
ENV PATH="$PATH:/usr/local/go/bin"


ARG LEVELDB_VERSION=1.23
RUN curl -fL https://github.com/google/leveldb/archive/refs/tags/$LEVELDB_VERSION.tar.gz | \
        tar -xz && \
    cd leveldb-$LEVELDB_VERSION && \
    mkdir -p build && cd build && \
    cmake -DCMAKE_BUILD_TYPE=Release -DBUILD_SHARED_LIBS=ON -DLEVELDB_BUILD_TESTS=OFF -DLEVELDB_BUILD_BENCHMARKS=OFF .. && \
    cmake --build . && \
    cp -R ./liblevel* $PREFIX/lib/ && \
    cp -R ../include/leveldb $PREFIX/include/


ARG GEOS_VERSION=3.15.1
RUN curl -fL https://download.osgeo.org/geos/geos-$GEOS_VERSION.tar.bz2 | tar -jx && \
    cd geos-$GEOS_VERSION && \
    cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX=$PREFIX \
        -DCMAKE_INSTALL_LIBDIR=lib -DBUILD_TESTING=OFF && \
    cmake --build build --parallel 2 && \
    cmake --install build

RUN git config --global --add safe.directory /imposm/src
COPY . src

RUN cd src && make -B build

RUN mkdir -p build && \
    cp src/imposm build/ && \
    cp src/README.md build/ && \
    cp src/example-mapping.json build/mapping.json && \
    mkdir -p build/lib && \
    cp $PREFIX/lib/libgeos_c.so build/lib && \
    ln -s libgeos_c.so build/lib/libgeos_c.so.1 && \
    cp $PREFIX/lib/libgeos.so build/lib && \
    ln -s libgeos.so build/lib/libgeos.so.$GEOS_VERSION && \
    cp -R $PREFIX/lib/libleveldb.so* build/lib && \
    cp "$(c++ -print-file-name=libsnappy.so.1)" build/lib/libsnappy.so.1 && \
    cp "geos-$GEOS_VERSION/COPYING" build/lib/geos.COPYING && \
    cp "leveldb-$LEVELDB_VERSION/LICENSE" build/lib/leveldb.LICENSE && \
    cp /usr/share/doc/libsnappy-dev/copyright build/lib/snappy.COPYING && \
    patchelf --set-rpath '$ORIGIN' build/lib/libgeos_c.so && \
    patchelf --set-rpath '$ORIGIN' "$(readlink -f build/lib/libleveldb.so)" && \
    patchelf --print-needed build/lib/libleveldb.so | grep -Fx libsnappy.so.1


CMD bash -c 'cd /imposm && VERSION=$(./build/imposm version)-linux-x86-64 && mv build imposm-$VERSION && tar zcvf dist/imposm-$VERSION.tar.gz imposm-$VERSION'

