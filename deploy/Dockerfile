# syntax=docker/dockerfile:1.7
FROM ubuntu:24.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential cmake ninja-build pkg-config git ca-certificates \
    libgflags-dev libprotobuf-dev protobuf-compiler libleveldb-dev \
    libssl-dev zlib1g-dev libsnappy-dev \
    && rm -rf /var/lib/apt/lists/*

# Build and install Apache bRPC 1.11.0
RUN git clone --depth 1 --branch 1.11.0 https://github.com/apache/brpc.git /src/brpc \
    && cmake -S /src/brpc -B /build/brpc -G Ninja \
       -DCMAKE_BUILD_TYPE=Release \
       -DCMAKE_INSTALL_PREFIX=/opt/brpc \
       -DWITH_GLOG=OFF -DBUILD_UNIT_TESTS=OFF -DBUILD_BRPC_TOOLS=OFF \
    && cmake --build /build/brpc -j"$(nproc)" \
    && cmake --install /build/brpc \
    && rm -rf /src/brpc /build/brpc

WORKDIR /src/fstore
COPY . .

RUN cmake -S /src/fstore -B /build/fstore -G Ninja \
    -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_PREFIX_PATH=/opt/brpc \
    && cmake --build /build/fstore --target fmaster fmeta chunk_server fmaster_cli fmeta_cli fha_cli chunk_cli fstore_c -j"$(nproc)" \
    && mkdir -p /opt/fstore/bin /opt/fstore/lib /opt/fstore/include \
    && cp /build/fstore/src/fmaster/fmaster \
          /build/fstore/src/fmeta/fmeta \
          /build/fstore/src/fserver/chunk_server \
          /build/fstore/src/cli/fmaster_cli \
          /build/fstore/src/cli/fmeta_cli \
          /build/fstore/src/cli/fha_cli \
          /build/fstore/src/cli/chunk_cli /opt/fstore/bin/ \
    && find /build/fstore -name 'libfstore_c.so*' -exec cp -P {} /opt/fstore/lib/ \; \
    && cp -r /src/fstore/bindings/c/include/* /opt/fstore/include/

FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates libgflags2.2 libleveldb1d libprotobuf32t64 libssl3t64 libsnappy1v5 zlib1g \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /opt/brpc/lib /opt/brpc/lib
COPY --from=builder /opt/fstore /opt/fstore
ENV PATH="/opt/fstore/bin:${PATH}" \
    LD_LIBRARY_PATH="/opt/fstore/lib:/opt/brpc/lib"

ENTRYPOINT ["fmaster"]
