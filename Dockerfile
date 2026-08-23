# Multi-stage Dockerfile for Chronos Distributed Task Scheduler
FROM ubuntu:24.04 AS builder

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    cmake \
    pkg-config \
    libpqxx-dev \
    libprotobuf-dev \
    protobuf-compiler \
    protobuf-compiler-grpc \
    libgrpc++-dev \
    libboost-all-dev \
    libspdlog-dev \
    ca-certificates \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /workspace

# Copy source code
COPY CMakeLists.txt ./
COPY proto/ ./proto/
COPY include/ ./include/
COPY src/ ./src/

# Configure and build both binaries
RUN mkdir build && cd build && \
    cmake -DCMAKE_BUILD_TYPE=Release .. && \
    make -j$(nproc)

# -------------------------------------------------------------------------
# Runtime image
# -------------------------------------------------------------------------
FROM ubuntu:24.04 AS runtime

ENV DEBIAN_FRONTEND=noninteractive

RUN apt-get update && apt-get install -y --no-install-recommends \
    libpqxx-7.8 \
    libgrpc++1.51 \
    libprotobuf32t64 \
    libspdlog1.12 \
    libboost-system1.83.0 \
    libboost-filesystem1.83.0 \
    postgresql-client \
    ca-certificates \
    curl \
    python3 \
    bash \
    coreutils \
    && rm -rf /var/lib/apt/lists/*

# Copy built binaries
COPY --from=builder /workspace/build/chronos_coordinator /usr/local/bin/chronos_coordinator
COPY --from=builder /workspace/build/chronos_worker /usr/local/bin/chronos_worker

WORKDIR /app

# Default command
CMD ["chronos_coordinator"]
