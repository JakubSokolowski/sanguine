# syntax=docker/dockerfile:1

ARG BLOOD_VERSION=0.0.19

FROM ubuntu:24.04 AS builder

ARG BLOOD_VERSION

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates \
        clang-18 \
        curl \
        git \
        lld-18 \
        libc6-dev \
    && rm -rf /var/lib/apt/lists/*

ENV BLOOD_CC=clang-18
ENV BLOOD_CPU=generic

# Install pinned Blood toolchain with fail-closed SHA-256 verification.
RUN set -eu; \
    arch="$(uname -m)"; \
    case "$arch" in \
        x86_64) host="linux-x86_64" ;; \
        aarch64|arm64) host="linux-arm64" ;; \
        *) echo "unsupported arch: $arch" >&2; exit 1 ;; \
    esac; \
    archive="blood-${BLOOD_VERSION}-${host}.tar.gz"; \
    base="https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}"; \
    mkdir -p /tmp/blood-dl /opt/blood; \
    curl -fsSL "${base}/${archive}" -o "/tmp/blood-dl/${archive}"; \
    curl -fsSL "${base}/SHA256SUMS.txt" -o /tmp/blood-dl/SHA256SUMS.txt; \
    cd /tmp/blood-dl; \
    grep "  ${archive}\$" SHA256SUMS.txt > archive.sha256; \
    sha256sum -c archive.sha256; \
    tar -xzf "${archive}" -C /opt/blood; \
    rm -rf /tmp/blood-dl; \
    /opt/blood/blood --version

ENV PATH="/opt/blood:${PATH}"
ENV BLOOD_TOOLCHAIN="${BLOOD_VERSION}"
ENV BLOOD_TOOLCHAIN_AUTO=0

WORKDIR /src
COPY workspace.blood package.lock .blood-version ./
COPY sanguine-core ./sanguine-core
COPY sanguine-raft ./sanguine-raft
COPY sanguine-store ./sanguine-store
COPY sanguine-server ./sanguine-server
COPY sanguine-sim ./sanguine-sim

RUN blood pkg fetch \
    && blood check \
    && BLOOD_CPU=generic blood build sanguine_server.main -o /out/sanguine

FROM ubuntu:24.04 AS runtime

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=builder /out/sanguine /usr/local/bin/sanguine

RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 9000

ENTRYPOINT ["/usr/local/bin/sanguine"]
