# syntax=docker/dockerfile:1

ARG BLOOD_VERSION=0.0.26
ARG SAVESCUM_COV_MODE=off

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

# Install pinned Blood toolchain with fail-closed in-repo SHA-256 verification.
RUN set -eu; \
    if [ "${BLOOD_VERSION}" != "0.0.26" ]; then \
        echo "update pinned Blood SHA-256 digests in Dockerfile for ${BLOOD_VERSION}" >&2; \
        exit 1; \
    fi; \
    arch="$(uname -m)"; \
    case "$arch" in \
        x86_64) \
            host="linux-x86_64"; \
            expected_sha="48d8559540831112ae35d5699db990eec5176566eee8e3ac29505fd34e62c1e6" ;; \
        aarch64|arm64) \
            host="linux-arm64"; \
            expected_sha="5dfb7513c951b806aa32caf6c2bfedefd07e509571634624f5f27062ad219870" ;; \
        *) echo "unsupported arch: $arch" >&2; exit 1 ;; \
    esac; \
    archive="blood-${BLOOD_VERSION}-${host}.tar.gz"; \
    base="https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}"; \
    mkdir -p /tmp/blood-dl /opt/blood; \
    curl --retry 3 --retry-all-errors -fsSL "${base}/${archive}" -o "/tmp/blood-dl/${archive}"; \
    printf '%s  %s\n' "${expected_sha}" "/tmp/blood-dl/${archive}" | sha256sum -c -; \
    tar -xzf "/tmp/blood-dl/${archive}" -C /opt/blood; \
    rm -rf /tmp/blood-dl; \
    /opt/blood/blood --version | grep -Fq "blood ${BLOOD_VERSION}"

ENV PATH="/opt/blood:${PATH}"
ENV BLOOD_TOOLCHAIN="${BLOOD_VERSION}"
ENV BLOOD_TOOLCHAIN_AUTO=0

WORKDIR /src
COPY workspace.blood package.lock .blood-version ./
COPY libs ./libs
COPY apps ./apps

RUN blood pkg fetch \
    && blood check

FROM builder AS build-off

RUN BLOOD_CPU=generic blood build --symbols sanguine.server.main -o /out/sanguine

FROM builder AS build-sancov

COPY --from=savescum-cov / /opt/savescum-cov/
RUN clang-18 -O2 -fPIC -c /opt/savescum-cov/libsavescum_cov.c -o /opt/savescum-cov/libsavescum_cov.o \
    && printf '%s\n' \
        '#!/bin/sh' \
        'set -eu' \
        'is_compile=0' \
        'is_preproc=0' \
        'has_out=0' \
        'has_ll=0' \
        'for a in "$@"; do' \
        '    case "$a" in' \
        '        -c) is_compile=1 ;;' \
        '        -E) is_preproc=1 ;;' \
        '        -o) has_out=1 ;;' \
        '        *.ll) has_ll=1 ;;' \
        '    esac' \
        'done' \
        'if [ "$is_compile" -eq 1 ] && [ "$has_ll" -eq 1 ]; then' \
        '    exec clang-18 -fsanitize-coverage=trace-pc-guard "$@"' \
        'elif [ "$is_compile" -eq 0 ] && [ "$is_preproc" -eq 0 ] && [ "$has_out" -eq 1 ]; then' \
        '    exec clang-18 "$@" -fno-sanitize-link-runtime /opt/savescum-cov/libsavescum_cov.o' \
        'else' \
        '    exec clang-18 "$@"' \
        'fi' \
        > /opt/savescum-cov/blood-sancov-cc \
    && chmod +x /opt/savescum-cov/blood-sancov-cc \
    && BLOOD_CC=/opt/savescum-cov/blood-sancov-cc BLOOD_CPU=generic blood build --symbols sanguine.server.main -o /out/sanguine

FROM build-${SAVESCUM_COV_MODE} AS built

FROM ubuntu:24.04 AS runtime

RUN apt-get update \
    && DEBIAN_FRONTEND=noninteractive apt-get install -y --no-install-recommends \
        ca-certificates \
        curl \
    && rm -rf /var/lib/apt/lists/*

COPY --from=built /out/sanguine /usr/local/bin/sanguine

RUN mkdir -p /data
VOLUME ["/data"]

EXPOSE 9000

ENTRYPOINT ["/usr/local/bin/sanguine"]
