# Sanguine

A distributed, drop-in S3-compatible object store written in [Blood](https://github.com/anomalyco/blood) with a pure functional core (`caps: []`), Tier-1 in-process deterministic simulation testing (`pkg/verify` + `std.sim`), and Tier-2 full-system Savescum DST.

## Toolchain

Pinned to Blood `0.0.26` via `workspace.blood` and `.blood-version`.

## Workspace Layout

Libraries (`libs/`):
- `libs/savescum` (`caps: []`, opt-in FFI): Deterministic simulation/oracle wire SDK.
- `libs/checksum` (`caps: []`): Pure SHA-256, CRC32/CRC32C, CRC64NVME, MD5, and streaming hashes.
- `libs/erasure` (`caps: []`): Pure GF(2^8) Reed-Solomon erasure coding.
- `libs/raft` (`caps: []`): Pure Multi-Raft consensus state machine.
- `libs/protocol` (`caps: []`): Pure S3 wire types, errors, XML/HTTP codecs, SigV4, AWS chunked, and presigned POST.
- `libs/engine` (`caps: []`): Pure S3 cluster domain core (`state/`, `policy/`, `codec/`, `meta/`, `shard/`, `config/`).
- `libs/store` (`caps: [.Fs]`): Crash-safe durable POSIX filesystem primitives.
- `libs/store/blob` (`caps: [.Fs]`): Loose blob, drive pool, and pack segment storage engine.
- `libs/store/raft` (`caps: [.Fs]`): Raft WAL, mirror checkpoints, and shard-map storage engine.
- `libs/store/meta` (`caps: [.Fs]`): Bounded-RAM `DiskMetaStore` over `pkg/kv`.
- `libs/store/recovery` (`caps: [.Fs]`): Shared WAL-inline recovery and log-stripping coordinator.

Apps (`apps/`):
- `apps/server`: HTTP/S3 server binary (`/healthz`, S3 endpoints, graceful `SIGTERM` drain).
- `apps/sim`: Tier-1 deterministic simulation tests (`pkg/verify` + `std.sim`).
- `apps/lint`: Naming glossary (`naming-glossary.json`) & Blood architecture/DAG linter (`architecture.json`).
- `apps/bench`: Micro-benchmarks for erasure coding and checksums.
- `driver/`: Bun + TypeScript Savescum workload driver (`@savescum/sdk` + `@aws-sdk/client-s3`).

## Quick Start

```sh
blood check
blood test
blood run sanguine.lint.main -- --check .
BLOOD_CPU=generic blood build sanguine.server.main -o ./sanguine
```

## Local Cluster (Docker Compose / Savescum)

`docker-compose.yml` launches a 4-node cluster (3 initial voters + 1 non-voter) with `2+1` Reed-Solomon erasure coding and the Bun Savescum workload driver. See [docs/deployment.md](docs/deployment.md) for deployment details, [docs/benchmarks.md](docs/benchmarks.md) for head-to-head benchmarks against RustFS and MinIO, and `scripts/compat/run_compat.sh` for S3 compatibility suites.

```sh
docker compose up --build
```
