# Sanguine

A distributed, drop-in S3-compatible object store written in [Blood](https://github.com/anomalyco/blood) with a pure functional core (`caps: []`), Tier-1 in-process deterministic simulation testing (`pkg/verify` + `std.sim`), and Tier-2 full-system Savescum DST.

## Toolchain

Pinned to Blood `0.0.26` via `workspace.blood` and `.blood-version`.

## Workspace Layout

- `sanguine-core` (`caps: []`): Pure S3 protocol XML codecs, configuration parsing, and pure S3 state machine.
- `sanguine-raft` (`caps: []`): Pure Raft consensus state machine.
- `sanguine-store` (`caps: [.Fs, .Clock]`): Local durable storage layer.
- `sanguine-server`: HTTP/S3 server binary (`/healthz`, S3 endpoints, graceful `SIGTERM` drain).
- `sanguine-sim`: Tier-1 deterministic simulation tests (`pkg/verify` + `std.sim`).
- `sanguine-lint`: Naming convention & glossary linter (`naming-glossary.json`).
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
