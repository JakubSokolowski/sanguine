# Sanguine

A distributed, drop-in S3-compatible object store written in [Blood](https://github.com/anomalyco/blood) with a pure functional core (`caps: []`), Tier-1 in-process deterministic simulation testing (`pkg/verify` + `std.sim`), and Tier-2 full-system Savescum DST.

## Toolchain

Pinned to Blood `0.0.19` (`#54f5e63e`) via `workspace.blood` and `.blood-version`.

## Workspace Layout

- `sanguine-core` (`caps: []`): Pure S3 protocol XML codecs, configuration parsing, and pure S3 state machine.
- `sanguine-raft` (`caps: []`): Pure Raft consensus state machine.
- `sanguine-store` (`caps: [.Fs, .Clock]`): Local durable storage layer.
- `sanguine-server`: HTTP/S3 server binary (`/healthz`, S3 endpoints, graceful `SIGTERM` drain).
- `sanguine-sim`: Tier-1 deterministic simulation tests (`pkg/verify` + `std.sim`).
- `driver/`: Bun + TypeScript Savescum workload driver (`@savescum/sdk` + `@aws-sdk/client-s3`).

## Quick Start

```sh
blood check
blood test
BLOOD_CPU=generic blood build sanguine_server.main -o ./sanguine
```

## 3-Node Cluster (Docker Compose / Savescum)

```sh
docker compose up --build
```
