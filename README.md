# Sanguine

Distributed, S3-compatible object store written in [Blood](https://github.com/anomalyco/blood) with a pure functional core (`caps: []`), Tier-1 in-process deterministic simulation (`apps/sim`), and Tier-2 Savescum DST (`driver/`).

Workspace layout is defined in `workspace.blood` and enforced by `architecture.json`.

## Quick Start

```sh
blood check
blood test
./scripts/ci/blood_lint_strict.sh
blood run sanguine.lint.main -- --check .
BLOOD_CPU=generic blood build sanguine.server.main -o ./sanguine
```

## Local Cluster

```sh
docker compose up --build
```

See [docs/deployment.md](docs/deployment.md) for production TLS proxy and rolling-upgrade rules, and [docs/performance-north-star.md](docs/performance-north-star.md) for paired benchmark results.
