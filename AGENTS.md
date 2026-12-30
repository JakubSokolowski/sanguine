# Sanguine

Distributed S3-compatible object store in Blood (`workspace.blood`).

Verify before finishing:
- `blood check && blood test && blood run sanguine.lint.main -- --blood-lint . && blood run sanguine.lint.main -- --check .`
- `./scripts/ci/blood_shards.sh unit --guard && ./scripts/ci/blood_shards.sh unit --guard=underflow`
- `blood test --fuzz 3s libs/protocol libs/erasure libs/engine libs/raft`
- `BLOOD_CPU=generic blood build sanguine.server.main -o ./sanguine`

Domain invariants (zero shortcuts):
- Pre-alpha policy: do not preserve legacy on-disk/wire format versions, compat shims, or deprecated fallback paths; rewrite cleanly while preserving external S3 client protocol compatibility (AWS SDK, SigV4, S3 XML).
- Preserve Raft `ReadIndex`/lease linearizability, `SyncMode.Stable` crash durability, full SHA-256 and per-64 KiB CRC32C bit-rot verification (including partial and EC range reads), fail-closed drive/I/O errors, and bounded `DiskMetaStore` RAM.
- Storage, consensus, and recovery changes must ship with deterministic simulation tests in `apps/sim` exercising crashes, bit-rot, partitions, or drive faults, sharing production decision helpers so `verify.breaks` mutation gates test production code.
- Benchmarks compare matching topologies, durability modes, and erasure coding apples-to-apples, report every error, `503`, and GC disk delta verbatim, and disclose any asymmetry up front.
