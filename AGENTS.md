# Sanguine

Distributed S3-compatible object store in Blood (`workspace.blood`).

Verify before finishing:
- Full gate: `blood run sanguine.lint.main -- --verify` (runs check, strict lint + `test_only` + architecture/naming, `verify-union`, full tests, unit `--guard`/`--guard=underflow`, `architecture.json` fuzzing, and `BLOOD_CPU=generic` server build).
- Fast inner loop: `blood run sanguine.lint.main -- --verify-fast`.
- Before opening or updating a PR: run the `review` skill on the final diff against [REVIEW.md](REVIEW.md) (do not load during routine implementation).

Domain invariants (zero shortcuts):
- Pre-alpha policy: do not preserve legacy on-disk/wire format versions, compat shims, or deprecated fallback paths; rewrite cleanly while preserving external S3 client protocol compatibility (AWS SDK, SigV4, S3 XML).
- Validate untrusted inputs once at the owning boundary (S3 HTTP/XML/SigV4, Raft/peer wire, disk/I/O, CLI/config) and pass typed or proof values inward; trust caller and type invariants downstream instead of revalidating or adding silent fallbacks. Reserve linear proof/guard types for async boundaries, ownership transfers, and irreversible destructive gates; enforce synchronous single-owner sequences inside one cohesive owner function rather than splitting them into multi-stage proof structs. Raise speculative edge cases with their failure mode and complexity cost before coding them.
- Prefer 1–3 function arguments using cohesive domain types (`*Ref`, `*Context`, `*Options`/`*Config`, `*State`) and reuse an existing predicate or context type before adding a parameter or one-off struct bag.
- Fix defect classes, not instances: when fixing a bug in one command, handler, or code path, audit all sibling commands, callers, and state-machine arms for the same class of failure and fix them together.
- Internal programmer invariants belong only where Blood types cannot express the relation; they run in every build, emit to Savescum before crashing on violation, and never clamp or fall back (see [docs/tiger-style.md](docs/tiger-style.md)).
- Preserve Raft `ReadIndex`/lease linearizability, `SyncMode.Stable` crash durability, full SHA-256 and per-64 KiB CRC32C bit-rot verification (including partial and EC range reads), fail-closed drive/I/O errors, and bounded `DiskMetaStore` RAM.
- Storage, consensus, and recovery changes must ship with deterministic simulation tests in `apps/sim` exercising crashes, bit-rot, partitions, or drive faults, sharing production decision helpers so `verify.breaks` mutation gates test production code.
- Benchmarks compare matching topologies, durability modes, and erasure coding apples-to-apples, report every error, `503`, and GC disk delta verbatim, and disclose any asymmetry up front.
