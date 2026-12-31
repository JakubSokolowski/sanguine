# Sanguine

Distributed S3-compatible object store in Blood (`workspace.blood`).

Verify before finishing:
- Full gate: `blood run sanguine.lint.main -- --verify` (runs check, strict lint + `test_only` + architecture/naming, `verify-union`, full tests, unit `--guard`/`--guard=underflow`, `architecture.json` fuzzing, and `BLOOD_CPU=generic` server build).
- Fast inner loop: `blood run sanguine.lint.main -- --verify-fast`.
- Reviewing a diff or preparing a PR: run the `review` skill against [REVIEW.md](REVIEW.md) (do not load during routine implementation).

Domain invariants (zero shortcuts):
- Pre-alpha policy: do not preserve legacy on-disk/wire format versions, compat shims, or deprecated fallback paths; rewrite cleanly while preserving external S3 client protocol compatibility (AWS SDK, SigV4, S3 XML).
- Validate untrusted inputs once at the owning boundary (S3 HTTP/XML/SigV4, Raft/peer wire, disk/I/O, CLI/config) and pass typed or proof values inward; trust caller and type invariants downstream instead of revalidating or adding silent fallbacks. Raise speculative edge cases with their failure mode and complexity cost before coding them.
- Internal programmer invariants belong only where Blood types cannot express the relation; they run in every build, emit to Savescum before crashing on violation, and never clamp or fall back (see [docs/tiger-style.md](docs/tiger-style.md)).
- Name complex conditionals (4+ inline clauses with comparisons, or compound conditionals decoding binary headers via `load_u*`) into descriptive local `bool` bindings or small predicate helpers while keeping bounds/short-circuit guards intact (`apps/lint` enforces `unnamed_complex_conditional`); simple single-predicate checks like `if node.corrupted()` stay inline.
- Preserve Raft `ReadIndex`/lease linearizability, `SyncMode.Stable` crash durability, full SHA-256 and per-64 KiB CRC32C bit-rot verification (including partial and EC range reads), fail-closed drive/I/O errors, and bounded `DiskMetaStore` RAM.
- Storage, consensus, and recovery changes must ship with deterministic simulation tests in `apps/sim` exercising crashes, bit-rot, partitions, or drive faults, sharing production decision helpers so `verify.breaks` mutation gates test production code.
- Benchmarks compare matching topologies, durability modes, and erasure coding apples-to-apples, report every error, `503`, and GC disk delta verbatim, and disclose any asymmetry up front.
