This is the Sanguine Blood workspace (`workspace.blood`, pinned to Blood `0.0.26`).

Libraries (`libs/`, dot-chained package names):
- `libs/savescum` (`savescum`, `caps: []`, opt-in C FFI): Deterministic simulation/oracle wire SDK.
- `libs/checksum` (`sanguine.checksum`, `caps: []`): Pure SHA-256, CRC32/CRC32C, CRC64NVME, MD5, and streaming hashes.
- `libs/erasure` (`sanguine.erasure`, `caps: []`): Pure GF(2^8) Reed-Solomon erasure coding.
- `libs/raft` (`sanguine.raft`, `caps: []`): Pure Multi-Raft consensus state machine.
- `libs/protocol` (`sanguine.protocol`, `caps: []`): Pure S3 wire types, errors, XML/HTTP codecs, SigV4, AWS chunked, and presigned POST (reusable across server, client SDKs, and CLIs).
- `libs/engine` (`sanguine.engine`, `caps: []`): Pure S3 cluster domain core (`state/`, `policy/`, `codec/`, `meta/`, `shard/`, `config/`).
- `libs/store` (`sanguine.store`, `caps: [.Fs]`): Crash-safe durable POSIX filesystem primitives (`F_FULLFSYNC`/`fdatasync`, torn-segment repair, control files).
- `libs/store/blob` (`sanguine.store.blob`, `caps: [.Fs]`): Content-addressed loose blob, drive pool, and pack segment store (`checksum` only).
- `libs/store/raft` (`sanguine.store.raft`, `caps: [.Fs]`): Raft WAL, mirror checkpoints, and shard-map persistence (`raft` only).
- `libs/store/meta` (`sanguine.store.meta`, `caps: [.Fs]`): Bounded-RAM `DiskMetaStore` over `pkg/kv` (`engine` + `kv` only).
- `libs/store/recovery` (`sanguine.store.recovery`, `caps: [.Fs]`): Shared WAL-inline recovery and log-stripping coordinator used by both `apps/server` and `apps/sim`.

Apps (`apps/`):
- `apps/server` (`server`, entry `sanguine.server.main`): HTTP/S3 server binary with graceful `SIGTERM` drain (`http/`, `raft/`, `cluster/`, `storage/`).
- `apps/sim` (`sim`): Tier-1 deterministic simulation tests (`pkg/verify` + `std.sim`).
- `apps/lint` (`lint`, entry `sanguine.lint.main`): Naming glossary (`naming-glossary.json`) & Blood architecture/DAG linter (`architecture.json`).
- `apps/bench` (`bench`, `caps: []`): Pure micro-benchmarks for erasure coding and checksums.

Commands:
- `blood check`
- `blood test`
- `blood lint libs/savescum && blood lint --dead libs/checksum libs/erasure libs/raft libs/protocol libs/engine libs/store libs/store/blob libs/store/raft libs/store/meta libs/store/recovery apps/server apps/sim apps/lint apps/bench`
- `blood run sanguine.lint.main -- --check .`
- `BLOOD_CPU=generic blood build sanguine.server.main -o ./sanguine`

Invariants (zero shortcuts):
- Performance work preserves Raft linearizability (`ReadIndex`), crash-safe `F_FULLFSYNC`/`fdatasync` durability, full SHA-256 and per-64 KiB CRC32C bit-rot verification (including partial and EC range reads), fail-closed drive/I/O errors, and bounded `DiskMetaStore` RAM.
- Benchmarks compare matching topologies, durability modes, and erasure coding apples-to-apples (e.g. 4-drive EC:2 vs EC:2), report every error, `503`, and GC disk delta verbatim, and disclose any asymmetry up front.
- Storage, consensus, and recovery changes ship with deterministic simulation coverage (`apps/sim` / Savescum) exercising crashes, bit-rot, partitions, and drive faults.
