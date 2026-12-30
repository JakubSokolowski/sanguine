This is the Sanguine Blood workspace (`workspace.blood`, pinned to Blood `0.0.26`).

Pre-alpha policy (no backwards compatibility):
- Sanguine is pre-alpha: do not preserve backwards compatibility, legacy on-disk/wire format versions, compat shims, or deprecated fallback paths. Remove or cleanly rewrite obsolete code instead of maintaining multi-version compatibility (preserve external S3 client protocol compatibility such as AWS SDK, SigV4, and S3 XML).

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
- `blood test --guard` and `blood test --guard=underflow`
- `blood test --fuzz 3s libs/protocol libs/erasure libs/engine libs/raft`
- `./scripts/ci/blood_lint_strict.sh` (fails on any `blood lint` error, warning, advice, or dead def)
- `blood run sanguine.lint.main -- --check .`
- `BLOOD_CPU=generic blood build sanguine.server.main -o ./sanguine`

Blood Idioms & Enforcement:
- Check `blood guide <topic>` and `blood map --sig <mod>` before hand-rolling helpers (`std.bytes.Bytes`, `std.text`, `std.json`, `std.enc`, `std.rand.splitmix_mix`, `cli.Command`).
- Keep FFI `extern service` declarations `priv` behind a Blood `service` with `.Live` / `Live*` bundles and deterministic fake/in-memory test layers (no global `reset_for_test` hooks). Inject EIO/crash faults in unit tests with forwarding layers (`layer Wrap: std.sys.Fs needs { std.sys.Fs } { ... .. }`).
- Rely on `str`/`Vec`/`Bytes` auto-borrowing to `[u8]`/`[T]` (no production `std.bytes.of_str(...).view_of()`), `Map.modify` / `ensure_str` + `with_value_mut`, `std.mem.take` + `move`, and `linear struct` + `defer` for resource handles/leases.
- Model invariants with `where` refinements, sealed proof types (like `DurableStripProof`), typed fault enums (never `Result<..., bool>` or `catch { _ => () | false }`), and exhaustive matching on domain enums.
- Guard zero-alloc hot paths with private `@budget(max_heap_allocs: 0)` test wrappers, add `@derive(Copy, std.Draw)` + `(seed: u64, mut t: std.Tape)` property tests for parsers/codecs, and share decision helpers with `apps/sim` so `verify.breaks` mutation gates test production code.

Invariants (zero shortcuts):
- Performance work preserves Raft linearizability (`ReadIndex`), crash-safe `F_FULLFSYNC`/`fdatasync` durability, full SHA-256 and per-64 KiB CRC32C bit-rot verification (including partial and EC range reads), fail-closed drive/I/O errors, and bounded `DiskMetaStore` RAM.
- Benchmarks compare matching topologies, durability modes, and erasure coding apples-to-apples (e.g. 4-drive EC:2 vs EC:2), report every error, `503`, and GC disk delta verbatim, and disclose any asymmetry up front.
- Storage, consensus, and recovery changes ship with deterministic simulation coverage (`apps/sim` / Savescum) exercising crashes, bit-rot, partitions, and drive faults.
