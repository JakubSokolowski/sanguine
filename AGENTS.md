This is the Sanguine Blood workspace (`workspace.blood`, pinned to Blood `0.0.26`).

Packages:
- `sanguine-core` (`caps: []`): Pure functional S3 protocol codecs, routing, config parsing, and state machine.
- `sanguine-raft` (`caps: []`): Pure Raft consensus state machine.
- `sanguine-store` (`caps: [.Fs, .Clock]`): Local durable storage layer.
- `sanguine-server`: HTTP/S3 server binary with graceful `SIGTERM` drain.
- `sanguine-sim`: Tier-1 deterministic simulation tests (`pkg/verify` + `std.sim`).
- `sanguine-lint`: Naming convention & glossary linter (`naming-glossary.json`).

Commands:
- `blood check`
- `blood test`
- `blood lint`
- `blood run sanguine.lint.main -- --check .`
- `BLOOD_CPU=generic blood build sanguine.server.main -o ./sanguine`

Invariants (zero shortcuts):
- Performance work preserves Raft linearizability (`ReadIndex`), crash-safe `F_FULLFSYNC`/`fdatasync` durability, full SHA-256 and per-64 KiB CRC32C bit-rot verification (including partial and EC range reads), fail-closed drive/I/O errors, and bounded `DiskMetaStore` RAM.
- Benchmarks compare matching topologies, durability modes, and erasure coding apples-to-apples (e.g. 4-drive EC:2 vs EC:2), report every error, `503`, and GC disk delta verbatim, and disclose any asymmetry up front.
- Storage, consensus, and recovery changes ship with deterministic simulation coverage (`sanguine-sim` / Savescum) exercising crashes, bit-rot, partitions, and drive faults.
