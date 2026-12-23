This is the Sanguine Blood workspace (`workspace.blood`, pinned to Blood `0.0.19` / `#54f5e63e`).

Packages:
- `sanguine-core` (`caps: []`): Pure functional S3 protocol codecs, routing, config parsing, and state machine.
- `sanguine-raft` (`caps: []`): Pure Raft consensus state machine.
- `sanguine-store` (`caps: [.Fs, .Clock]`): Local durable storage layer.
- `sanguine-server`: HTTP/S3 server binary with graceful `SIGTERM` drain.
- `sanguine-sim`: Tier-1 deterministic simulation tests (`pkg/verify` + `std.sim`).

Commands:
- `blood check`
- `blood test`
- `blood lint`
- `BLOOD_CPU=generic blood build sanguine_server.main -o ./sanguine`
