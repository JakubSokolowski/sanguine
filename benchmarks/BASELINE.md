# Sanguine vs RustFS S3 Benchmark Baseline

## Environment
- **CPU**: Apple M1 Pro (10 cores)
- **RAM**: 32 GiB
- **OS**: macOS-27.0.1-arm64-arm-64bit-Mach-O
- **Sanguine commit**: `stage1c` (blood 0.0.19 (#54f5e63e, store vintage #c0ae8ad1))
- **RustFS**: `rustfs 1.1.0`
- **Binary size**: Sanguine `2.5 MiB` vs RustFS `685.2 MiB`

## Summary Comparison

| Benchmark | Sanguine (obj/s) | RustFS (obj/s) | Ratio (S/R) | Sanguine (MiB/s) | RustFS (MiB/s) | Sanguine p50 / p99 | RustFS p50 / p99 | Peak RSS (S / R) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 385.1 | 115.7 | **3.33x** | 1.50 | 0.45 | 42.50ms / 57.60ms | 140.0ms / 205.4ms | 55.7 / 166.9 MiB |
| `get-4k` | 34853.0 | 34548.3 | **1.01x** | 136.1 | 134.9 | 0.40ms / 1.10ms | 0.40ms / 1.70ms | 11.8 / 181.6 MiB |
| `put-1m` | 290.8 | 68.85 | **4.22x** | 290.8 | 68.85 | 53.50ms / 96.90ms | 229.7ms / 310.2ms | 133.3 / 245.6 MiB |
| `get-1m` | 2786.6 | 3044.9 | **0.92x** | 2786.6 | 3044.9 | 5.70ms / 8.10ms | 5.00ms / 10.40ms | 99.1 / 253.5 MiB |
| `stat-4k` | 39432.1 | 38054.4 | **1.04x** | — | — | 0.40ms / 1.00ms | 0.30ms / 1.60ms | 11.9 / 173.9 MiB |
| `list-1k` | 442178.5 | 32877.1 | **13.45x** | — | — | 2.00ms / 5.20ms | 29.80ms / 47.50ms | 16.5 / 182.4 MiB |
| `mixed-64k` | 1587.2 | 346.4 | **4.58x** | 59.52 | 12.99 | — / — | — / — | 30.4 / 217.5 MiB |

## Mixed Workload Breakdown (`mixed-64k`)

| Operation | Sanguine (obj/s) | RustFS (obj/s) | Ratio | Sanguine p50 / p99 | RustFS p50 / p99 |
|---|---:|---:|---:|---:|---:|
| `GET` | 714.4 | 155.3 | **4.60x** | 2.90ms / 26.10ms | 0.50ms / 2.60ms |
| `STAT` | 476.1 | 103.7 | **4.59x** | 2.60ms / 22.90ms | 0.40ms / 3.30ms |
| `PUT` | 238.0 | 52.41 | **4.54x** | 28.50ms / 54.40ms | 123.3ms / 186.3ms |
| `DELETE` | 158.7 | 34.93 | **4.54x** | 17.60ms / 39.50ms | 249.9ms / 333.1ms |
| `Total` | 1587.2 | 346.4 | **4.58x** | — / — | — / — |

## Sanguine 3-Node EC (2+1) Cluster Baseline (`sanguine-3node`)

| Benchmark | 3-Node EC (obj/s) | 3-Node EC (MiB/s) | p50 / p99 | vs 1-Node Sanguine | Peak RSS (per-node / total) |
|---|---:|---:|---:|---:|---:|
| `put-4k` | 100.6 | 0.39 | 157.4ms / 222.3ms | 0.26x | 28.7 / 76.6 MiB |
| `get-4k` | 16821.6 | 65.71 | 0.80ms / 2.00ms | 0.48x | 18.9 / 48.8 MiB |
| `put-1m` | 88.23 | 88.23 | 181.6ms / 235.1ms | 0.30x | 108.0 / 222.7 MiB |
| `get-1m` | 1414.8 | 1414.8 | 9.80ms / 44.90ms | 0.51x | 102.7 / 206.5 MiB |
| `mixed-64k` | 490.0 | 18.41 | — / — | 0.31x | 28.6 / 70.2 MiB |

## Stage 1c Improvements (vs Stage 1b `d51d5e1`)

- **Fast XXH64 read-time bit-rot check + 2 MiB PackStore (`AEZ-1242`)**: Replaced slow per-GET software SHA-256 and byte-by-byte FNV1a with 32B/iter `std.hash.xxh64` (preserving full bit-rot detection on read & replay), raised `PACK_MAX_BLOB_BYTES` to `2 MiB` (`256 MiB` segments, `16 MiB` batch cap).
  - Single-node `put-1m`: **290.8 MiB/s** (`+148.5%` vs Stage 1b, **4.22x RustFS**), `p50` `133.2ms -> 53.5ms`.
  - Single-node `get-1m`: **2,786.6 MiB/s** (`0.92x` RustFS, `p99` `8.1ms` vs RustFS `10.4ms`; empirically confirmed bounded by the single-threaded `pkg/http` reactor — tracked in `AEZ-1246`).
- **SigV4 SHA-256 reuse, daily signing key cache & lock-free `StaticNodeMeta` (`AEZ-1243`)**: Reuses SigV4 payload SHA-256 on PUT, skips SHA-256 on empty bodies, caches the daily SigV4 signing key, and eliminates per-request `Mutex<NodeMeta>` deep-clones.
  - Single-node `mixed-64k`: **1,587.2 obj/s** (`+7.0%`, **4.58x RustFS**); `put-4k`: **385.1 obj/s** (`+7.2%`, **3.33x RustFS**).
- **Persistent open Raft WAL fd & reduced snapshot stalls (`AEZ-1244`)**: `LocalStore.persist_log_with_fd` keeps `wal.bin` open across commits (`WAL_COMPACT_THRESHOLD=8192`, default `SANGUINE_SNAPSHOT_THRESHOLD=4096`). (With `SANGUINE_HTTP_WORKERS=16` on write-heavy workloads: `put-4k` reaches `834 obj/s`, `put-1m` `434.5 MiB/s`, `mixed-64k` `3,182 obj/s` @ `0.4ms` GET p50.)
- **Lazy `peer_http` `Poller` & monotonic Raft leader-lease reads (`AEZ-1245`)**: Avoids `kqueue`/`epoll` syscalls when non-blocking peer I/O completes immediately, and serves linearizable leader reads directly from `S3State` under a conservative `100 ms` monotonic quorum lease (`3x` margin under `election_timeout_min = 300ms`, `50 ms` heartbeat refresh).
  - 3-node EC (2+1) `get-4k`: **16,822 obj/s** (`+122.4%` vs Stage 1b, **8.43x Stage 1a**), `p50` `2.0ms -> 0.80ms`.
  - 3-node EC (2+1) `mixed-64k`: **490.0 obj/s** (`+63.6%`, **1.41x faster than single-node RustFS**).
  - 3-node EC (2+1) `put-1m`: **88.2 MiB/s** (`+14.9%`, **1.28x faster than single-node RustFS**).
  - 3-node EC (2+1) `get-1m`: **1,415 MiB/s** (`+21.0%`), `p50` `12.1ms -> 9.8ms`.

## Reproducing & Comparing

```sh
blood build --release sanguine_server.main -o ./sanguine
python3 scripts/bench/run_bench.py --targets sanguine --compare benchmarks/baseline.json
```
