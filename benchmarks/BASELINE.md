# Sanguine vs RustFS S3 Benchmark Baseline

## Environment
- **CPU**: Apple M1 Pro (10 cores)
- **RAM**: 32 GiB
- **OS**: macOS-27.0.1-arm64-arm-64bit-Mach-O
- **Sanguine commit**: `c36ec47` (blood 0.0.19 (#54f5e63e, store vintage #c0ae8ad1))
- **RustFS**: `rustfs 1.1.0`
- **Binary size**: Sanguine `2.3 MiB` vs RustFS `685.2 MiB`

## Summary Comparison

| Benchmark | Sanguine (obj/s) | RustFS (obj/s) | Ratio (S/R) | Sanguine (MiB/s) | RustFS (MiB/s) | Sanguine p50 / p99 | RustFS p50 / p99 | Peak RSS (S / R) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 80.67 | 115.7 | **0.70x** | 0.32 | 0.45 | 195.5ms / 248.4ms | 140.0ms / 205.4ms | 20.8 / 166.9 MiB |
| `get-4k` | 22485.0 | 34548.3 | **0.65x** | 87.83 | 134.9 | 0.60ms / 1.80ms | 0.40ms / 1.70ms | 12.0 / 181.6 MiB |
| `put-1m` | 82.78 | 68.85 | **1.20x** | 82.78 | 68.85 | 192.5ms / 238.0ms | 229.7ms / 310.2ms | 52.5 / 245.6 MiB |
| `get-1m` | 2811.3 | 3044.9 | **0.92x** | 2811.3 | 3044.9 | 5.60ms / 8.20ms | 5.00ms / 10.40ms | 57.2 / 253.5 MiB |
| `stat-4k` | 40081.8 | 38054.4 | **1.05x** | — | — | 0.40ms / 1.20ms | 0.30ms / 1.60ms | 11.5 / 173.9 MiB |
| `list-1k` | 419495.5 | 32877.1 | **12.76x** | — | — | 2.00ms / 6.10ms | 29.80ms / 47.50ms | 24.1 / 182.4 MiB |
| `mixed-64k` | 383.8 | 346.4 | **1.11x** | 14.37 | 12.99 | — / — | — / — | 17.7 / 217.5 MiB |

## Mixed Workload Breakdown (`mixed-64k`)

| Operation | Sanguine (obj/s) | RustFS (obj/s) | Ratio | Sanguine p50 / p99 | RustFS p50 / p99 |
|---|---:|---:|---:|---:|---:|
| `GET` | 172.4 | 155.3 | **1.11x** | 31.00ms / 110.9ms | 0.50ms / 2.60ms |
| `STAT` | 115.7 | 103.7 | **1.12x** | 26.50ms / 98.50ms | 0.40ms / 3.30ms |
| `PUT` | 57.43 | 52.41 | **1.10x** | 74.40ms / 139.2ms | 123.3ms / 186.3ms |
| `DELETE` | 38.32 | 34.93 | **1.10x** | 46.70ms / 110.3ms | 249.9ms / 333.1ms |
| `Total` | 383.8 | 346.4 | **1.11x** | — / — | — / — |

## Sanguine 3-Node EC (2+1) Cluster Baseline (`sanguine-3node-leader`)

| Benchmark | 3-Node EC (obj/s) | 3-Node EC (MiB/s) | p50 / p99 | vs 1-Node Sanguine | Peak RSS (per-node / total) |
|---|---:|---:|---:|---:|---:|
| `put-4k` | 28.99 | 0.11 | 542.6ms / 658.2ms | 0.36x | 14.0 / 39.3 MiB |
| `get-4k` | 1412.9 | 5.52 | 3037.8ms / 3061.1ms | 0.06x | 14.9 / 41.2 MiB |
| `put-1m` | 28.20 | 28.20 | 559.8ms / 696.4ms | 0.34x | 59.2 / 92.9 MiB |
| `get-1m` | 665.5 | 665.5 | 23.60ms / 41.30ms | 0.24x | 62.0 / 94.5 MiB |
| `mixed-64k` | 165.0 | 6.17 | — / — | 0.43x | 17.9 / 45.7 MiB |

## Known Baseline Findings

1. **3-node round-robin worker-pool deadlock (`sanguine-3node`)**: Sending `c=16` round-robin writes across all 3 nodes causes a circular wait (`put-4k`: `0.32 obj/s`, `p50=36.4s`, `4` errors; `get-4k` prep: `503 ServiceUnavailable`) because client S3 requests (including blocking follower→leader HTTP forwards) and `/_internal/blob/{digest}` shard RPCs share the same 4-thread `http.WorkerPool` (`sanguine-server/main.blood`).
2. **Small-object PUT (`put-4k`, `0.70x`)**: Each PUT performs redundant `sync_dir` calls in `make_dir_durable`, temp-file `fsync`, post-rename `sync_dir`, and unbatched single-entry Raft WAL `fsync` (plus a full snapshot every 64 entries).
3. **Small-object GET (`get-4k`, `0.65x`) & large GET (`get-1m`, `0.92x`)**: `http.WorkerPool` is hard-capped at `4` workers on a 10-core CPU, and `get_blob_at` recomputes full SHA-256 on every read.
4. **Mixed-load read tail latency (`mixed-64k`)**: Linearizable reads queue behind synchronous WAL fsyncs on the single Raft thread (`GET p50=31.0ms`, `STAT p50=26.5ms` vs RustFS `0.5ms / 0.4ms`).
5. **3-node EC small GET (`get-4k`, `p50=3037.8ms` vs `min=2.1ms`)**: Per-request peer TCP sockets without HTTP keep-alive connection pooling hit ephemeral port / `TIME_WAIT` stalls under high request rates.

## Reproducing & Comparing

```sh
blood build --release sanguine_server.main -o ./sanguine
python3 scripts/bench/run_bench.py --targets sanguine --compare benchmarks/baseline.json
```
