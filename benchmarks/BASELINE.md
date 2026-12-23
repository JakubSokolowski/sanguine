# Sanguine vs RustFS S3 Benchmark Baseline

## Environment
- **CPU**: Apple M1 Pro (10 cores)
- **RAM**: 32 GiB
- **OS**: macOS-27.0.1-arm64-arm-64bit-Mach-O
- **Sanguine commit**: `stage1b` (blood 0.0.19 (#54f5e63e, store vintage #c0ae8ad1))
- **RustFS**: `rustfs 1.1.0`
- **Binary size**: Sanguine `2.4 MiB` vs RustFS `685.2 MiB`

## Summary Comparison

| Benchmark | Sanguine (obj/s) | RustFS (obj/s) | Ratio (S/R) | Sanguine (MiB/s) | RustFS (MiB/s) | Sanguine p50 / p99 | RustFS p50 / p99 | Peak RSS (S / R) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 359.1 | 115.7 | **3.10x** | 1.40 | 0.45 | 44.40ms / 72.10ms | 140.0ms / 205.4ms | 63.6 / 166.9 MiB |
| `get-4k` | 34647.4 | 34548.3 | **1.00x** | 135.3 | 134.9 | 0.40ms / 1.00ms | 0.40ms / 1.70ms | 11.7 / 181.6 MiB |
| `put-1m` | 117.0 | 68.85 | **1.70x** | 117.0 | 68.85 | 133.2ms / 193.2ms | 229.7ms / 310.2ms | 82.6 / 245.6 MiB |
| `get-1m` | 2742.0 | 3044.9 | **0.90x** | 2742.0 | 3044.9 | 5.70ms / 9.10ms | 5.00ms / 10.40ms | 70.4 / 253.5 MiB |
| `stat-4k` | 41001.2 | 38054.4 | **1.08x** | — | — | 0.40ms / 0.90ms | 0.30ms / 1.60ms | 11.9 / 173.9 MiB |
| `list-1k` | 438686.4 | 32877.1 | **13.34x** | — | — | 2.00ms / 5.70ms | 29.80ms / 47.50ms | 16.8 / 182.4 MiB |
| `mixed-64k` | 1483.8 | 346.4 | **4.28x** | 55.62 | 12.99 | — / — | — / — | 31.4 / 217.5 MiB |

## Mixed Workload Breakdown (`mixed-64k`)

| Operation | Sanguine (obj/s) | RustFS (obj/s) | Ratio | Sanguine p50 / p99 | RustFS p50 / p99 |
|---|---:|---:|---:|---:|---:|
| `GET` | 667.6 | 155.3 | **4.30x** | 4.20ms / 27.80ms | 0.50ms / 2.60ms |
| `STAT` | 445.9 | 103.7 | **4.30x** | 2.80ms / 25.00ms | 0.40ms / 3.30ms |
| `PUT` | 222.3 | 52.41 | **4.24x** | 31.00ms / 58.20ms | 123.3ms / 186.3ms |
| `DELETE` | 148.1 | 34.93 | **4.24x** | 20.20ms / 46.20ms | 249.9ms / 333.1ms |
| `Total` | 1483.8 | 346.4 | **4.28x** | — / — | — / — |

## Sanguine 3-Node EC (2+1) Cluster Baseline (`sanguine-3node`)

| Benchmark | 3-Node EC (obj/s) | 3-Node EC (MiB/s) | p50 / p99 | vs 1-Node Sanguine | Peak RSS (per-node / total) |
|---|---:|---:|---:|---:|---:|
| `put-4k` | 100.1 | 0.39 | 159.4ms / 228.3ms | 0.28x | 31.0 / 81.9 MiB |
| `get-4k` | 7564.0 | 29.55 | 2.00ms / 3.40ms | 0.22x | 19.0 / 48.0 MiB |
| `put-1m` | 76.82 | 76.82 | 205.1ms / 277.7ms | 0.66x | 101.4 / 209.0 MiB |
| `get-1m` | 1169.1 | 1169.1 | 12.10ms / 39.60ms | 0.43x | 99.0 / 200.7 MiB |
| `mixed-64k` | 299.6 | 11.23 | — / — | 0.20x | 27.6 / 64.0 MiB |

## Stage 1b Improvements (vs Stage 1a `20f0a80`)

- **Small-blob & EC-shard pack log (`AEZ-1239`)**: Append-only 128 MiB segments under `<blobs_dir>/packs/pack_<id>.bin` for blobs `<= 512 KiB` with batched group-commit fsync (`PackWriterState.commit_batch`), lock-free parallel `pread` (`Shared<Fd>` + `read_exact_at`), SHA-256 bit-rot verification, torn-tail crash recovery, and dead-segment reclamation.
  - Single-node `put-4k`: **359.1 obj/s** (`+195%` vs Stage 1a, **3.10x RustFS**), `p50` `128.9ms -> 44.4ms`.
  - Single-node `get-4k`: **34,647 obj/s** (`+18.7%` vs Stage 1a, **1.003x RustFS** — now beats RustFS on **6 of 7** workloads).
  - Single-node `mixed-64k`: **1,483.8 obj/s** (`+110.2%` vs Stage 1a, **4.28x RustFS**), GET `p50` `10.4ms -> 4.2ms`, STAT `p50` `8.1ms -> 2.8ms`.
  - Single-node `list-1k`: **438,686 obj/s** (`+40.1%`, **13.34x RustFS**); `stat-4k`: **41,001 obj/s** (**1.08x RustFS**); `get-1m`: **2,742 MiB/s** (`+9.9%`, `0.90x` RustFS).
- **Persistent HTTP/1.1 keep-alive peer pool (`AEZ-1240`)**: `PeerConnPool` (`16` conns/peer, `8s` idle TTL, automatic stale-socket retry, coalesced header + first 64 KiB send to avoid Nagle/delayed-ACK stalls).
  - 3-node EC (2+1) `get-4k`: **7,564 obj/s** (`+278.9%` vs Stage 1a), `p50` `7.6ms -> 2.0ms`.
  - 3-node EC (2+1) `put-4k`: **100.1 obj/s** (`+99.4%`), `p50` `320.4ms -> 159.4ms`.
  - 3-node EC (2+1) `put-1m`: **76.8 MiB/s** (`+43.1%` — faster than single-node RustFS `68.9 MiB/s`).
  - 3-node EC (2+1) `get-1m`: **1,169 MiB/s** (`+32.3%`), `p50` `18.1ms -> 12.1ms`.

## Reproducing & Comparing

```sh
blood build --release sanguine_server.main -o ./sanguine
python3 scripts/bench/run_bench.py --targets sanguine --compare benchmarks/baseline.json
```
