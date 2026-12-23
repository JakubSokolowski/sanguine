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
| `put-4k` | 121.6 | 115.7 | **1.05x** | 0.47 | 0.45 | 128.9ms / 202.5ms | 140.0ms / 205.4ms | 23.4 / 166.9 MiB |
| `get-4k` | 29193.7 | 34548.3 | **0.85x** | 114.0 | 134.9 | 0.50ms / 1.70ms | 0.40ms / 1.70ms | 11.6 / 181.6 MiB |
| `put-1m` | 128.3 | 68.85 | **1.86x** | 128.3 | 68.85 | 125.5ms / 174.6ms | 229.7ms / 310.2ms | 81.0 / 245.6 MiB |
| `get-1m` | 2494.8 | 3044.9 | **0.82x** | 2494.8 | 3044.9 | 6.00ms / 12.20ms | 5.00ms / 10.40ms | 84.1 / 253.5 MiB |
| `stat-4k` | 38984.3 | 38054.4 | **1.02x** | — | — | 0.40ms / 1.10ms | 0.30ms / 1.60ms | 11.0 / 173.9 MiB |
| `list-1k` | 313113.5 | 32877.1 | **9.52x** | — | — | 2.80ms / 12.40ms | 29.80ms / 47.50ms | 16.2 / 182.4 MiB |
| `mixed-64k` | 706.0 | 346.4 | **2.04x** | 26.48 | 12.99 | — / — | — / — | 21.6 / 217.5 MiB |

## Mixed Workload Breakdown (`mixed-64k`)

| Operation | Sanguine (obj/s) | RustFS (obj/s) | Ratio | Sanguine p50 / p99 | RustFS p50 / p99 |
|---|---:|---:|---:|---:|---:|
| `GET` | 317.8 | 155.3 | **2.05x** | 10.40ms / 49.00ms | 0.50ms / 2.60ms |
| `STAT` | 211.8 | 103.7 | **2.04x** | 8.10ms / 47.30ms | 0.40ms / 3.30ms |
| `PUT` | 105.9 | 52.41 | **2.02x** | 67.70ms / 119.6ms | 123.3ms / 186.3ms |
| `DELETE` | 70.58 | 34.93 | **2.02x** | 32.40ms / 74.90ms | 249.9ms / 333.1ms |
| `Total` | 706.0 | 346.4 | **2.04x** | — / — | — / — |

## Sanguine 3-Node EC (2+1) Cluster Baseline (`sanguine-3node`)

| Benchmark | 3-Node EC (obj/s) | 3-Node EC (MiB/s) | p50 / p99 | vs 1-Node Sanguine | Peak RSS (per-node / total) |
|---|---:|---:|---:|---:|---:|
| `put-4k` | 50.19 | 0.20 | 320.4ms / 495.6ms | 0.41x | 24.2 / 56.5 MiB |
| `get-4k` | 1996.1 | 7.80 | 7.60ms / 16.20ms | 0.07x | 24.7 / 56.5 MiB |
| `put-1m` | 53.68 | 53.68 | 288.5ms / 551.4ms | 0.42x | 150.9 / 251.6 MiB |
| `get-1m` | 883.3 | 883.3 | 18.10ms / 43.10ms | 0.35x | 147.2 / 252.7 MiB |
| `mixed-64k` | 266.7 | 9.97 | — / — | 0.38x | 35.5 / 71.5 MiB |

## Stage 1a Improvements (vs initial `c36ec47` baseline)

- **3-node round-robin deadlock fixed**: `sanguine-3node` now completes all 5 workloads with `0` errors (`put-4k`: `50.2 obj/s` vs `0.32` deadlocked / `29.0` old leader-direct; `get-4k` p50 `7.6ms` vs `3038ms`; `put-1m` `+90%`; `get-1m` `+33%`; `mixed-64k` `+62%`).
- **Single-node writes & mixed**: `put-4k` `+50.7%` (`1.05x` RustFS), `put-1m` `+55.0%` (`1.86x` RustFS), `mixed-64k` `+83.9%` (`2.04x` RustFS), `get-4k` `+29.8%` (`0.85x` RustFS).
- **Remaining Stage 1b targets**: `get-4k` (`0.85x`), `get-1m` (`0.82x`), small-blob pack log (`AEZ-1239`) to push `put-4k` past `500+ obj/s` and drop `mixed-64k` read p50 to `<0.5ms`, and persistent HTTP/1.1 keep-alive peer pooling (`AEZ-1240`).

## Reproducing & Comparing

```sh
blood build --release sanguine_server.main -o ./sanguine
python3 scripts/bench/run_bench.py --targets sanguine --compare benchmarks/baseline.json
```
