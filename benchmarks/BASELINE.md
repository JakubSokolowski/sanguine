# Sanguine vs RustFS S3 Benchmark Baseline

## Environment
- **CPU**: Apple M1 Pro (10 cores)
- **RAM**: 32 GiB
- **OS**: macOS-27.0.1-arm64-arm-64bit-Mach-O
- **Sanguine commit**: `m14.1-multi-raft` (blood 0.0.19 (#54f5e63e, store vintage #c0ae8ad1))
- **RustFS**: `rustfs 1.1.0`
- **Binary size**: Sanguine `2.6 MiB` vs RustFS `685.2 MiB`

## Summary Comparison

| Benchmark | Sanguine (obj/s) | RustFS (obj/s) | Ratio (S/R) | Sanguine (MiB/s) | RustFS (MiB/s) | Sanguine p50 / p99 | RustFS p50 / p99 | Peak RSS (S / R) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 434.1 | 115.7 | **3.75x** | 1.70 | 0.45 | 37.00ms / 58.30ms | 140.0ms / 205.4ms | 59.5 / 166.9 MiB |
| `get-4k` | 36217.3 | 34548.3 | **1.05x** | 141.5 | 134.9 | 0.40ms / 0.90ms | 0.40ms / 1.70ms | 12.4 / 181.6 MiB |
| `put-1m` | 287.2 | 68.85 | **4.17x** | 287.2 | 68.85 | 56.10ms / 96.00ms | 229.7ms / 310.2ms | 138.2 / 245.6 MiB |
| `get-1m` | 2873.3 | 3044.9 | **0.94x** | 2873.3 | 3044.9 | 5.50ms / 7.90ms | 5.00ms / 10.40ms | 97.9 / 253.5 MiB |
| `stat-4k` | 40035.4 | 38054.4 | **1.05x** | — | — | 0.40ms / 0.80ms | 0.30ms / 1.60ms | 12.4 / 173.9 MiB |
| `list-1k` | 475955.5 | 32877.1 | **14.48x** | — | — | 1.80ms / 4.40ms | 29.80ms / 47.50ms | 17.3 / 182.4 MiB |
| `mixed-64k` | 1608.1 | 346.4 | **4.64x** | 60.33 | 12.99 | — / — | — / — | 34.7 / 217.5 MiB |

## Mixed Workload Breakdown (`mixed-64k`)

| Operation | Sanguine (obj/s) | RustFS (obj/s) | Ratio | Sanguine p50 / p99 | RustFS p50 / p99 |
|---|---:|---:|---:|---:|---:|
| `GET` | 724.3 | 155.3 | **4.66x** | 2.70ms / 27.30ms | 0.50ms / 2.60ms |
| `STAT` | 482.1 | 103.7 | **4.65x** | 2.50ms / 23.00ms | 0.40ms / 3.30ms |
| `PUT` | 241.0 | 52.41 | **4.60x** | 29.60ms / 54.10ms | 123.3ms / 186.3ms |
| `DELETE` | 160.7 | 34.93 | **4.60x** | 16.80ms / 42.50ms | 249.9ms / 333.1ms |
| `Total` | 1608.1 | 346.4 | **4.64x** | — / — | — / — |

## Sanguine 3-Node EC (2+1) Cluster Baseline (`sanguine-3node`)

| Benchmark | 3-Node EC (obj/s) | 3-Node EC (MiB/s) | p50 / p99 | vs 1-Node Sanguine | Peak RSS (per-node / total) |
|---|---:|---:|---:|---:|---:|
| `put-4k` | 148.4 | 0.58 | 101.7ms / 298.2ms | 0.34x | 39.5 / 117.9 MiB |
| `get-4k` | 12520.4 | 48.91 | 1.10ms / 2.80ms | 0.35x | 22.3 / 66.8 MiB |
| `put-1m` | 140.7 | 140.7 | 107.4ms / 276.1ms | 0.49x | 129.6 / 386.7 MiB |
| `get-1m` | 1354.0 | 1354.0 | 10.20ms / 35.70ms | 0.47x | 121.9 / 267.4 MiB |
| `stat-4k` | 21852.7 | — | 0.60ms / 2.10ms | 0.55x | 21.6 / 62.8 MiB |
| `list-1k` | 284735.4 | — | 3.30ms / 6.40ms | 0.60x | 30.0 / 88.9 MiB |
| `mixed-64k` | 583.3 | 21.90 | — / — | 0.36x | 33.8 / 97.8 MiB |

## Stage 2 / M14.1: Multi-Raft Sharded Metadata & Horizontal Scaling (`AEZ-1218`)

- **Multiplexed Multi-Raft (`sanguine-raft` + `sanguine-store` + `sanguine-server`)**: Hash-interval `ShardMap` (`[start_hash, end_hash]` over `u64` FNV-1a + splitmix64 of `(bucket, key)`), V2 `Envelope` wire framing (`group_id: u64`, backward-compatible V1 decode), per-group WAL directories (`raft/` for Group 0, `raft/groups/g<id>/` for Data Groups `1..N-1` sharing content-addressed `blobs/` & `PackStore`), and deterministic preferred-leader election bias spreading Raft group leadership evenly across nodes.
- **Cross-shard S3 protocol & safety**: Signed internal shard RPCs (`/_internal/shard/{gid}/{cmd,read,members}`), synchronous bucket catalog propagation + retry-safe `CreateBucket`, multi-shard `ListObjectsV2` / `ListObjectVersions` / `ListMultipartUploads` / `DeleteObjects` merges, cross-shard `CopyObject` / `UploadPartCopy` (reusing shared blobs/EC manifests), union-set cross-group blob GC in `maintenance.blood`, and strict 3-tier DAG worker-pool admission control (`n_workers=14` multi-node, `max_direct_s3=9`, `max_total_s3=11`, `3` guaranteed Tier-2 internal leaf workers).
- **3-Node EC (2+1) Multi-Raft (`groups=3`) vs Single-Raft (`stage1c`, `21010b6`) on single Apple M1 Pro host**:
  - `put-4k`: `100.6 -> 148.4 obj/s` (**+47.5%**, p50 `157.4ms -> 101.7ms`; **1.28x 1-node RustFS**)
  - `put-1m`: `88.2 -> 140.7 MiB/s` (**+59.5%**, p50 `181.6ms -> 107.4ms`; **2.04x 1-node RustFS**)
  - `mixed-64k`: `490.0 -> 583.3 obj/s` (**+19.0%**; **1.68x 1-node RustFS**)
  - `stat-4k`: `21,852.7 obj/s` (p50 `0.60ms`), `list-1k`: `284,735.4 obj/s` (**8.66x 1-node RustFS**, p50 `3.30ms`), `get-1m`: `1,354.0 MiB/s` (p50 `10.2ms`), `get-4k`: `12,520.4 obj/s` (p50 `1.10ms`, `14,334 obj/s` @ `0.70ms` p50 with `SANGUINE_HTTP_WORKERS=10` on single-host CPU contention).
- **Single-Node (`groups=1` fast path, zero overhead)**: `put-4k` **434.1 obj/s** (`3.75x` RustFS), `get-4k` **36,217.3 obj/s** (`1.05x` RustFS), `put-1m` **287.2 MiB/s** (`4.17x` RustFS), `get-1m` **2,873.3 MiB/s** (`0.94x` RustFS, p99 `7.9ms < 10.4ms`), `stat-4k` **40,035.4 obj/s** (`1.05x` RustFS), `list-1k` **475,955.5 obj/s** (`14.48x` RustFS), `mixed-64k` **1,608.1 obj/s** (`4.64x` RustFS).

## M12: Streaming Multi-GB I/O, Multi-Disk JBOD & On-Disk `pkg/kv` Metadata (`AEZ-1215`, `AEZ-1216`, `AEZ-1217`)

Measured on the same Apple M1 Pro (10 cores, 32 GiB RAM, macOS arm64), Sanguine `--release` (`3.8 MiB` binary) vs `rustfs 1.1.0` (`685.2 MiB` binary). Raw results live in [`benchmarks/m12_baseline.json`](m12_baseline.json).

### Single-Node M12 Streaming & On-Disk `pkg/kv` Listing (`sanguine` vs `rustfs`)

| Benchmark | Sanguine (obj/s) | RustFS (obj/s) | Ratio (S/R) | Sanguine (MiB/s) | RustFS (MiB/s) | Sanguine p50 / p99 | RustFS p50 / p99 | Peak RSS (S / R) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `put-64m` | 12.73 | 11.79 | **1.08x** | 814.6 | 754.7 | 331.0ms / 379.3ms | 418.7ms / 742.4ms | **188.7** / 322.1 MiB (**1.7x lower**) |
| `get-64m` | 48.21 | 50.46 | **0.96x** | 3085.6 | 3229.7 | 85.30ms / 105.5ms | 78.30ms / 106.6ms | **228.9** / 294.5 MiB (**1.3x lower**) |
| `range-64m` | 7783.5 | 5523.7 | **1.41x** | 1945.9 | 1380.9 | 1.00ms / 2.50ms | 1.30ms / 3.00ms | **197.1** / 279.5 MiB (**1.4x lower**) |
| `multipart-64m` | 100.4 | 34.80 | **2.89x** | 803.3 | 278.4 | 93.30ms / 131.4ms | 131.6ms / 180.5ms | **194.4** / 276.4 MiB (**1.4x lower**) |
| `list-5k` | 348769.9 | 30571.3 | **11.41x** | — | — | 14.00ms / 19.90ms | 162.4ms / 258.6ms | **50.5** / 197.7 MiB (**3.9x lower**) |
| `list-versions-4k` | 353882.3 | 37292.8 | **9.49x** | — | — | 11.00ms / 19.30ms | 107.4ms / 190.8ms | **35.9** / 209.3 MiB (**5.8x lower**) |

### 4-Drive Local JBOD Comparison (`sanguine-jbod4` vs `rustfs-jbod4`)

Sanguine configured with 4 drives via `DATA_DIRS=disk0,disk1,disk2,disk3` (per-drive `PackStore` + consistent-hash HRW placement) vs RustFS 4-volume server (`RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true` on local NVMe):

| Benchmark | Sanguine JBOD4 (obj/s) | RustFS JBOD4 (obj/s) | Ratio (S/R) | Sanguine JBOD4 (MiB/s) | RustFS JBOD4 (MiB/s) | Sanguine JBOD4 p50 / p99 | RustFS JBOD4 p50 / p99 | Peak RSS (S / R) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| `put-1m` | 211.3 | 24.22 | **8.72x** | 211.3 | 24.22 | 73.90ms / 115.8ms | 655.7ms / 784.6ms | **101.0** / 235.7 MiB (**2.3x lower**) |
| `get-1m` | 2572.6 | 2631.0 | **0.98x** | 2572.6 | 2631.0 | 5.80ms / 15.60ms | 5.60ms / 17.00ms | **69.8** / 356.1 MiB (**5.1x lower**) |
| `put-64m` | 11.72 | 7.21 | **1.63x** | 750.3 | 461.3 | 363.8ms / 466.4ms | 654.8ms / 855.6ms | **257.5** / 417.8 MiB (**1.6x lower**) |
| `get-64m` | 50.14 | 26.78 | **1.87x** | 3209.0 | 1713.6 | 76.70ms / 87.10ms | 148.7ms / 176.5ms | **116.8** / 406.4 MiB (**3.5x lower**) |
| `range-64m` | 8319.5 | 3450.7 | **2.41x** | 2079.9 | 862.7 | 0.90ms / 2.00ms | 2.20ms / 5.30ms | **241.2** / 580.3 MiB (**2.4x lower**) |
| `mixed-64k` | 957.0 | 116.3 | **8.23x** | 35.89 | 4.36 | — / — | — / — | **28.3** / 267.7 MiB (**9.5x lower**) |

### M12 Key Optimization Wins (Initial M12 -> Final)
- **4 MiB `PackStore` + 4-deep async chunk pipelining + per-drive JBOD `PackStore`**: Raised `PACK_MAX_BLOB_BYTES` to `4 MiB` (`MAX_PACK_BATCH_BYTES = 32 MiB`) and gave every JBOD drive its own `PackWriter` + cached segment FD table with `EIO`/`ENOSPC` drive-fault failover. Combined with 4-deep async chunk submission prior to Raft metadata commit, `put-64m` jumped **2.75x** on 1N (`296.6 -> 814.6 MiB/s`, **1.08x** RustFS, **1.96x** better p99) and **2.95x** on JBOD4 (`254.5 -> 750.3 MiB/s`, **1.63x** RustFS); `multipart-64m` jumped **2.49x** (`322.9 -> 803.3 MiB/s`, **2.89x** RustFS); `put-1m` JBOD4 jumped **2.21x** (`95.7 -> 211.3 MiB/s`, **8.72x** RustFS).
- **Direct `pread` sub-chunk ranges + `std.sys.Waker` keep-alive reactor wakeup**: Replaced full-4 MiB chunk read+re-hash on 256 KiB Range GETs with direct `pread` (`read_packed_blob_range_with_handle` / `get_blob_range_at`) and added `std.sys.Waker` immediate wakeups when workers return keep-alive sockets to the accept reactor. `range-64m` jumped **5.93x** on 1N (`327.9 -> 1,945.9 MiB/s`, p50 `5.8ms -> 1.0ms`, **1.41x** RustFS) and **6.52x** on JBOD4 (`319.0 -> 2,079.9 MiB/s`, p50 `5.8ms -> 0.9ms`, **2.41x** RustFS); `list-5k` and `list-versions-4k` jumped to **348.8k** (**11.41x** RustFS) and **353.9k obj/s** (**9.49x** RustFS).
- **Unrolled MD5 + zero-copy direct socket recv + L2-hot incremental SHA-256**: Unrolled all 64 RFC 1321 MD5 steps in `sanguine-core/streaming_hash.blood` (eliminating 512B stack-table init per 64B block), received plain `Content-Length` bodies directly into the 4 MiB chunk buffer (eliminating a 64 MiB copy), skipped full-object SHA-256 on `UNSIGNED-PAYLOAD`, and hashed each chunk's SHA-256 incrementally on L2-hot 256 KiB slices.
- **Lower Peak RSS across every single workload**: Sanguine uses **1.3x–9.5x less RAM** than RustFS on all 12 single-node and 4-drive JBOD workloads (`3.8 MiB` vs `685.2 MiB` binary).

## Reproducing & Comparing

```sh
blood build --release sanguine_server.main -o ./sanguine
python3 scripts/bench/run_bench.py --targets sanguine,sanguine-3node --compare benchmarks/baseline.json
python3 scripts/bench/run_bench.py --targets sanguine,rustfs --suite m12 --out /tmp/sanguine-m12
python3 scripts/bench/run_bench.py --targets sanguine-jbod4,rustfs-jbod4 --suite jbod --out /tmp/sanguine-jbod4
```
