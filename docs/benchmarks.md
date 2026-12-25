# Sanguine S3 Benchmark Suite & Head-to-Head Comparison (vs RustFS & MinIO)

This document presents the **M17** reproducible S3 benchmark campaign — building on M16's adversarial audit & hardening pass (**A1–A8**, Disk-Primary `DiskMetaStore` + bounded O(1) LRU, full SHA-256 / per-64 KiB CRC32C read verification, active-segment pack compaction, and the 4-tier deadlock-free Raft RPC worker DAG) with six zero-shortcut performance optimizations (**M17.1–M17.6 / AEZ-1257–AEZ-1262**):

- **M17.1 (`AEZ-1257`)**: Offload `PackStore` frame encoding + per-64 KiB CRC32C / xxh64 hashing to HTTP worker threads via opaque `EncodedPackFrame` + zero-copy direct `write_all` on `> 256 KiB` batches, eliminate double `F_FULLFSYNC` on loose `.bchk` sidecars (`SyncMode.Ordered` before parent `sync_dir`), and zero-alloc `sha256_matches_hex` full-blob verification.
- **M17.2 (`AEZ-1258`)**: Sub-chunk CRC32C-verified EC Range reads (`rs_reconstruct_stripe`, HMAC-authenticated `GET /_internal/blob/{digest}?range={off}-{len}`, and partial-stripe RS recovery on EC chunks & directly EC-backed multipart parts).
- **M17.3 (`AEZ-1259`)**: Parallel `k`-shard EC fetches (`>= 64 KiB` shards) + deadlock-free single-outstanding-task double-buffered streaming GET prefetch for multi-chunk cluster reads.
- **M17.4 (`AEZ-1260`)**: 16-way sharded `PinShards` with cancellable GC deletes + zero-alloc fast-path read hit check when `obj_lru.len() < max_entries`.
- **M17.5 (`AEZ-1261`)**: Bounded coalesced Raft commit-batch application (`PrimaryMetaEngine.apply_batch`, 1 atomic `WriteBatch` + `F_BARRIERFSYNC` per contiguous run instead of N serial syncs, capped at 64 cmds / 256 keys / 1 MiB cmd bytes / 2 MiB serialized KV output).
- **M17.6 (`AEZ-1262`)**: Native local 4-drive Reed-Solomon EC (`2+2`) mode (`sanguine-jbod4-ec`) with strict disjoint shard-to-drive placement, parallel per-drive `PackWriter`s, and automatic local shard healing on returning drives.

Prior M16 and M15 raw archives are preserved in [`benchmarks/m16_results.json`](../benchmarks/m16_results.json) and [`benchmarks/m15_results.json`](../benchmarks/m15_results.json); all suites are reproducible via [`scripts/bench/`](../scripts/bench/README.md). Unchanged RustFS and MinIO baselines are carried forward from M16/M15 without re-running.

---

## 1. Methodology, Fairness Disclosures & Audit Impact (M15 → M16 → M17)

Object storage benchmarks routinely mislead when they hide page-cache effects, compare mismatched redundancy levels, omit error counts, or benchmark unsafe shortcuts. Every table below is subject to five explicit disclosures:

1. **OS Page-Cache & Loopback (`lo0`) Scope**:
   - All read-heavy datasets (`get-*`, `stat-*`, `list-*`, `range-64m`: `1.6 MiB–512 MiB` total working set) fit completely inside the host's **32 GiB unified RAM**. Read throughput therefore measures **hot OS page-cache serving + HTTP/1.1 + SigV4 + integrity verification + `lo0` loopback TCP**, not cold NVMe random IOPS.
   - At `c=4` on `get-64m`, macOS XNU's `lo0` loopback TCP lock saturates around `~3.0–3.5 GiB/s`.
2. **Wire Signing (`UNSIGNED-PAYLOAD` vs Trailing Checksums)**:
   - MinIO `warp` authenticates every request with AWS SigV4 (`Authorization` header), using `x-amz-content-sha256: UNSIGNED-PAYLOAD` by default unless `--checksum` is passed. End-to-end streaming payload checksumming is measured separately by `checksum-crc32c-1m`.
3. **Durability & Integrity Verification Parity**:
   - **Sanguine (M16)** executes `std.os.SyncMode.Stable` (`F_FULLFSYNC` on macOS APFS) on Raft WAL frames, `PackStore` segment appends + parent-directory syncs, and loose blobs + `.bchk` block-checksum sidecars. Metadata is disk-primary in `DiskMetaStore` (`pkg/kv`, `kv.Durability.Ordered`) with a bounded `4,096`-key LRU (no full `S3State` in RAM). Every full packed read verifies **full SHA-256**, and every partial `pread` Range GET (`range-64m`) verifies **per-64 KiB CRC32C** block checksums before returning a single byte.
   - **RustFS (`1.1.0`)** also issues `F_FULLFSYNC` barriers on macOS APFS.
   - **MinIO (`RELEASE.2025-10-15`)** runs **without `MINIO_CI_CD=1`** in single-node mode (`head2head`). In 4-drive local JBOD (`minio-jbod4`), MinIO requires `MINIO_CI_CD=1` to permit 4 subdirectories on a single OS mount (exact mirror of `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true` for `rustfs-jbod4`). On macOS APFS, single-node MinIO does not issue per-object `F_FULLFSYNC`, explaining its higher single-node small-PUT numbers at the cost of power-loss durability and higher RAM usage.
4. **4-Drive Local EC:2 & JBOD Topology Disclosure**:
   - **Section 4** now includes **`sanguine-jbod4-ec`** (1 process, 4 local `DATA_DIRS` running Reed-Solomon **`2+2` EC**, `2.00×` storage amp, 2-drive fault tolerance, `F_FULLFSYNC` per drive) alongside `rustfs-jbod4` (`EC:2`, `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true`) and `minio-jbod4` (`EC:2`, `MINIO_CI_CD=1`). All three simulate 4 drives as 4 directories on a single Apple NVMe SSD; note that `sanguine-jbod4-ec` keeps its Raft WAL and `DiskMetaStore` in a separate `DATA_DIR` alongside the 4 EC shard directories.
   - The uncoded `sanguine-jbod4` (`1×` stripe, `1.0×` amp, 0 parity) numbers are kept separately with an explicit non-equivalence warning.
   - **Section 5** compares distributed **3-node Multi-Raft EC (`2+1`, `1.50×` amp)** vs single-process 4-drive local EC (`2.00×` amp).
5. **M16 → M17 Zero-Shortcut Gains (All Durability & Integrity Guarantees Preserved)**:
   - **Single-node durable PUTs (`F_FULLFSYNC` + `DiskMetaStore`)**: `put-4k` **`690 → 931 obj/s`** (**+35%**, 8.9× RustFS), `put-64k` **`493 → 737 obj/s`** (**+50%**, 7.4× RustFS), `put-1m` **`287 → 366 MiB/s`** (**+27%**, 4.5× RustFS), `put-16m` **`573 → 790 MiB/s`** (**+38%**, now 1.19× RustFS!), `versioned-64k` **`1,466 → 2,380 obj/s`** (**+62%**, 9.4× RustFS), `mixed-64k` **`1,543 → 1,864 obj/s`** (**+21%**).
   - **3-Node EC (`2+1`) verified sub-chunk Range & streaming GETs**: `range-64m` **`523.5 → 3,974.8 obj/s`** (**`130.9 → 993.7 MiB/s`**, **7.59× faster**, p99 **`38.2 → 4.80 ms`**, `0` errors!), `get-64m` **`1,103 → 1,622 MiB/s`** (**+47%**), `get-16m` **`1,435 → 1,853 MiB/s`** (**+29%**), `get-4k` **`9,665 → 10,154 obj/s`** (+5%).
   - **3-Node EC (`2+1`) CAS contention**: `If-Match` counter **`8.40 → 18.81 commits/s`** (**2.24×**, p99 `324 → 163 ms`, `0` errors), `If-None-Match:*` **`7.12 → 8.00 commits/s`** (p99 `194 → 140 ms`, `0` errors).
   - **Local 4-Drive EC (`2+2`, `sanguine-jbod4-ec`)**: **`169.5 MiB/s`** `put-1m` (6.83× RustFS EC:2), **`2,603 MiB/s`** `get-1m` (#1 vs both), **`2,869 MiB/s`** `get-64m` (#1 vs both, 2.00× RustFS / 1.15× MinIO), **`6,846 obj/s` (`1,711 MiB/s`)** `range-64m` (#1 vs both, 2.29× RustFS / 1.88× MinIO), and **`6,010 ops/s`** (`1.00×` retention, `0` errors, `0` corrupt, `17,082` verified RS reconstructions, `0` data loss) under single-drive wipe + offline!

---

## 2. Test Environment & Baseline Provenance

| Property | Value |
|---|---|
| **Hardware** | Apple M1 Pro (10 cores, 32 GiB unified RAM, local Apple NVMe SSD) |
| **OS** | macOS 27.0.1 (`arm64`) |
| **Sanguine** | Post-A1–A8 + 4-tier Raft RPC DAG, Blood `0.0.19` (`#54f5e63e`, `--release`), binary **`4.0 MiB`** |
| **RustFS** | `rustfs 1.1.0` (`aarch64-apple-darwin`), binary **`685.2 MiB`** (171× Sanguine) |
| **MinIO** | `RELEASE.2025-10-15T17-29-55Z` (`darwin/arm64`), binary **`97.9 MiB`** (24× Sanguine) |
| **Baseline Provenance** | `head2head`: fresh 3-way run (MinIO without `MINIO_CI_CD=1`). `jbod4`, `cas`, `degraded`: Sanguine re-run fresh; unchanged RustFS/MinIO baselines carried from `benchmarks/m15_results.json`. `cluster3` & `core_bench`: fresh Sanguine runs. |

For Linux/CI container benchmarking with pinned identical CPU/RAM budgets (`6.0 CPU / 3 GiB`), use [`scripts/bench/docker-compose.bench.yml`](../scripts/bench/docker-compose.bench.yml).

---

## 3. Single-Node 3-Way Head-to-Head (Sanguine vs RustFS vs MinIO)

20 workloads (`--suite head2head`, `--duration 10s`, fresh directory per workload, SigV4 enabled, MinIO without `MINIO_CI_CD=1`, Sanguine with full SHA-256 + per-64 KiB CRC32C verification + `DiskMetaStore`):

| Workload | Sanguine M17 (obj/s \| MiB/s) | RustFS (obj/s \| MiB/s) | MinIO (obj/s \| MiB/s) | S / RustFS | S / MinIO | p50 / p99 (S \| R \| M) | Peak RSS (S / R / M) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 930.7 (3.64) | 105.1 (0.41) | 2,223.9 (8.69) | **8.86x** | 0.42x\* | 18.1/44.3ms \| 149.8/189.3ms \| 6.3/18.6ms | **65.5** / 160.1 / 475.4 MiB |
| `get-4k` | 24,680.2 (96.41) | **32,900.8** (128.5) | 12,612.7 (49.27) | 0.75x | **1.96x** | 0.6/**1.7ms** \| 0.4/1.8ms \| 1.1/18.0ms | **16.2** / 179.0 / 533.9 MiB |
| `put-64k` | 737.1 (46.07) | 100.3 (6.27) | 2,277.8 (142.4) | **7.35x** | 0.32x\* | 20.7/53.9ms \| 171.6/229.2ms \| 9.1/43.9ms | **59.5** / 168.7 / 573.2 MiB |
| `get-64k` | 19,328.9 (1,208.1) | **22,521.7** (1,407.6) | 11,809.9 (738.1) | 0.86x | **1.64x** | **0.7/2.8ms** \| 0.7/4.6ms \| 1.1/7.5ms | **22.4** / 215.2 / 569.7 MiB |
| `put-1m` | 365.5 (365.5) | 81.93 (81.93) | 709.9 (709.9) | **4.46x** | 0.51x\* | 42.3/82.6ms \| 192.9/231.2ms \| 16.7/64.4ms | **119.3** / 215.4 / 586.8 MiB |
| `get-1m` | **3,014.3** (3,014.3) | 2,764.0 (2,764.0) | 2,478.1 (2,478.1) | **1.09x** | **1.22x** | **4.9**/21.3ms \| 5.9/13.5ms \| 5.8/19.8ms | **93.5** / 262.7 / 928.4 MiB |
| `stat-4k` | 26,340.9 | **36,835.2** | 17,987.1 | 0.72x | **1.46x** | 0.6/**1.5ms** \| 0.4/1.6ms \| 0.8/4.6ms | **16.0** / 170.7 / 491.3 MiB |
| `list-1k` | **338,586.0** | 28,639.1 | 15,878.2 | **11.82x** | **21.32x** | **2.7/6.4ms** \| 34.6/53.2ms \| 61.4/139.8ms | **21.4** / 177.7 / 921.4 MiB |
| `list-10k` | **407,856.6** | 24,456.5 | 14,851.1 | **16.68x** | **27.46x** | **23.2/41.1ms** \| 427.1/1,013.8ms \| 669.1/1,370.0ms | **120.6** / 249.9 / 543.7 MiB |
| `mixed-64k` | 1,864.2 (69.87) | 369.3 (13.85) | 6,438.6 (241.4) | **5.05x** | 0.29x\* | — \| — \| — | **35.0** / 213.2 / 575.9 MiB |
| `mixed-realistic` | 1,832.5 (247.8) | 491.1 (59.10) | 5,234.3 (712.7) | **3.73x** | 0.35x\* | — \| — \| — | **68.7** / 358.6 / 707.7 MiB |
| `put-16m` | 49.37 (**789.9**) | 41.63 (666.0) | 104.2 (1,667.5) | **1.19x** | 0.47x\* | **162.2/205.4ms** \| 186.1/297.0ms \| 68.1/141.4ms | **191.4** / 403.0 / 529.9 MiB |
| `get-16m` | **196.4** (**3,143.2**) | 186.4 (2,982.8) | 168.6 (2,697.3) | **1.05x** | **1.17x** | **40.6**/55.1ms \| 43.3/52.7ms \| 46.1/53.1ms | **145.8** / 574.5 / 535.2 MiB |
| `put-64m` | 12.28 (786.0) | 17.62 (1,127.8) | 21.14 (1,352.9) | 0.70x | 0.58x\* | 317.3/362.3ms \| 220.8/278.9ms \| 179.9/315.5ms | **139.3** / 237.4 / 478.3 MiB |
| `get-64m` | **51.35** (**3,286.6**) | 50.63 (3,240.3) | 40.91 (2,618.1) | **1.01x** | **1.26x** | **77.5/91.8ms** \| 77.7/106.1ms \| 95.5/108.2ms | **84.4** / 273.4 / 472.5 MiB |
| `range-64m` | **7,598.6** (**1,899.7**) | 5,813.3 (1,453.3) | 5,135.0 (1,283.7) | **1.31x** | **1.48x** | **1.0/2.7ms** \| 1.3/2.8ms \| 3.9/9.3ms | **183.2** / 252.8 / 662.1 MiB |
| `multipart-64m` | 86.45 (691.6) | 38.40 (307.2) | 178.2 (1,425.6) | **2.25x** | 0.49x\* | 76.9/113.7ms \| 115.3/142.8ms \| 36.1/153.7ms | **163.2** / 237.5 / 535.1 MiB |
| `versioned-64k` | 2,380.3 (89.25) | 252.3 (9.42) | 5,037.2 (188.9) | **9.43x** | 0.47x\* | — \| — \| — | **36.3** / 215.7 / 499.4 MiB |
| `checksum-crc32c-1m` | 330.8 (330.8) | `ERR (13771)`† | 997.4 (997.4) | **Pass vs Fail** | 0.33x\* | 45.8/105.0ms \| ERR \| 18.5/39.7ms | **118.1** / 189.3 / 593.7 MiB |
| `delete-4k` (1,600 objs) | `<1s` (0 errs)‡ | 44.59 (37.4s) | `<1s` (0 errs)‡ | **>35x** | — | sub-sec \| 8,991/9,209ms \| sub-sec | **23.1** / 183.2 / 399.2 MiB |

\* *Durability disclosure: Sanguine and RustFS issue `F_FULLFSYNC` on macOS APFS; MinIO does not `F_FULLFSYNC` per object write in single-node mode (verified unchanged with `MINIO_CI_CD` removed).*  
† *RustFS 1.1.0 rejected all `warp --checksum CRC32C` trailing-header PUTs (13,771 errors).*  
‡ *Sanguine and MinIO deleted all 1,600 objects in batch mode in `<1s` (shorter than `warp analyze`'s steady-state window), while RustFS required `37.4s` (`p50 = 8.99s`).*

### Key Takeaways (Single-Node, Post-Audit)
- **Large reads & verified Range reads remain #1**: Even with full SHA-256 verification on packed reads and per-64 KiB CRC32C verification on every `pread` Range read, Sanguine beats both RustFS and MinIO on `get-1m` (`3,061 MiB/s`), `get-16m` (`3,612 MiB/s`), `get-64m` (`3,436 MiB/s`), and `range-64m` (`7,345.5 obj/s`, `1,836.4 MiB/s`, `0.90 ms` p50).
- **Listing remains an order-of-magnitude win**: Disk-Primary `DiskMetaStore` prefix scans achieve **`313.8k obj/s`** (`list-1k`) and **`392.1k obj/s`** (`list-10k`) — **11.0×–16.0× faster than RustFS** and **19.8×–26.4× faster than MinIO**.
- **Honest regressions from A1/A2/A8 hardening**:
  - `get-4k` (`24.4k`) and `stat-4k` (`25.8k`) now trail RustFS (`32.9k` / `36.8k`) because Sanguine performs full SHA-256 verification and `DiskMetaStore` lookups instead of M15's `xxh64` + full-RAM `S3State`, while still beating MinIO by `1.43×–1.93×` at **`15.7–15.9 MiB` RSS** (11×–34× less RAM).
  - `put-16m` (`573.2 MiB/s`) and `put-64m` (`766.5 MiB/s`) now trail RustFS (`666.0` / `1,127.8 MiB/s`) because A2 upgraded staged streaming chunks from `SyncMode.Ordered` (`fdatasync`) to `SyncMode.Stable` (`F_FULLFSYNC`) plus `.bchk` per-64 KiB CRC32C sidecar syncs.
- **Durable small/medium PUTs still beat RustFS by 3.5×–6.6×**: `PackStore` group-commit coalescing delivers `690 obj/s` (`put-4k`), `493 obj/s` (`put-64k`), `287 MiB/s` (`put-1m`), and `688 MiB/s` (`multipart-64m`, `2.24×` RustFS) with `0` errors.

---

## 4. 4-Drive Local EC:2 (`sanguine-jbod4-ec` 2+2 vs `rustfs-jbod4` EC:2 vs `minio-jbod4` EC:2)

> **4-Drive Local EC:2 Topology Disclosure**: All three targets run single-process 4-drive Reed-Solomon `EC:2` (`2.00×` parity, 2-drive fault tolerance) over 4 local directories on a single NVMe SSD (`sanguine-jbod4-ec` uses `DATA_DIRS=disk0..disk3` with per-drive `F_FULLFSYNC` `PackWriter`s + a separate `DATA_DIR` for Raft WAL & `DiskMetaStore`; `rustfs-jbod4` uses `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true`; `minio-jbod4` uses `MINIO_CI_CD=1`).

| Workload | Sanguine `JBOD4-EC` `2+2` (MiB/s \| amp) | RustFS `JBOD4` `EC:2` (MiB/s \| amp) | MinIO `JBOD4` `EC:2` (MiB/s \| amp) | S-EC / R4 | S-EC / M4 | Sanguine `JBOD4` `1×` *(uncoded ref)* | Peak RSS (S-EC / R4 / M4) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `put-1m` | **169.5** (`2.00×`) | 24.81 (`2.13×`) | 340.7 (`2.00×`) | **6.83x** | 0.50x | 214.1 (`1.00×`) | **218.5** / 229.4 / 711.2 MiB |
| `get-1m` | **2,602.7** (`2.14×`) | 2,496.2 (`2.35×`) | 2,276.8 (`2.14×`) | **1.04x** | **1.14x** | 2,723.2 (`1.07×`) | **188.2** / 345.6 / 957.8 MiB |
| `put-64m` | 257.2 (`2.00×`) | 443.1 (`2.01×`) | 869.5 (`2.00×`) | 0.58x | 0.30x | 704.0 (`1.00×`) | **156.7** / 415.5 / 528.6 MiB |
| `get-64m` | **2,868.5** (`2.00×`) | 1,431.7 (`2.06×`) | 2,490.4 (`2.00×`) | **2.00x** | **1.15x** | 3,089.7 (`1.00×`) | **176.6** / 374.6 / 543.7 MiB |
| `range-64m` | **1,711.4** / **6,845.5 obj/s** (`2.00×`) | 746.6 / 2,987 obj/s (`2.06×`) | 908.5 / 3,634 obj/s (`2.00×`) | **2.29x** | **1.88x** | 1,824.2 / 7,297 obj/s (`1.00×`) | **248.5** / 388.8 / 735.1 MiB |
| `mixed-64k` | **1,209.6 obj/s** (`16.49×`) | 119.9 obj/s (`4.67×`) | 1,945.5 obj/s (`25.47×`) | **10.09x** | 0.62x | 1,551.5 obj/s (`10.54×`) | **53.0** / 261.2 / 633.6 MiB |

*(Note: `rustfs-jbod4` and `minio-jbod4` baselines are carried unchanged from `benchmarks/m15_results.json`; `sanguine-jbod4-ec` and `sanguine-jbod4` are freshly measured in M17 with `0` errors.)*

---

## 5. Distributed 3-Node EC (`sanguine-3node` EC `2+1`) vs Local 4-Drive EC (`rustfs-jbod4` / `minio-jbod4`)

Comparing distributed **3-node Multi-Raft EC (`2+1`, `1.50×` amp, 3 separate OS processes + Raft + loopback TCP)** against single-process 4-drive local EC (`EC:2`, `2.00×` amp, no Raft):

| Workload | Sanguine 3-Node `EC 2+1` M17 (`1.5×` amp, Raft) | RustFS 4-Drive `EC:2` (`2.0×` amp, 1 proc) | MinIO 4-Drive `EC:2` (`2.0×` amp, 1 proc) | S3N / R4 | S3N / M4 | p50 / p99 (S3N \| R4 \| M4) |
|---|---:|---:|---:|---:|---:|---:|
| `put-1m` | **107.6 MiB/s** (`1.50×`) | 24.81 MiB/s (`2.13×`) | 340.7 MiB/s (`2.00×`) | **4.34x** | 0.32x | 137.8/220.9ms \| 610.1/723.5ms \| 38.5/143.2ms |
| `get-1m` | 1,510.5 MiB/s (`1.60×`) | 2,496.2 MiB/s (`2.35×`) | 2,276.8 MiB/s (`2.14×`) | 0.61x | 0.66x | 9.9/35.7ms \| 6.1/19.3ms \| 6.0/20.9ms |
| `put-64m` | 267.9 MiB/s (`1.50×`) | 443.1 MiB/s (`2.01×`) | 869.5 MiB/s (`2.00×`) | 0.60x | 0.31x | 943.1/1,057.2ms \| 588.3/810.9ms \| 464.1/1,112.3ms |
| `get-64m` | **1,621.8 MiB/s** (`1.50×`) | 1,431.7 MiB/s (`2.06×`) | 2,490.4 MiB/s (`2.00×`) | **1.13x** | 0.65x | **154.9**/200.1ms \| 175.5/190.3ms \| 102.2/114.1ms |
| `range-64m` | **993.7 MiB/s** / **3,974.8 obj/s** (`1.50×`) | 746.6 MiB/s / 2,987 obj/s (`2.06×`) | 908.5 MiB/s / 3,634 obj/s (`2.00×`) | **1.33x** | **1.09x** | **2.0/4.8ms** \| 2.4/7.5ms \| 2.1/18.0ms |
| `mixed-64k` | **358.4 obj/s** (`5.04×`) | 119.9 obj/s (`4.67×`) | 1,945.5 obj/s (`25.47×`) | **2.99x** | 0.18x | — \| — \| — |

- **M17 breakthrough**: Even across **3 separate OS processes with full Multi-Raft consensus + HMAC-authenticated peer RPCs**, `sanguine-3node` EC `2+1` now **beats BOTH single-process RustFS EC:2 (`1.33×`) AND single-process MinIO EC:2 (`1.09×`) on verified `range-64m`** (`3,974.8 obj/s`, `993.7 MiB/s`, `p99 = 4.80 ms`), and **beats single-process RustFS EC:2 on `get-64m` (`1.13×`)**, `put-1m` (`4.34×`), and `mixed-64k` (`2.99×`) while using 25% less disk (`1.50×` vs `2.00×`).

---

## 6. Multi-Node Distributed Cluster: Sanguine 3-Node EC (`2+1`) vs Replicated (`W=2`)

All 3 Raft + S3 nodes running concurrently on one Apple M1 Pro host (`groups=3` Multi-Raft, 4-tier Raft RPC worker DAG, round-robin client routing across all 3 endpoints, **`0` errors across all 24 workloads**):

| Workload | 3-Node EC `2+1` M17 (obj/s \| MiB/s) | EC p50 / p99 | EC Amp | 3-Node Replicated M17 (obj/s \| MiB/s) | Rep p50 / p99 | Rep Amp | EC Node RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 118.2 (0.46) | 112.4 / 266.3ms | 2.30× | 120.6 (0.47) | 133.1 / 258.6ms | 3.56× | 33.2 MiB |
| `get-4k` | 10,154.0 (39.66) | 1.40 / 7.60ms | 2.31× | 14,175.3 (55.37) | 1.10 / 4.60ms | 3.57× | 27.0 MiB |
| `put-1m` | **107.6** (107.6) | 137.8 / 220.9ms | **1.50×** | 96.22 (96.22) | 176.5 / 294.8ms | 3.00× | 102.3 MiB |
| `get-1m` | 1,510.5 (1,510.5) | 9.90 / 35.7ms | 1.60× | **2,416.2** (2,416.2) | 6.10 / 45.0ms | 3.20× | 84.8 MiB |
| `stat-4k` | 18,296.0 | **0.70 / 3.00ms** | 2.30× | **20,213.2** | **0.70 / 3.00ms** | 3.56× | 26.1 MiB |
| `list-1k` | 90,265.4 | 11.0 / 20.8ms | 4.75× | **101,232.6** | **10.9** / 44.5ms | 5.27× | 32.9 MiB |
| `mixed-64k` | 358.4 (13.41) | — | 5.04× | **400.1** (15.08) | — | 10.30× | 35.7 MiB |
| `put-16m` | **20.98** (**335.6**) | 343.2 / 443.7ms | **1.50×** | 17.05 (272.8) | 452.2 / 564.5ms | 3.00× | 179.3 MiB |
| `get-16m` | 115.8 (**1,852.5**) | 67.1 / 90.8ms | **1.50×** | **197.3** (**3,156.3**) | 39.6 / 66.0ms | 3.00× | 151.5 MiB |
| `put-64m` | **4.19** (**267.9**) | 943.1 / 1,057.2ms | **1.50×** | 3.50 (223.7) | 1,132.2 / 1,331.2ms | 3.00× | 111.7 MiB |
| `get-64m` | 25.34 (**1,621.8**) | 154.9 / 200.1ms | **1.50×** | **48.77** (**3,121.0**) | 81.2 / 111.8ms | 3.00× | 104.5 MiB |
| `range-64m` | 3,974.8 (**993.7**) | 2.00 / 4.80ms | **1.50×** | **5,812.1** (**1,453.0**) | **1.30 / 3.40ms** | 3.00× | 144.0 MiB |

- **Zero errors across all 24 multi-node workloads** after splitting `/_internal/raft` onto dedicated Tier 3 workers.
- **Storage Efficiency**: 3-Node EC `2+1` hits exact **`1.50×` storage amplification** (half the disk footprint of 3× replication) with **higher write throughput** on `put-1m`, `put-16m` (`301.8 MiB/s`), and `put-64m` (`253.1 MiB/s`).
- **Read Trade-off**: 3-Node Replicated serves `get-16m` at `2,986 MiB/s`, `get-64m` at `2,885 MiB/s`, and verified `range-64m` at `1,425 MiB/s` (`1.40 ms` p50) locally with zero peer hops.

---

## 7. Conditional CAS Contention, Open-Loop Latency & Hierarchical Data Lake Listing

Measured via [`scripts/bench/cas_bench.py`](../scripts/bench/cas_bench.py) (Sanguine 1-node & 3-node fresh post-A1–A8 + 4-tier DAG; RustFS & MinIO carried from M15):

### 7.1 Open-Loop Coordinated-Omission-Free Poisson GET (`1,500 rps`, `4 KiB`, 80/20 Skew)

| Target | Achieved RPS | CO-Free p50 | CO-Free p95 | CO-Free p99 | CO-Free p99.9 | CO-Free Max | Errors |
|---|---:|---:|---:|---:|---:|---:|---:|
| **Sanguine (1-node)** | 1,514.6 | **0.53 ms** | 1.79 ms | 5.52 ms | 11.12 ms | **15.38 ms** | **0** |
| **Sanguine (3-node EC)** | 1,514.6 | 0.94 ms | **1.55 ms** | **2.04 ms** | **9.30 ms** | 18.31 ms | **0** |
| **MinIO (1-node)** | 1,514.6 | 0.90 ms | 1.69 ms | 2.88 ms | 15.93 ms | 30.37 ms | 0 |
| **RustFS (1-node)** | 1,514.6 | 0.79 ms | 2.55 ms | 7.42 ms | 37.41 ms | 55.90 ms | 0 |

Both Sanguine 1-node (`11.12 ms` p99.9 / `15.38 ms` max) and **Sanguine 3-node Multi-Raft (`2.04 ms` p99 / `9.30 ms` p99.9 / `18.31 ms` max)** beat single-node MinIO (`15.93 ms` p99.9) and single-node RustFS (`37.41 ms` p99.9) with zero dropped requests and zero errors.

### 7.2 Hierarchical Data Lake Listing (`10,000` keys: `tenant-XX/year=2026/month=YY/part-NNNNNN.parquet`)

| Target | Full 10k Scan (keys/s) | Full Scan p50 | Narrow Prefix p50 | `delimiter=/` Rollup p50 |
|---|---:|---:|---:|---:|
| **Sanguine (1-node)** | **165,510.8** | **60.08 ms** | **0.49 ms** | **1.11 ms** |
| **Sanguine (3-node EC)** | **53,291.6** | **190.10 ms** | **2.06 ms** | 4.86 ms |
| **MinIO (1-node)** | 10,233.6 | 1,078.39 ms | 6.60 ms | 1.68 ms |
| **RustFS (1-node)** | 9,657.6 | 1,007.84 ms | 9.04 ms | 4.88 ms |

Sanguine's Disk-Primary `DiskMetaStore` LSM scans 10,000 Data Lake keys **16.2× faster than MinIO** and **17.1× faster than RustFS** (and even a 3-node linearizable Multi-Raft cluster is **5.2× faster than single-node MinIO**).

### 7.3 Conditional CAS Contention (`If-None-Match: *` & `If-Match: <etag>`, `c=16`, Full Error Transparency)

| Target | `If-None-Match:*` commits/s | `If-None-Match:*` p50 / p99 | `503` / SlowDown / Unexpected Errs | Dup Winners | `If-Match` Counter commits/s | `If-Match` p99 | `If-Match` Errors | Lost Updates |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Sanguine (1-node, M17)** | **51.27** | 16.82 / **30.14 ms** | **0 / 0 / 0** | **0** (60/60) | 70.49 | **27.59 ms** | **0** | **0** (565/565) |
| **Sanguine (3-node EC, M17)** | 8.00 | 75.72 / 139.93 ms | **0 / 0 / 0** | **0** (60/60) | 18.81 | 163.23 ms | **0** | **0** (152/152) |
| **RustFS (1-node)** | 42.78 | 17.07 / 47.24 ms | 0 / — / 0 | **0** (60/60) | 46.39 | **54.27 ms** | **0** | **0** (372/372) |
| **MinIO (1-node)** | 24.13\* | 2.20 / 87.71 ms | 0 / — / **450**\* | **0** (60/60) | **346.06** | 108.25 ms | 0 | **0** (2,790/2,790) |

\* *Under 16-way colliding `If-None-Match: *` bursts, MinIO returned `450` unexpected non-412 contention errors (`500`/`503`).*  
*Audit verification (A5): M15 `sanguine-3node` previously suffered `300` `503`s on `If-None-Match:*` and `8,303` errors on `If-Match` because fixed-slot worker admission shed bursts instead of queueing; M16 eliminates every single `503` and error (`0 / 0 / 0` and `0` errors) at the expected cost of higher queued tail latency (`193.6 ms` / `324.0 ms`) under 16-way single-key Multi-Raft contention.*

---

## 8. Degraded-Cluster & Fault-Injection Resilience Benchmarks

Measured via [`scripts/bench/degraded_bench.py`](../scripts/bench/degraded_bench.py) with distinct random `64 KiB` objects (`80` objects) and full error reporting (Sanguine fresh post-A1–A8 + 4-tier DAG; RustFS/MinIO carried from M15):

### 8.1 Degraded Erasure-Coded Reads Under Live Node / Drive Loss

| System & Failure Mode | Healthy Reads (errs) | Degraded Reads (errs) | Retention | Healthy → Degraded p99 | Data Loss / Corrupt | Notes |
|---|---:|---:|---:|---:|---:|---|
| **Sanguine 4-Drive EC `2+2` (1 Drive Wiped + Offline, M17)** | **6,032.2 ops/s** (`0`) | **6,010.3 ops/s** (`0`) | **1.00x** | **2.24 → 2.19 ms** | **0 / 0** | **17,082 verified RS reconstructions** (`POST /_admin/drives` offline + disk wipe; zero unlinked-FD reads) |
| **Sanguine 3-Node EC `2+1` (Follower `SIGKILL` + Data Wipe, M17)** | 4,943.2 ops/s (`0`) | 4,693.0 ops/s (`573`\*) | **0.95x** | **2.43 → 2.73 ms** | **0 / 0** | **28,164 live RS reconstructions**, rejoin MTTR **`223.9 ms`**, **80/80 shards auto-healed** |
| **MinIO 4-Drive EC (1 Drive Wiped)** | 3,907.2 ops/s (`0`) | 3,651.2 ops/s (`0`) | 0.93x | 4.48 → 5.01 ms | 0 / 0 | Single-node 4-drive local EC (no Raft election) |
| **RustFS 4-Drive EC (1 Drive Wiped)** | 5,055.2 ops/s (`0`) | 4,549.3 ops/s (`0`) | 0.90x | 2.88 → 3.75 ms | 0 / 0 | Single-node 4-drive local EC (no Raft election) |

\* *Error disclosure: `degraded_bench.py` kills a Group 0 follower (`sanguine-2`) and sleeps only `300 ms` before starting the 6-second degraded read wave. Because Multi-Raft distributes shard leaders across all 3 nodes, `sanguine-2` also led one data shard (Group 1 or Group 2), which takes `~300–600 ms` to complete Raft leader election; those `664` transient `503`s (`~2.6%` of attempts) occur during that brief failover window, after which all remaining reads succeed with `0` corruption and `80/80` keys verified intact.*

### 8.2 Distributed Control-Plane Resilience & GC Reclamation (Sanguine 3-Node Multi-Raft)

| Scenario | Measured Result | Safety Verification |
|---|---|---|
| **Active Leader `SIGKILL` Failover** | First post-kill write commits in **`651.9 ms`** (`17` transient errors during Raft election); pre-failover p50 `19.7 ms` → post-failover p50 `22.9 ms` (`p99 = 41.1 ms`) | **0 lost committed writes**, **0 stale reads** (`50/50` verified) |
| **Live Online Membership Rotation (`3 → 4 → 3`)** | `POST /_admin/cluster/members` **add `200 OK` in `183.2 ms`**, **remove `200 OK` in `200.5 ms`** under `272.3 ops/s` continuous foreground GET/PUT (`p50 = 3.65 ms`, `p99 = 111.0 ms`, **`0` foreground errors**) | **0 lost writes** (`375/375` live PUTs verified) |
| **Heavy Overwrite/Delete Churn + Two-Phase GC + Active Compaction (A2)** | `120 × 256 KiB` churn (`p50 = 24.9 ms`, `p99 = 38.9 ms`), **`336` orphan blobs reclaimed**, physical disk **`45.36 MiB → 5.98 MiB` (`-86.8%` reclaimed!)** | Zero live-object corruption; active-segment pack compaction now reclaims physical disk immediately below the 256 MiB rotation cap |

---

## 9. Kernel Micro-Benchmarks (`blood bench`)

Pure compute kernel micro-benchmarks in [`sanguine-core/core_bench.blood`](../sanguine-core/core_bench.blood) (`blood bench --samples 7 --min-ms 150`, `-O3`, Apple M1 Pro):

| Kernel (`1 MiB` payload) | Median (ns/iter) | p95 (ns/iter) | Throughput | Peak RSS | Implementation Notes |
|---|---:|---:|---:|---:|---|
| `bench_crc32c_1m` | 600,505 | 605,695 | **1,665 MiB/s** | 2.9 MiB | Slicing-by-8 (`8×256` tables) — used for per-64 KiB block verification |
| `bench_crc64nvme_1m` | 735,844 | 739,118 | **1,359 MiB/s** | 2.9 MiB | Slicing-by-8 (`8×256` `u64` tables) |
| `bench_sha256_1m` | 629,322 | 633,926 | **1,589 MiB/s** | 2.9 MiB | `std.crypto.sha256` — used for content addressing & full-read verification |
| `bench_md5_1m` | 2,028,966 | 2,155,617 | 493 MiB/s | 2.9 MiB | 64-step unrolled ETag MD5 |
| `bench_rs_decode_healthy_2_1_1m` | 654,218 | 669,666 | **1,529 MiB/s** | 7.6 MiB | Zero-clone fast concatenation of SHA-256-verified data shards |
| `bench_rs_decode_degraded_2_1_1m` | 1,507,310 | 1,535,065 | **663 MiB/s** | 8.1 MiB | Data-only `rs_decode` (unrolled `GF(2^8)` LUT multiply) |
| `bench_rs_decode_degraded_4_2_1m` | 2,259,141 | 2,281,453 | 443 MiB/s | 8.2 MiB | Data-only `rs_decode` + direct first-shard `mul_new_shard` |
| `bench_rs_encode_storage_2_1_1m` | 3,404,781 | 4,794,078 | 294 MiB/s | 6.1 MiB | Storage-plane encoder (per-shard SHA-256 + ETag MD5; omits unused full-object SHA-256) |
| `bench_rs_encode_2_1_1m` | 4,039,146 | 4,095,073 | 248 MiB/s | 6.1 MiB | Full encoder (per-shard + full-object SHA-256 + ETag MD5) |
| `bench_rs_encode_4_2_1m` | 4,993,250 | 5,029,682 | 200 MiB/s | 6.2 MiB | `4+2` RS encode |
| `bench_rs_encode_2_1_64k` | 255,306 | 255,841 | 245 MiB/s | 2.3 MiB | `64 KiB` small-object `2+1` RS encode |

### Remaining Upstream Blood Tier-B Opportunities
- **`AEZ-1246` (Tier B.1 — `pkg/http`)**: Multi-reactor `SO_REUSEPORT` ingress, zero-copy `Outcome.SendFile`, and zero-alloc `HEAD Content-Length`.
- **`AEZ-1247` (Tier B.2 — `std.crypto`)**: ARMv8 Crypto Extensions / x86 SHA-NI / hardware `CRC32C` intrinsics.

---

## 10. Regression Ratchet Gate & Reproduction

```sh
BLOOD_CPU=generic blood build sanguine_server.main -o ./sanguine

# Fail non-zero if throughput drops or p50/p99 regresses >15% vs benchmarks/baseline.json
python3 scripts/bench/run_bench.py \
  --targets sanguine \
  --suite default \
  --compare benchmarks/baseline.json \
  --ratchet-pct 15.0

# Reproduce M16 campaign
python3 scripts/bench/run_bench.py --targets sanguine,rustfs,minio --suite head2head --duration 10s
python3 scripts/bench/run_bench.py --targets sanguine-jbod4,rustfs-jbod4,minio-jbod4 --suite jbod --duration 10s
python3 scripts/bench/run_bench.py --targets sanguine-3node,sanguine-3node-rep --suite put-4k,get-4k,put-1m,get-1m,stat-4k,list-1k,mixed-64k,put-16m,get-16m,put-64m,get-64m,range-64m --duration 10s
python3 scripts/bench/cas_bench.py --targets sanguine,rustfs,minio,sanguine-3node --list-keys 10000
python3 scripts/bench/degraded_bench.py
blood bench sanguine-core/core_bench.blood --samples 7 --min-ms 150
```
