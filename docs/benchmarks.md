# Sanguine S3 Benchmark Suite & Head-to-Head Comparison (vs RustFS & MinIO)

This document presents the **M16** reproducible S3 benchmark campaign following our adversarial audit & hardening pass (**A1–A8**, Disk-Primary `DiskMetaStore` + bounded O(1) LRU, full SHA-256 / per-64 KiB CRC32C read verification, active-segment pack compaction, and the 4-tier deadlock-free Raft RPC worker DAG), comparing **Sanguine**, **RustFS**, and **MinIO** across single-node, 4-drive JBOD, apples-to-apples erasure-coded topologies, 3-node Multi-Raft clusters, conditional CAS contention, open-loop tail latency, and live fault injection.

All raw M16 measurements are archived in [`benchmarks/m16_results.json`](../benchmarks/m16_results.json) (prior M15 archive preserved in [`benchmarks/m15_results.json`](../benchmarks/m15_results.json)) and can be reproduced with [`scripts/bench/`](../scripts/bench/README.md).

---

## 1. Methodology, Fairness Disclosures & Audit Impact (M15 → M16)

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
4. **Redundancy Asymmetry Disclosure (`jbod4` vs Erasure-Coded)**:
   - In Section 4 (`jbod4`), `sanguine-jbod4` stripes **1× uncoded blobs (`1.0×` storage amp, 0 parity)** across 4 local `DATA_DIRS`, whereas `rustfs-jbod4` and `minio-jbod4` run **4-drive Reed-Solomon `EC:2` (`~2.0×` storage amp, 2-drive parity)**. That table is **not** redundancy-equivalent; Section 5 presents an **apples-to-apples Erasure-Coded comparison** (`sanguine-3node` EC `2+1` vs `rustfs-jbod4` `EC:2` vs `minio-jbod4` `EC:2`).
5. **Honest M15 → M16 Impact of Removing Shortcuts (Audit A1–A8 + 4-Tier DAG)**:
   - **Read integrity cost (A1 + A8)**: Replacing unverified `pread` Range reads with per-64 KiB CRC32C verification, replacing `xxh64` full-read checks with full SHA-256, and moving metadata from full-RAM `S3State` to Disk-Primary `DiskMetaStore` reduced single-node `get-4k` (`32.1k → 24.4k obj/s`) and `stat-4k` (`38.3k → 25.8k obj/s`), while `range-64m` (`7,345.5 obj/s`, `1,836.4 MiB/s`) and `get-1m/16m/64m` (`3,061 / 3,612 / 3,436 MiB/s`) **remain #1 vs both RustFS and MinIO**.
   - **CAS contention 503 storm eliminated (A5 + 4-tier DAG)**: `sanguine-3node` dropped from **`300` `503`s** (`If-None-Match:*`) and **`8,303` errors** (`If-Match` counter) in M15 to **`0` `503`s (`slowdown=0`) and `0` errors** in M16.
   - **Physical GC space reclamation fixed (A2)**: `sanguine_gc_churn` went from **`45.37 → 45.41 MiB` (`0%` reclaimed)** in M15 to **`45.36 → 5.98 MiB` (`-86.8%` physical disk reclaimed)** in M16 via active-segment rotate+compact.
   - **Bounded metadata memory (A8)**: On a standalone 10,000-object RSS probe (`870436a`), Sanguine measured `7.77 MiB` at boot, `45.89 MiB` after 10k PUTs, `47.31 MiB` after listing, and **`20.20 MiB` on cold restart** (`547 ms` recovery) — a **6.4× cold-restart RSS reduction** vs M15's `128.8 MiB`.
   - **4-tier Raft RPC worker DAG**: Eliminated a multi-node circular deadlock where `/_internal/shard/{gid}/cmd` saturated internal workers and starved `/_internal/raft` (`AppendEntriesResp`), lifting `sanguine-3node` `put-1m` (`c=16`) from `0.53 obj/s` (`9` errs) to **`97.96 MiB/s` (`0` errs)**.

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

| Workload | Sanguine (obj/s \| MiB/s) | RustFS (obj/s \| MiB/s) | MinIO (obj/s \| MiB/s) | S / RustFS | S / MinIO | p50 / p99 (S \| R \| M) | Peak RSS (S / R / M) |
|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 690.4 (2.70) | 105.1 (0.41) | 2,223.9 (8.69) | **6.57x** | 0.31x\* | 21.7/38.1ms \| 149.8/189.3ms \| 6.3/18.6ms | **51.5** / 160.1 / 475.4 MiB |
| `get-4k` | 24,364.8 (95.18) | **32,900.8** (128.5) | 12,612.7 (49.27) | 0.74x | **1.93x** | 0.5/**1.7ms** \| 0.4/1.8ms \| 1.1/18.0ms | **15.9** / 179.0 / 533.9 MiB |
| `put-64k` | 492.7 (30.79) | 100.3 (6.27) | 2,277.8 (142.4) | **4.91x** | 0.22x\* | 25.6/84.2ms \| 171.6/229.2ms \| 9.1/43.9ms | **57.4** / 168.7 / 573.2 MiB |
| `get-64k` | 19,625.2 (1,226.6) | **22,521.7** (1,407.6) | 11,809.9 (738.1) | 0.87x | **1.66x** | **0.7/3.2ms** \| 0.7/4.6ms \| 1.1/7.5ms | **22.9** / 215.2 / 569.7 MiB |
| `put-1m` | 287.4 (287.4) | 81.93 (81.93) | 709.9 (709.9) | **3.51x** | 0.40x\* | 51.8/103.3ms \| 192.9/231.2ms \| 16.7/64.4ms | **200.2** / 215.4 / 586.8 MiB |
| `get-1m` | **3,061.0** (3,061.0) | 2,764.0 (2,764.0) | 2,478.1 (2,478.1) | **1.11x** | **1.24x** | **5.0/13.0ms** \| 5.9/13.5ms \| 5.8/19.8ms | **138.9** / 262.7 / 928.4 MiB |
| `stat-4k` | 25,791.5 | **36,835.2** | 17,987.1 | 0.70x | **1.43x** | 0.6/**1.4ms** \| 0.4/1.6ms \| 0.8/4.6ms | **15.7** / 170.7 / 491.3 MiB |
| `list-1k` | **313,846.8** | 28,639.1 | 15,878.2 | **10.96x** | **19.77x** | **3.5/6.4ms** \| 34.6/53.2ms \| 61.4/139.8ms | **21.0** / 177.7 / 921.4 MiB |
| `list-10k` | **392,088.3** | 24,456.5 | 14,851.1 | **16.03x** | **26.40x** | **23.3/41.7ms** \| 427.1/1,013.8ms \| 669.1/1,370.0ms | **126.4** / 249.9 / 543.7 MiB |
| `mixed-64k` | 1,542.8 (57.76) | 369.3 (13.85) | 6,438.6 (241.4) | **4.18x** | 0.24x\* | **0.4**/4.9ms \| 0.6/1.9ms \| 3.5/34.6ms | **34.8** / 213.2 / 575.9 MiB |
| `mixed-realistic` | 1,781.4 (244.8) | 491.1 (59.10) | 5,234.3 (712.7) | **3.63x** | 0.34x\* | — \| — \| — | **97.7** / 358.6 / 707.7 MiB |
| `put-16m` | 35.83 (573.2) | 41.63 (666.0) | 104.2 (1,667.5) | 0.86x | 0.34x\* | 203.3/249.9ms \| 186.1/297.0ms \| 68.1/141.4ms | **214.0** / 403.0 / 529.9 MiB |
| `get-16m` | **225.8** (3,612.0) | 186.4 (2,982.8) | 168.6 (2,697.3) | **1.21x** | **1.34x** | **34.7**/53.7ms \| 43.3/52.7ms \| 46.1/53.1ms | **190.7** / 574.5 / 535.2 MiB |
| `put-64m` | 11.98 (766.5) | 17.62 (1,127.8) | 21.14 (1,352.9) | 0.68x | 0.57x\* | 394.3/470.9ms \| 220.8/278.9ms \| 179.9/315.5ms | **178.1** / 237.4 / 478.3 MiB |
| `get-64m` | **53.69** (3,436.4) | 50.63 (3,240.3) | 40.91 (2,618.1) | **1.06x** | **1.31x** | **72.6/81.3ms** \| 77.7/106.1ms \| 95.5/108.2ms | **171.5** / 273.4 / 472.5 MiB |
| `range-64m` | **7,345.5** (1,836.4) | 5,813.3 (1,453.3) | 5,135.0 (1,283.7) | **1.26x** | **1.43x** | **0.9**/3.1ms \| 1.3/2.8ms \| 3.9/9.3ms | 273.8 / **252.8** / 662.1 MiB |
| `multipart-64m` | 85.97 (687.7) | 38.40 (307.2) | 178.2 (1,425.6) | **2.24x** | 0.48x\* | 79.5/137.4ms \| 115.3/142.8ms \| 36.1/153.7ms | **174.4** / 237.5 / 535.1 MiB |
| `versioned-64k` | 1,465.8 (55.07) | 252.3 (9.42) | 5,037.2 (188.9) | **5.81x** | 0.29x\* | 0.8/**35.2ms** \| 1.0/208.7ms \| 0.7/45.6ms | **32.6** / 215.7 / 499.4 MiB |
| `checksum-crc32c-1m` | 325.2 (325.2) | `ERR (13771)`† | 997.4 (997.4) | **Pass vs Fail** | 0.33x\* | 50.0/113.1ms \| ERR \| 18.5/39.7ms | 194.6 / **189.3** / 593.7 MiB |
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

## 4. 4-Drive Local JBOD (`sanguine-jbod4` vs `rustfs-jbod4` vs `minio-jbod4`)

> **Redundancy Asymmetry Warning**: `sanguine-jbod4` stripes **1× uncoded blobs (`1.0×` storage amp, 0 parity)** across 4 local `DATA_DIRS`, whereas `rustfs-jbod4` and `minio-jbod4` run **4-drive local Reed-Solomon `EC:2` (`~2.0×` storage amp, 2-drive parity)**. Do **not** treat this table as an apples-to-apples erasure-coding comparison; see **Section 5** for erasure-coded parity.

| Workload | Sanguine JBOD4 `1×` (MiB/s \| amp) | RustFS JBOD4 `EC:2` (MiB/s \| amp) | MinIO JBOD4 `EC:2` (MiB/s \| amp) | p50 / p99 (S \| R \| M) | Peak RSS (S / R / M) |
|---|---:|---:|---:|---:|---:|
| `put-1m` | 188.2 (`1.00×`) | 24.81 (`2.13×`) | 340.7 (`2.00×`) | 83.5/138.1ms \| 610.1/723.5ms \| 38.5/143.2ms | **163.2** / 229.4 / 711.2 MiB |
| `get-1m` | **3,363.5** (`1.07×`) | 2,496.2 (`2.35×`) | 2,276.8 (`2.14×`) | **4.3/13.2ms** \| 6.1/19.3ms \| 6.0/20.9ms | **144.1** / 345.6 / 957.8 MiB |
| `put-64m` | **989.5** (`1.00×`) | 443.1 (`2.01×`) | 869.5 (`2.00×`) | **240.9/314.6ms** \| 588.3/810.9ms \| 464.1/1,112.3ms | **256.1** / 415.5 / 528.6 MiB |
| `get-64m` | **3,468.6** (`1.00×`) | 1,431.7 (`2.06×`) | 2,490.4 (`2.00×`) | **71.0/93.1ms** \| 175.5/190.3ms \| 102.2/114.1ms | **186.5** / 374.6 / 543.7 MiB |
| `range-64m` | **2,245.2** / 8,981 obj/s (`1.00×`) | 746.6 / 2,987 obj/s (`2.06×`) | 908.5 / 3,634 obj/s (`2.00×`) | **0.9/2.1ms** \| 2.4/7.5ms \| 2.1/18.0ms | **295.0** / 388.8 / 735.1 MiB |
| `mixed-64k` | 1,329.1 obj/s (`9.20×`) | 119.9 obj/s (`4.67×`) | 1,945.5 obj/s (`25.47×`) | — \| — \| — | **31.0** / 261.2 / 633.6 MiB |

*(Note: `rustfs-jbod4` and `minio-jbod4` baselines are carried from `benchmarks/m15_results.json`; `sanguine-jbod4` is freshly measured post-A1–A8 with full SHA-256 + per-64 KiB CRC32C verification.)*

---

## 5. Apples-to-Apples Erasure-Coded Comparison (`sanguine-3node` EC `2+1` vs `rustfs-jbod4` `EC:2` vs `minio-jbod4` `EC:2`)

Comparing **erasure-coded** configurations side by side. Note the remaining structural trade-off: `sanguine-3node` runs **3 separate OS processes with full Multi-Raft consensus + inter-node loopback TCP** (`2+1` RS EC, **`1.50×`** storage amp, tolerates 1 node loss), whereas `rustfs-jbod4` and `minio-jbod4` run **1 single process on 4 local directories without Raft** (`EC:2`, **`2.00×`** storage amp, tolerates 2 drive losses):

| Workload | Sanguine 3-Node `EC 2+1` (`1.5×` amp, Raft) | RustFS 4-Drive `EC:2` (`2.0×` amp, 1 proc) | MinIO 4-Drive `EC:2` (`2.0×` amp, 1 proc) | S3N / R4 | S3N / M4 | p50 / p99 (S3N \| R4 \| M4) |
|---|---:|---:|---:|---:|---:|---:|
| `put-1m` | **97.96 MiB/s** (`1.50×`) | 24.81 MiB/s (`2.13×`) | 340.7 MiB/s (`2.00×`) | **3.95x** | 0.29x | 160.9/246.9ms \| 610.1/723.5ms \| 38.5/143.2ms |
| `get-1m` | 1,491.1 MiB/s (`1.60×`) | 2,496.2 MiB/s (`2.35×`) | 2,276.8 MiB/s (`2.14×`) | 0.60x | 0.65x | 9.3/36.5ms \| 6.1/19.3ms \| 6.0/20.9ms |
| `put-64m` | 253.1 MiB/s (`1.50×`) | 443.1 MiB/s (`2.01×`) | 869.5 MiB/s (`2.00×`) | 0.57x | 0.29x | 974.2/1,028.8ms \| 588.3/810.9ms \| 464.1/1,112.3ms |
| `get-64m` | 1,103.1 MiB/s (`1.50×`) | 1,431.7 MiB/s (`2.06×`) | 2,490.4 MiB/s (`2.00×`) | 0.77x | 0.44x | 227.8/284.9ms \| 175.5/190.3ms \| 102.2/114.1ms |
| `range-64m` | 130.9 MiB/s / 523.5 obj/s (`1.50×`) | 746.6 MiB/s / 2,987 obj/s (`2.06×`) | 908.5 MiB/s / 3,634 obj/s (`2.00×`) | 0.18x | 0.14x | 14.1/38.2ms \| 2.4/7.5ms \| 2.1/18.0ms |
| `mixed-64k` | **338.4 obj/s** (`4.88×`) | 119.9 obj/s (`4.67×`) | 1,945.5 obj/s (`25.47×`) | **2.82x** | 0.17x | — \| — \| — |

- **Where Sanguine 3-Node EC wins**: **`3.95×` faster than RustFS EC** on durable `put-1m` and **`2.82×` faster** on `mixed-64k`, with **`25%` lower storage amplification** (`1.50×` vs `2.00×`) while providing full 3-node Multi-Raft linearizable consensus.
- **Where single-process local EC wins**: On `get-64m` (`1.10 GiB/s` vs `1.43–2.49 GiB/s`) and `range-64m` (`523.5 obj/s` vs `2,987–3,634 obj/s`), `sanguine-3node` pays multi-process TCP shard fetches + full 4 MiB EC chunk reconstruction per 256 KiB Range read (a clear future optimization: sub-chunk EC range striping).

---

## 6. Multi-Node Distributed Cluster: Sanguine 3-Node EC (`2+1`) vs Replicated (`W=2`)

All 3 Raft + S3 nodes running concurrently on one Apple M1 Pro host (`groups=3` Multi-Raft, 4-tier Raft RPC worker DAG, round-robin client routing across all 3 endpoints, **`0` errors across all 24 workloads**):

| Workload | 3-Node EC `2+1` (obj/s \| MiB/s) | EC p50 / p99 | EC Amp | 3-Node Replicated (obj/s \| MiB/s) | Rep p50 / p99 | Rep Amp | EC Node RSS |
|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | 99.75 (0.39) | 134.9 / 273.3ms | 2.32× | 101.8 (0.40) | 138.0 / 269.1ms | 3.58× | 31.5 MiB |
| `get-4k` | 9,665.1 (37.75) | 1.50 / 5.70ms | 2.32× | 13,937.5 (54.44) | 1.90 / 6.20ms | 3.58× | 26.6 MiB |
| `put-1m` | **97.96** (97.96) | 160.9 / 246.9ms | **1.50×** | 90.33 (90.33) | 164.0 / 257.6ms | 3.00× | 125.6 MiB |
| `get-1m` | 1,491.1 (1,491.1) | 9.30 / 36.5ms | 1.60× | **2,258.6** (2,258.6) | 5.90 / 38.9ms | 3.20× | 85.5 MiB |
| `stat-4k` | **20,982.4** | **0.70 / 4.40ms** | 2.32× | 20,232.3 | 0.70 / 3.10ms | 3.58× | 26.1 MiB |
| `list-1k` | 84,458.7 | 10.8 / 22.2ms | 4.79× | **101,785.5** | **10.0 / 18.1ms** | 5.32× | 33.0 MiB |
| `mixed-64k` | 338.4 (12.68) | — | 4.88× | **375.5** (14.09) | — | 9.94× | 34.5 MiB |
| `put-16m` | **18.86** (**301.8**) | 427.8 / 513.9ms | **1.50×** | 15.19 (243.1) | 529.4 / 614.4ms | 3.00× | 201.4 MiB |
| `get-16m` | 89.66 (1,434.6) | 76.8 / 138.7ms | **1.50×** | **186.7** (**2,986.4**) | 43.1 / 55.5ms | 3.00× | 180.6 MiB |
| `put-64m` | **3.95** (**253.1**) | 974.2 / 1,028.8ms | **1.50×** | 3.10 (198.3) | 1,311.6 / 1,393.1ms | 3.00× | 120.1 MiB |
| `get-64m` | 17.24 (1,103.1) | 227.8 / 284.9ms | **1.50×** | **45.08** (**2,885.2**) | 87.9 / 119.2ms | 3.00× | 114.7 MiB |
| `range-64m` | 523.5 (130.9) | 14.1 / 38.2ms | **1.50×** | **5,698.9** (**1,424.7**) | **1.40 / 4.10ms** | 3.00× | 178.8 MiB |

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
| **Sanguine (1-node)** | **42.81** | 19.83 / **38.95 ms** | **0 / 0 / 0** | **0** (60/60) | 55.96 | 79.96 ms | **0** | **0** (451/451) |
| **Sanguine (3-node EC)** | 7.12 | 88.51 / 193.64 ms | **0 / 0 / 0** | **0** (60/60) | 8.40 | 324.03 ms | **0** | **0** (100/100) |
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
| **Sanguine 3-Node EC `2+1` (Follower `SIGKILL` + Data Wipe)** | 4,610.5 ops/s (`0`) | 4,117.3 ops/s (**`664`**\*) | **0.89x** | **2.87 → 3.69 ms** | **0 / 0** | **24,709 live RS reconstructions**, rejoin MTTR **`212.6 ms`**, **80/80 shards auto-healed**, healing reads `4,578.2 ops/s` (`4` errs) |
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
