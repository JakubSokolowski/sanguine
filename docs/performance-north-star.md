# Sanguine S3 Performance North Star

This document establishes the **first-principles OS and hardware performance ceiling** for Sanguine across key S3 operations, subject to Sanguine's **zero-shortcut consistency, durability, integrity, and bounded-RAM invariants**.

It serves two purposes:
1. **Physics & OS Roofline**: Quantify how fast an S3 object store can run given underlying CPU, RAM, NVMe storage, filesystem sync semantics, kernel networking, and Raft consensus physics — instantiated on the **measured reference host** (Apple M1 Pro / macOS 27.0 / APFS NVMe / `lo0`, reproducible via [`scripts/bench/hw_ceiling_probe.c`](../scripts/bench/hw_ceiling_probe.c)) and via a **parameterized production Linux roofline** (enterprise PLP NVMe + 25/100 GbE).
2. **Engineering North Star**: Compare Sanguine's current M17 baseline ([`docs/benchmarks.md`](benchmarks.md)) against both **media-only bounds** and **topology-specific sync/network service bounds**, separate **verified bottlenecks** from **hypotheses requiring profiling**, and specify the **exact safety, concurrency, and crash-recovery protocols** required before any roadmap optimization lands.

---

## 1. Non-Negotiable Consistency & Safety Contract

Every ceiling and target in this document holds **under Sanguine's full production safety contract** (`AGENTS.md`). Shortcuts that weaken these guarantees are explicitly excluded:

| Guarantee | Concrete Requirement | Current Structural Caveats & Excluded Shortcuts |
|---|---|---|
| **Linearizable Metadata** | Every read (`GET`, `HEAD`, `LIST`) observes all prior committed writes via Raft `ReadIndex` or a bounded monotonic quorum lease (`LEADER_LEASE_NS = 100 ms <= election_timeout_min / 3 = 100 ms`). Today `LIST` bypasses the atomic fast path (`raft_handle.blood`) and runs on the Raft actor. Every write commits through Raft consensus. | Excluded: stale follower reads, unlocked metadata mutation, or multi-scan `LIST` without an immutable snapshot. |
| **Power-Loss Crash Durability** | Every acknowledged write (`PUT`, `UploadPart`, `CompleteMultipart`, `DELETE`, CAS) survives sudden power loss via `SyncMode.Stable` before `200 OK`: `F_FULLFSYNC` on macOS APFS, `fsync` + parent dir sync on Linux (`std.os.SyncMode.Ordered` maps to `F_BARRIERFSYNC` on macOS and `fdatasync` on Linux in Blood `0.0.19`). | Excluded: plain `fsync` / `F_BARRIERFSYNC` alone on macOS APFS for committed data; async/deferred write acknowledgement. |
| **End-to-End Bit-Rot Verification** | Every `PUT` computes content-addressing SHA-256, S3 ETag MD5, and per-64 KiB CRC32C block checksums. Every full `GET` verifies full SHA-256 (or per-shard SHA-256 in EC). Every partial `Range GET` verifies every covering 64 KiB CRC32C block before returning a byte. | Excluded: unverified kernel `sendfile()` directly from disk bypassing SHA-256/CRC32C; `xxh64`-only read verification. |
| **Authentication** | Every authenticated S3 request verifies AWS SigV4 (header, presigned query, or presigned POST) with cached daily signing key (`HMAC-SHA256`), alongside anonymous policy evaluation and HMAC-authenticated internal forwarding. | Excluded: disabling SigV4 or skipping canonical-request / header verification. |
| **Bounded Metadata & Streaming RAM** | Metadata is disk-primary (`sanguine.store.Meta` / `pkg/kv`) with a bounded LRU (`4,096` keys / `256` uploads). Multi-GB uploads and downloads stream in chunk units (`4 MiB` default, `16 MiB` max in `config.blood`), retaining chunk references and write pins proportional to chunk count. | **Known M17 gaps to close** (tracked in §6): (1) snapshot compaction every 4,096 entries exports `sanguine.store.Meta` into one in-memory snapshot buffer; (2) `PackIndex` RAM grows linearly with live blob count and startup re-hashes all pack segments. Excluded: full `S3State` in RAM or inlining multi-KiB blobs into `sanguine.store.Meta` `o/` rows. |
| **Fail-Closed Fault Isolation** | Drive `EIO`/`ENOSPC` immediately marks the drive offline and fails closed (or degrades to RS reconstruction in EC). | Excluded: swallowing sync/write errors or serving unlinked-FD reads on wiped/reopened drives. |

---

## 2. First-Principles Analytical Roofline Model

For an S3 operation of payload size $S$ bytes at client concurrency $C$, achievable throughput $T$ is bounded by the tightest resource across five physical planes:

$$T_{\text{ideal}} = \min\!\Big(T_{\text{net}},\; T_{\text{sync}},\; T_{\text{disk\_io}},\; T_{\text{cpu}},\; T_{\text{raft}}\Big)$$

### 2.1 Storage Sync Barrier Plane ($T_{\text{sync}}$)

Flushing a write batch of $B$ bytes to non-volatile media obeys an affine latency law:

$$t_{\text{sync}}(B) = t_{\text{flush}} + \frac{B}{\text{BW}_{\text{nvme\_w}}}$$

- **Fixed barrier cost $t_{\text{flush}}$**:
  - **Apple APFS NVMe (`F_FULLFSYNC`)**: 3-run median $t_{\text{flush}} = 4.17\text{ ms}$ (range `3.96–4.23 ms`, `p50 = 4.01 ms`, median `240 sync/s` at 4 KiB). Empirical 2-file and 4-file tests plateau at `242–267` aggregate sync/s (`121` and `67` sync/s per file), showing that concurrent `F_FULLFSYNC` streams contend on a single physical NVMe / APFS flush pipeline.
  - **Enterprise Linux NVMe with PLP (`fdatasync` / `fsync`)**: Bare media flush is ~40–100 µs per independent drive, *plus* filesystem journaling, inode metadata (`fsync` vs `fdatasync`), directory sync, and queue-depth tail latency. On pinned Blood `0.0.19`, `SyncMode.Stable` calls `fsync` and `SyncMode.Ordered` calls `fdatasync` (used by `sanguine.store.Meta`).
- **Multi-stage writes (per-stage demand + Little's Law)**:
  Let a write execute $K$ durable stages $i \in \{1, \dots, K\}$ with per-stage batch size $N_i \le C$ and per-stage batch bytes $B_i$ (e.g., stage 1 = `PackStore` data bytes $B_{\text{data}} = N_1 \cdot S \cdot A_w$, stage 2 = `Raft WAL` metadata bytes $B_{\text{wal}} = N_2 \cdot S_{\text{meta}}$, stage 3 = `sanguine.store.Meta` ordered WAL).
  1. **Shared-device service bound** (single SSD serving all stages):
     $$T_{\text{sync, dev}} \le \left(\sum_{i=1}^{K} \frac{t_{\text{sync}}(B_i)}{N_i}\right)^{-1}$$
     In the large-batch limit ($B_{\text{data}} \gg t_{\text{flush}} \cdot \text{BW}_{\text{nvme\_w}}$ and $S_{\text{meta}} \ll S$), $t_{\text{sync}}(B_{\text{data}}) / N_1 \to S \cdot A_w / \text{BW}_{\text{nvme\_w}}$ while metadata sync demand vanishes relative to payload transfer, so byte throughput converges to the **media-only bound** $\text{BW}_{\text{nvme\_w}} / A_w$.
  2. **Closed-loop Little's Law bound**:
     $$T_{\text{sync, closed}} = \frac{C}{\mathbb{E}[L_{\text{end-to-end}}]}$$
     where $\mathbb{E}[L]$ includes queueing + serial sync stages.
- **Exact small-PUT (`put-4k`, $C=16$, median $t_{\text{flush}} = 4.17\text{ ms}$, best `3.96 ms`, ordered barrier median $t_{\text{ord}} = 0.757\text{ ms}$) math**:
  - **Stable-flush-only bounds**: Idealized 1-sync ($N_1=16$): `16 / 4.17 ms = 3,837 obj/s` (up to `4,040` at `3.96 ms`). Idealized 2-sync ($N_1=N_2=16$): `16 / (2 × 4.17 ms) = 1,918 obj/s` (up to `2,020`) — an exact **$2\times$** ratio, not $4\times$.
  - **Complete service estimates (including ordered `F_BARRIERFSYNC` stages)**:
    - Current 2-sync (`PackStore` + `Raft WAL`) + 1 ordered `sanguine.store.Meta` barrier: `16 / (4.17 + 4.17 + 0.757 ms) ≈ 1,759 obj/s`.
    - P2 1-sync (`Raft WAL` 64 KiB batch `4.29 ms` or 4 KiB `4.17 ms`) + 2 ordered barriers (`PackStore` materialization + `sanguine.store.Meta` KV): `16 / (4.29 + 2 × 0.757 ms) ≈ 2,757 obj/s` (up to `~2,815 obj/s` at `4.17 ms`, or `~3,100–3,200` only under best-case low-barrier latency).
  - **Observed split-batch scheduling**: When a closed-loop pool of $C=16$ workers splits across two active pipeline stages ($N_1 \approx N_2 \approx 8$) without deliberate linger, realized throughput drops to `≈ 8 / (2 × 4.17 + 0.757 ms) ≈ 880–959 obj/s` (matching M17's measured `931 obj/s`). That additional ~2× loss is **scheduling/batch-split overhead**, not a physical 4× law — and a 1-sync design *also* requires batch coalescing to avoid split batches.
- **Fresh vs. Loaded / Post-Write NVMe Amortization Knee**:
  - Fitted against 3-run median fresh/idle write (`~3,677 MiB/s` 1 GiB seq write; `2,368 MiB/s` `[1,819–2,566]` on 1.5 GiB of 32 MiB `F_FULLFSYNC`s; $t_{\text{flush}} = 4.17\text{ ms}$), the fresh burst knee is $B^*_{\text{fresh}} \approx 15.3\text{ MiB}$ (or `9.9 MiB` at `2,368 MiB/s`).
  - Under loaded / post-write conditions (likely SLC write-cache exhaustion, `1,072–1,428 MiB/s` across 4 post-write runs; `1,505 MiB/s` in an earlier loaded run), the sustained knee is $B^*_{\text{loaded}} = 4.17\text{ ms} \times (1,072\text{–}1,428\text{ MiB/s}) = \mathbf{4.47\text{–}5.95\text{ MiB}}$ (up to `6.28 MiB` at `1,505 MiB/s`). Note that 1.5 GiB is a short-horizon test, not multi-minute filled-SSD steady state.

### 2.2 Storage Read Plane ($T_{\text{disk\_io}}$)

- **Hot OS Page-Cache Reads** (working set $\le$ 32 GiB RAM, true for all current `warp` suites of `1.6–512 MiB`):
  - Single-thread `pread` copies from kernel page cache at 3-run median `15,098 MiB/s` (**14.74 GiB/s**) for 4 MiB reads and `1.45M ops/s` (`0.69 µs/op`) for 4 KiB reads.
- **Cold NVMe Reads** (working set $\gg$ RAM, uncached `F_NOCACHE` / `O_DIRECT`):
  - Sequential reads scale to $N_{\text{drives}} \cdot \text{BW}_{\text{nvme\_r}}$ (median `4,407 MiB/s` = **4.30 GiB/s** 1T seq; `3,330–3,433 MiB/s` = **3.25–3.35 GiB/s** random 256 KiB on 1× Apple SSD).
  - **Framing & alignment amplification**: Raw aligned 4K/256K NVMe IOPS *overestimate* real S3 cold-read ceilings:
    - Packed records carry a 73-byte header + variable length, so a 4 KiB blob frequently spans **2 physical 4 KiB SSD pages**.
    - An unaligned random 256 KiB Range GET typically spans **5 × 64 KiB CRC32C verification blocks = 320 KiB** of data I/O, *plus* a separate `pread` for the trailing CRC32C table (`read_packed_blob_range_with_handle`), plus chunk/EC shard boundary crossings and cold `sanguine.store.Meta` SSTable misses.
    - At `3,330 MiB/s` cold random-256K NVMe bandwidth (8T), `320 KiB` per Range GET gives at most `3,330 MiB/s / 320 KiB ≈ 10,656 req/s` *before* CRC-table I/O and metadata misses.

### 2.3 Network & Loopback Kernel Plane ($T_{\text{net}}$)

For 3 balanced nodes sharing one full-duplex link of usable bandwidth $\text{BW}_{\text{link}}$ per direction (ingress and egress):
- **Single-node**: $1.0\times$ ingress on PUT, $1.0\times$ egress on GET.
- **3-Node EC `2+1` on 3 separate hosts** (uniform client routing, each chunk has 2 data shards of $0.5\times$ + 1 parity shard of $0.5\times$):
  - **PUT ingress**: Each logical byte arrives $1.0\times$ from client + $2 \times 0.5\times = 1.0\times$ as remote peer shards $= \mathbf{2.0\times}$ cluster ingress $\implies$ cluster ceiling $\le \frac{3 \cdot \text{BW}_{\text{link}}}{2.0} = \mathbf{1.5 \cdot \text{BW}_{\text{link}}}$ (before Raft metadata, leader forwarding of buffered PUTs, and HTTP overhead).
  - **GET & Random Range egress — Current Fixed Placement (`place_ec_stripe` in `blob_replication.blood`)**: Shard `i` is always placed on sorted node `i` (`node 0` & `node 1` hold data shards; `node 2` holds parity and serves zero healthy data reads). Under uniform client routing, each data owner sends $\frac{1}{3}T$ directly to clients and $\frac{1}{3}T$ to peer coordinators $= \frac{2}{3}T$ per data owner $\implies$ each data owner's single NIC caps cluster GET/Range at $\mathbf{1.5 \cdot \text{BW}_{\text{link}}}$!
  - **GET & Random Range egress — Balanced Rotating Placement (roadmap item)**: Rotating shard ownership by chunk digest balances data reads across all 3 nodes: $1.0\times$ client egress + $\frac{2}{3}\times$ peer egress $= \frac{5}{3}\times$ cluster egress $\implies$ cluster ceiling rises to $\frac{3 \cdot \text{BW}_{\text{link}}}{5/3} = \mathbf{1.8 \cdot \text{BW}_{\text{link}}}$ (and up to $2.0 \cdot \text{BW}_{\text{link}}$ with data-owner-aware routing).
- **3-Node EC `2+1` co-located on 1 host (`lo0`)**: All client + peer traffic shares one host loopback stack (`~2.0–2.5×` wire amplification on PUT, `~1.5–1.67×` on GET).
- **Small-request TCP PPS**: On macOS XNU `lo0`, observed 2-process zero-work TCP ping-pong median is `68.2k req/s` (`c=16`). On Linux with `SO_REUSEPORT` + multi-queue NICs + `epoll`/`io_uring`, per-core stacks scale substantially higher (empirically verified per host rather than assumed strictly linear).

### 2.4 CPU Integrity, Erasure & Protocol Plane ($T_{\text{cpu}}$)

Every logical byte ingested on `PUT` incurs:
- **ETag MD5**: Inherently serial per single-PUT object (3-run median `615 MiB/s` CommonCrypto 1T; Blood unrolled MD5 `493 MiB/s` in M17 / `~639 MiB/s` idle — parallel across parts in Multipart PUT or across concurrent streams $C$).
- **Content-addressing SHA-256**: Parallelizable across chunks/shards (3-run median `2,291 MiB/s` HW 1T; Blood `1,589–2,051 MiB/s` 1T).
- **Per-64 KiB CRC32C**: Parallelizable across 64 KiB blocks (3-run median `7,948 MiB/s` ARMv8 HW 1T; Blood SW slice-8 `1,665 MiB/s` 1T in M17; `std.hash.crc32c` since PR #32: `~3,760 MiB/s`, see §8).
- **Reed-Solomon `GF(2^8)` parity** (EC modes): Parallelizable across stripes/chunks.
- **Optional client checksums / signed payload SHA-256**: Add one pass (`CRC32C` / `SHA-256`) when requested.

**Verified M17 CPU Findings in Source**:
1. **Single-stream serial CPU ceiling (`put-64m` at `c=4`)**: Using M17 `blood bench` kernel times (`MD5 2.03 ms/MiB + SHA-256 0.63 ms/MiB + CRC32C 0.60 ms/MiB + xxh64 ~0.15 ms/MiB + copies ~0.15 ms/MiB ≈ 3.56 ms/MiB`), one worker thread running all stages serially caps at `~281 MiB/s` (`~1,124 MiB/s` across 4 streams; scaling proportionally to `~350 MiB/s/stream` = `~1,400 MiB/s` when idle/unthrottled) *before* disk sync stalls. PR #32's faster CRC32C lowers that sum; §8.3 lists the current kernel times. Offloading chunk SHA-256 + pack-frame encoding to helper cores lifts per-stream ingest toward the serial MD5 floor (`~490–615 MiB/s` $\implies$ `~1,960–2,460 MiB/s` at `c=4`).
2. **Duplicate hashing on EC AND 3-Node Replicated streaming PUTs (verified waste!)**:
   - In M17's `sanguine-server/stream_s3.blood`, streaming computed whole-stream MD5 *and* per-chunk SHA-256 (`chunk_sha`), then `store_single_chunk_durable` dropped `precomputed_digest` before calling `store_payload_durable` (fixed, see §8):
     - In **EC mode**, `rs_encode_for_storage` (`sanguine-core/erasure.blood`) computes a **second** unused per-chunk MD5 + per-shard SHA-256 (discarding both the per-chunk MD5 and the chunk SHA-256!).
     - In **3-Node Replicated mode**, `store_payload_durable` recomputes **both** the chunk SHA-256 and an unused per-chunk MD5!
   - Both paths waste **`~2.66 ms/MiB`** (M17 load) of serial CPU on every streaming chunk!

### 2.5 Consensus & Contention Plane ($T_{\text{raft}}$)

- **Leader WAL + Follower Replication Serialization (M17 bottleneck)**: In M17's `sanguine-server/raft_engine.blood`, a 3-node leader persisted and `F_FULLFSYNC`s its own `wal.bin` *before* dispatching `AppendEntries` to followers, turning 3-node writes into **3 serial sync rounds** (data quorum $\to$ leader WAL $\to$ follower WAL).
- **Multi-Raft Flush Accounting on Shared Disk**: With `groups=3` on a 3-node cluster co-located on 1 host SSD, up to **9 Raft WAL files + 3 PackStore writers** contend on the same APFS flush queue:
  - On `put-4k` (`c=16`, 2-sync): splitting 16 ops across 3 groups (`~5.3` ops/group/batch) with 3 pack + 9 WAL flushes gives a stable-only bound of **`~320–360 obj/s`** and a complete service bound (adding 9 group-replica ordered KV barriers at `0.757 ms`) of **`~281 obj/s`** (theoretical 1-sync `~450 obj/s`, deferred because P2 excludes EC).
  - On `put-1m` (`c=16`, `1.5×` amp = 24 MiB data): 9 WAL flushes (`4.17 ms` median) + 3 pack flushes (`9.00–11.06 ms` loaded / `7.25 ms` fresh for 8 MiB/node) + 9 group-replica ordered `sanguine.store.Meta` KV barriers (`0.757 ms`, one per group per node at `raft_engine.blood`, ordered durability at `sanguine-store/meta_store.blood`) on 1 SSD gives a complete service bound of **`206–224 MiB/s`** loaded (`226–248 MiB/s` stable-only) and **`~242 MiB/s`** fresh (`270 [261–285] MiB/s` stable-only) — far below the media-only bound `BW_w / 1.5`!
- **CAS Benchmarks**: In `scripts/bench/cas_bench.py`, `If-None-Match:*` races 16 writers on a fresh key per round and verifies the winner with a `GET`; `If-Match` executes `GET` + conditional `PUT` + conflict retries. Neither is a pure reciprocal of single-WAL-sync latency.

---

## 3. Measured Reference Host Hardware & OS Envelope

Measured on **Apple M1 Pro** (8P+2E cores, 32 GiB unified RAM, **APPLE SSD AP0512R** 512 GB NVMe APFS, macOS Darwin 27.0.0 `arm64`, `Apple clang 21.0.0 -O3 -Wall -Wextra -march=armv8.2-a+crc+crypto`). Every row below is reproduced by [`scripts/bench/hw_ceiling_probe.c`](../scripts/bench/hw_ceiling_probe.c): **3 consecutive fresh/idle runs** (reporting **median [min–max]**) plus **4 loaded / post-write runs** (host load ~5) for §3.2 large-batch writes.

> **Portability note**: `hw_ceiling_probe.c` uses fail-closed syscall error checking and `mkdtemp` isolation; cold NVMe uses `F_NOCACHE` on macOS and checked `O_DIRECT` (4 KiB aligned) on Linux. Hardware CRC32C and verified NEON `GF(2^8)` benchmarks compile on ARM64 only; x86-64 builds report memory, OpenSSL SHA-256/MD5/SigV4, NVMe, sync curves, and loopback TCP.

### 3.1 Raw Hardware & Kernel Primitives (3-Run Median [Min–Max])

| Subsystem | Primitive | Measured 3-Run Median [Min–Max] | Sanguine M17 (`blood bench`)* | Ratio (HW / Blood) |
|---|---|---:|---:|---:|
| **Unified RAM** | `memcpy` 1T / 4T / 8T | **39.2** `[36.9–41.5]` / **58.9** `[54.6–63.1]` / **66.8 GiB/s** `[65.4–67.8]` (`133.6` R+W) | — | — |
| **CPU SHA-256** | CommonCrypto ARMv8 HW (1T / 8T) | **2,291** `[2,193–2,295]` / **15,745 MiB/s** `[15,369–16,795]` | `1,589` (M17) / `~2,051 MiB/s` (idle) | `~1.12×` |
| **CPU MD5** | CommonCrypto MD5 (1T / 8T) | **615** `[611–615]` / **4,498 MiB/s** `[4,375–4,587]` | `493` (M17) / `~639 MiB/s` (idle) | `~0.96×` (parity) |
| **CPU CRC32C** | ARMv8 `__crc32cd` HW (1T / 8T) | **7,948** `[7,921–7,988]` / **58,052 MiB/s** `[56,732–59,577]` | `1,665` (M17 slice-8 SW) / `~3,760 MiB/s` (`std.hash.crc32c`, since PR #32) | **`~3.7–4.8×`** (M17) / **`~2.1×`** (now) |
| **CPU RS `GF(2^8)`** | Verified NEON `vqtbl1q` mul-xor (1T / 8T) | **22,961** `[21,937–23,522]` / **168,110 MiB/s** `[153,345–174,159]` | `663` degraded `2+1` / `294` `2+1` enc (M17)† | `~30×` pure GF; **`1.14×` max** 1T encode† |
| **CPU SigV4** | Cached-key SHA-256 + HMAC (1T / 8T) | **1.84M** `[1.84–1.84M]` (`0.54 µs`) / **13.42M ops/s** `[12.95–13.60M]` | — | — |
| **Hot Page Cache** | `pread` 4 MiB / 4 KiB (1T) | **15,098 MiB/s** `[14,936–15,770]` (`14.74 GiB/s`) / **1.45M ops/s** `[1.39–1.48M]` (`0.69 µs`) | — | — |
| **Cold NVMe Seq** | `F_NOCACHE` 1 GiB Read / Write+`FULLFSYNC` | **4,407** `[4,297–4,425]` (`4.30 GiB/s`) / **3,677 MiB/s** `[3,665–4,148]` (`3.59 GiB/s` SLC) | — | — |
| **Cold NVMe Rand** | `F_NOCACHE` 4K (1T → 16T) | **15.2k** → **154.4k IOPS** `[152.2k–156.6k]` (`603 MiB/s`) | — | — |
| **Cold NVMe Rand** | `F_NOCACHE` 256K (1T → 4T / 8T / 16T) | **5.76k** → **13.7k** (`3,433`) / **13.3k** (`3,330`) / **13.1k** (`3,269 MiB/s`) | — | — |
| **Short-Horizon Sust. Write** | 1.5 GiB (`48 × 32 MiB` `F_FULLFSYNC`) | **1,072–1,428 MiB/s** *(loaded / post-write, 4 runs, load ~5)* / **2,368 MiB/s** `[1,819–2,566]` *(fresh/idle, 3 runs)* | — | — |

*\*Host thermal/load headroom shifts both C and Blood compute rates proportionally (~28% faster idle vs loaded); compare ratios at matched thermal state.*  
*†`bench_rs_encode_storage_2_1_1m` (`294 MiB/s` M17) includes serial MD5 (`493 MiB/s`) + 3× per-shard SHA-256 (`1,589 MiB/s` over `1.5×` bytes) + scalar `GF(2^8)` parity. Even with infinitely fast NEON RS math, 1T `2+1` storage encode caps at `1 / (1/493 + 1.5/1589) = 336 MiB/s` (`1.14×` over `294 MiB/s`). SIMD GF(2^8) delivers its main win on pure GF kernels and degraded RS reconstruction; streaming EC PUTs gain far more from eliminating duplicate chunk MD5/SHA (P0.2) and parallelizing per-shard SHA-256.*

### 3.2 APFS `F_FULLFSYNC` Curve & Multi-File Contention (Fresh/Idle vs. Loaded / Post-Write)

> **SSD Write-Cache State Disclosure**: On this ~80%-full 512 GB TLC Apple SSD (`AP0512R`), small flushes (`4 KiB–1 MiB`) remain stable across runs, whereas large batches (`8–32 MiB` and `1.5 GiB`) vary strongly with cumulative write load (likely SLC write-cache exhaustion) and host load. Both regimes are reported below (**Fresh/Idle**: 3 runs; **Loaded / Post-Write**: 4 consecutive runs after heavy cumulative writes at host load ~5), and §4 working targets are anchored conservatively to the **loaded / post-write** regime.

| Write Batch Size | Fresh/Idle (3-Run Median [Range]) | Loaded / Post-Write (4-Run Range) | Mean / p50 Latency (Fresh → Loaded) | Notes |
|---:|---:|---:|---:|---|
| `4 KiB` | `240.0` `[236.2–252.2] sync/s` (`0.94 MiB/s`) | `~230–255 sync/s` | `4.17 / 4.01 ms` | Fixed APFS/NVMe flush floor |
| `64 KiB` | `233.4` `[232.6–250.6] sync/s` (`14.6 MiB/s`) | `~225–250 sync/s` | `4.29 / 4.01 ms` | Flush-latency bound |
| `256 KiB` | `232.3` `[222.3–267.5] sync/s` (`58.1 MiB/s`) | `~220–260 sync/s` | `4.30 / 4.05 ms` | Flush-latency bound |
| `1 MiB` | `200.1` `[194.1–216.3] sync/s` (`200.1 MiB/s`) | `~190–215 sync/s` | `5.00 / 4.99 ms` | Flushing 1 MiB/sync wastes >80% of NVMe BW |
| `4 MiB` | `147.0` `[135.1–188.7] sync/s` (`588 [540–755] MiB/s`) | `~500–620 MiB/s` | `6.80 / 6.63 ms` | Below amortization knee |
| `8 MiB` | `137.9` `[128.9–147.1] sync/s` (`1,103 [1,031–1,177] MiB/s`) | **723–889 MiB/s** (`90–111 sync/s`) | `7.25 ms` → **9.00–11.06 ms** | Write-rate drop under sustained load (likely SLC exhaustion) |
| `16 MiB` | `112.1` `[108.7–121.0] sync/s` (`1,794 [1,739–1,936] MiB/s`) | **936–1,053 MiB/s** (`58.5–65.8 sync/s`) | `8.92 ms` → **15.19–17.10 ms** | Loaded regime sets conservative `put-1m` ceiling |
| `32 MiB` (10×) | `77.7` `[72.5–82.7] sync/s` (**2,486** `[2,320–2,645] MiB/s`) | **1,340–1,632 MiB/s** (`41.9–51.0 sync/s`) | `12.87 ms` → **19.61–23.88 ms** | Clear separation between fresh burst and loaded sustained |
| `1.5 GiB` (`48×32M`) | **2,368** `[1,819–2,566] MiB/s` (`13.51 ms/32M`) | **1,072–1,428 MiB/s** *(earlier loaded: `1,505`)* | `13.51 ms` → **22.4–29.9 ms** | Conservative loaded sustained anchor: `1,072–1,428 MiB/s` |
| *2 files conc. (`64 KiB`)* | *`241.6` `[218–251]` agg (`120.8`/file)* | — | — | Shared APFS/NVMe flush queue |
| *4 files conc. (`64K` / `1M`)* | *`266.6` `[257–279]` / `217.7` `[208–255]` agg* | — | — | 4 JBOD dirs on 1 SSD share 1 flush pipeline |
| *Ref: `F_BARRIERFSYNC` (`4K` / `1M`)* | *`1,321` `[1,265–1,385]` / `2,059` `[1,642–2,190]`* | — | *`0.757 / 0.461 ms` (4K); `0.486 / 0.486 ms` (1M)* | Ordering barrier only (`sanguine.store.Meta` WAL) |

### 3.3 macOS `lo0` 2-Process Zero-Work TCP Reference (3-Run Median [Min–Max])

Measured between two separate OS processes over `127.0.0.1` (`TCP_NODELAY`, persistent keep-alive). These are *observed zero-work C reference envelopes* (not hard physical laws).

| Pattern (Matching `warp`) | Concurrency | Observed Zero-Work `lo0` (req/s) | Observed Zero-Work `lo0` (MiB/s) | Mean RTT (`C / req/s`) |
|---|---:|---:|---:|---:|
| `BULK_1c_512M` (1-way stream) | `c=1` | — | **4,169** `[4,159–4,541] MiB/s` (`4.07 GiB/s`) | — |
| `HEAD` (`220B / 220B`) | `c=16` | **68,199** `[66,987–68,237] req/s` | `14.3 MiB/s` | `234.6 µs` |
| `GET 4 KiB` (`220B / 4.3 KiB`) | `c=16` | **67,220** `[66,226–67,564] req/s` | `276.7 MiB/s` | `238.0 µs` |
| `GET 64 KiB` (`220B / 64.2 KiB`) | `c=16` | **38,167** `[37,709–38,452] req/s` | **2,393** `[2,365–2,411] MiB/s` | `419.2 µs` |
| `LIST` 100 keys (`220B / 25 KiB`) | `c=8` | **54,888** `[54,299–55,417] pg/s` | `1,320 MiB/s` | `145.8 µs` |
| `RANGE 256 KiB` (`220B / 256.2 KiB`) | `c=8` | **13,157** `[12,895–13,256] req/s` | **3,292** `[3,226–3,317] MiB/s` | `608.0 µs` |
| `GET 1 MiB` (`220B / 1 MiB`) | `c=16` | **3,474** `[3,473–3,560] req/s` | **3,474** `[3,474–3,561] MiB/s` | `4.61 ms` |
| `GET 16 MiB` (`220B / 16 MiB`) | `c=8` | **227.2** `[225.6–229.1] req/s` | **3,635** `[3,609–3,665] MiB/s` | `35.21 ms` |
| `GET 64 MiB` (`220B / 64 MiB`) | `c=4` | **53.7** `[53.5–54.8] req/s` | **3,435** `[3,426–3,505] MiB/s` | `74.53 ms` |
| `PUT 1 MiB` wire (`1 MiB / 220B`) | `c=16` | **3,436** `[3,382–3,575] req/s` | **3,437** `[3,382–3,576] MiB/s` | `4.66 ms` |
| `PUT 64 MiB` wire (`64 MiB / 220B`) | `c=4` | **50.7** `[49.4–51.3] req/s` | **3,244** `[3,159–3,283] MiB/s` | `78.92 ms` |

---

## 4. Operation-by-Operation Performance North Star (Reference Host)

> **Honest M14.1 → M17 Small-Read Provenance Note**: In `benchmarks/baseline.json` (M14.1), Sanguine hit `40,035 obj/s` (`stat-4k`), `36,217 obj/s` (`get-4k`), and `475,955 obj/s` (`list-1k`) — *with* `head_placeholder_bytes`, 3× SigV4 header maps, and `sigv4_key_cache` mutex already present. The drop to M17 (`26.3k` / `24.7k` / `339k`) coincided with adding the streaming keep-alive reactor (`stream_server.blood`), disk-primary `sanguine.store.Meta`, and full SHA-256 packed read verification. P4/P5 therefore require **profiling first** before assuming which factor dominates; all targets below are **working engineering hypotheses** to validate empirically.

### 4.1 Single-Node S3 (`F_FULLFSYNC`, Full SHA-256 + Per-64 KiB CRC32C, `sanguine.store.Meta`, SigV4)

*(Write ceilings explicitly separate **loaded / post-write** (`1,072–1,428 MiB/s`) from **fresh/idle** (`1,819–2,566 MiB/s`, median `2,368`), and **complete service bounds** [including ordered `F_BARRIERFSYNC` `0.757 ms`] from **stable-only / media-only bounds**. Working targets are anchored to the conservative **loaded / post-write** regime.)*

| Operation (`warp` / `cas_bench`) | M17 Measured | Latency p50/p99 (M17 → Target) | Peak RSS (M17 → Budget) | Working Target (Blood 0.0.19) | Reference Ceiling (Service / Media) | M17 % of Ceiling | Primary Verified / Hypothesized Bottlenecks |
|---|---:|---:|---:|---:|---:|---:|---|
| **`stat-4k`** (`c=16`) | `26,341 obj/s` | `0.6/1.5 → 0.35/1.0 ms` | `16 → <=25 MiB` | **42,000–52,000 obj/s** | `~68,200 obj/s` (`lo0` ref) | **39%** | Profile first: reactor keep-alive bounce + double head copy; `head_placeholder_bytes` (also clamps `>64 MiB`!); 3× SigV4 header maps; `meta_engine` mutex |
| **`get-4k`** (hot, `c=16`) | `24,680 obj/s` | `0.6/1.7 → 0.35/1.2 ms` | `16 → <=30 MiB` | **38,000–48,000 obj/s** | `~67,200 obj/s` (`lo0` ref) | **37%** | Profile first: reactor bounce + SigV4 + `PackIndex`/`Drives` locks + full SHA-256 + `Vec` copy |
| **`get-4k`** *(cold NVMe, `c=16`)* | *(unmeasured)* | *(target `<2 ms` p99)* | `<=40 MiB` | **30,000–45,000 obj/s** | `~55k–67k obj/s` (2-page pack span + cold KV vs `lo0`) | — | Cold unaligned 2-page pack reads + cold `sanguine.store.Meta` misses + `lo0` |
| **`get-64k`** (hot, `c=16`) | `19,329 obj/s` (`1,208 MiB/s`) | `0.7/2.8 → 0.5/1.8 ms` | `22 → <=45 MiB` | **26,000–32,000 obj/s** (`1,625–2,000 MiB/s`) | `~38,200 obj/s` (`2,393 MiB/s`, `lo0` ref) | **51%** | Reactor bounce + SigV4 + `PackIndex` lock + per-GET buffer copy |
| **`range-64m`** (`256K`, hot, `c=8`) | `7,599 obj/s` (`1,900 MiB/s`) | `1.0/2.7 → 0.7/1.8 ms` | `183 → <=200 MiB` | **9,600–11,200 obj/s** (`2,400–2,800 MiB/s`) | `~13,160 obj/s` (`3,292 MiB/s`, `lo0` ref) | **58%** | 2× `pread` syscalls + `aligned.slice()` 256 KiB copy + reactor bounce + SW CRC32C |
| **`range-64m`** *(cold NVMe, `c=8`)* | *(unmeasured)* | *(target `<3.5 ms` p99)* | `<=220 MiB` | **7,500–9,500 obj/s** (`1,875–2,375 MiB/s`) | `<=10,656 obj/s` (`3,330 MiB/s ÷ 320 KiB` 5-block span before CRC/KV) | — | Cold 320 KiB + CRC-table NVMe I/O + cold KV misses |
| **`get-1m`** (hot, `c=16`) | **3,014 MiB/s** | `4.9/21.3 → <=4.8/15 ms` | `94 → <=120 MiB` | **3,100–3,400 MiB/s** | `~3,474 MiB/s` (`lo0` ref; cold seq NVMe `4,407`) | **87%** | Near observed `lo0` envelope |
| **`get-16m`** (hot, `c=8`) | **3,143 MiB/s** | `40.6/55.1 → <=38/48 ms` | `146 → <=180 MiB` | **3,300–3,600 MiB/s** | `~3,635 MiB/s` (`lo0` ref; M16 peak `3,612`) | **86%** | Near observed `lo0` envelope |
| **`get-64m`** (hot, `c=4`) | **3,287 MiB/s** | `77.5/91.8 → <=74/88 ms` | `84 → <=140 MiB` | **3,350–3,500 MiB/s** | `~3,435–3,505 MiB/s` (`lo0` ref; 1c bulk `4,169`) | **94–96%** | Near observed `lo0` envelope |
| **`list-1k`** (`100/pg`, `c=8`, 8 prefixes = 2 pg/scan)* | `338,586 obj/s` (`~5.42k pg/s`)* | `2.7/6.4 → <=1.5/4.0 ms` | `21 → <=40 MiB` | **600,000–900,000 obj/s** | `1,200,000–1,800,000 obj/s` *(CPU/LSM+XML est.; `lo0` 54.9k pg/s × 62.5 = `3.43M` wire)* | **18.8–28.2%** | Single Raft actor + full `ObjectVersionStack` decode + `Vec<MetaKvEntry>` clones |
| **`list-10k`** (`1000/pg`, `c=8`) | `407,857 obj/s` | `23.2/41.1 → <=12/25 ms` | `121 → <=140 MiB` | **700,000–1,100,000 obj/s** | `1,500,000–2,200,000 obj/s` *(CPU/LSM+XML est.)* | **18.5–27.2%** | Same full-value decode + KV clone + XML churn |
| **`put-4k`** (`c=16`, `F_FULLFSYNC`) | `931 obj/s` (`3.6 MiB/s`) | `18.1/44.3 → <=10/25 ms` | `66 → <=96 MiB` | **1,300–1,600** *(2-sync)* / **2,000–2,750** *(P2 1-sync; best-case `~3,100`)* | **1,759** *(2-sync svc; `1,918` stable-only)* / **2,757–2,815** *(P2 svc; `3,837` stable-only)* | **53%** (2-sync svc) / **33–34%** (P2 svc) | 2 serial `F_FULLFSYNC` stages + ordered KV + split `c/2` batches (Raft already drains up to 64 via `propose_batch` at `raft_engine.blood`, but lacks deliberate linger) |
| **`put-64k`** (`c=16`, `F_FULLFSYNC`) | `737 obj/s` (`46.1 MiB/s`) | `20.7/53.9 → <=14/35 ms` | `60 → <=96 MiB` | **1,050–1,400** *(2-sync)* | **1,612** *(2-sync svc w/ 1M `5.00 ms` + WAL + ord; `1,745` stable-only)* / **2,456** *(1-sync svc; `3,200` stable-only)* | **46%** (2-sync svc) / **30%** (1-sync svc) | Same 2-sync serialization + 1 MiB batch flush (`5.00 ms`) + redundant body copy (P2 inline capped `<=16 KiB` for bounded RAM) |
| **`put-1m`** (`c=16`, `F_FULLFSYNC`) | `366 MiB/s` | `42.3/82.6 → <=22/50 ms` | `119 → <=160 MiB` | **650–780 MiB/s** *(loaded; up to `~1,100` fresh)* | **725–795 MiB/s** *(loaded complete svc w/ 16M + WAL + ord; `752–826` stable-only)* / **1,155 MiB/s** *(fresh complete; `1,220` stable-only)* | **46–50%** (loaded svc) | Small `PackWriter` batches (verify w/ histogram!) + `PackWriter`/WAL flush contention + double 1 MiB copy |
| **`put-16m`** (`c=8`, `F_FULLFSYNC`) | `790 MiB/s` | `162/205 → <=115/165 ms` | `191 → <=240 MiB` | **950–1,350 MiB/s** *(loaded; up to `~1,700` fresh)* | **1,072–1,428 MiB/s** *(loaded media)* / `1,819–2,566` *(fresh, med `2,368`)* | **55–74%** (loaded) | Serial chunk hashing + `PackWriter`/WAL flush contention + 4-deep queue stalls |
| **`put-64m`** (`c=4`, `F_FULLFSYNC`) | `786 MiB/s` | `317/362 → <=215/280 ms` | `139 → <=220 MiB` | **950–1,300 MiB/s** *(loaded; up to `~1,650` fresh)* | **1,072–1,428 MiB/s** *(loaded)* / `1,819–2,566` *(fresh; 4×MD5 = `1,972–2,460`)* | **55–73%** (loaded) | Serial MD5+SHA+CRC+xxh64+copy on 1 worker (`~281–350 MiB/s` × 4) + flush contention |
| **`multipart-64m`** (`8×8M`, `c=2×4`) | `692 MiB/s` | `76.9/114 → <=55/90 ms` | `163 → <=220 MiB` | **900–1,250 MiB/s** *(loaded; up to `~1,600` fresh)* | **1,000–1,380 MiB/s** *(loaded minus per-part WAL)* / `1,750–2,450` *(fresh)* | **50–69%** (loaded) | Same `PackWriter`/WAL flush contention + per-part Raft WAL sync + serial chunk hashing |
| **`checksum-crc32c-1m`** (`c=16`) | `331 MiB/s` | `45.8/105 → <=25/55 ms` | `118 → <=160 MiB` | **600–760 MiB/s** *(loaded; up to `~1,050` fresh)* | **700–780 MiB/s** *(loaded complete svc + SW CRC32C)* / `1,100` *(fresh)* | **42–47%** (loaded) | Same as `put-1m` + extra SW CRC32C pass (`1,665 MiB/s/core`) |
| **`mixed-64k`** / **`versioned-64k`** | `1,864` / `2,380 obj/s` | — | `35–36 → <=64 MiB` | **3,000–4,500 obj/s** | **5,000–7,000 obj/s** *(write-fraction `F_FULLFSYNC` bound)* | **27–48%** | 15–25% write fraction throttles closed-loop workers behind 2-sync `F_FULLFSYNC` |
| **`delete-4k`** (`batch=50`, `c=8`) | `<1s` (`1,600` objs, 0 err) | sub-sec | `23 → <=40 MiB` | **>10,000 del/s** *(steady-state)* | **12,000 del/s** (`50/batch × 240` Raft WAL sync/s) | — | Metadata-only Raft WAL batch + background GC/active-pack compaction |
| **`DeleteObject` (single)** / **`CreateMultipart` / `AbortMultipart` / `CompleteMultipart` / `CopyObject`** | *(metadata-only)* | `~5–9 ms` p50 | — | **240–1,800 ops/s** *(batched)* | **240** (`c=1`) – **3,837 ops/s** (`c=16`, 1 Raft WAL `F_FULLFSYNC`, zero blob copy) | — | Single Raft WAL `F_FULLFSYNC` (same-shard `CopyObject` reuses digests) |
| **`cas` (`If-Match` / `If-None-Match:*`)** | `70.5` / `51.3 commits/s` | `p99 27.6 / 30.1 ms` | — | **100–130** *(2-sync)* / **140–200** *(1-sync)* | **220–240 commits/s** *(1-sync upper bound; excludes GET+conflict RTT)* | **29–32%** / **21–23%** | 2 serial `F_FULLFSYNC`s + GET verify + 16-way conflict overhead in `cas_bench.py` |

*\*Warp v1.8.2 spreads 1,000 keys over 8 prefixes (125 keys/prefix, `max-keys=100` = 2 HTTP pages per full prefix scan), so `338,586 keys/s` corresponds to `~5,417 HTTP pages/s`.*

### 4.2 Erasure Coding & Multi-Node Topologies (Reference Host — 1× Apple SSD + Shared `lo0`)

> **Topology Disclosure**: Both `sanguine-jbod4-ec` (`2+2`, `2.0×` amp) and `sanguine-3node` (`2+1`, `1.5×` amp, `groups=3`) run on the **single Apple SSD AP0512R** and **single `lo0`**. Ceilings below explicitly separate **topology-specific sync-demand service bounds** (accounting for all concurrent `PackWriter` + Multi-Raft WAL flushes on 1 SSD) from **media-only bounds** (`BW_w / A_w`).

| Topology & Operation | M17 Measured | Latency p50/p99 (M17 → Target) | Peak RSS (M17 → Budget) | Working Target (1-Host M1 Pro) | Service Bound / Media-Only Bound | M17 % of Service | Binding Resource & Primary Bottleneck |
|---|---:|---:|---:|---:|---:|---:|---|
| **`jbod4-ec` `2+2` `put-1m`** (`2.0×`, `c=16`) | `169.5 MiB/s` | *(target `<=45/95 ms`)* | `219 → <=260 MiB` | **280–390 MiB/s** *(loaded; up to `~450` fresh)* | **326–391 MiB/s** *(loaded complete svc w/ 4×8M + WAL + ord; `331–398` stable-only)* / **472** *(fresh complete; `482` stable-only)* / `536–1,283` media | **43–52%** (loaded svc) | 4× 8 MiB max pack flushes + WAL + ord on 1 APFS SSD + shard clones |
| **`jbod4-ec` `2+2` `put-64m`** (`2.0×`, `c=4`) | `257.2 MiB/s` | *(target `<=460/620 ms`)* | `157 → <=240 MiB` | **450–650 MiB/s** *(loaded; up to `~750` fresh)* | **536–714 MiB/s** *(loaded media `÷ 2.0`)* / `910–1,283` *(fresh/idle)* | **36–48%** (loaded) | **No async EC chunk pipelining** + **duplicate chunk MD5 & SHA** (`~2.7 ms/MiB`) + 4 `PackWriter`s on 1 SSD |
| **`jbod4-ec` `2+2` `get-64m`** (hot, `c=4`) | **2,869 MiB/s** | *(target `<=80/100 ms`)* | `177 → <=200 MiB` | **3,100–3,400 MiB/s** | **~3,435–3,505 MiB/s** (`lo0` ref) | **82–84%** | `lo0` + `Drives`/`PackIndex` mutexes |
| **`jbod4-ec` `2+2` `range-64m`** (hot, `c=8`) | **1,711 MiB/s** (`6,846/s`) | *(target `<=0.9/2.2 ms`)* | `249 → <=260 MiB` | **2,200–2,600 MiB/s** | **~3,292 MiB/s** (`13.2k/s`, `lo0` ref) | **52%** | `lo0` + 2× `pread` + slice copy + `Drives` lock |
| **`jbod4-ec` degraded read** (1 drive wiped) | **6,010 ops/s** (`1.00×` ret.) | `p99 2.19 → <=1.8 ms` | `<=120 MiB` | **7,500–9,500 ops/s** | **~11k–16k ops/s** (64K degraded RS + `lo0`) | **38–55%** | Scalar GF(2^8) RS reconstruction (`663 MiB/s` 1T) |
| **`3N EC 2+1` `put-4k`** (`c=16`, `groups=3`) | `118 obj/s` | `112/266 → <=65/150 ms` | `33 → <=64 MiB/node` | **180–280 obj/s** *(parallel leader append)* | **~281 obj/s** *(complete svc w/ 9 ord; `320–360` stable-only)* / *(theoretical 1-sync `~450`, deferred)* | **42%** (complete svc) | 9 WAL + 3 pack + 9 ordered KV barriers on 1 SSD + **serial leader WAL sync before `AppendEntries`** |
| **`3N EC 2+1` `put-1m`** (`1.5×`, `c=16`, `groups=3`) | `107.6 MiB/s` | `138/221 → <=75/155 ms` | `102 → <=140 MiB/node` | **160–215 MiB/s** *(loaded; up to `~235` fresh)* | **206–224 MiB/s** *(loaded complete svc w/ 9 WAL + 3×8M + 9 ord; `226–248` stable-only)* / **~242** *(fresh complete; `270 [261–285]` stable-only)* | **48–52%** (loaded svc) | 9 WAL + 3 pack + 9 ordered KV barriers on 1 SSD + serial leader WAL sync + duplicate hashing |
| **`3N EC 2+1` `put-64m`** (`1.5×`, `c=4`) | `267.9 MiB/s` | `943/1057 → <=420/560 ms` | `112 → <=180 MiB/node` | **500–750 MiB/s** *(loaded; up to `~850` fresh)* | **715–952 MiB/s** *(loaded `÷ 1.5`)* / `1,213–1,300` *(fresh/idle / `lo0÷2.5`)* | **28–37%** (loaded) | **No async EC chunk pipelining** + **duplicate chunk MD5 & SHA** + 1 SSD flush contention |
| **`3N EC 2+1` `get-4k` / `stat-4k` / `list-1k`** | `10.2k` / `18.3k` / `90.3k` | `1.4/7.6` \| `0.7/3.0` \| `11/21 → <=1/4` \| `0.5/2` \| `6/14 ms` | `26–33 → <=50 MiB/node` | **16k / 28k / 160k** | **~28k / 40k / 300k** (shared 3-proc `lo0` + peer hop) | **30–46%** | Reactor bounce + 3× SigV4 + cross-shard `GetShardAppliedIndex` + peer HTTP framing |
| **`3N EC 2+1` `get-64m`** (hot, `c=4`) | `1,622 MiB/s` | `155/200 → <=125/165 ms` | `105 → <=140 MiB/node` | **1,850–2,100 MiB/s** | **~2,060–2,350 MiB/s** (`lo0` ÷ `1.5–1.67×`) | **69–79%** | Shared `lo0` wire amp (`1.5–1.67×`) + fixed-owner shard imbalance |
| **`3N EC 2+1` `range-64m`** (hot, `c=8`) | `994 MiB/s` (`3,975/s`) | `2.0/4.8 → <=1.4/3.5 ms` | `144 → <=180 MiB/node` | **1,350–1,650 MiB/s** | **~1,975–2,200 MiB/s** (`lo0` ÷ `1.5–1.67×`) | **45–50%** | Shared `lo0` wire amp + peer HMAC + 2× `pread` + slice copy |
| **`3N EC 2+1` `cas`** (`If-Match` / `If-None-Match`) | `18.8` / `8.0 commits/s` | `p99 163 / 140 → <=95 / 85 ms` | `<=50 MiB/node` | **32–55 / 14–25 commits/s** | **~60–90 commits/s** (1 SSD shared by 3 nodes) | **21–31%** (`If-Match`) / **9–13%** (`If-None-Match`) | **3 serial `F_FULLFSYNC` rounds** (data $\to$ leader WAL $\to$ follower WAL) on 1 SSD |
| **`3N Rep` `put-64m`** (`3.0×`, `c=4`) | `223.7 MiB/s` | `1132/1331 → <=600/760 ms` | `112 → <=180 MiB/node` | **330–460 MiB/s** *(loaded; up to `~580` fresh)* | **357–476 MiB/s** *(loaded `÷ 3.0`)* / `606–855` *(fresh/idle)* | **47–63%** (loaded) | **No async chunk pipelining for 3N Replicated** + **duplicate chunk SHA & MD5** + 1 SSD ÷ `3.0×` |

**Explicitly Deferred Operations (Out-of-Scope for M18 Single-Host Reference Benchmarks)**:
- **Degraded EC writes** (degraded spillover quorum in `blob_replication.blood` Phase 2), **TLS 1.3 termination** (`pkg/tls` unaudited), **UploadPartCopy**, **cold-cache multi-TB datasets**, and **multi-minute sustained GC/compaction steady state** (require dedicated multi-drive Linux hardware with `working_set >= 4× RAM`).

---

## 5. Production Linux Server Roofline (Parameterized)

On Linux production servers, enterprise PLP NVMe drives provide independent per-drive flush queues (`fdatasync` ~40–100 µs media latency + filesystem journaling/metadata/dir-sync overhead; note Blood `0.0.19` maps `Stable` $\to$ `fsync`, `Ordered` $\to$ `fdatasync`) and Linux `SO_REUSEPORT` + multi-queue NICs remove macOS's `lo0` bottleneck.

Canonical Linux rooflines (16 performance cores w/ SHA-NI/ARMv8 Crypto + HW CRC32C + SIMD RS; enterprise Gen4 PLP NVMe at `3.5 GiB/s` read / `2.0 GiB/s` write / `500k` 4K IOPS per drive; **shared single full-duplex NIC per node** for both client and east-west traffic; separate metadata NVMe/journal assumed):

| Operation | 1-Node, 1× Gen4 NVMe, 25 GbE (`2.8 GiB/s`/dir) | 1-Node, 4× Gen4 NVMe (`EC 2+2`), 100 GbE (`11.0 GiB/s`/dir) | 3-Node Cluster (`EC 2+1`, 4× NVMe/node, 25 GbE/node = `8.4 GiB/s` agg./dir) | Binding Resource (Linux Prod) |
|---|---:|---:|---:|---|
| **`HEAD / stat-4k`** (`c=64+`) | **200k–350k req/s** | **200k–350k req/s** | **500k–900k req/s** (cluster agg.) | CPU HTTP + SigV4 + kernel TCP PPS |
| **`GET 4 KiB`** (hot / cold NVMe) | **180k–320k** / **150k–250k req/s** | **180k–320k** / **180k–300k req/s** | **450k–800k req/s** (cluster agg.) | CPU + NIC PPS (2-page cold pack span reduces raw 4K IOPS by ~1.5–2×) |
| **`GET 64 MiB`** (hot or cold NVMe) | **2.7–2.8 GiB/s** | **9.5–10.8 GiB/s** | **4.2 GiB/s** *(current fixed-owner `place_ec_stripe` in `blob_replication.blood`)* / **5.04 GiB/s** *(balanced shard rotation)* | Shared NIC egress (fixed data owners cap at `1.5×2.8 = 4.2`; balanced rotation reaches `1.8×2.8 = 5.04 GiB/s`) |
| **`RANGE 256 KiB`** (cold NVMe) | **10.5k–11.2k/s** (`2.7–2.8 GiB/s`) | **38k–43k/s** (`9.5–10.8 GiB/s`) | **~17.2k/s** *(fixed-owner, `4.2 GiB/s`)* / **~20.6k/s** *(balanced rotation, `5.04 GiB/s`)* | Shared NIC egress (and 320 KiB 5-block NVMe read span) |
| **`PUT 4 KiB`** (`c=64`, `fsync` + `fdatasync`) | **40k–100k obj/s** | **60k–120k obj/s** | **25k–60k obj/s** (Multi-Raft, `0.2 ms` LAN RTT) | Filesystem `fsync`/`fdatasync` + Raft RTT + CPU |
| **`PUT 64 MiB`** (`c=8–16`, durable) | **1.8–2.0 GiB/s** | **3.5–4.0 GiB/s** *(NVMe `4×2.0÷2.0` **and** 16-core MD5+SHA+CRC CPU-tight)* | **4.2 GiB/s** (`8.4 ÷ 2.0×` ingress: `1.0×` client + `1.0×` 2 remote half-shards) | 1N: NVMe write; JBOD4: NVMe + 16-core CPU; 3N: shared NIC ingress (`4.2 GiB/s` max; dual-NIC/100GbE east-west lifts to `~8.4 GiB/s`) |
| **`CAS If-Match`** (single hot key) | **2,000–5,000 commits/s** | **2,000–5,000 commits/s** | **800–1,800 commits/s** (`0.5–1.2 ms` parallel Raft RTT + `fsync`) | Single-key Raft commit latency |

---

## 6. Prioritized Zero-Shortcut Roadmap (With Explicit Safety Protocols)

Every item below specifies the **exact consistency, crash-recovery, concurrency, and memory-bound protocol** required before landing.

What has landed, and what is still open, is listed in §8.

### Tier 1 — High-Leverage Sanguine Optimizations (Blood 0.0.19)

| Priority | Target Workloads | Optimization & Mandatory Safety Protocol | Files |
|---|---|---|---|
| **P0** *(Bug + High-Impact Fixes)* | `stat-4k`, `HEAD >64 MiB`, `jbod4-ec` / `3N EC` / `3N Rep` `put-64m`, `3N` writes & CAS | **Four High-Impact Fixes (With Explicit Safety Protocols)**:<br>1. **Fix `HEAD` zero-alloc `Content-Length` (and `>64 MiB` bug)**: Remove `head_placeholder_bytes` (which allocates up to 64 MiB of zeroes *and* clamps `Content-Length` at `67,108,864`!). Carry exact representation length through `http.Response` / `write_http_response_head_only` AND update `leader_forward.blood` response HMAC signing/verification to sign the true representation length (test `>64 MiB`, `206`, `304`, multipart `partNumber`, errors).<br>2. **Eliminate duplicate hashing on EC AND 3-Node Replicated streaming PUTs**: In `stream_s3.blood` + `erasure.blood`, pass the precomputed digest through for 3N Replicated (avoiding a 2nd chunk SHA-256 + unused chunk MD5) and skip computing the unused per-chunk `chunk_sha` and unused per-chunk MD5 inside `rs_encode_for_storage` for chunked EC streaming (stream already computes whole-object MD5; EC stores per-shard SHA-256 digests). Saves **`~2.66 ms/MiB`** (M17 load) on every streaming EC & 3N Replicated chunk.<br>3. **Parallel Raft leader WAL persist + `AppendEntries` dispatch** (`raft_engine.blood`, `sanguine-raft/node.blood`): Send `AppendEntries` to followers concurrently with leader WAL persist, subject to **five mandatory safety rules**: (i) stamp `round_start_ns` **before** the earliest `AppendEntries` send (never after WAL sync, preventing WAL stalls from lengthening the leader lease); (ii) persist changed `HardState` (`term`/`voted_for`) durably **before** sending *any* message depending on it (only `AppendEntries` in an already-persisted term may pipeline, never votes/responses); (iii) track explicit leader durable `persisted_last_index` in `sanguine-raft/node.blood` (fixing `self_acks_set`, which unconditionally counts the leader) so `advance_leader_commit`, `propose_batch`, and `become_leader` (`node.blood`, which advances `commit_index` directly from `self_acks_set`) never commit an entry before *both* local WAL persist and quorum acks complete; (iv) gate ack processing, lease publication, apply, and client success on local persistence, invalidating outstanding rounds and rejecting stale responses after persist failure or reopen; (v) add `sanguine-sim/` DST for leader crash after send before WAL sync, WAL stall exceeding election timeout/lease, persist failure after send, partitions, and leader replacement.<br>4. **Move `create_pack_segment` durable I/O outside `PackIndex` mutex** (`pack_store.blood`): Pre-create and `F_FULLFSYNC` the rotated segment file before taking `PackIndex` mutex to swap active metadata/reader FD, eliminating read-tail stalls during rotation. | `sanguine-server/s3_object_handlers.blood`, `sanguine-server/leader_forward.blood`, `sanguine-server/stream_s3.blood`, `sanguine-core/erasure.blood`, `sanguine-raft/node.blood`, `sanguine-server/raft_engine.blood`, `sanguine-store/pack_store.blood`, `sanguine-sim/` |
| **P1** | `put-1m`, `put-16m`, `put-64m`, `multipart-64m`, `jbod4-ec`, `3N EC`, `3N Rep` | **Async Chunk Pipelining (EC & 3N Replicated), Balanced EC Shard Rotation & Measured Batch Coalescing**:<br>1. **Extend async chunk pipelining** in `stream_s3.blood` to `jbod4-ec`, `3N EC`, and `3N Replicated` (not just 1N Replicated).<br>2. **Mandatory P1 Safety Protocol**:<br>   - **Continuous pin ownership**: Acquire write pins for all shard/blob digests *before* enqueue/dedup and hold them continuously through async completion and Raft metadata commit (no gap between `replicate_ec_quorum_shared` return and `stream_s3` pinning; renew remote write-pin TTL during long uploads).<br>   - **Preserve EC verification & drive-generation checks**: Async `jbod4-ec` MUST retain `pack_put_blob_on_drive`'s verify-existing-shard-on-hit + `force_overwrite` on corrupt shard, strict distinct-drive placement per chunk, degraded quorum rules, and post-drain re-validation that every acknowledged drive is still healthy (same generation/epoch) *before* proposing Raft metadata.<br>   - **Global memory admission budget & ordinal assembly**: Enforce a **node-wide in-flight byte admission budget** with backpressure across *all* active streams (accounting for original chunks, shard clones, encoded pack frames, and queued tasks), assemble `stored_chunks` strictly by **original chunk ordinal** despite out-of-order async completion, and deterministically join/cancel all spawned chunk tasks on every error, checksum mismatch, timeout, disconnect, or shutdown; never propose metadata for an incomplete upload.<br>3. **Balanced 3N EC shard rotation (with healer, manifest codec & rolling-upgrade protocol)**: Replace fixed positional placement (`place_ec_stripe` in `blob_replication.blood`) with **one shared deterministic placement function** (rotating starting owner by shard-0 digest under a single canonical node ordering, reconciling `active_voters` vs `sorted_cluster_ids`) used identically by the write path, Phase 2 spillover, the background EC healer (`sanguine-server/maintenance.blood`), and all read-preference lookups (`blob_replication.blood`). Because `ShardManifest` is currently encoded positionally with no version (`sanguine-core/bin_codec.blood`) inside Raft commands and snapshots, ship a **decoder-first** dual-format codec (handling both unversioned legacy fixed-owner manifests and versioned rotated manifests with downgrade protection) so the healer distinguishes legacy stripes from rotated stripes without copying extra shards (which would otherwise blow amplification from `1.5×` to `~2.5–3.0×`!), gate rotated writes behind rolling-upgrade readiness until every node's decoder and healer support them, and add `sanguine-sim/` DST for heal-after-wipe on rotated stripes, mixed legacy+rotated stripes, and a steady-state `1.5×` amplification assertion. Lifts balanced 3N Linux GET ceiling from `4.2 → 5.04 GiB/s` and Range from `17.2k → 20.6k/s`.<br>4. **Instrument & tune `PackWriter` / Raft batching**: First measure actual `PackWriter` and Raft `propose_batch` batch-size histograms and queue residence. Apply adaptive micro-linger *only* where histograms confirm under-filled batches and strictly bound p99 latency (`0` linger at `c=1`). | `sanguine-core/erasure.blood`, `sanguine-core/bin_codec.blood`, `sanguine-core/command_codec.blood`, `sanguine-core/meta_kv.blood`, `sanguine-core/snapshot_codec.blood`, `sanguine-server/stream_s3.blood`, `sanguine-server/blob_replication.blood`, `sanguine-server/maintenance.blood`, `sanguine-server/pack_writer.blood`, `sanguine-sim/` |
| **P2** *(Scoped: 1N Replicated `<=16 KiB`)* | `put-4k`, `cas` (1N) | **Single-`F_FULLFSYNC` WAL-Journaled Small-Object Co-Commit (Single-Node Replicated ONLY, `<= 16 KiB`)**:<br>*(Multi-node / EC WAL-inlining is explicitly deferred to Tier-2 Research due to 3× WAL amplification, EC degraded quorum spillover, and `InstallSnapshot` blob-transfer complexity.)*<br>**Mandatory P2 Runtime, Crash-Recovery & Bounded-RAM Protocol**:<br>1. **Payload, per-group & aggregate per-node byte budgets**: Inline threshold `<= 16 KiB`; enforce **both** per-group (`<= 16 MiB`) and **aggregate per-node** (`<= 64 MiB` across all groups) byte budgets covering in-memory Raft log, proposal queues, `AppendEntries`, and apply/recovery peak buffers, with `SlowDown` backpressure and byte-triggered compaction.<br>2. **Runtime materialization ordering**: Acquire and retain the digest pin *outside* the Raft actor (never call blocking `pin_write_digest` from the Raft actor). Upon WAL commit, pack append (`SyncMode.Ordered`) + `PackIndex` visibility MUST succeed **before** publishing metadata in `sanguine.store.Meta`, advancing the readable applied index, or acknowledging `200 OK`. If pack materialization fails post-commit, fail closed immediately and trigger reopen recovery.<br>3. **Independent durable pack watermark & recovery on startup AND runtime reopen**: Persist a **per-group, contiguous** `pack_durable_applied_index` separately from `sanguine.store.Meta`'s `m/aidx`. On **both** process startup and **every** runtime reopen (`try_reopen` in `raft_engine.blood`), before serving reads, enabling lease, or running GC, run an independent, idempotent blob-materialization pass over all retained WAL/checkpoint entries `> pack_durable_applied_index` (including entries `<= m/aidx`) that verifies physical pack bytes + SHA-256 and re-materializes any missing/torn pack record *without* replaying metadata mutations, CAS checks, version IDs, or notifications.<br>4. **All-segment compaction barrier & membership guard**: Before *any* WAL truncation or snapshot compaction (normal compaction, `save_snapshot_and_compact`, shard split), `F_FULLFSYNC` **every** touched pack segment (including rotated segments whose FDs were closed) + `packs/` dir, durably persist the updated `pack_durable_applied_index`, and *only then* discard authoritative WAL payloads (distinguishing checkpoint rotation that retains entries from compaction that drops them). Block membership expansion or snapshot export into unsupported configurations until all outstanding inline entries are durably materialized.<br>5. **Fail-closed codec, writer feature gate & tested downgrade procedure**: Ship fail-closed decoder support first (never silently decode unknown command tags to `.None`), and gate writer emission behind `SANGUINE_WAL_INLINE` (default enabled; `SANGUINE_WAL_INLINE=0` disables new inline writes and immediately drains retained inline WAL entries into `PutObjectRef` at boot and on leader commit). Because `SIGTERM` enforces a deliberate 36 ms cgroup-safe exit bound (`#25`), downgrading to a pre-P2 binary MUST follow this tested drain procedure: (a) stop the node (`SIGTERM`), (b) start the P2 binary with `SANGUINE_WAL_INLINE=0` and wait until `/metrics` reports `sanguine_wal_inline_bytes 0` and `/healthz` reports `Leader`, (c) stop it (`SIGTERM`) and boot the older binary.<br>6. **Linux note**: Because Blood `0.0.19` maps `Ordered` $\to$ `fdatasync`, Linux still executes WAL `fsync` + pack `fdatasync` + KV `fdatasync`; P2's largest win is eliminating macOS APFS's double `F_FULLFSYNC`. | `sanguine-core/command_codec.blood`, `sanguine-store/raft_wal.blood`, `sanguine-store/pack_store.blood`, `sanguine-server/pack_writer.blood`, `sanguine-server/raft_engine.blood`, `sanguine-raft/node.blood`, `sanguine-sim/` |
| **P3** | `put-64m`, `put-16m`, `put-1m`, `jbod4-ec`, `3N EC`, degraded EC | **Parallel Per-Chunk Hashing, Zero-Copy PUT Framing, `std.simd` `GF(2^8)` RS & Two-Phase V2 Pack Frame**:<br>1. **Parallel chunk SHA-256 + pack framing**: On streaming PUT (`put-64m` `c=4`), offload per-chunk SHA-256 + `encode_pack_put_frame` to a helper task while the stream worker runs `recv` + serial MD5 (lifts 1-stream CPU from `~281–350` toward `~490–615 MiB/s`).<br>2. **Zero-copy buffered PUT & EC shard moves**: Eliminate redundant `copy_slice_to_vec` in `handle_put_object` (`read_verified_body`) and redundant `encoded.shards[i].clone()` in `replicate_ec_local_jbod`.<br>3. **Pure `caps: []` `std.simd` `GF(2^8)` RS**: Use Blood `0.0.19`'s `std.simd.u8x16.swizzle` split-nibble multiply-XOR in `sanguine-core/erasure.blood` (hypothesis: `10–25×` pure GF kernel and `2–5×` degraded RS reconstruction speedup pending `blood bench` verification; 1T `2+1` encode gains at most `1.14×` unless per-shard SHA-256 is also parallelized across shards).<br>4. **V2 Pack Frame (two-phase rolling upgrade)**: Ship reader + replay support for `PACK_REC_PUT_CRC64K_V2` (where trailing `xxh64` covers header + block-CRC table while replay explicitly verifies *both* every stored block CRC and full payload SHA-256, preserving mid-segment corruption skipping) **first**, and gate V2 writes behind a format version so older binaries never misclassify V2 records as torn tails and truncate active segments. | `sanguine-server/stream_s3.blood`, `sanguine-server/s3_object_handlers.blood`, `sanguine-server/blob_replication.blood`, `sanguine-core/erasure.blood`, `sanguine-store/pack_store.blood` |
| **P4** | `stat-4k`, `get-4k`, `get-64k`, `range-64m` | **Profile-Guided Small-Read & Range Fast Path**:<br>*(Profile M17 `stat-4k` / `get-4k` first to verify exact split across reactor, SigV4, `meta_engine` lock, `PackIndex`/`Drives` locks, and SHA-256.)*<br>1. **Single-pass SigV4 + cached `Date` header**: Eliminate 3× `collect_headers_map` allocations in `sigv4.blood` while strictly preserving duplicate-header joining, canonicalization, query handling, signed-header completeness, session tokens, and full 5-tuple cache identity `(access_key, secret_key, date, region, service)` + rotation invalidation. Cache formatted `RFC 7231 Date` per second.<br>2. **Bounded worker-side keep-alive reuse**: Before bouncing a hot socket back to the single accept reactor, drain already-buffered requests or non-blocking immediate reads under strict **safety bounds**: per-request 4-tier DAG classification (`stream_server.blood`, never starving `/_internal/raft` or `/_internal/blob`), max requests/time slice per worker turn (e.g., `<= 16` reqs / `<= 2 ms`), immediate yield to reactor when work queues are non-empty or on `WouldBlock`/incomplete head, 15s idle expiry, and shutdown checks between requests.<br>3. **Eliminate `range-64m` 256 KiB slice copy**: Return `(aligned_buf, slice_lo, len)` from `read_packed_blob_range_with_handle` and write `aligned_buf[slice_lo..slice_lo+len]` directly to the socket while keeping `aligned_buf` owned until `stream_send_all` completes.<br>4. **Lock contention reduction**: Reduce `Drives` / `PackIndex` / `sigv4_key_cache` mutex acquisitions on hot GETs; if sharding `PackIndex`, preserve atomic `(PackLoc, Shared<Fd>)` lookup, segment live-byte accounting, compaction swaps, and reopen consistency across all shards. | `sanguine-core/sigv4.blood`, `sanguine-server/auth_guard.blood`, `sanguine-server/stream_server.blood`, `sanguine-server/stream_s3.blood`, `sanguine-store/pack_store.blood`, `sanguine-server/pack_writer.blood` |
| **P5a** | `list-1k`, `list-10k`, `list-versions` | **Lightweight Typed Projection Decoder (Zero Concurrency Risk)**:<br>Decode `sanguine.store.Meta` entries directly inside `scan_each_while` without allocating intermediate `Vec<MetaKvEntry>` clones, and decode only the fields required by each API into typed intermediate structs (`ListV2Entry`: key, size, etag, last_modified_s, delete-marker filter, owner; `ListVersionEntry`: adds version_id, is_latest, is_delete_marker) — skipping tags, custom headers, chunk lists, and EC manifests. Keep typed results through multi-shard merge (`shard_rpc.blood`), pagination, delimiter rollups, and encoding before rendering XML. | `sanguine-core/meta_kv.blood`, `sanguine-core/shard_rpc.blood`, `sanguine-store/meta_store.blood`, `sanguine-core/xml_render.blood` |

### Tier 2 — Structural Scaling, Research & Upstream Blood Multipliers

- **P5b — Immutable-Snapshot Lease `LIST`**: Expose a pinned immutable `KvSnapshot` in `pkg/kv` acquired atomically at a valid linearization point, with post-scan validation of `(lease_still_valid, shard_epoch, kv_store_generation)`, fail-closed KV error propagation back to the Raft actor, and preserved cross-shard `applied_index` validation. (Do *not* run multi-scan `LIST` off-actor without an immutable snapshot.)
- **Streaming Metadata Snapshots & Bounded `PackIndex` / Fast Restart**: Replace single-buffer full `sanguine.store.Meta` snapshot export (every 4,096 entries) with chunked streaming snapshots; add checkpointed pack-index summaries + bounded/tiered index caching so RSS and boot time do not grow unboundedly with total blob count.
- **Multi-Node / EC WAL-Inlined Small Writes (Research)**: Requires deterministic EC manifests, cluster-wide durable-shard watermark before any node truncates inline WAL entries, and verified blob acquisition on `InstallSnapshot`.
- **`AEZ-1247` (`std.crypto` / `std.hash` hardware intrinsics)**: ARMv8 `__crc32cd` / x86 SSE4.2 `crc32q` (`3.7–4.8×` CRC32C speedup on M1 Pro; note ARMv8 SHA-256 is only `~1.12×` over Blood's current implementation, while x86 SHA-NI and SIMD multi-buffer MD5 remain large Linux multipliers).
- **`AEZ-1246` (`pkg/http` / `std.sys.Uring`)**: Native Linux `io_uring` batched `pread`/`write` for cold NVMe random IOPS and multi-reactor `SO_REUSEPORT` ingress.
- **Compiler Flags**: Evaluate `--opt 3 --lto thin` and PGO (`--pgo`) on `sanguine.server.main`.

---

## 7. Verification, DST & Regression Ratchet Discipline

Every optimization pursuing this North Star MUST satisfy all four gates before landing:

1. **Zero-Shortcut Invariant Audit**: Verify no regression in Raft `ReadIndex`/lease linearizability, `SyncMode.Stable` crash durability, full SHA-256 + per-64 KiB CRC32C verification, SigV4 authentication, fail-closed drive handling, or bounded RAM.
2. **Deterministic Simulation Testing (DST)**: Any storage, WAL, Raft, EC, or metadata change MUST ship with Tier-1 DST tests in `sanguine-sim/` covering **power-loss crashes mid-commit, leader crash after `AppendEntries` send before WAL sync, WAL stalls exceeding election timeout/lease, torn WAL/pack tails, bit-rot corruption, network partitions, leader failover, drive faults/wipes/reopens, and GC/compaction races**.
3. **Full Compiler & Lint Gate**: `blood test`, `blood check`, `blood lint`, and `BLOOD_CPU=generic blood build sanguine.server.main -o ./sanguine`.
4. **Reproducible Benchmark Provenance & Honest Error Reporting**:
   - **Current Baseline Provenance**: `benchmarks/baseline.json` currently stores M14.1's 7-workload baseline and no M17 raw results JSON is committed yet; refresh `benchmarks/baseline.json` and commit raw M18 campaign JSON results alongside any optimization PR.
   - **Reconcile Existing Fault-Injection Records**: In `docs/benchmarks.md`, preserve and reconcile the current M17 degraded follower `SIGKILL` report (`573` errors in table vs `664` transient `503`s in footnote), active leader `SIGKILL` failover (`17` transient errors during election, `651.9 ms` recovery), and GC churn (`45.36 MiB → 5.98 MiB`, `-86.8%` reclaimed) against fresh raw JSON outputs.
   - Run `scripts/bench/run_bench.py`, `scripts/bench/cas_bench.py`, and `scripts/bench/degraded_bench.py`:
     - Require **`0` errors** on every healthy workload (1N, JBOD4-EC, 3N EC, 3N Rep, CAS, open-loop Poisson).
     - On intentionally faulted workloads, report every transient `503`/failover error, MTTR, reconstruction count, and GC physical disk delta verbatim.
   - Report throughput, `p50`/`p99`, peak RSS, and storage amplification verbatim — never cherry-pick or hide regressions.

---

## 8. Paired Results Against `origin/main`

Two builds run back to back on the §3 host, in alternating order. [`paired_bench.py`](../scripts/bench/paired_bench.py) writes every run with its commit, power source and load to [`benchmarks/post_refactor_results.json`](../benchmarks/post_refactor_results.json), and [`render_results.py`](../scripts/bench/render_results.py) generates everything between the markers below from that file. Do not edit it by hand; `render_results.py --check` fails when the two differ.

How to read the tables:
- Compare the pairs, not absolute values with §4. The host is a laptop with desktop apps running, and the load of each table is stated.
- A cell shows the median and the range over all rounds. Bold marks a gain of 10% or more, ⚠ a loss of more than 3%.
- Runs last a few seconds, so write rows include the drive's cached bursts.
- `503` counts come from the servers' own `/metrics`. The base build does not count early errors of streaming uploads there; the error column is `warp`'s own count and has no such gap.
- EC amplification of small objects is above the coding overhead because metadata, WAL and pack framing weigh more against 4 KiB than against large objects.

<!-- BEGIN GENERATED: scripts/bench/render_results.py -->

Base is `e0875e42697a513898efd8a0b59d30730f7af691` (`origin/main` after PR #32), new is `d094a56b6cd4678ac0357127aa77ed5061e17344`. Host: Apple M1 Pro, macOS-27.0.1-arm64-arm-64bit-Mach-O. One SSD and `lo0` are shared by all nodes and by the load generator.

Healthy workloads: 162 runs. Client errors, base / new: 0 / 0. `503`s, base / new: 0 / 0. Runs without a result: none.

### 8.1 Throughput and Latency

**1 node, replicated** — 78 runs of 7s; power: AC, load 5.9–13.4

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `stat-4k` | obj/s | `27,931` [25,569–29,027] | `28,531` [24,773–29,755] | 1.02× | 0.60 → 0.50 | 1.10 → 1.10 | 0 / 0 | 0 / 0 |
| `get-4k` | obj/s | `27,582` [27,176–28,944] | `28,193` [27,015–28,557] | 1.02× | 0.60 → 0.50 | 1.20 → 1.10 | 0 / 0 | 0 / 0 |
| `put-4k` | obj/s | `792` [760–825] | `1,354` [1,336–1,421] | **1.71×** | 18.7 → 10.7 | 60.2 → 23.1 | 0 / 0 | 0 / 0 |
| `put-64k` | obj/s | `732` [698–752] | `1,345` [1,243–1,374] | **1.84×** | 20.1 → 11.4 | 65.6 → 28.9 | 0 / 0 | 0 / 0 |
| `put-1m` | MiB/s | `308` [306–382] | `458` [429–463] | **1.49×** | 47.0 → 34.0 | 103 → 52.5 | 0 / 0 | 0 / 0 |
| `put-16m` | MiB/s | `1,118` [898–1,166] | `1,129` [1,043–1,213] | 1.01× | 114 → 113 | 171 → 160 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `995` [989–1,021] | `1,043` [1,022–1,050] | 1.05× | 255 → 245 | 303 → 326 | 0 / 0 | 0 / 0 |
| `get-1m` | MiB/s | `3,485` [3,440–3,520] | `3,513` [3,489–3,518] | 1.01× | 4.50 → 4.50 | 7.50 → 7.20 | 0 / 0 | 0 / 0 |
| `get-16m` | MiB/s | `3,600` [3,559–3,611] | `3,570` [3,552–3,623] | 0.99× | 35.5 → 35.8 | 42.7 → 43.2 | 0 / 0 | 0 / 0 |
| `range-64m` | MiB/s | `2,541` [2,525–2,579] | `2,721` [2,685–2,741] | 1.07× | 0.80 → 0.70 | 1.40 → 1.30 | 0 / 0 | 0 / 0 |
| `list-1k` | obj/s | `419,691` [401,699–420,345] | `450,544` [446,803–451,899] | 1.07× | 2.20 → 2.00 | 4.40 → 4.10 | 0 / 0 | 0 / 0 |
| `list-10k` | obj/s | `535,357` [531,471–536,578] | `592,795` [587,629–593,584] | **1.11×** | 18.2 → 16.4 | 31.0 → 29.2 | 0 / 0 | 0 / 0 |
| `mixed-64k` | obj/s | `1,854` [1,795–1,912] | `2,988` [2,953–3,027] | **1.61×** | — → — | — → — | 0 / 0 | 0 / 0 |

**1 node, 4 drives, EC 2+2** — 24 runs of 7s; power: AC, load 7.5–14.5

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `put-1m` | MiB/s | `190` [178–197] | `203` [187–207] | 1.07× | 81.7 → 75.9 | 154 → 143 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `266` [262–279] | `553` [549–715] | **2.08×** | 960 → 462 | 1,074 → 583 | 0 / 0 | 0 / 0 |
| `get-64m` | MiB/s | `3,266` [3,249–3,269] | `3,260` [3,256–3,271] | 1.00× | 77.7 → 77.8 | 94.8 → 90.6 | 0 / 0 | 0 / 0 |
| `range-64m` | MiB/s | `2,433` [2,423–2,447] | `2,693` [2,692–2,695] | **1.11×** | 0.80 → 0.70 | 1.60 → 1.40 | 0 / 0 | 0 / 0 |

**3 nodes, EC 2+1** — 48 runs of 7s; power: AC, load 7.4–22.5

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | obj/s | `111` [93.8–113] | `112` [107–118] | 1.01× | 141 → 134 | 271 → 245 | 0 / 0 | 0 / 0 |
| `put-1m` | MiB/s | `102` [96.6–105] | `109` [107–112] | 1.06× | 153 → 144 | 248 → 242 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `303` [290–311] | `791` [768–793] | **2.61×** | 822 → 321 | 940 → 444 | 0 / 0 | 0 / 0 |
| `get-4k` | obj/s | `11,814` [11,700–11,885] | `11,848` [11,827–11,915] | 1.00× | 1.30 → 1.30 | 3.30 → 3.40 | 0 / 0 | 0 / 0 |
| `stat-4k` | obj/s | `25,880` [25,486–25,885] | `25,419` [25,261–25,716] | 0.98× | 0.60 → 0.60 | 1.70 → 1.70 | 0 / 0 | 0 / 0 |
| `list-1k` | obj/s | `119,317` [118,002–119,980] | `123,622` [123,137–123,703] | 1.04× | 8.20 → 7.90 | 13.2 → 13.7 | 0 / 0 | 0 / 0 |
| `get-64m` | MiB/s | `1,887` [1,875–1,894] | `1,890` [1,860–1,899] | 1.00× | 135 → 137 | 153 → 156 | 0 / 0 | 0 / 0 |
| `range-64m` | MiB/s | `1,224` [1,214–1,231] | `1,247` [1,210–1,249] | 1.02× | 1.60 → 1.60 | 3.00 → 3.00 | 0 / 0 | 0 / 0 |

**3 nodes, replicated** — 12 runs of 7s; power: AC, load 5.4–8.3

| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| `put-4k` | obj/s | `106` [92.3–111] | `120` [112–123] | **1.13×** | 142 → 128 | 279 → 226 | 0 / 0 | 0 / 0 |
| `put-64m` | MiB/s | `227` [217–228] | `469` [464–483] | **2.07×** | 1,132 → 548 | 1,251 → 747 | 0 / 0 | 0 / 0 |

Slower than base by more than 3%: none.

### 8.2 Memory and Storage

Base → new, medians, RSS of the largest node. `warp` first uploads the objects a read workload needs. That memory stays resident, so the setup peak says what uploads cost, and only the measured phase says what the workload itself adds.

| Workload | Setup peak, MiB | Measured phase: start, MiB | Measured phase: peak, MiB | Storage amplification |
|---|---:|---:|---:|---:|
| 1 node, replicated: `stat-4k` | 15.8 → 16.4 | 15.8 → 16.4 | 15.9 → 16.5 | 1.18× → 1.18× |
| 1 node, replicated: `get-4k` | 15.9 → 16.4 | 15.9 → 16.4 | 16.0 → 16.5 | 1.18× → 1.18× |
| 1 node, replicated: `put-4k` | 11.0 → 11.4 | 13.3 → 14.0 | 50.0 → 69.8 | 1.30× → 1.31× |
| 1 node, replicated: `put-64k` | 10.9 → 11.4 | 20.3 → 21.3 | 56.9 → 75.5 | 1.02× → 1.02× |
| 1 node, replicated: `put-1m` | 10.9 → 11.3 | 66.6 → 59.5 | 112 → 113 | 1.00× → 1.00× |
| 1 node, replicated: `put-16m` | 125 → 88.9 | 135 → 146 | 176 → 169 | 1.00× → 1.00× |
| 1 node, replicated: `put-64m` | 78.1 → 82.6 | 96.6 → 85.4 | 129 → 104 | 1.00× → 1.00× |
| 1 node, replicated: `get-1m` | 83.9 → 86.0 | 85.5 → 89.8 | 93.5 → 90.1 | 1.07× → 1.07× |
| 1 node, replicated: `get-16m` | 149 → 147 | 150 → 152 | 156 → 162 | 1.00× → 1.00× |
| 1 node, replicated: `range-64m` | 215 → 163 | 215 → 164 | 216 → 165 | 1.00× → 1.00× |
| 1 node, replicated: `list-1k` | 19.0 → 20.1 | 20.0 → 20.7 | 21.0 → 21.8 | 1.73× → 1.72× |
| 1 node, replicated: `list-10k` | 67.1 → 75.3 | 71.2 → 78.2 | 123 → 134 | 2.24× → 2.24× |
| 1 node, replicated: `mixed-64k` | 22.8 → 22.4 | 24.1 → 22.7 | 31.9 → 34.0 | — |
| 1 node, 4 drives, EC 2+2: `put-1m` | 11.6 → 12.1 | 141 → 93.1 | 221 → 133 | 2.00× → 2.00× |
| 1 node, 4 drives, EC 2+2: `put-64m` | 142 → 165 | 142 → 173 | 156 → 204 | 2.00× → 2.00× |
| 1 node, 4 drives, EC 2+2: `get-64m` | 148 → 182 | 151 → 187 | 157 → 192 | 2.00× → 2.00× |
| 1 node, 4 drives, EC 2+2: `range-64m` | 249 → 197 | 202 → 193 | 206 → 196 | 2.00× → 2.00× |
| 3 nodes, EC 2+1: `put-4k` | 15.1 → 20.4 | 19.3 → 21.2 | 28.6 → 30.2 | 2.30× → 2.31× |
| 3 nodes, EC 2+1: `put-1m` | 56.7 → 44.3 | 66.5 → 56.6 | 90.3 → 71.2 | 1.50× → 1.50× |
| 3 nodes, EC 2+1: `put-64m` | 78.2 → 113 | 88.8 → 125 | 111 → 144 | 1.50× → 1.50× |
| 3 nodes, EC 2+1: `get-4k` | 26.1 → 26.7 | 26.1 → 26.9 | 26.7 → 27.4 | 2.31× → 2.32× |
| 3 nodes, EC 2+1: `stat-4k` | 25.7 → 25.9 | 25.7 → 26.0 | 25.8 → 26.4 | 2.31× → 2.31× |
| 3 nodes, EC 2+1: `list-1k` | 29.8 → 31.1 | 31.1 → 32.1 | 32.6 → 33.7 | 4.74× → 4.78× |
| 3 nodes, EC 2+1: `get-64m` | 98.6 → 124 | 101 → 171 | 106 → 187 | 1.50× → 1.50× |
| 3 nodes, EC 2+1: `range-64m` | 148 → 168 | 148 → 170 | 150 → 173 | 1.50× → 1.50× |
| 3 nodes, replicated: `put-4k` | 20.0 → 15.1 | 20.7 → 20.8 | 26.6 → 27.9 | 3.56× → 3.57× |
| 3 nodes, replicated: `put-64m` | 153 → 114 | 200 → 119 | 314 → 130 | 3.00× → 3.00× |

Memory over a long read — 3 nodes, EC 2+1, four clients upload 64 MiB objects and then read them for 38 s. Peak MiB of the largest node per phase, every run listed; power: AC, load 6.9–10.4; failed requests: 0

| Build | Round | upload | read 0-3 s | read 3-8 s | read 8-18 s | read 18-38 s |
|---|---:|---:|---:|---:|---:|---:|
| base | 1 | 91.7 | 110 | 110 | 111 | 91.1 |
| base | 2 | 88.7 | 106 | 108 | 108 | 91.8 |
| new | 1 | 127 | 175 | 175 | 176 | 135 |
| new | 2 | 129 | 184 | 185 | 186 | 141 |

### 8.3 Conditional Writes, Faults and Kernels

Conditional writes and open-loop reads — 8 runs, every run listed; power: AC, load 3.4–6.9

| Nodes | Measurement | Base, by round | New, by round | Ratio of medians |
|---|---|---:|---:|---:|
| 1 | `If-None-Match: *`, commits/s | 54.9 / 48.3 | 60.6 / 65.7 | **1.22×** |
| 1 | `If-None-Match: *`, p50 ms | 16.8 / 17.7 | 11.0 / 10.5 | 0.62× |
| 1 | `If-None-Match: *`, p99 ms | 21.6 / 29.0 | 28.7 / 26.3 | 1.09× |
| 1 | `If-Match`, commits/s | 74.5 / 72.4 | 78.3 / 69.2 | 1.00× |
| 1 | `If-Match`, p99 ms | 25.7 / 26.6 | 18.6 / 34.3 | 1.01× |
| 1 | Open-loop GET, p99 ms | 4.83 / 5.89 | 5.34 / 5.54 | 1.01× |
| 1 | Open-loop GET, p99.9 ms | 12.6 / 10.8 | 11.2 / 16.8 | 1.20× |
| 3 | `If-None-Match: *`, commits/s | 8.04 / 7.42 | 9.43 / 9.21 | **1.21×** |
| 3 | `If-None-Match: *`, p50 ms | 76.1 / 82.9 | 63.7 / 62.7 | 0.79× |
| 3 | `If-None-Match: *`, p99 ms | 142 / 161 | 135 / 155 | 0.96× |
| 3 | `If-Match`, commits/s | 19.4 / 18.4 | 22.8 / 22.1 | **1.19×** |
| 3 | `If-Match`, p99 ms | 192 / 183 | 125 / 116 | 0.64× |
| 3 | Open-loop GET, p99 ms | 1.55 / 4.25 | 2.27 / 2.90 | 0.89× |
| 3 | Open-loop GET, p99.9 ms | 6.42 / 9.50 | 10.6 / 14.3 | 1.57× |

Runs that were not linearizable: 0. `503`s, base / new: 0 / 0. Other errors, base / new: 0 / 0.

Fault injection — 20 runs, every run listed; power: AC, load 5.2–12.6

| Scenario | Round | Base | New |
|---|---:|---|---|
| Follower `SIGKILL`: degraded EC reads | 1 | 5,199 ops/s, p99 2.61 ms, 31200× `200`, 518× `503` (`503`: 518), 0 corrupt, lost data: 0 | 5,414 ops/s, p99 2.33 ms, 32492× `200` (`503`: 0), 0 corrupt, lost data: 0 |
| Follower `SIGKILL`: degraded EC reads | 2 | 5,364 ops/s, p99 2.29 ms, 32188× `200`, 502× `503` (`503`: 502), 0 corrupt, lost data: 0 | 5,333 ops/s, p99 2.35 ms, 32005× `200`, 990× `503` (`503`: 990), 0 corrupt, lost data: 0 |
| Leader `SIGKILL`: writes to the groups it led | 1 | first commit after 673 ms, 25× `200`, 24× `503` (`503`: 24), 0 lost, 0 stale | first commit after 759 ms, 25× `200`, 28× `503` (`503`: 28), 0 lost, 0 stale |
| Leader `SIGKILL`: writes to the groups it led | 2 | first commit after 776 ms, 25× `200`, 28× `503` (`503`: 28), 0 lost, 0 stale | first commit after 585 ms, 25× `200`, 21× `503` (`503`: 21), 0 lost, 0 stale |
| Membership `3 → 4 → 3` under load | 1 | 258 ops/s, 1410× `200` (`503`: 0), 0 lost | 238 ops/s, 1306× `200` (`503`: 0), 0 lost |
| Membership `3 → 4 → 3` under load | 2 | 260 ops/s, 1422× `200` (`503`: 0), 0 lost | 241 ops/s, 1322× `200` (`503`: 0), 0 lost |
| Churn, then GC | 1 | 45.36 → 5.98 MiB (−86.8%, 336 blobs) after 4.0 s; 9.73 MiB at 3.5 s | 45.37 → 6.0 MiB (−86.8%, 336 blobs) after 6.1 s; 52.28 MiB at 3.5 s |
| Churn, then GC | 2 | 45.36 → 5.98 MiB (−86.8%, 336 blobs) after 4.0 s; 11.61 MiB at 3.5 s | 45.37 → 6.0 MiB (−86.8%, 336 blobs) after 6.6 s; 43.9 MiB at 3.5 s |
| JBOD `2+2`, one drive lost: reads | 1 | 6,873 ops/s, p99 1.99 ms, 41245× `200` (`503`: 0), 0 corrupt, lost data: 0 | 6,885 ops/s, p99 2.04 ms, 41317× `200` (`503`: 0), 0 corrupt, lost data: 0 |
| JBOD `2+2`, one drive lost: reads | 2 | 6,926 ops/s, p99 1.98 ms, 41560× `200` (`503`: 0), 0 corrupt, lost data: 0 | 6,951 ops/s, p99 2.00 ms, 41715× `200` (`503`: 0), 0 corrupt, lost data: 0 |

Kernels (`blood bench`) — power: AC, load 7.9–8.2

| Kernel | Base, µs | New, µs | Base / new |
|---|---:|---:|---:|
| `bench_crc32c_1m` | 205 | 206 | 0.99× |
| `bench_crc64nvme_1m` | 568 | 567 | 1.00× |
| `bench_md5_1m` | 1,601 | 1,609 | 1.00× |
| `bench_rs_decode_degraded_2_1_1m` | 1,155 | 778 | 1.49× |
| `bench_rs_decode_degraded_4_2_1m` | 1,734 | 814 | 2.13× |
| `bench_rs_decode_healthy_2_1_1m` | 502 | 503 | 1.00× |
| `bench_rs_encode_2_1_1m` | 3,138 | 2,867 | 1.09× |
| `bench_rs_encode_2_1_64k` | 197 | 180 | 1.10× |
| `bench_rs_encode_4_2_1m` | 3,887 | 2,895 | 1.34× |
| `bench_rs_encode_storage_2_1_1m` | 2,689 | 2,377 | 1.13× |
| `bench_rs_encode_stripe_2_1_1m` | — | 778 | new only |
| `bench_sha256_1m` | 484 | 484 | 1.00× |

### 8.4 Earlier Measurements

Not repeated in this campaign and not comparable with the tables above.

**Effect of PR #32 alone, single node** (AC power, load ~10-18, 7 s runs; every run is in the file)

| Workload | Before: `d284d1f63558` | After: `d6b15e1aea6b` |
|---|---:|---:|
| `stat-4k` | 22,019 obj/s (2 runs) | 24,976 obj/s (2 runs) |
| `get-4k` | 22,801 obj/s (2 runs) | 23,659 obj/s (2 runs) |
| `list-1k` | 241,346 obj/s (2 runs) | 262,889 obj/s (2 runs) |
| `put-4k` | 940 obj/s (2 runs) | 909 obj/s (2 runs) |

<!-- END GENERATED -->

### 8.5 Roadmap Status

| Item | Status |
|---|---|
| P0.1 HEAD length, P0.2 duplicate hashing, P0.3 parallel leader WAL, P0.4 segment creation outside the lock | **Landed**, with DST for P0.3 and P0.4 |
| P1.1 / P1.2 concurrent chunks for EC and 3N Replicated | **Landed**, with DST for chunk leases, drive loss and the memory budget |
| P1.3 balanced 3N EC shard rotation | **Open.** Placement is still fixed (`place_ec_stripe`) and the manifest codec has no version. It would not show on this host, where all nodes share `lo0`. |
| P1.4 batch coalescing | **Landed** as `GroupCommitWindow` and `BatchScan`. Paired runs stood in for the batch histograms this item asked for; those were not added. |
| P2 single-sync small writes | **Open**, and the next large step for small writes. |
| P3 in-place framing and SIMD RS | **Landed**, except the V2 pack frame |
| P4.1 single SigV4 parse, P4.3 range copy | **Landed.** `Date` caching and `PackIndex` sharding are open. |
| P4.2 worker keep-alive | **Landed in a form that rarely helps**; see small reads below. |
| P5a typed list projection | **Landed** |

**What the safety fixes cost and gained:**
- *Small reads.* An earlier version of this branch let workers wait briefly on a quiet connection for its next request. That sped up `stat-4k` and `get-4k` a lot, because `warp` sends its next request at once, and it slowed down `mixed-64k`, most likely because the waiting worker was missing elsewhere. Workers now return a quiet connection immediately. `mixed-64k` gained from that, and `stat-4k` and `get-4k` are back to the level of the base and miss their §4 targets.
- *Garbage collection* waits for two moves of the GC fence, so space comes back later than with a plain grace window. The churn rows show the early reading and the settled one.
- *Repeated uploads* of a payload that is already stored read the existing copy back and verify it first.

**Open problems:**
- `stat-4k` and `get-4k` need a way to skip the worker → reactor → worker hand-over that does not hold a worker. This is the first candidate for P4.
- `3N EC get-64m` stays above its §4 memory budget. The long read shows that the reads cause it, not the uploads before them, and that it is bounded: usage levels off within seconds. The cause is not known.
- The p99.9 of open-loop reads on 3 nodes was higher than the base in both rounds. The runs are too short to tell a regression from noise at that percentile.
- `3N EC put-4k` is level with the base. The gain an earlier version of this section reported for it did not hold up in this campaign.

Several accept reactors were tried in an early build and dropped. Those runs had no exact commit, so they are not reported here and the question stays open.
