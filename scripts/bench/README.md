# Sanguine S3 Benchmark Suite

Comprehensive, reproducible S3 benchmark suite comparing **Sanguine** (`--release`, 1-node, 4-drive JBOD, 3-node EC `2+1`, and 3-node Replicated) against **RustFS** and **MinIO** across throughput, tail latency (including TTFB & coordinated-omission-free open-loop latency), memory/CPU efficiency, storage amplification, strict linearizable CAS contention, and live fault-injection / degraded-cluster resilience.

## Components

| Script / File | Purpose |
|---|---|
| `scripts/bench/run_bench.py` | Main MinIO `warp` runner (Sanguine / RustFS / MinIO, 1-node / JBOD4 / 3-node, JSON/CSV/Markdown export, RSS/CPU/storage-amplification sampling, `--autoterm`, `--ratchet-pct`, `--update-baseline`) |
| `scripts/bench/cas_bench.py` | Conditional CAS contention (`If-None-Match: *` Iceberg/Delta commits + `If-Match: <etag>` counter with linearizability oracle), coordinated-omission-free open-loop Poisson GET latency (`p50`/`p95`/`p99`/`p99.9`), and hierarchical Data Lake `ListObjectsV2` scale (`prefix` + `delimiter=/`) |
| `scripts/bench/paired_bench.py` | Runs two Sanguine builds back to back in alternating order over all suites and records commit, power source and load with every single run |
| `scripts/bench/render_results.py` | Generates section 8 of `docs/performance-north-star.md` from `benchmarks/post_refactor_results.json`; `--check` fails when they differ |
| `scripts/bench/degraded_bench.py` | Live fault-injection & resilience suite: follower `SIGKILL` + degraded EC reconstruction + healing MTTR, leader `SIGKILL` failover MTTR & linearizability, live online `3 -> 4 -> 3` Raft §6 Joint Consensus membership rotation, GC churn reclamation, and 4-drive single-drive loss comparison |
| `scripts/bench/docker-compose.bench.yml` | Standardized container benchmark topologies with pinned CPU/RAM budgets (`--profile sanguine`, `--profile rustfs`, `--profile minio`) |
| `sanguine-core/core_bench.blood` | `blood bench` micro-benchmarks for pure `GF(2^8)` Reed-Solomon EC (`2+1`, `4+2` encode/decode), slicing-by-8 `CRC32C`/`CRC64NVME`, streaming `MD5`, and `SHA-256` |
| `scripts/bench/hw_ceiling_probe.c` | Fail-closed C hardware & OS ceiling probe (RAM memcpy, HW SHA-256/CRC32C/MD5, verified NEON `GF(2^8)`, SigV4 crypto, cold NVMe `F_NOCACHE`/`O_DIRECT`, hot page cache, `F_FULLFSYNC`/`F_BARRIERFSYNC`/`fsync`/`fdatasync` curves, and 2-process loopback TCP) backing [`docs/performance-north-star.md`](../../docs/performance-north-star.md) |

## Prerequisites

1. Build Sanguine in release mode:
   ```sh
   blood build --release sanguine.server.main -o ./sanguine
   ```
2. Install MinIO `warp`:
   ```sh
   go install github.com/minio/warp@latest
   ```
3. (Optional, for head-to-head comparison) Provide native `rustfs` (`--rustfs-bin`) and `minio` (`--minio-bin`) binaries, or use `docker-compose.bench.yml`.

## Workload Presets (`run_bench.py --suite <preset>`)

- `default`: Core 7 workloads (`put-4k`, `get-4k`, `put-1m`, `get-1m`, `stat-4k`, `list-1k`, `mixed-64k`)
- `small`: Concurrency sweep (`c=1, 8, 16, 32, 64` on 4 KiB PUT/GET) + 64 KiB PUT/GET + batch `DeleteObjects`
- `large`: `16 MiB`, `64 MiB`, `128 MiB` single-PUT, full GET, random 256 KiB Range GET, and multipart uploads (`put-1g`/`get-1g` also available individually)
- `realistic`: Multi-size read-heavy mix (`mixed-realistic`, `--obj.randsize <= 1 MiB`), `versioned-64k`, flexible `CRC32C` trailing-checksum PUT (`checksum-crc32c-1m`), `list-10k`, `list-versions-4k`, and `atomic-64k` overwrite atomicity
- `jbod`: 4-drive local JBOD suite (`put-1m`, `get-1m`, `put-64m`, `get-64m`, `range-64m`, `mixed-64k`)
- `head2head`: Full 20-workload head-to-head comparison suite across Sanguine, RustFS, and MinIO

## Common Commands

```sh
# 1. Full 3-way single-node head-to-head (Sanguine vs RustFS vs MinIO)
python3 scripts/bench/run_bench.py \
  --targets sanguine,rustfs,minio \
  --suite head2head \
  --out /tmp/sanguine-h2h

# 2. 4-drive local JBOD 3-way comparison
python3 scripts/bench/run_bench.py \
  --targets sanguine-jbod4,rustfs-jbod4,minio-jbod4 \
  --suite jbod \
  --out /tmp/sanguine-jbod4

# 3. Multi-node Sanguine EC (2+1) vs Replicated (W=2)
python3 scripts/bench/run_bench.py \
  --targets sanguine-3node,sanguine-3node-rep \
  --suite default \
  --out /tmp/sanguine-3node

# 4. CI Regression Ratchet Gate against benchmarks/baseline.json (fails non-zero if >15% regression)
python3 scripts/bench/run_bench.py \
  --targets sanguine \
  --suite default \
  --compare benchmarks/baseline.json \
  --ratchet-pct 15.0

# 5. Conditional CAS Contention, Open-Loop Latency (No Coordinated Omission) & Listing Scale
python3 scripts/bench/cas_bench.py \
  --targets sanguine,rustfs,minio,sanguine-3node \
  --list-keys 10000 \
  --out /tmp/sanguine-cas

# 6. Degraded-Cluster & Fault-Injection Resilience Suite
python3 scripts/bench/degraded_bench.py --out /tmp/sanguine-degraded

# 7. Two builds against each other, then the tables of docs/performance-north-star.md section 8
python3 scripts/bench/paired_bench.py --base-bin /path/base --base-sha <40-digit commit> \
  --new-bin ./sanguine --new-sha $(git rev-parse HEAD) --require-ac \
  --out benchmarks/post_refactor_results.json
python3 scripts/bench/render_results.py

# 8. Pure Compute Kernel Micro-Benchmarks (RS EC GF(2^8), CRC32C, CRC64NVME, MD5, SHA-256)
blood bench sanguine-core/core_bench.blood --samples 7 --min-ms 150

# 9. Host Hardware & OS Ceiling Probe
# macOS arm64:
clang -O3 -Wall -Wextra -march=armv8.2-a+crc+crypto scripts/bench/hw_ceiling_probe.c -o /tmp/hw_ceiling_probe -lpthread
/tmp/hw_ceiling_probe /tmp
# Linux x86_64 (add -march=armv8.2-a+crc on arm64; pass an NVMe filesystem dir for O_DIRECT):
cc -O3 -Wall -Wextra scripts/bench/hw_ceiling_probe.c -o /tmp/hw_ceiling_probe -lpthread -lcrypto
/tmp/hw_ceiling_probe /var/tmp
```

See [`docs/benchmarks.md`](../../docs/benchmarks.md) for full methodology, S3 benchmarking best practices, durability-parity disclosures, and published results, and [`docs/performance-north-star.md`](../../docs/performance-north-star.md) for the OS/hardware performance roofline and zero-shortcut roadmap.
