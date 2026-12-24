# Sanguine S3 Benchmarks

Reproducible S3 benchmark harness using [MinIO `warp`](https://github.com/minio/warp) for head-to-head comparisons between Sanguine (`--release`) and RustFS on the same hardware.

## Prerequisites

1. Build Sanguine in release mode:
   ```sh
   blood build --release sanguine_server.main -o ./sanguine
   ```
2. Install MinIO `warp`:
   ```sh
   go install github.com/minio/warp@v1.8.2
   ```
3. (Optional, for head-to-head comparison) Download or install a native `rustfs` release binary and pass `--rustfs-bin /path/to/rustfs`.

## Workloads

| Workload | `warp` Command | Size | Concurrency | Prep Objects | Duration | Focus |
|---|---|---:|---:|---:|---:|---|
| `put-4k` | `put` | 4 KiB | 16 | — | 15s | Small-object write IOPS, SigV4, fsync/WAL overhead |
| `get-4k` | `get` | 4 KiB | 16 | 400 | 15s | Small-object read IOPS, tail latency, blob read + verify |
| `put-1m` | `put` | 1 MiB | 16 | — | 15s | Large-object write streaming bandwidth |
| `get-1m` | `get` | 1 MiB | 16 | 150 | 15s | Large-object read streaming bandwidth |
| `stat-4k` | `stat` | 4 KiB | 16 | 400 | 15s | Pure metadata `HEAD` latency & IOPS |
| `list-1k` | `list` | 1 KiB | 8 | 1000 (`max-keys=100`) | 15s | `ListObjectsV2` scan & XML serialization |
| `mixed-64k` | `mixed` | 64 KiB | 16 | 250 | 20s | Realistic mixed (45% GET, 30% STAT, 15% PUT, 10% DEL) |
| `put-64m` | `put` (`--disable-multipart`) | 64 MiB | 4 | — | 20s | M12.1 Streaming single-PUT (>32 MiB, 4 MiB chunks, bounded RSS) |
| `get-64m` | `get` (`--disable-multipart`) | 64 MiB | 4 | 8 | 20s | M12.1 Streaming full GET on 64 MiB chunked objects |
| `range-64m` | `get` (`--range-size 256KiB`) | 64 MiB | 8 | 8 | 15s | M12.1 Random 256 KiB Range GET across 64 MiB chunked objects |
| `multipart-64m` | `multipart-put` | 64 MiB (8×8 MiB) | 2×4 | — | 20s | M12.1 Streaming chunked `UploadPart` + `CompleteMultipartUpload` |
| `list-5k` | `list` | 1 KiB | 8 | 5000 (`max-keys=100`) | 15s | M12.3 Large-namespace `pkg/kv` paginated `ListObjectsV2` |
| `list-versions-4k` | `list` (`--versions 2`) | 1 KiB | 8 | 2000×2 (`max-keys=100`) | 15s | M12.3 Versioned `pkg/kv` paginated `ListObjectVersions` |

## Usage

```sh
# Head-to-head single-node Sanguine vs RustFS (core suite)
python3 scripts/bench/run_bench.py --targets sanguine,rustfs --out /tmp/sanguine-baseline

# M12 streaming (>32 MiB) & on-disk pkg/kv listing comparison vs RustFS
python3 scripts/bench/run_bench.py --targets sanguine,rustfs --suite m12 --out /tmp/sanguine-m12

# M12.2 4-drive JBOD comparison (DATA_DIRS vs RustFS 4-volume)
python3 scripts/bench/run_bench.py --targets sanguine-jbod4,rustfs-jbod4 --suite jbod --out /tmp/sanguine-jbod4

# Include 3-node Sanguine EC (2+1) cluster
python3 scripts/bench/run_bench.py --targets sanguine,rustfs,sanguine-3node --out /tmp/sanguine-baseline

# Quick subset while iterating on an optimization (with delta vs committed baseline)
python3 scripts/bench/run_bench.py --targets sanguine --suite put-4k,get-4k,put-1m,get-1m --compare benchmarks/baseline.json --out /tmp/sanguine-after

# Compare raw warp recordings before vs after an optimization
warp cmp /tmp/sanguine-baseline/sanguine_get-4k.json.zst /tmp/sanguine-after/sanguine_get-4k.json.zst
```

Committed baseline numbers live in [`benchmarks/baseline.json`](../../benchmarks/baseline.json) and [`benchmarks/BASELINE.md`](../../benchmarks/BASELINE.md).
