#!/usr/bin/env python3
"""Realistic S3 CAS Contention, Open-Loop Latency (No Coordinated Omission), and
Hierarchical Prefix/Delimiter Listing Scale Benchmark (M15.2).

Compares Sanguine (1-node & 3-node EC 2+1), RustFS, and MinIO on workloads that standard
`warp` runs do not test:
1. Conditional `If-None-Match: *` CAS races (Apache Iceberg / Delta Lake commit pattern)
   with strict linearizability oracle (asserts EXACTLY 1 winner per key, 0 duplicate winners).
2. Conditional `If-Match: <etag>` optimistic-concurrency counter loop (zero lost updates).
3. Coordinated-omission-free open-loop Poisson-arrival latency probe (`p50/p95/p99/p99.9`).
4. Hierarchical Data Lake `ListObjectsV2` scale (10k / 50k keys, prefix + delimiter scans).
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import os
import queue
import random
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

from run_bench import ACCESS_KEY, SECRET_KEY, start_target
from s3_client import KeepAliveS3Client, summarize_latencies_ms


def bench_cas_if_none_match(
    hosts: list[str],
    bucket: str,
    concurrency: int,
    rounds: int,
) -> dict[str, Any]:
    """Race `concurrency` writers on the exact same key per round using `If-None-Match: *`."""
    clients = [
        KeepAliveS3Client(hosts[i % len(hosts)], ACCESS_KEY, SECRET_KEY)
        for i in range(concurrency)
    ]
    verifier = KeepAliveS3Client(hosts[0], ACCESS_KEY, SECRET_KEY)

    latencies_ms: list[float] = []
    exact_one_winner = 0
    duplicate_winners = 0
    zero_winners = 0
    transient_503 = 0
    slowdown_503 = 0
    unexpected_errors = 0
    readback_mismatches = 0
    total_attempts = 0

    t0 = time.monotonic()
    try:
        with concurrent.futures.ThreadPoolExecutor(max_workers=concurrency) as pool:
            for r in range(rounds):
                key = f"iceberg/metadata/v{r:06d}.metadata.json"
                barrier = threading.Barrier(concurrency)

                def _worker(wid: int) -> tuple[int, str, bytes, float]:
                    payload = f'{{"round":{r},"writer":{wid},"nonce":"{r}-{wid}"}}'.encode("utf-8")
                    barrier.wait()
                    ts = time.perf_counter()
                    try:
                        st, _, rbody = clients[wid].put_object(
                            bucket,
                            key,
                            payload,
                            extra_headers={"If-None-Match": "*"},
                            retry_broken_pipe=False,
                        )
                    except Exception:
                        st, rbody = -1, b""
                    dt_ms = (time.perf_counter() - ts) * 1000.0
                    return (st, payload.decode("utf-8"), rbody, dt_ms)

                futs = [pool.submit(_worker, w) for w in range(concurrency)]
                winners: list[str] = []
                for f in futs:
                    st, body_str, rbody, dt_ms = f.result()
                    total_attempts += 1
                    latencies_ms.append(dt_ms)
                    if st in (200, 201):
                        winners.append(body_str)
                    elif st in (412, 409):
                        pass
                    elif st == 503:
                        transient_503 += 1
                        if b"SlowDown" in rbody:
                            slowdown_503 += 1
                    else:
                        unexpected_errors += 1

                if len(winners) == 1:
                    exact_one_winner += 1
                    gst, _, gdata = verifier.get_object(bucket, key)
                    if gst != 200 or gdata.decode("utf-8", errors="replace") != winners[0]:
                        readback_mismatches += 1
                elif len(winners) > 1:
                    duplicate_winners += 1
                else:
                    zero_winners += 1
    finally:
        for c in clients:
            c.close()
        verifier.close()

    elapsed = max(0.001, time.monotonic() - t0)
    return {
        "workload": f"cas-if-none-match-c{concurrency}",
        "concurrency": concurrency,
        "rounds": rounds,
        "total_attempts": total_attempts,
        "wall_s": round(elapsed, 2),
        "attempts_s": round(total_attempts / elapsed, 2),
        "commits_s": round(exact_one_winner / elapsed, 2),
        "exact_one_winner": exact_one_winner,
        "duplicate_winners": duplicate_winners,
        "zero_winners": zero_winners,
        "readback_mismatches": readback_mismatches,
        "transient_503": transient_503,
        "slowdown_503": slowdown_503,
        "unexpected_errors": unexpected_errors,
        "linearizable": (duplicate_winners == 0 and readback_mismatches == 0),
        "latency": summarize_latencies_ms(latencies_ms),
    }


def bench_cas_if_match_counter(
    hosts: list[str],
    bucket: str,
    concurrency: int,
    duration_s: float,
) -> dict[str, Any]:
    """Optimistic-concurrency `GET -> PUT(If-Match: etag)` counter increment across all hosts."""
    key = "cas-counter/shared-state.json"
    init_c = KeepAliveS3Client(hosts[0], ACCESS_KEY, SECRET_KEY)
    st, _, _ = init_c.put_object(bucket, key, b"0")
    if st != 200:
        init_c.close()
        raise RuntimeError(f"Failed to seed CAS counter: HTTP {st}")

    deadline = time.monotonic() + duration_s
    lock = threading.Lock()
    accepted = 0
    conflicts = 0
    errors = 0
    commit_lat_ms: list[float] = []

    def _worker(wid: int) -> None:
        nonlocal accepted, conflicts, errors
        c = KeepAliveS3Client(hosts[wid % len(hosts)], ACCESS_KEY, SECRET_KEY)
        local_acc = 0
        local_conf = 0
        local_err = 0
        local_lats: list[float] = []
        try:
            while time.monotonic() < deadline:
                t_start = time.perf_counter()
                gst, ghdrs, gbody = c.get_object(bucket, key)
                if gst != 200:
                    local_err += 1
                    continue
                etag = ghdrs.get("etag", "")
                try:
                    val = int(gbody.decode("utf-8").strip())
                except ValueError:
                    local_err += 1
                    continue
                pst, _, _ = c.put_object(
                    bucket,
                    key,
                    str(val + 1).encode("utf-8"),
                    extra_headers={"If-Match": etag},
                    retry_broken_pipe=False,
                )
                dt_ms = (time.perf_counter() - t_start) * 1000.0
                if pst == 200:
                    local_acc += 1
                    local_lats.append(dt_ms)
                elif pst in (412, 409):
                    local_conf += 1
                else:
                    local_err += 1
        finally:
            c.close()
            with lock:
                accepted += local_acc
                conflicts += local_conf
                errors += local_err
                commit_lat_ms.extend(local_lats)

    t0 = time.monotonic()
    threads = [threading.Thread(target=_worker, args=(w,)) for w in range(concurrency)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    elapsed = max(0.001, time.monotonic() - t0)

    gst, _, gbody = init_c.get_object(bucket, key)
    init_c.close()
    final_val = int(gbody.decode("utf-8").strip()) if gst == 200 else -1
    lost_updates = accepted - final_val

    return {
        "workload": f"cas-if-match-counter-c{concurrency}",
        "concurrency": concurrency,
        "wall_s": round(elapsed, 2),
        "commits": accepted,
        "commits_s": round(accepted / elapsed, 2),
        "conflicts": conflicts,
        "errors": errors,
        "final_counter": final_val,
        "lost_updates": lost_updates,
        "linearizable": (lost_updates == 0 and errors == 0 and final_val == accepted),
        "commit_latency": summarize_latencies_ms(commit_lat_ms),
    }


def bench_open_loop_get(
    hosts: list[str],
    bucket: str,
    target_rps: float,
    duration_s: float,
    workers: int = 32,
    num_objects: int = 200,
    obj_size: int = 4096,
) -> dict[str, Any]:
    """Coordinated-omission-free open-loop Poisson GET benchmark.

    An independent arrival generator stamps `scheduled_at` before queuing each request, so
    any server pause or queueing delay is faithfully included in `completed_at - scheduled_at`.
    """
    payload = os.urandom(obj_size)

    def _seed_worker(wid: int) -> None:
        cli = KeepAliveS3Client(hosts[wid % len(hosts)], ACCESS_KEY, SECRET_KEY)
        try:
            for i in range(wid, num_objects, 8):
                ok = False
                last_st = -1
                for attempt in range(5):
                    st, _, _ = cli.put_object(bucket, f"openloop/obj-{i:05d}.bin", payload, retry_broken_pipe=True)
                    last_st = st
                    if st == 200:
                        ok = True
                        break
                    if st == 503:
                        time.sleep(0.05 * (attempt + 1))
                        continue
                    break
                if not ok:
                    raise RuntimeError(f"Open-loop seed failed: HTTP {last_st}")
        finally:
            cli.close()

    with concurrent.futures.ThreadPoolExecutor(max_workers=8) as pool:
        list(pool.map(_seed_worker, range(8)))

    q: queue.Queue[tuple[float, int] | None] = queue.Queue(maxsize=4096)
    service_lats: list[float] = []
    total_lats: list[float] = []
    errors = 0
    dropped = 0
    lock = threading.Lock()

    def _worker(wid: int) -> None:
        nonlocal errors
        c = KeepAliveS3Client(hosts[wid % len(hosts)], ACCESS_KEY, SECRET_KEY)
        l_svc: list[float] = []
        l_tot: list[float] = []
        l_err = 0
        try:
            while True:
                item = q.get()
                if item is None:
                    return
                sched_t, obj_idx = item
                t_send = time.perf_counter()
                try:
                    st, _, data = c.get_object(bucket, f"openloop/obj-{obj_idx:05d}.bin")
                    t_done = time.perf_counter()
                    if st == 200 and len(data) == obj_size:
                        l_svc.append((t_done - t_send) * 1000.0)
                        l_tot.append((t_done - sched_t) * 1000.0)
                    else:
                        l_err += 1
                except Exception:
                    l_err += 1
        finally:
            c.close()
            with lock:
                service_lats.extend(l_svc)
                total_lats.extend(l_tot)
                errors += l_err

    threads = [threading.Thread(target=_worker, args=(w,), daemon=True) for w in range(workers)]
    for t in threads:
        t.start()

    rng = random.Random(42)
    t_start = time.perf_counter()
    t_end = t_start + duration_s
    next_t = t_start
    scheduled = 0

    while True:
        next_t += rng.expovariate(target_rps)
        if next_t > t_end:
            break
        now = time.perf_counter()
        if next_t > now:
            time.sleep(next_t - now)
        # Zipfian-like hot-set bias: 80% hits go to 20% of objects
        if rng.random() < 0.8:
            idx = rng.randrange(max(1, num_objects // 5))
        else:
            idx = rng.randrange(num_objects)
        try:
            q.put_nowait((next_t, idx))
            scheduled += 1
        except queue.Full:
            dropped += 1

    for _ in threads:
        q.put(None)
    for t in threads:
        t.join(timeout=15.0)

    elapsed = max(0.001, time.perf_counter() - t_start)
    return {
        "workload": f"openloop-get-4k-rps{int(target_rps)}",
        "target_rps": target_rps,
        "achieved_rps": round(len(total_lats) / elapsed, 2),
        "scheduled": scheduled,
        "dropped_client_queue": dropped,
        "errors": errors,
        "wall_s": round(elapsed, 2),
        "service_latency": summarize_latencies_ms(service_lats),
        "coordinated_omission_free_latency": summarize_latencies_ms(total_lats),
    }


def bench_hierarchical_listing(
    hosts: list[str],
    bucket: str,
    total_keys: int,
    seed_workers: int = 16,
    queries: int = 30,
) -> dict[str, Any]:
    """Populate realistic hierarchical Data Lake keys and benchmark ListObjectsV2 patterns."""
    # Seed keys: tenant-00..09 / year=2026 / month=01..12 / part-NNNNNN.parquet
    seed_clients = [
        KeepAliveS3Client(hosts[i % len(hosts)], ACCESS_KEY, SECRET_KEY)
        for i in range(seed_workers)
    ]
    payload = b"PAR1" + b"\x00" * 60

    t_seed0 = time.monotonic()

    def _seed_chunk(wid: int) -> int:
        c = seed_clients[wid]
        ok = 0
        for idx in range(wid, total_keys, seed_workers):
            tenant = idx % 10
            month = (idx // 10) % 12 + 1
            key = f"tenant-{tenant:02d}/year=2026/month={month:02d}/part-{idx:06d}.parquet"
            for attempt in range(5):
                st, _, _ = c.put_object(bucket, key, payload, retry_broken_pipe=True)
                if st == 200:
                    ok += 1
                    break
                if st == 503:
                    time.sleep(0.05 * (attempt + 1))
                    continue
                break
        return ok

    with concurrent.futures.ThreadPoolExecutor(max_workers=seed_workers) as pool:
        seeded = sum(pool.map(_seed_chunk, range(seed_workers)))
    for c in seed_clients:
        c.close()
    seed_s = round(time.monotonic() - t_seed0, 2)

    client = KeepAliveS3Client(hosts[0], ACCESS_KEY, SECRET_KEY)
    try:
        # 1. Full bucket paginated scan (max-keys=1000)
        full_scan_lats: list[float] = []
        full_keys_seen = 0
        for _ in range(min(5, queries)):
            t0 = time.perf_counter()
            token = ""
            seen = 0
            while True:
                st, body = client.list_objects_v2(bucket, max_keys=1000, continuation_token=token)
                if st != 200:
                    raise RuntimeError(f"ListObjectsV2 failed: HTTP {st}")
                root = ET.fromstring(body)
                ns = ""
                if root.tag.startswith("{"):
                    ns = root.tag.split("}")[0] + "}"
                seen += len(root.findall(f"{ns}Contents"))
                trunc = root.findtext(f"{ns}IsTruncated", "false").lower() == "true"
                if not trunc:
                    break
                token = root.findtext(f"{ns}NextContinuationToken", "")
                if not token:
                    break
            full_scan_lats.append((time.perf_counter() - t0) * 1000.0)
            full_keys_seen = seen

        # 2. Narrow prefix query (1 of 120 partitions)
        prefix_lats: list[float] = []
        prefix_keys = 0
        for q in range(queries):
            t0 = time.perf_counter()
            st, body = client.list_objects_v2(
                bucket, prefix=f"tenant-{q % 10:02d}/year=2026/month={(q % 12) + 1:02d}/", max_keys=1000
            )
            if st != 200:
                raise RuntimeError(f"Prefix ListObjectsV2 failed: HTTP {st}")
            prefix_lats.append((time.perf_counter() - t0) * 1000.0)
            if q == 0:
                root = ET.fromstring(body)
                ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
                prefix_keys = len(root.findall(f"{ns}Contents"))

        # 3. Delimiter='/' common-prefix rollup (top-level tenant folders)
        delim_lats: list[float] = []
        common_prefixes = 0
        for q in range(queries):
            t0 = time.perf_counter()
            st, body = client.list_objects_v2(bucket, delimiter="/", max_keys=1000)
            if st != 200:
                raise RuntimeError(f"Delimiter ListObjectsV2 failed: HTTP {st}")
            delim_lats.append((time.perf_counter() - t0) * 1000.0)
            if q == 0:
                root = ET.fromstring(body)
                ns = root.tag.split("}")[0] + "}" if root.tag.startswith("{") else ""
                common_prefixes = len(root.findall(f"{ns}CommonPrefixes"))
    finally:
        client.close()

    full_avg_ms = summarize_latencies_ms(full_scan_lats)["avg_ms"] or 1.0
    return {
        "workload": f"hierarchical-list-{total_keys}",
        "seeded_keys": seeded,
        "seed_wall_s": seed_s,
        "full_scan_keys_seen": full_keys_seen,
        "full_scan_keys_s": round((full_keys_seen / full_avg_ms) * 1000.0, 1),
        "full_scan_latency": summarize_latencies_ms(full_scan_lats),
        "narrow_prefix_keys": prefix_keys,
        "narrow_prefix_latency": summarize_latencies_ms(prefix_lats),
        "delimiter_common_prefixes": common_prefixes,
        "delimiter_rollup_latency": summarize_latencies_ms(delim_lats),
    }


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    default_rustfs = shutil.which("rustfs") or "/tmp/sanguine-bench-tools/rustfs"
    default_minio = shutil.which("minio") or "/opt/homebrew/bin/minio"

    ap = argparse.ArgumentParser(
        description="Run CAS contention, open-loop latency, and hierarchical listing benchmarks."
    )
    ap.add_argument("--targets", default="sanguine,rustfs,minio,sanguine-3node")
    ap.add_argument("--sanguine-bin", default=str(root / "sanguine"))
    ap.add_argument("--rustfs-bin", default=default_rustfs)
    ap.add_argument("--minio-bin", default=default_minio)
    ap.add_argument("--cas-rounds", type=int, default=60)
    ap.add_argument("--cas-concurrency", type=int, default=16)
    ap.add_argument("--cas-counter-secs", type=float, default=8.0)
    ap.add_argument("--openloop-rps", type=float, default=1500.0)
    ap.add_argument("--openloop-secs", type=float, default=10.0)
    ap.add_argument("--list-keys", type=int, default=10000)
    ap.add_argument("--base-port", type=int, default=20300)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    out_dir = Path(args.out).resolve() if args.out else Path(tempfile.mkdtemp(prefix="sanguine-cas-bench-"))
    out_dir.mkdir(parents=True, exist_ok=True)

    all_results: dict[str, Any] = {}
    port_cursor = args.base_port

    for target in targets:
        print(f"\n=== [{target}] CAS + Open-Loop + Hierarchical Listing ===", flush=True)
        running = start_target(
            target,
            Path(args.sanguine_bin).resolve(),
            Path(args.rustfs_bin).resolve(),
            Path(args.minio_bin).resolve(),
            port_cursor,
            {},
        )
        port_cursor += 6
        try:
            setup_c = KeepAliveS3Client(running.hosts[0], ACCESS_KEY, SECRET_KEY)
            for b in ("cas-bench", "openloop-bench", "list-bench"):
                st = setup_c.create_bucket(b)
                if st not in (200, 409):
                    raise RuntimeError(f"CreateBucket {b} failed on {target}: HTTP {st}")
            setup_c.close()

            print(f"  [1/4] If-None-Match:* CAS race (c={args.cas_concurrency}, rounds={args.cas_rounds})...", flush=True)
            r_inm = bench_cas_if_none_match(running.hosts, "cas-bench", args.cas_concurrency, args.cas_rounds)
            print(
                f"        commits/s={r_inm['commits_s']}, attempts/s={r_inm['attempts_s']}, "
                f"p50={r_inm['latency']['p50_ms']}ms, p99={r_inm['latency']['p99_ms']}ms, "
                f"dup_winners={r_inm['duplicate_winners']}, 503={r_inm['transient_503']} "
                f"(slowdown={r_inm['slowdown_503']}), unexpected_errs={r_inm['unexpected_errors']}, "
                f"linearizable={r_inm['linearizable']}",
                flush=True,
            )

            print(f"  [2/4] If-Match:<etag> CAS counter (c={args.cas_concurrency}, {args.cas_counter_secs}s)...", flush=True)
            r_im = bench_cas_if_match_counter(
                running.hosts, "cas-bench", args.cas_concurrency, args.cas_counter_secs
            )
            print(
                f"        commits/s={r_im['commits_s']}, conflicts={r_im['conflicts']}, "
                f"errors={r_im['errors']}, final={r_im['final_counter']}/{r_im['commits']}, "
                f"lost_updates={r_im['lost_updates']}, linearizable={r_im['linearizable']}, "
                f"p99={r_im['commit_latency']['p99_ms']}ms",
                flush=True,
            )

            print(f"  [3/4] Open-loop Poisson GET 4KiB (target={args.openloop_rps} rps, {args.openloop_secs}s)...", flush=True)
            r_ol = bench_open_loop_get(
                running.hosts, "openloop-bench", args.openloop_rps, args.openloop_secs
            )
            ol_lat = r_ol["coordinated_omission_free_latency"]
            print(
                f"        achieved={r_ol['achieved_rps']} rps, p50={ol_lat['p50_ms']}ms, "
                f"p99={ol_lat['p99_ms']}ms, p99.9={ol_lat['p999_ms']}ms, max={ol_lat['max_ms']}ms, errs={r_ol['errors']}",
                flush=True,
            )

            print(f"  [4/4] Hierarchical Data Lake Listing ({args.list_keys} keys)...", flush=True)
            r_lst = bench_hierarchical_listing(running.hosts, "list-bench", args.list_keys)
            print(
                f"        full_scan={r_lst['full_scan_keys_s']} keys/s "
                f"(p50={r_lst['full_scan_latency']['p50_ms']}ms), "
                f"narrow_prefix p50={r_lst['narrow_prefix_latency']['p50_ms']}ms, "
                f"delim='/' p50={r_lst['delimiter_rollup_latency']['p50_ms']}ms "
                f"(prefixes={r_lst['delimiter_common_prefixes']})",
                flush=True,
            )

            all_results[target] = {
                "cas_if_none_match": r_inm,
                "cas_if_match_counter": r_im,
                "open_loop_get": r_ol,
                "hierarchical_list": r_lst,
            }
        finally:
            running.stop()

    (out_dir / "cas_results.json").write_text(json.dumps(all_results, indent=2) + "\n", encoding="utf-8")
    print(f"\nSaved CAS/Open-Loop/Listing results to: {out_dir / 'cas_results.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
