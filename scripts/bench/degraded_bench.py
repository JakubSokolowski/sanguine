#!/usr/bin/env python3
"""Degraded-Cluster & Fault-Injection Resilience Benchmarks (M15.4).

Measures throughput, p99 latency, MTTR (recovery time), and strict correctness
(zero data loss / zero stale reads / zero corruption) under real live failures:

1. Sanguine 3-Node EC (2+1): Follower SIGKILL -> degraded RS reconstruction reads ->
   restart & background anti-entropy healing MTTR.
2. Sanguine 3-Node EC (2+1): Active Raft Leader SIGKILL -> election failover MTTR &
   strict linearizable write continuity (0 lost committed writes, 0 stale reads).
3. Sanguine 3-Node EC (2+1): Live online cluster membership rotation (`3 -> 4 -> 3` via
   Raft §6 Joint Consensus) under continuous foreground S3 traffic.
4. Sanguine 3-Node EC (2+1): Heavy overwrite/delete churn + two-phase background GC
   reclamation & foreground p99 latency impact.
5. Degraded-Drive EC Read Comparison: Sanguine 3-Node EC (1 killed node) vs RustFS 4-drive
   EC (1 removed drive) vs MinIO 4-drive EC (1 removed drive).
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
import urllib.request
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

from run_bench import ACCESS_KEY, SECRET_KEY, dir_size_bytes, start_target, wait_http_ready
from s3_client import KeepAliveS3Client, parse_prometheus_metrics, summarize_latencies_ms


def scrape_metrics(host: str) -> dict[str, float]:
    try:
        with urllib.request.urlopen(f"http://{host}/metrics", timeout=1.5) as resp:
            return parse_prometheus_metrics(resp.read().decode("utf-8", errors="replace"))
    except Exception:
        return {}


def get_healthz(host: str) -> dict[str, Any]:
    try:
        with urllib.request.urlopen(f"http://{host}/healthz", timeout=1.5) as resp:
            return json.loads(resp.read().decode("utf-8", errors="replace"))
    except Exception:
        return {}


def spawn_sanguine_node(
    sanguine_bin: Path,
    node_id: str,
    port: int,
    peers: str,
    data_dir: Path,
    log_path: Path,
    extra_env: dict[str, str] | None = None,
) -> subprocess.Popen[bytes]:
    env = os.environ.copy()
    env.update(
        {
            "NODE_ID": node_id,
            "PORT": str(port),
            "PEERS": peers,
            "DATA_DIR": str(data_dir),
            "SANGUINE_ACCESS_KEY": ACCESS_KEY,
            "SANGUINE_SECRET_KEY": SECRET_KEY,
            "SANGUINE_AUTH_MODE": "sigv4",
            "SANGUINE_STORAGE_MODE": "ec",
            "SANGUINE_EC_DATA_SHARDS": "2",
            "SANGUINE_EC_PARITY_SHARDS": "1",
            "SANGUINE_REPAIR_INTERVAL_MS": "250",
            "SANGUINE_GC_INTERVAL_MS": "250",
            "SANGUINE_GC_GRACE_MS": "1500",
        }
    )
    if extra_env:
        env.update(extra_env)
    lf = open(log_path, "ab")
    p = subprocess.Popen([str(sanguine_bin)], env=env, stdout=lf, stderr=subprocess.STDOUT)
    lf.close()
    return p


def scenario_follower_kill_ec_degraded(sanguine_bin: Path, base_port: int) -> dict[str, Any]:
    """Scenario 1: Healthy baseline -> Follower SIGKILL -> Degraded EC reads -> Restart & Heal."""
    work_dir = Path(tempfile.mkdtemp(prefix="sanguine-deg-ec-"))
    ports = [base_port, base_port + 1, base_port + 2]
    hosts = [f"127.0.0.1:{pt}" for pt in ports]
    procs: list[subprocess.Popen[bytes]] = []
    data_dirs = [work_dir / f"n{i}" for i in (1, 2, 3)]
    log_paths = [work_dir / f"n{i}.log" for i in (1, 2, 3)]

    def _peers_for(idx: int) -> str:
        return ",".join(f"sanguine-{j}@127.0.0.1:{ports[j - 1]}" for j in (1, 2, 3) if j != idx)

    try:
        for idx in (1, 2, 3):
            data_dirs[idx - 1].mkdir(parents=True, exist_ok=True)
            procs.append(
                spawn_sanguine_node(
                    sanguine_bin,
                    f"sanguine-{idx}",
                    ports[idx - 1],
                    _peers_for(idx),
                    data_dirs[idx - 1],
                    log_paths[idx - 1],
                )
            )
        wait_http_ready(
            f"http://{hosts[0]}/healthz",
            lambda code, body: code == 200 and re.search(r'"leader_id":[1-3]', body) is not None,
        )

        # Find current leader so we kill a follower first
        hz = get_healthz(hosts[0])
        leader_id = int(hz.get("leader_id", 1))
        victim_idx = 1 if leader_id != 1 else 2  # 1-based node id
        survivor_hosts = [hosts[i] for i in range(3) if (i + 1) != victim_idx]

        c = KeepAliveS3Client(survivor_hosts[0], ACCESS_KEY, SECRET_KEY)
        c.create_bucket("deg-ec")

        # Seed 80 objects (64 KiB each = 5 MiB total) so EC 2+1 shards span all 3 nodes
        expected_hashes: dict[str, str] = {}
        for i in range(80):
            payload = os.urandom(64 * 1024)
            key = f"obj-{i:04d}.bin"
            st, _, _ = c.put_object("deg-ec", key, payload)
            if st != 200:
                raise RuntimeError(f"Seed PUT {key} failed: HTTP {st}")
            expected_hashes[key] = hashlib.sha256(payload).hexdigest()
        c.close()

        def _measure_reads(target_hosts: list[str], dur_s: float, workers: int = 8) -> dict[str, Any]:
            deadline = time.monotonic() + dur_s
            lats: list[float] = []
            ok = 0
            corrupt = 0
            errs = 0
            lock = threading.Lock()
            keys = list(expected_hashes.keys())

            def _w(wid: int) -> None:
                nonlocal ok, corrupt, errs
                cli = KeepAliveS3Client(target_hosts[wid % len(target_hosts)], ACCESS_KEY, SECRET_KEY)
                l_l: list[float] = []
                l_ok = l_cor = l_err = 0
                idx = wid
                try:
                    while time.monotonic() < deadline:
                        k = keys[idx % len(keys)]
                        idx += workers
                        t0 = time.perf_counter()
                        try:
                            st, _, body = cli.get_object("deg-ec", k)
                            dt = (time.perf_counter() - t0) * 1000.0
                            if st == 200:
                                if hashlib.sha256(body).hexdigest() == expected_hashes[k]:
                                    l_ok += 1
                                    l_l.append(dt)
                                else:
                                    l_cor += 1
                            else:
                                l_err += 1
                        except Exception:
                            l_err += 1
                finally:
                    cli.close()
                    with lock:
                        lats.extend(l_l)
                        ok += l_ok
                        corrupt += l_cor
                        errs += l_err

            t0 = time.monotonic()
            ts = [threading.Thread(target=_w, args=(w,)) for w in range(workers)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()
            elapsed = max(0.001, time.monotonic() - t0)
            return {
                "ops_s": round(ok / elapsed, 2),
                "mib_s": round((ok * 64.0 / 1024.0) / elapsed, 2),
                "ok": ok,
                "corrupt": corrupt,
                "errors": errs,
                "latency": summarize_latencies_ms(lats),
            }

        # Phase A: Healthy 3-node reads
        healthy = _measure_reads(hosts, 6.0)
        recon_before = sum(
            scrape_metrics(h).get("sanguine_ec_shards_reconstructed_total", 0.0) for h in survivor_hosts
        )

        # Phase B: SIGKILL follower + wipe its blobs to force real EC reconstruction & healing on restart
        procs[victim_idx - 1].send_signal(signal.SIGKILL)
        procs[victim_idx - 1].wait(timeout=5.0)
        shutil.rmtree(data_dirs[victim_idx - 1], ignore_errors=True)
        data_dirs[victim_idx - 1].mkdir(parents=True, exist_ok=True)
        time.sleep(0.3)

        degraded = _measure_reads(survivor_hosts, 6.0)
        recon_after = sum(
            scrape_metrics(h).get("sanguine_ec_shards_reconstructed_total", 0.0) for h in survivor_hosts
        )

        # Also verify 100% of all 80 keys are intact in degraded mode
        vc = KeepAliveS3Client(survivor_hosts[0], ACCESS_KEY, SECRET_KEY)
        verified_intact = 0
        for k, exp_h in expected_hashes.items():
            st, _, body = vc.get_object("deg-ec", k)
            if st == 200 and hashlib.sha256(body).hexdigest() == exp_h:
                verified_intact += 1
        vc.close()

        # Phase C: Restart wiped node and measure MTTR + anti-entropy shard healing
        rep_before = sum(scrape_metrics(h).get("sanguine_ec_shards_repaired_total", 0.0) for h in hosts)
        t_restart = time.monotonic()
        procs[victim_idx - 1] = spawn_sanguine_node(
            sanguine_bin,
            f"sanguine-{victim_idx}",
            ports[victim_idx - 1],
            _peers_for(victim_idx),
            data_dirs[victim_idx - 1],
            log_paths[victim_idx - 1],
        )
        wait_http_ready(
            f"http://{hosts[victim_idx - 1]}/healthz",
            lambda code, body: code == 200 and re.search(r'"leader_id":[1-3]', body) is not None,
            timeout_s=20.0,
        )
        node_ready_mttr_ms = round((time.monotonic() - t_restart) * 1000.0, 1)

        # Measure foreground reads during healing
        healing_reads = _measure_reads(hosts, 6.0)
        rep_after = sum(scrape_metrics(h).get("sanguine_ec_shards_repaired_total", 0.0) for h in hosts)

        return {
            "scenario": "sanguine_3node_ec_follower_kill_and_heal",
            "victim_node": f"sanguine-{victim_idx}",
            "healthy_reads": healthy,
            "degraded_reads": degraded,
            "healing_reads": healing_reads,
            "degraded_throughput_ratio": round(degraded["ops_s"] / max(0.01, healthy["ops_s"]), 2),
            "ec_shards_reconstructed_during_degraded": int(recon_after - recon_before),
            "ec_shards_repaired_after_restart": int(rep_after - rep_before),
            "node_rejoin_mttr_ms": node_ready_mttr_ms,
            "all_keys_intact": verified_intact,
            "total_keys": len(expected_hashes),
            "data_loss": len(expected_hashes) - verified_intact,
        }
    finally:
        for p in procs:
            try:
                p.kill()
                p.wait(timeout=3.0)
            except Exception:
                pass
        shutil.rmtree(work_dir, ignore_errors=True)


def scenario_leader_kill_failover(sanguine_bin: Path, base_port: int) -> dict[str, Any]:
    """Scenario 2: SIGKILL active Raft leader during continuous linearizable writes & measure MTTR."""
    work_dir = Path(tempfile.mkdtemp(prefix="sanguine-deg-leader-"))
    ports = [base_port, base_port + 1, base_port + 2]
    hosts = [f"127.0.0.1:{pt}" for pt in ports]
    procs: list[subprocess.Popen[bytes]] = []
    data_dirs = [work_dir / f"n{i}" for i in (1, 2, 3)]
    log_paths = [work_dir / f"n{i}.log" for i in (1, 2, 3)]

    def _peers_for(idx: int) -> str:
        return ",".join(f"sanguine-{j}@127.0.0.1:{ports[j - 1]}" for j in (1, 2, 3) if j != idx)

    try:
        for idx in (1, 2, 3):
            data_dirs[idx - 1].mkdir(parents=True, exist_ok=True)
            procs.append(
                spawn_sanguine_node(
                    sanguine_bin,
                    f"sanguine-{idx}",
                    ports[idx - 1],
                    _peers_for(idx),
                    data_dirs[idx - 1],
                    log_paths[idx - 1],
                )
            )
        wait_http_ready(
            f"http://{hosts[0]}/healthz",
            lambda code, body: code == 200 and re.search(r'"leader_id":[1-3]', body) is not None,
        )
        hz = get_healthz(hosts[0])
        leader_id = int(hz.get("leader_id", 1))
        survivor_hosts = [hosts[i] for i in range(3) if (i + 1) != leader_id]

        c = KeepAliveS3Client(survivor_hosts[0], ACCESS_KEY, SECRET_KEY)
        for _ in range(20):
            if c.create_bucket("failover") in (200, 409):
                break
            time.sleep(0.15)

        committed: dict[str, bytes] = {}
        pre_lats: list[float] = []
        post_lats: list[float] = []
        stale_reads = 0

        # Pre-failover writes
        for seq in range(25):
            key = f"seq-{seq:05d}"
            val = f"val-{seq}-pre".encode()
            t0 = time.perf_counter()
            st, _, _ = c.put_object("failover", key, val)
            if st == 200:
                pre_lats.append((time.perf_counter() - t0) * 1000.0)
                committed[key] = val
        c.close()

        # SIGKILL current leader and immediately hammer survivors until first write commits
        t_kill = time.perf_counter()
        procs[leader_id - 1].send_signal(signal.SIGKILL)
        procs[leader_id - 1].wait(timeout=5.0)

        first_post_commit_ms: float | None = None
        failover_errors = 0
        seq = 25
        deadline = time.perf_counter() + 12.0
        while time.perf_counter() < deadline and len(post_lats) < 25:
            h = survivor_hosts[seq % len(survivor_hosts)]
            cli = KeepAliveS3Client(h, ACCESS_KEY, SECRET_KEY, timeout=3.0)
            key = f"seq-{seq:05d}"
            val = f"val-{seq}-post".encode()
            t0 = time.perf_counter()
            try:
                st, _, _ = cli.put_object("failover", key, val)
                dt = (time.perf_counter() - t0) * 1000.0
                if st == 200:
                    if first_post_commit_ms is None:
                        first_post_commit_ms = round((time.perf_counter() - t_kill) * 1000.0, 1)
                    post_lats.append(dt)
                    committed[key] = val
                    # Linearizable read-after-write on the OTHER survivor
                    other_h = survivor_hosts[(seq + 1) % len(survivor_hosts)]
                    oc = KeepAliveS3Client(other_h, ACCESS_KEY, SECRET_KEY, timeout=3.0)
                    gst, _, gbody = oc.get_object("failover", key)
                    oc.close()
                    if gst != 200 or gbody != val:
                        stale_reads += 1
                    seq += 1
                else:
                    failover_errors += 1
                    time.sleep(0.05)
            except Exception:
                failover_errors += 1
                time.sleep(0.05)
            finally:
                cli.close()

        # Verify ALL committed writes (pre + post) survive after leader kill
        vc = KeepAliveS3Client(survivor_hosts[0], ACCESS_KEY, SECRET_KEY)
        lost_writes = 0
        for k, exp_v in committed.items():
            st, _, body = vc.get_object("failover", k)
            if st != 200 or body != exp_v:
                lost_writes += 1
        vc.close()

        return {
            "scenario": "sanguine_3node_leader_kill_failover",
            "killed_leader": f"sanguine-{leader_id}",
            "failover_mttr_ms": first_post_commit_ms,
            "transient_errors_during_election": failover_errors,
            "committed_total": len(committed),
            "lost_committed_writes": lost_writes,
            "stale_reads": stale_reads,
            "pre_failover_put_latency": summarize_latencies_ms(pre_lats),
            "post_failover_put_latency": summarize_latencies_ms(post_lats),
        }
    finally:
        for p in procs:
            try:
                p.kill()
                p.wait(timeout=3.0)
            except Exception:
                pass
        shutil.rmtree(work_dir, ignore_errors=True)


def scenario_online_membership_rotation(sanguine_bin: Path, base_port: int) -> dict[str, Any]:
    """Scenario 3: Live 3 -> 4 -> 3 Raft §6 Joint Consensus membership rotation under load."""
    work_dir = Path(tempfile.mkdtemp(prefix="sanguine-deg-memb-"))
    ports = [base_port, base_port + 1, base_port + 2, base_port + 3]
    hosts = [f"127.0.0.1:{pt}" for pt in ports]
    procs: list[subprocess.Popen[bytes]] = []
    data_dirs = [work_dir / f"n{i}" for i in (1, 2, 3, 4)]
    log_paths = [work_dir / f"n{i}.log" for i in (1, 2, 3, 4)]

    try:
        # Boot 3 initial voters
        for idx in (1, 2, 3):
            data_dirs[idx - 1].mkdir(parents=True, exist_ok=True)
            peers = ",".join(f"sanguine-{j}@127.0.0.1:{ports[j - 1]}" for j in (1, 2, 3) if j != idx)
            procs.append(
                spawn_sanguine_node(
                    sanguine_bin,
                    f"sanguine-{idx}",
                    ports[idx - 1],
                    peers,
                    data_dirs[idx - 1],
                    log_paths[idx - 1],
                    extra_env={"SANGUINE_INITIAL_VOTERS": "1,2,3"},
                )
            )
        wait_http_ready(
            f"http://{hosts[0]}/healthz",
            lambda code, body: code == 200 and re.search(r'"leader_id":[1-3]', body) is not None,
        )

        # Boot 4th non-voting standby
        data_dirs[3].mkdir(parents=True, exist_ok=True)
        peers4 = ",".join(f"sanguine-{j}@127.0.0.1:{ports[j - 1]}" for j in (1, 2, 3))
        procs.append(
            spawn_sanguine_node(
                sanguine_bin,
                "sanguine-4",
                ports[3],
                peers4,
                data_dirs[3],
                log_paths[3],
                extra_env={"SANGUINE_INITIAL_VOTERS": "1,2,3"},
            )
        )
        wait_http_ready(f"http://{hosts[3]}/healthz", lambda code, _b: code == 200)

        setup_c = KeepAliveS3Client(hosts[0], ACCESS_KEY, SECRET_KEY)
        setup_c.create_bucket("memb-bench")
        for i in range(40):
            setup_c.put_object("memb-bench", f"seed-{i:03d}", f"payload-{i}".encode() * 128)
        setup_c.close()

        # Run continuous background GET+PUT traffic while performing 3 -> 4 -> 3 rotation
        stop_ev = threading.Event()
        lats: list[float] = []
        ok_ops = 0
        err_ops = 0
        written_keys: dict[str, bytes] = {}
        lock = threading.Lock()

        def _traffic_worker(wid: int) -> None:
            nonlocal ok_ops, err_ops
            c = KeepAliveS3Client(hosts[wid % 3], ACCESS_KEY, SECRET_KEY)
            seq = 0
            try:
                while not stop_ev.is_set():
                    t0 = time.perf_counter()
                    try:
                        if seq % 4 == 0:
                            k = f"live-{wid}-{seq}"
                            v = f"live-val-{wid}-{seq}".encode() * 64
                            st, _, _ = c.put_object("memb-bench", k, v)
                            dt = (time.perf_counter() - t0) * 1000.0
                            if st == 200:
                                with lock:
                                    ok_ops += 1
                                    lats.append(dt)
                                    written_keys[k] = v
                            else:
                                with lock:
                                    err_ops += 1
                        else:
                            st, _, _ = c.get_object("memb-bench", f"seed-{seq % 40:03d}")
                            dt = (time.perf_counter() - t0) * 1000.0
                            with lock:
                                if st == 200:
                                    ok_ops += 1
                                    lats.append(dt)
                                else:
                                    err_ops += 1
                    except Exception:
                        with lock:
                            err_ops += 1
                    seq += 1
            finally:
                c.close()

        t_start = time.monotonic()
        workers = [threading.Thread(target=_traffic_worker, args=(w,)) for w in range(6)]
        for w in workers:
            w.start()

        time.sleep(1.5)
        admin = KeepAliveS3Client(hosts[0], ACCESS_KEY, SECRET_KEY, timeout=15.0)
        t_add0 = time.perf_counter()
        add_body = json.dumps(
            {"action": "add", "node_id": "sanguine-4", "raft_id": 4, "endpoint": f"sanguine-4@{hosts[3]}"}
        ).encode()
        st_add, _, resp_add = admin.request(
            "POST", "/_admin/cluster/members", body=add_body, headers={"Content-Type": "application/json"}
        )
        add_ms = round((time.perf_counter() - t_add0) * 1000.0, 1)

        time.sleep(2.0)

        t_rem0 = time.perf_counter()
        rem_body = json.dumps({"action": "remove", "node_id": "sanguine-4", "raft_id": 4}).encode()
        st_rem, _, resp_rem = admin.request(
            "POST", "/_admin/cluster/members", body=rem_body, headers={"Content-Type": "application/json"}
        )
        rem_ms = round((time.perf_counter() - t_rem0) * 1000.0, 1)
        admin.close()

        time.sleep(1.5)
        stop_ev.set()
        for w in workers:
            w.join(timeout=5.0)
        elapsed = max(0.001, time.monotonic() - t_start)

        # Verify zero lost committed writes
        vc = KeepAliveS3Client(hosts[0], ACCESS_KEY, SECRET_KEY)
        lost = 0
        for k, exp_v in written_keys.items():
            st, _, body = vc.get_object("memb-bench", k)
            if st != 200 or body != exp_v:
                lost += 1
        vc.close()

        return {
            "scenario": "sanguine_online_membership_3_4_3",
            "add_status": st_add,
            "add_duration_ms": add_ms,
            "remove_status": st_rem,
            "remove_duration_ms": rem_ms,
            "foreground_ops_s": round(ok_ops / elapsed, 2),
            "foreground_ok_ops": ok_ops,
            "foreground_errors": err_ops,
            "foreground_latency": summarize_latencies_ms(lats),
            "committed_live_puts": len(written_keys),
            "lost_writes": lost,
        }
    finally:
        for p in procs:
            try:
                p.kill()
                p.wait(timeout=3.0)
            except Exception:
                pass
        shutil.rmtree(work_dir, ignore_errors=True)


def scenario_gc_churn_reclamation(sanguine_bin: Path, base_port: int) -> dict[str, Any]:
    """Scenario 4: Heavy overwrite/delete churn + two-phase background GC reclamation."""
    work_dir = Path(tempfile.mkdtemp(prefix="sanguine-deg-gc-"))
    ports = [base_port, base_port + 1, base_port + 2]
    hosts = [f"127.0.0.1:{pt}" for pt in ports]
    procs: list[subprocess.Popen[bytes]] = []
    data_dirs = [work_dir / f"n{i}" for i in (1, 2, 3)]
    log_paths = [work_dir / f"n{i}.log" for i in (1, 2, 3)]

    try:
        for idx in (1, 2, 3):
            data_dirs[idx - 1].mkdir(parents=True, exist_ok=True)
            peers = ",".join(f"sanguine-{j}@127.0.0.1:{ports[j - 1]}" for j in (1, 2, 3) if j != idx)
            procs.append(
                spawn_sanguine_node(
                    sanguine_bin,
                    f"sanguine-{idx}",
                    ports[idx - 1],
                    peers,
                    data_dirs[idx - 1],
                    log_paths[idx - 1],
                )
            )
        wait_http_ready(
            f"http://{hosts[0]}/healthz",
            lambda code, body: code == 200 and re.search(r'"leader_id":[1-3]', body) is not None,
        )

        c = KeepAliveS3Client(hosts[0], ACCESS_KEY, SECRET_KEY)
        c.create_bucket("gc-churn")

        # Write 120 x 256 KiB objects (~30 MiB logical -> ~45 MiB EC 2+1), then overwrite 2x and delete 80%
        lats: list[float] = []
        for round_idx in range(3):
            for i in range(40):
                payload = os.urandom(256 * 1024)
                t0 = time.perf_counter()
                st, _, _ = c.put_object("gc-churn", f"churn-{i:03d}.bin", payload)
                if st == 200:
                    lats.append((time.perf_counter() - t0) * 1000.0)
        peak_disk_mib = round(dir_size_bytes(data_dirs) / (1024 * 1024), 2)

        for i in range(32):
            c.delete_object("gc-churn", f"churn-{i:03d}.bin")
        c.close()

        # Wait for grace window + background GC sweeps
        time.sleep(3.5)
        post_gc_disk_mib = round(dir_size_bytes(data_dirs) / (1024 * 1024), 2)
        reclaimed_blobs = sum(
            scrape_metrics(h).get("sanguine_blob_gc_reclaimed_total", 0.0) for h in hosts
        )
        reclaimed_pct = (
            round(((peak_disk_mib - post_gc_disk_mib) / peak_disk_mib) * 100.0, 1)
            if peak_disk_mib > 0
            else 0.0
        )

        return {
            "scenario": "sanguine_3node_gc_churn_reclamation",
            "peak_disk_mib": peak_disk_mib,
            "post_gc_disk_mib": post_gc_disk_mib,
            "disk_reclaimed_pct": reclaimed_pct,
            "gc_blobs_reclaimed_total": int(reclaimed_blobs),
            "churn_put_256k_latency": summarize_latencies_ms(lats),
        }
    finally:
        for p in procs:
            try:
                p.kill()
                p.wait(timeout=3.0)
            except Exception:
                pass
        shutil.rmtree(work_dir, ignore_errors=True)


def scenario_jbod4_degraded_drive(
    target: str,
    sanguine_bin: Path,
    rustfs_bin: Path,
    minio_bin: Path,
    base_port: int,
) -> dict[str, Any]:
    """Scenario 5: Compare RustFS 4-drive EC & MinIO 4-drive EC with 1 failed/wiped drive."""
    running = start_target(target, sanguine_bin, rustfs_bin, minio_bin, base_port, {})
    try:
        c = KeepAliveS3Client(running.hosts[0], ACCESS_KEY, SECRET_KEY)
        c.create_bucket("deg-ec")
        expected_hashes: dict[str, str] = {}
        for i in range(80):
            payload = os.urandom(64 * 1024)
            key = f"obj-{i:04d}.bin"
            st, _, _ = c.put_object("deg-ec", key, payload)
            if st != 200:
                raise RuntimeError(f"{target} seed PUT failed: HTTP {st}")
            expected_hashes[key] = hashlib.sha256(payload).hexdigest()
        c.close()

        def _measure_reads(dur_s: float, workers: int = 8) -> dict[str, Any]:
            deadline = time.monotonic() + dur_s
            lats: list[float] = []
            ok = corrupt = errs = 0
            lock = threading.Lock()
            keys = list(expected_hashes.keys())

            def _w(wid: int) -> None:
                nonlocal ok, corrupt, errs
                cli = KeepAliveS3Client(running.hosts[0], ACCESS_KEY, SECRET_KEY)
                l_l: list[float] = []
                l_ok = l_cor = l_err = 0
                idx = wid
                try:
                    while time.monotonic() < deadline:
                        k = keys[idx % len(keys)]
                        idx += workers
                        t0 = time.perf_counter()
                        try:
                            st, _, body = cli.get_object("deg-ec", k)
                            dt = (time.perf_counter() - t0) * 1000.0
                            if st == 200:
                                if hashlib.sha256(body).hexdigest() == expected_hashes[k]:
                                    l_ok += 1
                                    l_l.append(dt)
                                else:
                                    l_cor += 1
                            else:
                                l_err += 1
                        except Exception:
                            l_err += 1
                finally:
                    cli.close()
                    with lock:
                        lats.extend(l_l)
                        ok += l_ok
                        corrupt += l_cor
                        errs += l_err

            t0 = time.monotonic()
            ts = [threading.Thread(target=_w, args=(w,)) for w in range(workers)]
            for t in ts:
                t.start()
            for t in ts:
                t.join()
            elapsed = max(0.001, time.monotonic() - t0)
            return {
                "ops_s": round(ok / elapsed, 2),
                "mib_s": round((ok * 64.0 / 1024.0) / elapsed, 2),
                "ok": ok,
                "corrupt": corrupt,
                "errors": errs,
                "latency": summarize_latencies_ms(lats),
            }

        healthy = _measure_reads(6.0)
        # Simulate single-drive loss by wiping disk3's contents (leaves 3/4 EC drives online)
        disk3 = running.data_dirs[-1]
        for child in list(disk3.iterdir()):
            if child.is_dir():
                shutil.rmtree(child, ignore_errors=True)
            else:
                try:
                    child.unlink()
                except OSError:
                    pass
        time.sleep(0.3)

        degraded = _measure_reads(6.0)
        vc = KeepAliveS3Client(running.hosts[0], ACCESS_KEY, SECRET_KEY)
        intact = 0
        for k, exp_h in expected_hashes.items():
            st, _, body = vc.get_object("deg-ec", k)
            if st == 200 and hashlib.sha256(body).hexdigest() == exp_h:
                intact += 1
        vc.close()

        return {
            "scenario": f"{target}_single_drive_loss",
            "healthy_reads": healthy,
            "degraded_reads": degraded,
            "degraded_throughput_ratio": round(degraded["ops_s"] / max(0.01, healthy["ops_s"]), 2),
            "all_keys_intact": intact,
            "total_keys": len(expected_hashes),
            "data_loss": len(expected_hashes) - intact,
        }
    finally:
        running.stop()


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    default_rustfs = shutil.which("rustfs") or "/tmp/sanguine-bench-tools/rustfs"
    default_minio = shutil.which("minio") or "/opt/homebrew/bin/minio"

    ap = argparse.ArgumentParser(description="Run degraded-cluster & fault-injection resilience benchmarks.")
    ap.add_argument("--sanguine-bin", default=str(root / "sanguine"))
    ap.add_argument("--rustfs-bin", default=default_rustfs)
    ap.add_argument("--minio-bin", default=default_minio)
    ap.add_argument("--base-port", type=int, default=21300)
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    sanguine_bin = Path(args.sanguine_bin).resolve()
    rustfs_bin = Path(args.rustfs_bin).resolve()
    minio_bin = Path(args.minio_bin).resolve()
    out_dir = Path(args.out).resolve() if args.out else Path(tempfile.mkdtemp(prefix="sanguine-degraded-"))
    out_dir.mkdir(parents=True, exist_ok=True)

    results: dict[str, Any] = {}
    p = args.base_port

    print("=== [1/6] Sanguine 3-Node EC (2+1): Follower SIGKILL -> Degraded Reads -> Restart & Heal ===", flush=True)
    r1 = scenario_follower_kill_ec_degraded(sanguine_bin, p)
    results["sanguine_ec_follower_kill"] = r1
    p += 10
    print(
        f"    healthy={r1['healthy_reads']['ops_s']} ops/s (p99={r1['healthy_reads']['latency']['p99_ms']}ms, errs={r1['healthy_reads']['errors']}) -> "
        f"degraded={r1['degraded_reads']['ops_s']} ops/s (p99={r1['degraded_reads']['latency']['p99_ms']}ms, errs={r1['degraded_reads']['errors']}, "
        f"ratio={r1['degraded_throughput_ratio']}x), recon={r1['ec_shards_reconstructed_during_degraded']}, "
        f"repaired={r1['ec_shards_repaired_after_restart']}, rejoin_mttr={r1['node_rejoin_mttr_ms']}ms, "
        f"data_loss={r1['data_loss']}",
        flush=True,
    )

    print("=== [2/6] Sanguine 3-Node EC (2+1): Leader SIGKILL -> Failover MTTR & Linearizability ===", flush=True)
    r2 = scenario_leader_kill_failover(sanguine_bin, p)
    results["sanguine_leader_kill"] = r2
    p += 10
    print(
        f"    failover_mttr={r2['failover_mttr_ms']}ms, transient_errs={r2['transient_errors_during_election']}, "
        f"lost_writes={r2['lost_committed_writes']}, stale_reads={r2['stale_reads']}",
        flush=True,
    )

    print("=== [3/6] Sanguine 3-Node EC (2+1): Live Online Membership Rotation (3 -> 4 -> 3) ===", flush=True)
    r3 = scenario_online_membership_rotation(sanguine_bin, p)
    results["sanguine_membership_3_4_3"] = r3
    p += 10
    print(
        f"    add={r3['add_status']} ({r3['add_duration_ms']}ms), rem={r3['remove_status']} ({r3['remove_duration_ms']}ms), "
        f"fg={r3['foreground_ops_s']} ops/s (p99={r3['foreground_latency']['p99_ms']}ms, fg_errs={r3['foreground_errors']}), lost={r3['lost_writes']}",
        flush=True,
    )

    print("=== [4/6] Sanguine 3-Node EC (2+1): Heavy Churn & Background GC Reclamation ===", flush=True)
    r4 = scenario_gc_churn_reclamation(sanguine_bin, p)
    results["sanguine_gc_churn"] = r4
    p += 10
    print(
        f"    peak={r4['peak_disk_mib']} MiB -> post_gc={r4['post_gc_disk_mib']} MiB "
        f"(-{r4['disk_reclaimed_pct']}%, reclaimed_blobs={r4['gc_blobs_reclaimed_total']}), "
        f"churn_p99={r4['churn_put_256k_latency']['p99_ms']}ms",
        flush=True,
    )

    if rustfs_bin.exists():
        print("=== [5/6] RustFS 4-Drive EC: Single-Drive Loss Degraded Reads ===", flush=True)
        r5 = scenario_jbod4_degraded_drive("rustfs-jbod4", sanguine_bin, rustfs_bin, minio_bin, p)
        results["rustfs_jbod4_drive_loss"] = r5
        p += 10
        print(
            f"    healthy={r5['healthy_reads']['ops_s']} ops/s (p99={r5['healthy_reads']['latency']['p99_ms']}ms, errs={r5['healthy_reads']['errors']}) -> "
            f"degraded={r5['degraded_reads']['ops_s']} ops/s (p99={r5['degraded_reads']['latency']['p99_ms']}ms, errs={r5['degraded_reads']['errors']}, "
            f"ratio={r5['degraded_throughput_ratio']}x), data_loss={r5['data_loss']}",
            flush=True,
        )

    if minio_bin.exists():
        print("=== [6/6] MinIO 4-Drive EC: Single-Drive Loss Degraded Reads ===", flush=True)
        r6 = scenario_jbod4_degraded_drive("minio-jbod4", sanguine_bin, rustfs_bin, minio_bin, p)
        results["minio_jbod4_drive_loss"] = r6
        p += 10
        print(
            f"    healthy={r6['healthy_reads']['ops_s']} ops/s (p99={r6['healthy_reads']['latency']['p99_ms']}ms, errs={r6['healthy_reads']['errors']}) -> "
            f"degraded={r6['degraded_reads']['ops_s']} ops/s (p99={r6['degraded_reads']['latency']['p99_ms']}ms, errs={r6['degraded_reads']['errors']}, "
            f"ratio={r6['degraded_throughput_ratio']}x), data_loss={r6['data_loss']}",
            flush=True,
        )

    (out_dir / "degraded_results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"\nSaved degraded resilience results to: {out_dir / 'degraded_results.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
