#!/usr/bin/env python3
"""Degraded-Cluster & Fault-Injection Resilience Benchmarks.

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
from collections import Counter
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


_U64 = (1 << 64) - 1


def object_key_hash(bucket: str, key: str) -> int:
    """The placement hash of `sanguine.shard.hash_object_key`: FNV-1a, then one splitmix64 step."""
    h = 14695981039346656037
    for b in bucket.encode() + b"\xff" + key.encode():
        h = ((h ^ b) * 1099511628211) & _U64
    z = h ^ (h >> 30)
    z = (z * 0xBF58476D1CE4E5B9) & _U64
    z ^= z >> 27
    z = (z * 0x94D049BB133111EB) & _U64
    return z ^ (z >> 31)


def get_shards(host: str) -> list[dict[str, Any]]:
    """The Raft groups as `host` sees them: hash range and current leader of each."""
    c = KeepAliveS3Client(host, ACCESS_KEY, SECRET_KEY, timeout=3.0)
    try:
        st, _, body = c.request("GET", "/_admin/cluster/shards")
        return json.loads(body)["shards"] if st == 200 else []
    except Exception:
        return []
    finally:
        c.close()


def wait_all_groups_led(host: str, timeout_s: float = 20.0) -> list[dict[str, Any]]:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        shards = get_shards(host)
        if shards and all(sh.get("leader_id") for sh in shards):
            return shards
        time.sleep(0.1)
    raise RuntimeError("some Raft group never elected a leader")


def group_of(shards: list[dict[str, Any]], bucket: str, key: str) -> int:
    h = object_key_hash(bucket, key)
    for sh in shards:
        if int(sh["start_hash"]) <= h <= int(sh["end_hash"]):
            return int(sh["group_id"])
    raise RuntimeError(f"no group owns {bucket}/{key}")


def status_breakdown(seen: Counter[str]) -> dict[str, Any]:
    """Every answer by HTTP status, with `503` always present; client-side failures by exception name."""
    return {"http_503": seen.get("503", 0), "by_status": dict(sorted(seen.items()))}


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
            seen: Counter[str] = Counter()
            lock = threading.Lock()
            keys = list(expected_hashes.keys())

            def _w(wid: int) -> None:
                nonlocal ok, corrupt, errs
                cli = KeepAliveS3Client(target_hosts[wid % len(target_hosts)], ACCESS_KEY, SECRET_KEY)
                l_l: list[float] = []
                l_ok = l_cor = l_err = 0
                l_seen: Counter[str] = Counter()
                idx = wid
                try:
                    while time.monotonic() < deadline:
                        k = keys[idx % len(keys)]
                        idx += workers
                        t0 = time.perf_counter()
                        try:
                            st, _, body = cli.get_object("deg-ec", k)
                            dt = (time.perf_counter() - t0) * 1000.0
                            l_seen[str(st)] += 1
                            if st == 200:
                                if hashlib.sha256(body).hexdigest() == expected_hashes[k]:
                                    l_ok += 1
                                    l_l.append(dt)
                                else:
                                    l_cor += 1
                            else:
                                l_err += 1
                        except Exception as exc:
                            l_seen[type(exc).__name__] += 1
                            l_err += 1
                finally:
                    cli.close()
                    with lock:
                        lats.extend(l_l)
                        ok += l_ok
                        corrupt += l_cor
                        errs += l_err
                        seen.update(l_seen)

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
                "answers": status_breakdown(seen),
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
    """Scenario 2: SIGKILL a Raft leader, then write keys of the groups it led until they commit again.

    A node leads some groups and follows in the others. Keys of a group it only followed in never lose
    their leader, so timing those would measure no failover at all.
    """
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
        shards = wait_all_groups_led(hosts[0])
        leader_id = int(shards[0]["leader_id"])
        affected = {int(sh["group_id"]) for sh in shards if int(sh["leader_id"]) == leader_id}
        survivor_hosts = [hosts[i] for i in range(3) if (i + 1) != leader_id]

        c = KeepAliveS3Client(survivor_hosts[0], ACCESS_KEY, SECRET_KEY)
        for _ in range(20):
            if c.create_bucket("failover") in (200, 409):
                break
            time.sleep(0.15)

        def _affected_key(prefix: str, seq: int) -> str:
            """A key for write `seq` that lives in a group the victim leads."""
            n = 0
            while group_of(shards, "failover", f"{prefix}-{seq:05d}-{n}") not in affected:
                n += 1
            return f"{prefix}-{seq:05d}-{n}"

        committed: dict[str, bytes] = {}
        pre_status: Counter[str] = Counter()
        post_status: Counter[str] = Counter()
        pre_lats: list[float] = []
        post_lats: list[float] = []
        stale_reads = 0

        # Pre-failover writes
        for seq in range(25):
            key = _affected_key("pre", seq)
            val = f"val-{seq}-pre".encode()
            t0 = time.perf_counter()
            st, _, _ = c.put_object("failover", key, val)
            pre_status[str(st)] += 1
            if st == 200:
                pre_lats.append((time.perf_counter() - t0) * 1000.0)
                committed[key] = val
        c.close()

        # SIGKILL current leader and immediately hammer survivors until first write commits
        t_kill = time.perf_counter()
        procs[leader_id - 1].send_signal(signal.SIGKILL)
        procs[leader_id - 1].wait(timeout=5.0)

        first_post_commit_ms: float | None = None
        seq = 25
        deadline = time.perf_counter() + 12.0
        while time.perf_counter() < deadline and len(post_lats) < 25:
            h = survivor_hosts[seq % len(survivor_hosts)]
            cli = KeepAliveS3Client(h, ACCESS_KEY, SECRET_KEY, timeout=3.0)
            key = _affected_key("post", seq)
            val = f"val-{seq}-post".encode()
            t0 = time.perf_counter()
            try:
                st, _, _ = cli.put_object("failover", key, val)
                dt = (time.perf_counter() - t0) * 1000.0
                post_status[str(st)] += 1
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
                    time.sleep(0.02)
            except Exception as exc:
                post_status[type(exc).__name__] += 1
                time.sleep(0.02)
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
            "groups": len(shards),
            "groups_led_by_victim": sorted(affected),
            "failover_mttr_ms": first_post_commit_ms,
            "transient_errors_during_election": sum(post_status.values()) - post_status["200"],
            "pre_kill_answers": status_breakdown(pre_status),
            "post_kill_answers": status_breakdown(post_status),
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
        seen: Counter[str] = Counter()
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
                            with lock:
                                seen[str(st)] += 1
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
                                seen[str(st)] += 1
                                if st == 200:
                                    ok_ops += 1
                                    lats.append(dt)
                                else:
                                    err_ops += 1
                    except Exception as exc:
                        with lock:
                            seen[type(exc).__name__] += 1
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
            "foreground_answers": status_breakdown(seen),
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
        seen: Counter[str] = Counter()
        for round_idx in range(3):
            for i in range(40):
                payload = os.urandom(256 * 1024)
                t0 = time.perf_counter()
                st, _, _ = c.put_object("gc-churn", f"churn-{i:03d}.bin", payload)
                seen[f"PUT {st}"] += 1
                if st == 200:
                    lats.append((time.perf_counter() - t0) * 1000.0)
        peak_disk_mib = round(dir_size_bytes(data_dirs) / (1024 * 1024), 2)

        for i in range(32):
            seen[f"DELETE {c.delete_object('gc-churn', f'churn-{i:03d}.bin')}"] += 1
        c.close()

        # Collection waits for the grace window and, with write leases, for two moves of the GC fence.
        # Take the early reading, then follow the disk until it has been still for 4 s (30 s at most).
        t_del = time.monotonic()
        time.sleep(3.5)
        early_disk_mib = round(dir_size_bytes(data_dirs) / (1024 * 1024), 2)
        post_gc_disk_mib = early_disk_mib
        settled_s = 3.5
        while time.monotonic() - t_del < 30.0 and time.monotonic() - t_del < settled_s + 4.0:
            time.sleep(0.5)
            now_mib = round(dir_size_bytes(data_dirs) / (1024 * 1024), 2)
            if abs(now_mib - post_gc_disk_mib) > 0.05:
                post_gc_disk_mib = now_mib
                settled_s = round(time.monotonic() - t_del, 1)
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
            "disk_mib_3_5s_after_deletes": early_disk_mib,
            "post_gc_disk_mib": post_gc_disk_mib,
            "gc_settled_s_after_deletes": settled_s,
            "answers": dict(sorted(seen.items())),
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
            seen: Counter[str] = Counter()
            lock = threading.Lock()
            keys = list(expected_hashes.keys())

            def _w(wid: int) -> None:
                nonlocal ok, corrupt, errs
                cli = KeepAliveS3Client(running.hosts[0], ACCESS_KEY, SECRET_KEY)
                l_l: list[float] = []
                l_ok = l_cor = l_err = 0
                l_seen: Counter[str] = Counter()
                idx = wid
                try:
                    while time.monotonic() < deadline:
                        k = keys[idx % len(keys)]
                        idx += workers
                        t0 = time.perf_counter()
                        try:
                            st, _, body = cli.get_object("deg-ec", k)
                            dt = (time.perf_counter() - t0) * 1000.0
                            l_seen[str(st)] += 1
                            if st == 200:
                                if hashlib.sha256(body).hexdigest() == expected_hashes[k]:
                                    l_ok += 1
                                    l_l.append(dt)
                                else:
                                    l_cor += 1
                            else:
                                l_err += 1
                        except Exception as exc:
                            l_seen[type(exc).__name__] += 1
                            l_err += 1
                finally:
                    cli.close()
                    with lock:
                        lats.extend(l_l)
                        ok += l_ok
                        corrupt += l_cor
                        errs += l_err
                        seen.update(l_seen)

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
                "answers": status_breakdown(seen),
                "latency": summarize_latencies_ms(lats),
            }

        healthy = _measure_reads(6.0)
        recon_before: float | None = None
        if target == "sanguine-jbod4-ec":
            m_before = scrape_metrics(running.hosts[0])
            if "sanguine_ec_shards_reconstructed_total" not in m_before:
                raise RuntimeError(f"{target}: failed to scrape sanguine_ec_shards_reconstructed_total before drive loss")
            recon_before = m_before["sanguine_ec_shards_reconstructed_total"]
        # Simulate single-drive loss by wiping disk3's contents (leaves 3/4 EC drives online).
        # For Sanguine JBOD4-EC, also mark drive 3 offline via `/_admin/drives` and verify via
        # `GET /_admin/drives` that drive 3 is reported offline (bypassing cached PackStore FDs).
        disk3 = running.data_dirs[-1]
        pre_wipe_bytes = dir_size_bytes([disk3])
        if pre_wipe_bytes <= 0:
            raise RuntimeError(f"{target}: expected non-empty {disk3} before drive-loss wipe, found {pre_wipe_bytes} bytes")
        for child in list(disk3.iterdir()):
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()
        if list(disk3.iterdir()) or dir_size_bytes([disk3]) != 0:
            raise RuntimeError(f"{target}: failed to wipe {disk3}")
        if target == "sanguine-jbod4-ec":
            adm = KeepAliveS3Client(running.hosts[0], ACCESS_KEY, SECRET_KEY, timeout=5.0)
            off_body = json.dumps({"action": "offline", "drive_index": 3, "reason": "simulated_drive_loss"}).encode()
            st_off, _, _ = adm.request("POST", "/_admin/drives", body=off_body, headers={"Content-Type": "application/json"})
            st_chk, _, chk_body = adm.request("GET", "/_admin/drives")
            adm.close()
            if st_off != 200 or st_chk != 200:
                raise RuntimeError(f"Failed to mark/verify sanguine-jbod4-ec drive 3 offline: POST={st_off}, GET={st_chk}")
            drv_info = json.loads(chk_body.decode("utf-8"))
            d3_list = [d for d in drv_info.get("drives", []) if d.get("index") == 3]
            if not d3_list or d3_list[0].get("status") != "offline":
                raise RuntimeError(f"sanguine-jbod4-ec drive 3 did not transition offline: {drv_info}")
        time.sleep(0.3)

        degraded = _measure_reads(6.0)
        recon_delta = 0
        if target == "sanguine-jbod4-ec":
            m_after = scrape_metrics(running.hosts[0])
            if "sanguine_ec_shards_reconstructed_total" not in m_after:
                raise RuntimeError(f"{target}: failed to scrape sanguine_ec_shards_reconstructed_total after drive loss")
            recon_delta = int(m_after["sanguine_ec_shards_reconstructed_total"] - (recon_before or 0.0))
            if recon_delta <= 0:
                raise RuntimeError(f"{target}: expected >0 EC shard reconstructions during degraded reads, got {recon_delta}")
        vc = KeepAliveS3Client(running.hosts[0], ACCESS_KEY, SECRET_KEY)
        intact = 0
        for k, exp_h in expected_hashes.items():
            st, _, body = vc.get_object("deg-ec", k)
            if st == 200 and hashlib.sha256(body).hexdigest() == exp_h:
                intact += 1
        vc.close()

        data_loss = len(expected_hashes) - intact
        if healthy["corrupt"] > 0 or degraded["corrupt"] > 0 or data_loss > 0:
            raise RuntimeError(
                f"{target}: integrity failure: healthy_corrupt={healthy['corrupt']}, "
                f"degraded_corrupt={degraded['corrupt']}, data_loss={data_loss}"
            )

        res_dict: dict[str, Any] = {
            "scenario": f"{target}_single_drive_loss",
            "healthy_reads": healthy,
            "degraded_reads": degraded,
            "degraded_throughput_ratio": round(degraded["ops_s"] / max(0.01, healthy["ops_s"]), 2),
            "all_keys_intact": intact,
            "total_keys": len(expected_hashes),
            "data_loss": data_loss,
        }
        if target == "sanguine-jbod4-ec":
            res_dict["ec_shards_reconstructed_during_degraded"] = recon_delta
        return res_dict
    finally:
        running.stop()


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    default_rustfs = shutil.which("rustfs") or "/tmp/sanguine-bench-tools/rustfs"
    default_minio = shutil.which("minio") or "/opt/homebrew/bin/minio"

    names = ["follower_kill", "leader_kill", "membership", "gc_churn", "jbod4_ec", "rustfs_jbod4", "minio_jbod4"]
    ap = argparse.ArgumentParser(description="Run degraded-cluster & fault-injection resilience benchmarks.")
    ap.add_argument("--sanguine-bin", default=str(root / "sanguine"))
    ap.add_argument("--rustfs-bin", default=default_rustfs)
    ap.add_argument("--minio-bin", default=default_minio)
    ap.add_argument("--base-port", type=int, default=21300)
    ap.add_argument("--only", default=",".join(names), help=f"comma-separated subset of: {', '.join(names)}")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()

    sanguine_bin = Path(args.sanguine_bin).resolve()
    rustfs_bin = Path(args.rustfs_bin).resolve()
    minio_bin = Path(args.minio_bin).resolve()
    out_dir = Path(args.out).resolve() if args.out else Path(tempfile.mkdtemp(prefix="sanguine-degraded-"))
    out_dir.mkdir(parents=True, exist_ok=True)

    def _drive_loss(target: str) -> Any:
        return lambda port: scenario_jbod4_degraded_drive(target, sanguine_bin, rustfs_bin, minio_bin, port)

    # name -> (key in the results, title, scenario)
    scenarios: dict[str, tuple[str, str, Any]] = {
        "follower_kill": (
            "sanguine_ec_follower_kill",
            "3-node EC (2+1): follower SIGKILL, degraded reads, restart and heal",
            lambda port: scenario_follower_kill_ec_degraded(sanguine_bin, port),
        ),
        "leader_kill": (
            "sanguine_leader_kill",
            "3-node EC (2+1): leader SIGKILL, writes to the groups it led",
            lambda port: scenario_leader_kill_failover(sanguine_bin, port),
        ),
        "membership": (
            "sanguine_membership_3_4_3",
            "3-node EC (2+1): online membership rotation 3 -> 4 -> 3 under load",
            lambda port: scenario_online_membership_rotation(sanguine_bin, port),
        ),
        "gc_churn": (
            "sanguine_gc_churn",
            "3-node EC (2+1): overwrite and delete churn, background GC",
            lambda port: scenario_gc_churn_reclamation(sanguine_bin, port),
        ),
        "jbod4_ec": ("sanguine_jbod4_ec_drive_loss", "4-drive EC (2+2): one drive lost", _drive_loss("sanguine-jbod4-ec")),
        "rustfs_jbod4": ("rustfs_jbod4_drive_loss", "RustFS 4-drive EC: one drive lost", _drive_loss("rustfs-jbod4")),
        "minio_jbod4": ("minio_jbod4_drive_loss", "MinIO 4-drive EC: one drive lost", _drive_loss("minio-jbod4")),
    }
    wanted = [n.strip() for n in args.only.split(",") if n.strip()]
    unknown = [n for n in wanted if n not in scenarios]
    if unknown:
        ap.error(f"unknown scenario: {', '.join(unknown)}")
    if not rustfs_bin.exists():
        wanted = [n for n in wanted if n != "rustfs_jbod4"]
    if not minio_bin.exists():
        wanted = [n for n in wanted if n != "minio_jbod4"]

    results: dict[str, Any] = {}
    for i, name in enumerate(wanted):
        key, title, run = scenarios[name]
        print(f"=== [{i + 1}/{len(wanted)}] {title} ===", flush=True)
        results[key] = run(args.base_port + 10 * i)
        print(json.dumps(results[key], indent=2), flush=True)

    (out_dir / "degraded_results.json").write_text(json.dumps(results, indent=2) + "\n", encoding="utf-8")
    print(f"\nSaved degraded resilience results to: {out_dir / 'degraded_results.json'}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
