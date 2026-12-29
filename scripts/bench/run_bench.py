#!/usr/bin/env python3
"""Reproducible S3 benchmark harness comparing Sanguine, RustFS, and MinIO using warp.

Stdlib-only Python runner implementing S3 benchmarking best practices:
- Fresh isolated data directory per target and workload (no cross-test cache pollution)
- Native bare-metal support for Sanguine (1-node, 4-drive JBOD, 3-node EC 2+1, 3-node Replicated),
  RustFS (1-node, 4-drive JBOD), and MinIO (1-node, 4-drive EC)
- Steady-state analysis via `warp analyze --analyze.v` (TTFB, p50/p90/p99/max, StdDev, stability)
- Optional `--autoterm` statistical convergence and `--warmup-skip` trim
- Concurrent process RSS, CPU %, physical disk bytes, and storage amplification sampling
- Structured JSON, flat CSV, and 3-way Markdown comparison tables
- CI regression ratchet gate (`--ratchet-pct`) and baseline updater (`--update-baseline`)
"""

from __future__ import annotations

import argparse
import csv
import json
import os
import platform
import re
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

_SCRIPT_DIR = Path(__file__).resolve().parent
if str(_SCRIPT_DIR) not in sys.path:
    sys.path.insert(0, str(_SCRIPT_DIR))

from s3_client import parse_prometheus_metrics

ACCESS_KEY = "benchadmin"
SECRET_KEY = "benchsecret"

WORKLOADS: dict[str, dict[str, Any]] = {
    # --- Core Default Suite (compatible with benchmarks/baseline.json) ---
    "put-4k": {
        "cmd": "put",
        "args": ["--obj.size", "4KiB", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Small-object PUT (4 KiB, c=16)",
        "primary_op": "PUT",
        "obj_bytes": 4 * 1024,
    },
    "get-4k": {
        "cmd": "get",
        "args": ["--obj.size", "4KiB", "--objects", "400", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Small-object GET (4 KiB, 400 objs, c=16)",
        "primary_op": "GET",
        "obj_bytes": 4 * 1024,
        "prep_objects": 400,
    },
    "put-1m": {
        "cmd": "put",
        "args": ["--obj.size", "1MiB", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Large-object PUT (1 MiB, c=16)",
        "primary_op": "PUT",
        "obj_bytes": 1024 * 1024,
    },
    "get-1m": {
        "cmd": "get",
        "args": ["--obj.size", "1MiB", "--objects", "150", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Large-object GET (1 MiB, 150 objs, c=16)",
        "primary_op": "GET",
        "obj_bytes": 1024 * 1024,
        "prep_objects": 150,
    },
    "stat-4k": {
        "cmd": "stat",
        "args": ["--obj.size", "4KiB", "--objects", "400", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Metadata HEAD/STAT (4 KiB, 400 objs, c=16)",
        "primary_op": "STAT",
        "obj_bytes": 4 * 1024,
        "prep_objects": 400,
    },
    "list-1k": {
        "cmd": "list",
        "args": ["--obj.size", "1KiB", "--objects", "1000", "--max-keys", "100", "--concurrent", "8"],
        "duration": "15s",
        "desc": "ListObjectsV2 (1000 objs, max-keys=100, c=8)",
        "primary_op": "LIST",
        "obj_bytes": 1024,
        "prep_objects": 1000,
    },
    "mixed-64k": {
        "cmd": "mixed",
        "args": ["--obj.size", "64KiB", "--objects", "250", "--concurrent", "16"],
        "duration": "20s",
        "desc": "Mixed 45% GET / 30% STAT / 15% PUT / 10% DEL (64 KiB, c=16)",
        "primary_op": "Total",
        "obj_bytes": 64 * 1024,
        "prep_objects": 250,
    },
    # --- Small-Object Concurrency Sweep & 64 KiB / Delete ---
    "put-4k-c1": {
        "cmd": "put",
        "args": ["--obj.size", "4KiB", "--concurrent", "1"],
        "duration": "15s",
        "desc": "Small-object PUT latency floor (4 KiB, c=1)",
        "primary_op": "PUT",
        "obj_bytes": 4 * 1024,
    },
    "put-4k-c8": {
        "cmd": "put",
        "args": ["--obj.size", "4KiB", "--concurrent", "8"],
        "duration": "15s",
        "desc": "Small-object PUT (4 KiB, c=8)",
        "primary_op": "PUT",
        "obj_bytes": 4 * 1024,
    },
    "put-4k-c32": {
        "cmd": "put",
        "args": ["--obj.size", "4KiB", "--concurrent", "32"],
        "duration": "15s",
        "desc": "Small-object PUT (4 KiB, c=32)",
        "primary_op": "PUT",
        "obj_bytes": 4 * 1024,
    },
    "put-4k-c64": {
        "cmd": "put",
        "args": ["--obj.size", "4KiB", "--concurrent", "64"],
        "duration": "15s",
        "desc": "Small-object PUT high concurrency (4 KiB, c=64)",
        "primary_op": "PUT",
        "obj_bytes": 4 * 1024,
    },
    "get-4k-c1": {
        "cmd": "get",
        "args": ["--obj.size", "4KiB", "--objects", "200", "--concurrent", "1"],
        "duration": "15s",
        "desc": "Small-object GET latency floor (4 KiB, c=1)",
        "primary_op": "GET",
        "obj_bytes": 4 * 1024,
        "prep_objects": 200,
    },
    "get-4k-c8": {
        "cmd": "get",
        "args": ["--obj.size", "4KiB", "--objects", "400", "--concurrent", "8"],
        "duration": "15s",
        "desc": "Small-object GET (4 KiB, c=8)",
        "primary_op": "GET",
        "obj_bytes": 4 * 1024,
        "prep_objects": 400,
    },
    "get-4k-c32": {
        "cmd": "get",
        "args": ["--obj.size", "4KiB", "--objects", "500", "--concurrent", "32"],
        "duration": "15s",
        "desc": "Small-object GET (4 KiB, c=32)",
        "primary_op": "GET",
        "obj_bytes": 4 * 1024,
        "prep_objects": 500,
    },
    "get-4k-c64": {
        "cmd": "get",
        "args": ["--obj.size", "4KiB", "--objects", "500", "--concurrent", "64"],
        "duration": "15s",
        "desc": "Small-object GET high concurrency (4 KiB, c=64)",
        "primary_op": "GET",
        "obj_bytes": 4 * 1024,
        "prep_objects": 500,
    },
    "put-64k": {
        "cmd": "put",
        "args": ["--obj.size", "64KiB", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Medium-small PUT (64 KiB, c=16)",
        "primary_op": "PUT",
        "obj_bytes": 64 * 1024,
    },
    "get-64k": {
        "cmd": "get",
        "args": ["--obj.size", "64KiB", "--objects", "300", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Medium-small GET (64 KiB, 300 objs, c=16)",
        "primary_op": "GET",
        "obj_bytes": 64 * 1024,
        "prep_objects": 300,
    },
    "delete-4k": {
        "cmd": "delete",
        "args": ["--obj.size", "4KiB", "--objects", "1600", "--batch", "50", "--concurrent", "8"],
        "duration": "15s",
        "desc": "Batch DeleteObjects (4 KiB, batch=50, c=8)",
        "primary_op": "DELETE",
        "obj_bytes": 4 * 1024,
    },
    # --- M15.3 / M12.1: Large Objects, Streaming & Multipart ---
    "put-16m": {
        "cmd": "put",
        "args": ["--disable-multipart", "--obj.size", "16MiB", "--concurrent", "8"],
        "duration": "20s",
        "desc": "Large single-PUT (16 MiB, c=8)",
        "primary_op": "PUT",
        "obj_bytes": 16 * 1024 * 1024,
    },
    "get-16m": {
        "cmd": "get",
        "args": ["--disable-multipart", "--obj.size", "16MiB", "--objects", "24", "--concurrent", "8"],
        "duration": "20s",
        "desc": "Large full GET (16 MiB, 24 objs, c=8)",
        "primary_op": "GET",
        "obj_bytes": 16 * 1024 * 1024,
        "prep_objects": 24,
    },
    "put-64m": {
        "cmd": "put",
        "args": ["--disable-multipart", "--obj.size", "64MiB", "--concurrent", "4"],
        "duration": "20s",
        "desc": "Streaming single-PUT (64 MiB, c=4)",
        "primary_op": "PUT",
        "obj_bytes": 64 * 1024 * 1024,
    },
    "get-64m": {
        "cmd": "get",
        "args": ["--disable-multipart", "--obj.size", "64MiB", "--objects", "8", "--concurrent", "4"],
        "duration": "20s",
        "desc": "Streaming full GET (64 MiB, 8 objs, c=4)",
        "primary_op": "GET",
        "obj_bytes": 64 * 1024 * 1024,
        "prep_objects": 8,
    },
    "range-64m": {
        "cmd": "get",
        "args": [
            "--disable-multipart",
            "--obj.size",
            "64MiB",
            "--objects",
            "8",
            "--range",
            "--range-size",
            "256KiB",
            "--concurrent",
            "8",
        ],
        "duration": "15s",
        "desc": "Analytics random 256 KiB Range GET on 64 MiB objects (c=8)",
        "primary_op": "GET",
        "obj_bytes": 64 * 1024 * 1024,
        "prep_objects": 8,
    },
    "multipart-64m": {
        "cmd": "multipart-put",
        "args": ["--parts", "8", "--part.size", "8MiB", "--part.concurrent", "4", "--concurrent", "2"],
        "duration": "20s",
        "desc": "Streaming Multipart PUT (64 MiB = 8x8 MiB parts, c=2x4)",
        "primary_op": "PUTPART",
        "obj_bytes": 8 * 1024 * 1024,
    },
    "put-128m": {
        "cmd": "put",
        "args": ["--disable-multipart", "--obj.size", "128MiB", "--concurrent", "2"],
        "duration": "25s",
        "desc": "Streaming single-PUT (128 MiB, c=2)",
        "primary_op": "PUT",
        "obj_bytes": 128 * 1024 * 1024,
    },
    "get-128m": {
        "cmd": "get",
        "args": ["--disable-multipart", "--obj.size", "128MiB", "--objects", "6", "--concurrent", "2"],
        "duration": "25s",
        "desc": "Streaming full GET (128 MiB, 6 objs, c=2)",
        "primary_op": "GET",
        "obj_bytes": 128 * 1024 * 1024,
        "prep_objects": 6,
    },
    "multipart-128m": {
        "cmd": "multipart-put",
        "args": ["--parts", "16", "--part.size", "8MiB", "--part.concurrent", "4", "--concurrent", "2"],
        "duration": "25s",
        "desc": "Streaming Multipart PUT (128 MiB = 16x8 MiB parts, c=2x4)",
        "primary_op": "PUT",
        "obj_bytes": 128 * 1024 * 1024,
    },
    "put-1g": {
        "cmd": "multipart-put",
        "args": ["--parts", "64", "--part.size", "16MiB", "--part.concurrent", "4", "--concurrent", "1"],
        "duration": "45s",
        "desc": "1 GiB Multipart PUT (64x16 MiB parts, bounded RSS)",
        "primary_op": "PUT",
        "obj_bytes": 1024 * 1024 * 1024,
    },
    "get-1g": {
        "cmd": "get",
        "args": ["--obj.size", "1GiB", "--objects", "2", "--concurrent", "2"],
        "duration": "30s",
        "desc": "1 GiB Streaming full GET (2 objs, c=2)",
        "primary_op": "GET",
        "obj_bytes": 1024 * 1024 * 1024,
        "prep_objects": 2,
    },
    # --- Realistic Production S3 Workloads ---
    "mixed-realistic": {
        "cmd": "mixed",
        "args": [
            "--obj.size",
            "1MiB",
            "--obj.randsize",
            "--objects",
            "250",
            "--get-distrib",
            "60",
            "--stat-distrib",
            "20",
            "--put-distrib",
            "15",
            "--delete-distrib",
            "5",
            "--concurrent",
            "24",
        ],
        "duration": "25s",
        "desc": "Realistic read-heavy multi-size mix (rand<=1MiB, 60G/20S/15P/5D, c=24)",
        "primary_op": "Total",
    },
    "versioned-64k": {
        "cmd": "versioned",
        "args": ["--obj.size", "64KiB", "--objects", "200", "--concurrent", "16"],
        "duration": "20s",
        "desc": "Versioned bucket churn (64 KiB, c=16)",
        "primary_op": "Total",
        "obj_bytes": 64 * 1024,
    },
    "checksum-crc32c-1m": {
        "cmd": "put",
        "args": ["--obj.size", "1MiB", "--checksum", "CRC32C", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Flexible CRC32C trailing-checksum PUT (1 MiB, c=16)",
        "primary_op": "PUT",
        "obj_bytes": 1024 * 1024,
    },
    "atomic-64k": {
        "cmd": "atomic",
        "args": ["--obj.size", "64KiB", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Concurrent overwrite atomicity & stale-read verification (64 KiB, c=16)",
        "primary_op": "Total",
        "obj_bytes": 64 * 1024,
    },
    # --- M12.3 / M15.2: Large-Namespace Paginated Listing ---
    "list-5k": {
        "cmd": "list",
        "args": ["--obj.size", "1KiB", "--objects", "5000", "--max-keys", "100", "--concurrent", "8"],
        "duration": "15s",
        "desc": "Large-namespace ListObjectsV2 (5000 objs, max-keys=100, c=8)",
        "primary_op": "LIST",
        "obj_bytes": 1024,
        "prep_objects": 5000,
    },
    "list-10k": {
        "cmd": "list",
        "args": ["--obj.size", "1KiB", "--objects", "10000", "--max-keys", "1000", "--concurrent", "8"],
        "duration": "15s",
        "desc": "Scale ListObjectsV2 (10,000 objs, max-keys=1000, c=8)",
        "primary_op": "LIST",
        "obj_bytes": 1024,
        "prep_objects": 10000,
    },
    "list-versions-4k": {
        "cmd": "list",
        "args": [
            "--obj.size",
            "1KiB",
            "--objects",
            "2000",
            "--versions",
            "2",
            "--max-keys",
            "100",
            "--concurrent",
            "8",
        ],
        "duration": "15s",
        "desc": "Versioned ListObjectVersions (2000 objs x 2 versions, max-keys=100, c=8)",
        "primary_op": "LIST",
        "obj_bytes": 1024,
        "prep_objects": 4000,
    },
}

DEFAULT_SUITE = ["put-4k", "get-4k", "put-1m", "get-1m", "stat-4k", "list-1k", "mixed-64k"]
M12_SUITE = ["put-64m", "get-64m", "range-64m", "multipart-64m", "list-5k", "list-versions-4k"]
JBOD_SUITE = ["put-1m", "get-1m", "put-64m", "get-64m", "range-64m", "mixed-64k"]
SMALL_SUITE = [
    "put-4k-c1",
    "put-4k-c8",
    "put-4k",
    "put-4k-c32",
    "put-4k-c64",
    "get-4k-c1",
    "get-4k-c8",
    "get-4k",
    "get-4k-c32",
    "get-4k-c64",
    "put-64k",
    "get-64k",
    "delete-4k",
]
LARGE_SUITE = [
    "put-16m",
    "get-16m",
    "put-64m",
    "get-64m",
    "range-64m",
    "multipart-64m",
    "put-128m",
    "get-128m",
    "multipart-128m",
]
REALISTIC_SUITE = [
    "mixed-realistic",
    "versioned-64k",
    "checksum-crc32c-1m",
    "list-10k",
    "list-versions-4k",
    "atomic-64k",
]
HEAD2HEAD_SUITE = [
    "put-4k",
    "get-4k",
    "put-64k",
    "get-64k",
    "put-1m",
    "get-1m",
    "stat-4k",
    "list-1k",
    "list-10k",
    "mixed-64k",
    "mixed-realistic",
    "put-16m",
    "get-16m",
    "put-64m",
    "get-64m",
    "range-64m",
    "multipart-64m",
    "versioned-64k",
    "checksum-crc32c-1m",
    "delete-4k",
]

ALL_TARGETS = (
    "sanguine",
    "sanguine-jbod4",
    "sanguine-jbod4-ec",
    "sanguine-3node",
    "sanguine-3node-leader",
    "sanguine-3node-rep",
    "rustfs",
    "rustfs-jbod4",
    "minio",
    "minio-jbod4",
)


def parse_duration_ms(token: str) -> float | None:
    token = token.strip()
    if token in ("0s", "0", "0ms"):
        return 0.0
    m = re.fullmatch(r"([0-9]+(?:\.[0-9]+)?)(ns|µs|us|ms|s|m)", token)
    if not m:
        return None
    val = float(m.group(1))
    unit = m.group(2)
    if unit == "ns":
        return val / 1e6
    if unit in ("µs", "us"):
        return val / 1e3
    if unit == "ms":
        return val
    if unit == "s":
        return val * 1e3
    if unit == "m":
        return val * 60e3
    return None


def parse_throughput_mib_s(val_str: str, unit: str) -> float:
    val = float(val_str)
    u = unit.lower()
    if u == "b/s":
        return val / (1024.0 * 1024.0)
    if u in ("kib/s", "kb/s"):
        return val / 1024.0
    if u in ("mib/s", "mb/s"):
        return val
    if u in ("gib/s", "gb/s"):
        return val * 1024.0
    return val


def parse_warp_analyze(text: str) -> dict[str, dict[str, Any]]:
    """Parse `warp analyze --no-color --analyze.v` output into per-op metrics."""
    ops: dict[str, dict[str, Any]] = {}
    current_op: str | None = None
    in_throughput_split = False

    for raw_line in text.splitlines():
        line = raw_line.strip()
        m_rep = re.match(r"^Report:\s+([A-Za-z0-9_-]+)\b(?:\s+\((\d+)\s+reqs\))?", line)
        if m_rep:
            current_op = m_rep.group(1)
            in_throughput_split = False
            ops[current_op] = {
                "reqs": int(m_rep.group(2)) if m_rep.group(2) else None,
                "mib_s": None,
                "obj_s": None,
                "avg_ms": None,
                "p50_ms": None,
                "p90_ms": None,
                "p99_ms": None,
                "min_ms": None,
                "max_ms": None,
                "stddev_ms": None,
                "ttfb_avg_ms": None,
                "ttfb_p50_ms": None,
                "ttfb_p90_ms": None,
                "ttfb_p99_ms": None,
                "ttfb_max_ms": None,
                "steady_fastest_obj_s": None,
                "steady_median_obj_s": None,
                "steady_slowest_obj_s": None,
            }
            continue

        if current_op is None:
            continue

        if line.startswith("Throughput, split into"):
            in_throughput_split = True
            continue

        if in_throughput_split:
            for key, prefix in [
                ("steady_fastest_obj_s", "* Fastest:"),
                ("steady_median_obj_s", "* 50% Median:"),
                ("steady_slowest_obj_s", "* Slowest:"),
            ]:
                if line.startswith(prefix):
                    m_obj = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*obj/s", line)
                    if m_obj:
                        ops[current_op][key] = round(float(m_obj.group(1)), 2)
            continue

        if line.startswith("* Average:"):
            m_bw = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*(B/s|KiB/s|MiB/s|GiB/s|KB/s|MB/s|GB/s)", line)
            if m_bw:
                ops[current_op]["mib_s"] = round(parse_throughput_mib_s(m_bw.group(1), m_bw.group(2)), 3)
            m_obj = re.search(r"([0-9]+(?:\.[0-9]+)?)\s*obj/s", line)
            if m_obj:
                ops[current_op]["obj_s"] = round(float(m_obj.group(1)), 2)

        elif line.startswith("* Reqs:"):
            for key, label in [
                ("avg_ms", "Avg"),
                ("p50_ms", "50%"),
                ("p90_ms", "90%"),
                ("p99_ms", "99%"),
                ("min_ms", "Fastest"),
                ("max_ms", "Slowest"),
                ("stddev_ms", "StdDev"),
            ]:
                m_lat = re.search(rf"{re.escape(label)}:\s*([0-9]+(?:\.[0-9]+)?(?:ns|µs|us|ms|s|m))", line)
                if m_lat:
                    parsed = parse_duration_ms(m_lat.group(1))
                    if parsed is not None:
                        ops[current_op][key] = round(parsed, 3)

        elif line.startswith("* TTFB:"):
            for key, label in [
                ("ttfb_avg_ms", "Avg"),
                ("ttfb_p50_ms", "Median"),
                ("ttfb_p90_ms", "90th"),
                ("ttfb_p99_ms", "99th"),
                ("ttfb_max_ms", "Worst"),
            ]:
                m_lat = re.search(rf"{re.escape(label)}:\s*([0-9]+(?:\.[0-9]+)?(?:ns|µs|us|ms|s|m))", line)
                if m_lat:
                    parsed = parse_duration_ms(m_lat.group(1))
                    if parsed is not None:
                        ops[current_op][key] = round(parsed, 3)

    return ops


def sample_proc_resources(pids: list[int]) -> tuple[float, float, float]:
    """Return (sum_rss_mib, max_single_rss_mib, sum_cpu_pct) across pids."""
    if not pids:
        return (0.0, 0.0, 0.0)
    try:
        out = subprocess.check_output(
            ["ps", "-o", "rss=,pcpu=", "-p", ",".join(str(p) for p in pids)],
            stderr=subprocess.DEVNULL,
            text=True,
        )
    except subprocess.SubprocessError:
        return (0.0, 0.0, 0.0)
    rss_vals: list[float] = []
    cpu_sum = 0.0
    for line in out.splitlines():
        parts = line.strip().split()
        if len(parts) >= 2 and parts[0].isdigit():
            rss_vals.append(int(parts[0]) / 1024.0)
            try:
                cpu_sum += float(parts[1])
            except ValueError:
                pass
    if not rss_vals:
        return (0.0, 0.0, 0.0)
    return (sum(rss_vals), max(rss_vals), cpu_sum)


class ResourceMonitor:
    def __init__(self, pids: list[int], interval_s: float = 0.25):
        self.pids = pids
        self.interval_s = interval_s
        self.peak_total_mib = 0.0
        self.peak_node_mib = 0.0
        self.peak_cpu_pct = 0.0
        self._cpu_samples: list[float] = []
        self._rss_samples: list[tuple[float, float]] = []  # (monotonic time, largest node in MiB)
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            tot, mx, cpu = sample_proc_resources(self.pids)
            if tot > self.peak_total_mib:
                self.peak_total_mib = tot
            if mx > self.peak_node_mib:
                self.peak_node_mib = mx
            self._rss_samples.append((time.monotonic(), mx))
            if cpu > self.peak_cpu_pct:
                self.peak_cpu_pct = cpu
            if cpu > 0.0:
                self._cpu_samples.append(cpu)
            self._stop.wait(self.interval_s)

    def stop(self) -> dict[str, float]:
        self._stop.set()
        self._thread.join(timeout=2.0)
        avg_cpu = sum(self._cpu_samples) / len(self._cpu_samples) if self._cpu_samples else 0.0
        return {
            "peak_rss_total_mib": round(self.peak_total_mib, 1),
            "peak_rss_node_mib": round(self.peak_node_mib, 1),
            "avg_cpu_pct": round(avg_cpu, 1),
            "peak_cpu_pct": round(self.peak_cpu_pct, 1),
        }


    def rss_phases(self, measured_from: float) -> dict[str, float]:
        """Peak RSS of the largest node before `measured_from` and from then on.

        `warp` uploads the objects a read workload needs first. Memory that phase used stays resident,
        so a single peak over the whole run says little about serving the workload itself.
        """
        setup = [m for t, m in self._rss_samples if t < measured_from]
        measured = [m for t, m in self._rss_samples if t >= measured_from]
        return {
            "setup_peak_rss_node_mib": round(max(setup), 1) if setup else 0.0,
            "measured_peak_rss_node_mib": round(max(measured), 1) if measured else 0.0,
            "measured_start_rss_node_mib": round(measured[0], 1) if measured else 0.0,
        }


def count_server_errors(hosts: list[str]) -> dict[str, int] | None:
    """`503` and all `5xx` answers so far, summed over the nodes' own `/metrics`. `None` for other servers."""
    total = {"http_503": 0, "http_5xx": 0}
    for host in hosts:
        try:
            with urllib.request.urlopen(f"http://{host}/metrics", timeout=2.0) as resp:
                text = resp.read().decode("utf-8", errors="replace")
        except (OSError, ValueError):
            return None
        metrics = parse_prometheus_metrics(text)
        found = False
        for metric_key, value in metrics.items():
            if not metric_key.startswith("sanguine_http_requests_total{"):
                continue
            m = re.search(r'status="(\d{3})"', metric_key)
            if not m:
                continue
            found = True
            status = m.group(1)
            if status.startswith("5"):
                total["http_5xx"] += int(value)
            if status == "503":
                total["http_503"] += int(value)
        if not found:
            return None
    return total


def dir_size_bytes(paths: list[Path]) -> int:
    total = 0
    for root in paths:
        if not root.exists():
            continue
        for dirpath, _dirnames, filenames in os.walk(root):
            for fn in filenames:
                fp = os.path.join(dirpath, fn)
                try:
                    st = os.lstat(fp)
                    total += st.st_size
                except OSError:
                    pass
    return total


@dataclass
class RunningTarget:
    name: str
    hosts: list[str]
    procs: list[subprocess.Popen[bytes]]
    work_dir: Path
    data_dirs: list[Path] = field(default_factory=list)
    log_files: list[Path] = field(default_factory=list)

    def disk_bytes(self) -> int:
        return dir_size_bytes(self.data_dirs)

    def stop(self) -> None:
        for p in self.procs:
            if p.poll() is None:
                try:
                    p.terminate()
                except OSError:
                    pass
        deadline = time.monotonic() + 5.0
        for p in self.procs:
            rem = max(0.1, deadline - time.monotonic())
            try:
                p.wait(timeout=rem)
            except subprocess.TimeoutExpired:
                try:
                    p.kill()
                    p.wait(timeout=2.0)
                except OSError:
                    pass
        shutil.rmtree(self.work_dir, ignore_errors=True)


def wait_http_ready(url: str, predicate, timeout_s: float = 25.0) -> None:
    deadline = time.monotonic() + timeout_s
    last_err = ""
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=1.0) as resp:
                body = resp.read().decode("utf-8", errors="replace")
                if predicate(resp.status, body):
                    return
        except urllib.error.HTTPError as e:
            if predicate(e.code, ""):
                return
            last_err = f"HTTP {e.code}"
        except Exception as e:
            last_err = str(e)
        time.sleep(0.1)
    raise RuntimeError(f"Timed out waiting for {url} (last error: {last_err})")


def start_target(
    target: str,
    sanguine_bin: Path,
    rustfs_bin: Path,
    minio_bin: Path,
    base_port: int,
    extra_sanguine_env: dict[str, str],
) -> RunningTarget:
    work_dir = Path(tempfile.mkdtemp(prefix=f"sanguine-bench-{target}-"))
    procs: list[subprocess.Popen[bytes]] = []
    log_files: list[Path] = []
    data_dirs: list[Path] = []

    try:
        if target in ("sanguine", "sanguine-jbod4", "sanguine-jbod4-ec"):
            data_dir = work_dir / "data"
            data_dir.mkdir()
            data_dirs.append(data_dir)
            log_path = work_dir / f"{target}.log"
            log_files.append(log_path)
            env = os.environ.copy()
            env.update(
                {
                    "NODE_ID": "sanguine-1",
                    "PORT": str(base_port),
                    "PEERS": "",
                    "DATA_DIR": str(data_dir),
                    "SANGUINE_ACCESS_KEY": ACCESS_KEY,
                    "SANGUINE_SECRET_KEY": SECRET_KEY,
                    "SANGUINE_AUTH_MODE": "sigv4",
                    "SANGUINE_STORAGE_MODE": "ec" if target == "sanguine-jbod4-ec" else "replicated",
                }
            )
            if target in ("sanguine-jbod4", "sanguine-jbod4-ec"):
                drives = []
                for di in range(4):
                    dd = work_dir / f"disk{di}"
                    dd.mkdir()
                    data_dirs.append(dd)
                    drives.append(str(dd))
                env["DATA_DIRS"] = ",".join(drives)
            if target == "sanguine-jbod4-ec":
                env["SANGUINE_EC_DATA_SHARDS"] = "2"
                env["SANGUINE_EC_PARITY_SHARDS"] = "2"
            env.update(extra_sanguine_env)
            lf = open(log_path, "wb")
            p = subprocess.Popen([str(sanguine_bin)], env=env, stdout=lf, stderr=subprocess.STDOUT)
            lf.close()
            procs.append(p)
            wait_http_ready(
                f"http://127.0.0.1:{base_port}/healthz",
                lambda code, body: code == 200 and '"leader_id":1' in body,
            )
            return RunningTarget(target, [f"127.0.0.1:{base_port}"], procs, work_dir, data_dirs, log_files)

        if target in ("sanguine-3node", "sanguine-3node-leader", "sanguine-3node-rep"):
            ports = [base_port, base_port + 1, base_port + 2]
            hosts = [f"127.0.0.1:{pt}" for pt in ports]
            storage_mode = "replicated" if target == "sanguine-3node-rep" else "ec"
            for idx, pt in enumerate(ports, start=1):
                data_dir = work_dir / f"n{idx}"
                data_dir.mkdir()
                data_dirs.append(data_dir)
                log_path = work_dir / f"n{idx}.log"
                log_files.append(log_path)
                peers = ",".join(
                    f"sanguine-{j}@127.0.0.1:{ports[j - 1]}"
                    for j in (1, 2, 3)
                    if j != idx
                )
                env = os.environ.copy()
                env.update(
                    {
                        "NODE_ID": f"sanguine-{idx}",
                        "PORT": str(pt),
                        "PEERS": peers,
                        "DATA_DIR": str(data_dir),
                        "SANGUINE_ACCESS_KEY": ACCESS_KEY,
                        "SANGUINE_SECRET_KEY": SECRET_KEY,
                        "SANGUINE_AUTH_MODE": "sigv4",
                        "SANGUINE_STORAGE_MODE": storage_mode,
                        "SANGUINE_EC_DATA_SHARDS": "2",
                        "SANGUINE_EC_PARITY_SHARDS": "1",
                    }
                )
                env.update(extra_sanguine_env)
                lf = open(log_path, "wb")
                p = subprocess.Popen([str(sanguine_bin)], env=env, stdout=lf, stderr=subprocess.STDOUT)
                lf.close()
                procs.append(p)
            leader_id_box: list[int] = []

            def _check_leader(code: int, body: str) -> bool:
                if code != 200:
                    return False
                m = re.search(r'"leader_id":([1-3])', body)
                if m:
                    leader_id_box.append(int(m.group(1)))
                    return True
                return False

            wait_http_ready(
                f"http://127.0.0.1:{ports[0]}/healthz",
                _check_leader,
                timeout_s=25.0,
            )
            if target == "sanguine-3node-leader" and leader_id_box:
                leader_port = ports[leader_id_box[-1] - 1]
                hosts = [f"127.0.0.1:{leader_port}"]
            return RunningTarget(target, hosts, procs, work_dir, data_dirs, log_files)

        if target in ("rustfs", "rustfs-jbod4"):
            log_path = work_dir / f"{target}.log"
            log_files.append(log_path)
            env = os.environ.copy()
            env.update(
                {
                    "RUSTFS_ACCESS_KEY": ACCESS_KEY,
                    "RUSTFS_SECRET_KEY": SECRET_KEY,
                }
            )
            if target == "rustfs-jbod4":
                env["RUSTFS_UNSAFE_BYPASS_DISK_CHECK"] = "true"
                vol_args = []
                for di in range(4):
                    dd = work_dir / f"disk{di}"
                    dd.mkdir()
                    data_dirs.append(dd)
                    vol_args.append(str(dd))
            else:
                data_dir = work_dir / "data"
                data_dir.mkdir()
                data_dirs.append(data_dir)
                vol_args = [str(data_dir)]
            lf = open(log_path, "wb")
            p = subprocess.Popen(
                [str(rustfs_bin), "server", "--address", f"127.0.0.1:{base_port}", *vol_args],
                env=env,
                stdout=lf,
                stderr=subprocess.STDOUT,
            )
            lf.close()
            procs.append(p)
            wait_http_ready(
                f"http://127.0.0.1:{base_port}/health",
                lambda code, _body: code in (200, 400, 403, 404),
            )
            return RunningTarget(target, [f"127.0.0.1:{base_port}"], procs, work_dir, data_dirs, log_files)

        if target in ("minio", "minio-jbod4"):
            log_path = work_dir / f"{target}.log"
            log_files.append(log_path)
            env = os.environ.copy()
            env.update(
                {
                    "MINIO_ROOT_USER": ACCESS_KEY,
                    "MINIO_ROOT_PASSWORD": SECRET_KEY,
                }
            )
            if target == "minio-jbod4":
                # Required by MinIO to allow 4 local subdirectories on one OS mount
                # for local EC:2 simulation (mirrors RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true).
                env["MINIO_CI_CD"] = "1"
                vol_args = []
                for di in range(4):
                    dd = work_dir / f"disk{di}"
                    dd.mkdir()
                    data_dirs.append(dd)
                    vol_args.append(str(dd))
            else:
                data_dir = work_dir / "data"
                data_dir.mkdir()
                data_dirs.append(data_dir)
                vol_args = [str(data_dir)]
            console_port = base_port + 3
            lf = open(log_path, "wb")
            p = subprocess.Popen(
                [
                    str(minio_bin),
                    "server",
                    "--address",
                    f"127.0.0.1:{base_port}",
                    "--console-address",
                    f"127.0.0.1:{console_port}",
                    *vol_args,
                ],
                env=env,
                stdout=lf,
                stderr=subprocess.STDOUT,
            )
            lf.close()
            procs.append(p)
            wait_http_ready(
                f"http://127.0.0.1:{base_port}/minio/health/ready",
                lambda code, _body: code == 200,
            )
            return RunningTarget(target, [f"127.0.0.1:{base_port}"], procs, work_dir, data_dirs, log_files)

        raise ValueError(f"Unknown target: {target}")
    except Exception:
        for p in procs:
            try:
                p.kill()
            except OSError:
                pass
        shutil.rmtree(work_dir, ignore_errors=True)
        raise


def parse_go_seconds(token: str) -> float:
    ms = parse_duration_ms(token)
    return (ms or 60_000.0) / 1000.0


def run_one_benchmark(
    target: str,
    bench_name: str,
    warp_bin: Path,
    sanguine_bin: Path,
    rustfs_bin: Path,
    minio_bin: Path,
    out_dir: Path,
    base_port: int,
    duration_override: str | None,
    autoterm: bool,
    warmup_skip: str | None,
    extra_sanguine_env: dict[str, str],
) -> dict[str, Any]:
    spec = WORKLOADS[bench_name]
    duration = duration_override or spec["duration"]
    bench_prefix = out_dir / f"{target}_{bench_name}"
    running = start_target(target, sanguine_bin, rustfs_bin, minio_bin, base_port, extra_sanguine_env)
    mon = ResourceMonitor([p.pid for p in running.procs])
    try:
        mon.start()
        cmd = [
            str(warp_bin),
            spec["cmd"],
            "--host",
            ",".join(running.hosts),
            "--access-key",
            ACCESS_KEY,
            "--secret-key",
            SECRET_KEY,
            "--duration",
            duration,
            "--no-color",
            "--noclear",
            "--benchdata",
            str(bench_prefix),
        ]
        if autoterm:
            cmd.extend(["--autoterm", "--autoterm.dur", "15s", "--autoterm.pct", "7.5"])
        if len(running.hosts) > 1:
            cmd.extend(["--host-select", "roundrobin"])
        cmd.extend(spec["args"])

        t0 = time.monotonic()
        proc = subprocess.run(
            cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, timeout=parse_go_seconds(duration) + 180.0
        )
        t_end = time.monotonic()
        elapsed_s = round(t_end - t0, 2)
        server_errors = count_server_errors(running.hosts)
        res_stats = mon.stop()
        # `warp` measures last, right before it exits.
        rss_phases = mon.rss_phases(t_end - parse_go_seconds(duration))
        disk_bytes = running.disk_bytes()

        raw_log = out_dir / f"{target}_{bench_name}.warp.log"
        raw_log.write_text(proc.stdout, encoding="utf-8")

        if proc.returncode != 0:
            srv_tail = ""
            for lf in running.log_files:
                if lf.exists():
                    srv_tail += f"\n--- {lf.name} ---\n" + "\n".join(
                        lf.read_text(errors="replace").splitlines()[-25:]
                    )
            raise RuntimeError(
                f"warp failed (exit {proc.returncode}) for {target}/{bench_name}:\n"
                f"{proc.stdout[-1500:]}\n{srv_tail}"
            )

        data_file = Path(f"{bench_prefix}.json.zst")
        if not data_file.exists():
            matches = sorted(out_dir.glob(f"{target}_{bench_name}*.zst"))
            if not matches:
                raise RuntimeError(f"Expected warp benchdata for {target}/{bench_name}")
            data_file = matches[0]

        analyze_cmd = [str(warp_bin), "analyze", "--no-color", "--analyze.v"]
        if warmup_skip and warmup_skip != "0s":
            analyze_cmd.extend(["--analyze.skip", warmup_skip])
        analyze_cmd.append(str(data_file))
        analyze = subprocess.run(
            analyze_cmd,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            check=True,
        )
        # Fallback if --analyze.skip dropped all samples on a short run
        if "Report:" not in analyze.stdout and warmup_skip and warmup_skip != "0s":
            analyze = subprocess.run(
                [str(warp_bin), "analyze", "--no-color", "--analyze.v", str(data_file)],
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
                check=True,
            )

        analyze_txt_path = out_dir / f"{target}_{bench_name}.analyze.txt"
        analyze_txt_path.write_text(analyze.stdout, encoding="utf-8")

        parsed_ops = parse_warp_analyze(analyze.stdout)
        err_match = re.findall(r"Errs:(\d+)", proc.stdout)
        errors = max((int(x) for x in err_match), default=0)
        primary_op = spec["primary_op"]
        if primary_op not in parsed_ops:
            if "Total" in parsed_ops:
                primary_op = "Total"
            elif parsed_ops:
                primary_op = next(iter(parsed_ops))

        # Estimate logical payload bytes on disk for storage amplification ratio
        logical_bytes: int | None = None
        storage_amp: float | None = None
        if "obj_bytes" in spec:
            if spec["cmd"] in ("put", "multipart-put"):
                reqs = (parsed_ops.get(primary_op) or {}).get("reqs")
                if reqs:
                    logical_bytes = int(reqs) * int(spec["obj_bytes"])
            elif "prep_objects" in spec:
                logical_bytes = int(spec["prep_objects"]) * int(spec["obj_bytes"])
        if logical_bytes and logical_bytes > 0 and disk_bytes > 0:
            storage_amp = round(disk_bytes / logical_bytes, 2)

        return {
            "target": target,
            "benchmark": bench_name,
            "desc": spec["desc"],
            "duration": duration,
            "wall_s": elapsed_s,
            "errors": errors,
            "peak_rss_total_mib": res_stats["peak_rss_total_mib"],
            "peak_rss_node_mib": res_stats["peak_rss_node_mib"],
            **rss_phases,
            "server_errors": server_errors,
            "avg_cpu_pct": res_stats["avg_cpu_pct"],
            "peak_cpu_pct": res_stats["peak_cpu_pct"],
            "disk_mib": round(disk_bytes / (1024 * 1024), 2),
            "logical_mib": round(logical_bytes / (1024 * 1024), 2) if logical_bytes else None,
            "storage_amp": storage_amp,
            "primary_op": primary_op,
            "ops": parsed_ops,
            "benchdata": str(data_file.name),
        }
    finally:
        mon.stop()
        running.stop()


def get_system_info(
    sanguine_bin: Path, rustfs_bin: Path, minio_bin: Path, warp_bin: Path
) -> dict[str, Any]:
    info: dict[str, Any] = {
        "os": platform.platform(),
        "machine": platform.machine(),
        "cpu_count": os.cpu_count(),
    }
    if sys.platform == "darwin":
        for key, prop in [("cpu", "machdep.cpu.brand_string"), ("mem_bytes", "hw.memsize")]:
            try:
                info[key] = subprocess.check_output(["sysctl", "-n", prop], text=True).strip()
            except subprocess.SubprocessError:
                pass
    try:
        info["git_commit"] = subprocess.check_output(
            ["git", "rev-parse", "--short", "HEAD"], text=True
        ).strip()
    except subprocess.SubprocessError:
        pass
    try:
        info["blood_version"] = subprocess.check_output(["blood", "--version"], text=True).strip()
    except subprocess.SubprocessError:
        pass
    if rustfs_bin.exists():
        try:
            info["rustfs_version"] = subprocess.check_output(
                [str(rustfs_bin), "--version"], text=True
            ).splitlines()[0].strip()
        except subprocess.SubprocessError:
            pass
    if minio_bin.exists():
        try:
            info["minio_version"] = subprocess.check_output(
                [str(minio_bin), "--version"], text=True
            ).splitlines()[0].strip()
        except subprocess.SubprocessError:
            pass
    info["sanguine_bin_bytes"] = sanguine_bin.stat().st_size if sanguine_bin.exists() else None
    info["rustfs_bin_bytes"] = rustfs_bin.stat().st_size if rustfs_bin.exists() else None
    info["minio_bin_bytes"] = minio_bin.stat().st_size if minio_bin.exists() else None
    return info


def fmt_num(v: float | None, suffix: str = "") -> str:
    if v is None:
        return "—"
    return f"{v:.2f}{suffix}" if abs(v) < 100 else f"{v:.1f}{suffix}"


def fmt_ratio(a: float | None, b: float | None) -> str:
    if a is None or b is None or b == 0:
        return "—"
    r = a / b
    return f"{r:.2f}x"


def write_csv(
    csv_path: Path,
    targets: list[str],
    suite: list[str],
    results: dict[str, dict[str, Any]],
) -> None:
    fields = [
        "target",
        "benchmark",
        "primary_op",
        "obj_s",
        "mib_s",
        "avg_ms",
        "p50_ms",
        "p90_ms",
        "p99_ms",
        "max_ms",
        "stddev_ms",
        "ttfb_p50_ms",
        "ttfb_p99_ms",
        "errors",
        "peak_rss_node_mib",
        "peak_rss_total_mib",
        "avg_cpu_pct",
        "disk_mib",
        "storage_amp",
    ]
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        for target in targets:
            for bench in suite:
                res = results.get(target, {}).get(bench)
                if not res:
                    continue
                op = res["primary_op"]
                po = res["ops"].get(op, {})
                w.writerow(
                    {
                        "target": target,
                        "benchmark": bench,
                        "primary_op": op,
                        "obj_s": po.get("obj_s"),
                        "mib_s": po.get("mib_s"),
                        "avg_ms": po.get("avg_ms"),
                        "p50_ms": po.get("p50_ms"),
                        "p90_ms": po.get("p90_ms"),
                        "p99_ms": po.get("p99_ms"),
                        "max_ms": po.get("max_ms"),
                        "stddev_ms": po.get("stddev_ms"),
                        "ttfb_p50_ms": po.get("ttfb_p50_ms"),
                        "ttfb_p99_ms": po.get("ttfb_p99_ms"),
                        "errors": res.get("errors"),
                        "peak_rss_node_mib": res.get("peak_rss_node_mib"),
                        "peak_rss_total_mib": res.get("peak_rss_total_mib"),
                        "avg_cpu_pct": res.get("avg_cpu_pct"),
                        "disk_mib": res.get("disk_mib"),
                        "storage_amp": res.get("storage_amp"),
                    }
                )


def build_markdown(
    sys_info: dict[str, Any],
    targets: list[str],
    suite: list[str],
    results: dict[str, dict[str, Any]],
) -> str:
    lines: list[str] = []
    lines.append("# Sanguine S3 Head-to-Head Benchmark Report")
    lines.append("")
    lines.append("## Environment")
    lines.append(f"- **CPU**: {sys_info.get('cpu', sys_info.get('machine'))} ({sys_info.get('cpu_count')} cores)")
    if "mem_bytes" in sys_info:
        gib = int(sys_info["mem_bytes"]) / (1024**3)
        lines.append(f"- **RAM**: {gib:.0f} GiB")
    lines.append(f"- **OS**: {sys_info.get('os')}")
    lines.append(f"- **Sanguine commit**: `{sys_info.get('git_commit', 'unknown')}` ({sys_info.get('blood_version', '')})")
    if sys_info.get("rustfs_version"):
        lines.append(f"- **RustFS**: `{sys_info['rustfs_version']}`")
    if sys_info.get("minio_version"):
        lines.append(f"- **MinIO**: `{sys_info['minio_version']}`")
    bins = []
    if sys_info.get("sanguine_bin_bytes"):
        bins.append(f"Sanguine `{sys_info['sanguine_bin_bytes'] / (1024*1024):.1f} MiB`")
    if sys_info.get("minio_bin_bytes"):
        bins.append(f"MinIO `{sys_info['minio_bin_bytes'] / (1024*1024):.1f} MiB`")
    if sys_info.get("rustfs_bin_bytes"):
        bins.append(f"RustFS `{sys_info['rustfs_bin_bytes'] / (1024*1024):.1f} MiB`")
    if bins:
        lines.append(f"- **Binary sizes**: " + " vs ".join(bins))
    lines.append("")

    # 3-way table if Sanguine + RustFS + MinIO are all present
    def _emit_3way_table(title: str, s_t: str, r_t: str, m_t: str) -> None:
        lines.append(f"## {title}")
        lines.append("")
        lines.append(
            "| Benchmark | Sanguine (obj/s \\| MiB/s) | RustFS (obj/s \\| MiB/s) | MinIO (obj/s \\| MiB/s) | "
            "S/RustFS | S/MinIO | p50 / p99 (S \\| R \\| M) | Peak RSS (S / R / M) |"
        )
        lines.append("|---|---:|---:|---:|---:|---:|---:|---:|")
        for bench in suite:
            sr = results.get(s_t, {}).get(bench)
            rr = results.get(r_t, {}).get(bench)
            mr = results.get(m_t, {}).get(bench)
            if not (sr and rr and mr):
                continue
            so = sr["ops"].get(sr["primary_op"], {})
            ro = rr["ops"].get(rr["primary_op"], {})
            mo = mr["ops"].get(mr["primary_op"], {})

            def _tp(res: dict[str, Any], o: dict[str, Any]) -> str:
                if res.get("errors", 0) > 0:
                    return f"ERR ({res['errors']})"
                obj = fmt_num(o.get("obj_s"))
                mib = fmt_num(o.get("mib_s"))
                return f"{obj} ({mib})" if mib != "—" else obj

            def _lat(res: dict[str, Any], o: dict[str, Any]) -> str:
                if res.get("errors", 0) > 0:
                    return "ERR"
                p50, p99 = o.get("p50_ms"), o.get("p99_ms")
                if p50 is None and p99 is None and "GET" in res.get("ops", {}):
                    go = res["ops"]["GET"]
                    p50, p99 = go.get("p50_ms"), go.get("p99_ms")
                return f"{fmt_num(p50, 'ms')}/{fmt_num(p99, 'ms')}"

            s_ok = sr.get("errors", 0) == 0
            r_ok = rr.get("errors", 0) == 0
            m_ok = mr.get("errors", 0) == 0
            ratio_r = fmt_ratio(so.get("obj_s"), ro.get("obj_s")) if (s_ok and r_ok) else "—"
            if ratio_r == "—" and s_ok and r_ok:
                ratio_r = fmt_ratio(so.get("mib_s"), ro.get("mib_s"))
            ratio_m = fmt_ratio(so.get("obj_s"), mo.get("obj_s")) if (s_ok and m_ok) else "—"
            if ratio_m == "—" and s_ok and m_ok:
                ratio_m = fmt_ratio(so.get("mib_s"), mo.get("mib_s"))

            rss_col = f"{sr['peak_rss_node_mib']:.1f} / {rr['peak_rss_node_mib']:.1f} / {mr['peak_rss_node_mib']:.1f} MiB"
            lines.append(
                f"| `{bench}` | {_tp(sr, so)} | {_tp(rr, ro)} | {_tp(mr, mo)} | "
                f"**{ratio_r}** | **{ratio_m}** | "
                f"{_lat(sr, so)} \\| {_lat(rr, ro)} \\| {_lat(mr, mo)} | {rss_col} |"
            )
        lines.append("")

    if {"sanguine", "rustfs", "minio"}.issubset(targets):
        _emit_3way_table("Single-Node 3-Way Comparison (Sanguine vs RustFS vs MinIO)", "sanguine", "rustfs", "minio")
    elif {"sanguine", "rustfs"}.issubset(targets):
        _emit_pair_table(lines, "Summary Comparison (Sanguine vs RustFS)", "sanguine", "rustfs", "Sanguine", "RustFS", suite, results)
    elif {"sanguine", "minio"}.issubset(targets):
        _emit_pair_table(lines, "Summary Comparison (Sanguine vs MinIO)", "sanguine", "minio", "Sanguine", "MinIO", suite, results)

    if {"sanguine-jbod4-ec", "rustfs-jbod4", "minio-jbod4"}.issubset(targets):
        lines.append(
            "> **4-Drive EC:2 Topology Disclosure:** All three targets run 4-drive Reed-Solomon `EC:2` "
            "(2.00x parity, 2-drive fault tolerance) over 4 local directories on a single NVMe volume "
            "(`sanguine-jbod4-ec` uses `DATA_DIRS=disk0..disk3` for EC shards plus a separate `DATA_DIR` "
            "for Raft WAL + `DiskMetaStore`; `rustfs-jbod4` uses `RUSTFS_UNSAFE_BYPASS_DISK_CHECK=true`; "
            "`minio-jbod4` uses `MINIO_CI_CD=1`)."
        )
        lines.append("")
        _emit_3way_table(
            "4-Drive Local EC:2 Comparison (`sanguine-jbod4-ec` 2+2 vs `rustfs-jbod4` EC:2 vs `minio-jbod4` EC:2)",
            "sanguine-jbod4-ec",
            "rustfs-jbod4",
            "minio-jbod4",
        )

    if {"sanguine-jbod4", "rustfs-jbod4", "minio-jbod4"}.issubset(targets):
        lines.append(
            "> **Redundancy Disclosure:** `sanguine-jbod4` stripes 1x blobs across 4 local `DATA_DIRS` "
            "(no local erasure parity, ~1.0x storage amp), whereas `rustfs-jbod4` and `minio-jbod4` run "
            "4-drive Reed-Solomon erasure coding (`EC:2`, ~2.0x storage amp, 2-drive fault tolerance). "
            "For an apples-to-apples erasure-coded comparison, see `sanguine-3node` (EC `2+1`, 1.50x storage amp)."
        )
        lines.append("")
        _emit_3way_table(
            "4-Drive Local Storage Comparison (`sanguine-jbod4` 1x stripe vs `rustfs-jbod4` EC:2 vs `minio-jbod4` EC:2)",
            "sanguine-jbod4",
            "rustfs-jbod4",
            "minio-jbod4",
        )
    elif {"sanguine-jbod4", "rustfs-jbod4"}.issubset(targets):
        _emit_pair_table(
            lines,
            "4-Drive JBOD Comparison (`sanguine-jbod4` 1x stripe vs `rustfs-jbod4` EC:2)",
            "sanguine-jbod4",
            "rustfs-jbod4",
            "Sanguine JBOD4 (1x)",
            "RustFS JBOD4 (EC:2)",
            suite,
            results,
        )

    if {"sanguine-3node", "rustfs-jbod4", "minio-jbod4"}.issubset(targets):
        _emit_3way_table(
            "Erasure-Coded Comparison (`sanguine-3node` 3-node EC 2+1 vs `rustfs-jbod4` 4-drive EC:2 vs `minio-jbod4` 4-drive EC:2)",
            "sanguine-3node",
            "rustfs-jbod4",
            "minio-jbod4",
        )

    for cluster_t in ("sanguine-3node", "sanguine-3node-rep", "sanguine-3node-leader"):
        if cluster_t in targets:
            lines.append(f"## Sanguine Multi-Node Cluster (`{cluster_t}`)")
            lines.append("")
            lines.append(
                "| Benchmark | obj/s | MiB/s | p50 / p99 | TTFB p99 | vs 1-Node | "
                "Peak RSS (node / total) | Avg CPU | Storage Amp |"
            )
            lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
            for bench in suite:
                c_res = results.get(cluster_t, {}).get(bench)
                if not c_res:
                    continue
                op = c_res["primary_op"]
                co = c_res["ops"].get(op, {})
                s1_res = results.get("sanguine", {}).get(bench)
                s1_obj = s1_res["ops"].get(op, {}).get("obj_s") if s1_res else None
                c_lat = f"{fmt_num(co.get('p50_ms'), 'ms')} / {fmt_num(co.get('p99_ms'), 'ms')}"
                rss_col = f"{c_res['peak_rss_node_mib']:.1f} / {c_res['peak_rss_total_mib']:.1f} MiB"
                amp = f"{c_res['storage_amp']:.2f}x" if c_res.get("storage_amp") is not None else "—"
                lines.append(
                    f"| `{bench}` | {fmt_num(co.get('obj_s'))} | {fmt_num(co.get('mib_s'))} | "
                    f"{c_lat} | {fmt_num(co.get('ttfb_p99_ms'), 'ms')} | {fmt_ratio(co.get('obj_s'), s1_obj)} | "
                    f"{rss_col} | {c_res.get('avg_cpu_pct', 0.0):.0f}% | {amp} |"
                )
            lines.append("")

    # Per-target detail table if only one target was run
    if len(targets) == 1:
        t = targets[0]
        lines.append(f"## Results (`{t}`)")
        lines.append("")
        lines.append(
            "| Benchmark | Op | obj/s | MiB/s | p50 / p99 | TTFB p50 / p99 | Errs | Peak RSS | Avg CPU | Storage Amp |"
        )
        lines.append("|---|---|---:|---:|---:|---:|---:|---:|---:|---:|")
        for bench in suite:
            res = results.get(t, {}).get(bench)
            if not res:
                continue
            op = res["primary_op"]
            po = res["ops"].get(op, {})
            amp = f"{res['storage_amp']:.2f}x" if res.get("storage_amp") is not None else "—"
            lines.append(
                f"| `{bench}` | `{op}` | {fmt_num(po.get('obj_s'))} | {fmt_num(po.get('mib_s'))} | "
                f"{fmt_num(po.get('p50_ms'), 'ms')} / {fmt_num(po.get('p99_ms'), 'ms')} | "
                f"{fmt_num(po.get('ttfb_p50_ms'), 'ms')} / {fmt_num(po.get('ttfb_p99_ms'), 'ms')} | "
                f"{res['errors']} | {res['peak_rss_node_mib']:.1f} MiB | {res.get('avg_cpu_pct', 0.0):.0f}% | {amp} |"
            )
        lines.append("")

    return "\n".join(lines)


def _emit_pair_table(
    lines: list[str],
    title: str,
    left_t: str,
    right_t: str,
    left_lbl: str,
    right_lbl: str,
    suite: list[str],
    results: dict[str, dict[str, Any]],
) -> None:
    lines.append(f"## {title}")
    lines.append("")
    lines.append(
        f"| Benchmark | {left_lbl} (obj/s) | {right_lbl} (obj/s) | Ratio | "
        f"{left_lbl} (MiB/s) | {right_lbl} (MiB/s) | {left_lbl} p50 / p99 | {right_lbl} p50 / p99 | Peak RSS |"
    )
    lines.append("|---|---:|---:|---:|---:|---:|---:|---:|---:|")
    for bench in suite:
        s_res = results.get(left_t, {}).get(bench)
        r_res = results.get(right_t, {}).get(bench)
        if not s_res or not r_res:
            continue
        s_op = s_res["ops"].get(s_res["primary_op"], {})
        r_op = r_res["ops"].get(r_res["primary_op"], {})
        s_lat = f"{fmt_num(s_op.get('p50_ms'), 'ms')} / {fmt_num(s_op.get('p99_ms'), 'ms')}"
        r_lat = f"{fmt_num(r_op.get('p50_ms'), 'ms')} / {fmt_num(r_op.get('p99_ms'), 'ms')}"
        rss_col = f"{s_res['peak_rss_node_mib']:.1f} / {r_res['peak_rss_node_mib']:.1f} MiB"
        ratio = fmt_ratio(s_op.get("obj_s"), r_op.get("obj_s"))
        if ratio == "—" and s_op.get("mib_s") and r_op.get("mib_s"):
            ratio = fmt_ratio(s_op.get("mib_s"), r_op.get("mib_s"))
        lines.append(
            f"| `{bench}` | {fmt_num(s_op.get('obj_s'))} | {fmt_num(r_op.get('obj_s'))} | "
            f"**{ratio}** | "
            f"{fmt_num(s_op.get('mib_s'))} | {fmt_num(r_op.get('mib_s'))} | "
            f"{s_lat} | {r_lat} | {rss_col} |"
        )
    lines.append("")


def evaluate_compare_and_ratchet(
    baseline_path: Path,
    targets: list[str],
    suite: list[str],
    results: dict[str, dict[str, Any]],
    ratchet_pct: float | None,
    latency_floor_ms: float = 0.5,
) -> tuple[str, list[str]]:
    """Build comparison markdown table and return (markdown, ratchet_failures)."""
    base = json.loads(baseline_path.read_text(encoding="utf-8"))
    base_results = base.get("results", {})
    base_commit = base.get("system", {}).get("git_commit", "baseline")
    failures: list[str] = []

    lines: list[str] = [f"## Delta vs Baseline (`{base_commit}`)", ""]
    lines.append(
        "| Target | Benchmark | Base (obj/s) | Cur (obj/s) | Δ Throughput | "
        "Base p50 / p99 | Cur p50 / p99 | Gate |"
    )
    lines.append("|---|---|---:|---:|---:|---:|---:|---|")

    compared_rows = 0
    for target in targets:
        for bench in suite:
            cur = results.get(target, {}).get(bench)
            prev = base_results.get(target, {}).get(bench)
            if not cur:
                if ratchet_pct is not None:
                    failures.append(f"{target}/{bench}: missing current benchmark result")
                continue
            if not prev:
                if ratchet_pct is not None:
                    if cur.get("errors", 0) > 0:
                        failures.append(f"{target}/{bench}: errors={cur['errors']}")
                    failures.append(f"{target}/{bench}: missing baseline row")
                continue
            compared_rows += 1
            op = cur.get("primary_op", "")
            co = cur.get("ops", {}).get(op, {})
            po = prev.get("ops", {}).get(op, {})
            c_obj, p_obj = co.get("obj_s"), po.get("obj_s")
            c_mib, p_mib = co.get("mib_s"), po.get("mib_s")

            # Use obj/s if present, else mib/s
            tp_delta_pct: float | None = None
            if c_obj is not None and p_obj:
                tp_delta_pct = ((c_obj - p_obj) / p_obj) * 100.0
            elif c_mib is not None and p_mib:
                tp_delta_pct = ((c_mib - p_mib) / p_mib) * 100.0

            row_fails: list[str] = []
            if ratchet_pct is not None:
                if cur.get("errors", 0) > 0:
                    row_fails.append(f"errors={cur['errors']}")
                if tp_delta_pct is None:
                    row_fails.append("missing throughput metric")
                elif tp_delta_pct < -ratchet_pct:
                    row_fails.append(f"throughput {tp_delta_pct:+.1f}% < -{ratchet_pct:.1f}%")
                for lat_k, lat_lbl in (("p50_ms", "p50"), ("p99_ms", "p99")):
                    cl, pl = co.get(lat_k), po.get(lat_k)
                    if pl is not None and cl is None:
                        row_fails.append(f"{lat_lbl} missing in current run")
                    elif cl is not None and pl is not None:
                        denom = max(pl, latency_floor_ms)
                        lat_inc_pct = ((cl - pl) / denom) * 100.0
                        if (cl - pl) > latency_floor_ms and lat_inc_pct > ratchet_pct:
                            row_fails.append(f"{lat_lbl} {pl:.2f}ms->{cl:.2f}ms (+{lat_inc_pct:.1f}%)")

            for rf in row_fails:
                failures.append(f"{target}/{bench}: {rf}")

            delta_str = f"{tp_delta_pct:+.1f}%" if tp_delta_pct is not None else "—"
            gate = "PASS" if (ratchet_pct is not None and not row_fails) else ("FAIL" if row_fails else "—")
            base_lat = f"{fmt_num(po.get('p50_ms'), 'ms')} / {fmt_num(po.get('p99_ms'), 'ms')}"
            cur_lat = f"{fmt_num(co.get('p50_ms'), 'ms')} / {fmt_num(co.get('p99_ms'), 'ms')}"
            lines.append(
                f"| `{target}` | `{bench}` | {fmt_num(p_obj)} | {fmt_num(c_obj)} | **{delta_str}** | "
                f"{base_lat} | {cur_lat} | **{gate}** |"
            )

    if ratchet_pct is not None and compared_rows == 0:
        failures.append("no benchmark rows were compared against baseline")

    lines.append("")
    if ratchet_pct is not None:
        if failures:
            lines.append(f"### Ratchet Gate: FAILED (tolerance ±{ratchet_pct:.1f}%)")
            for fl in failures:
                lines.append(f"- {fl}")
        else:
            lines.append(f"### Ratchet Gate: PASSED (tolerance ±{ratchet_pct:.1f}%)")
        lines.append("")

    return ("\n".join(lines), failures)


def merge_into_baseline(
    baseline_path: Path,
    sys_info: dict[str, Any],
    targets: list[str],
    suite: list[str],
    results: dict[str, dict[str, Any]],
) -> None:
    if baseline_path.exists():
        base = json.loads(baseline_path.read_text(encoding="utf-8"))
    else:
        base = {
            "schema_version": 2,
            "targets": [],
            "suite": [],
            "workloads": {},
            "results": {},
        }
    base["schema_version"] = 2
    base["recorded_at"] = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    base["system"] = sys_info
    existing_targets = list(base.get("targets", []))
    for t in targets:
        if t not in existing_targets:
            existing_targets.append(t)
    base["targets"] = existing_targets
    existing_suite = list(base.get("suite", []))
    for b in suite:
        if b not in existing_suite:
            existing_suite.append(b)
    base["suite"] = existing_suite
    base.setdefault("workloads", {}).update({w: WORKLOADS[w] for w in suite})
    res_map = base.setdefault("results", {})
    for t in targets:
        res_map.setdefault(t, {}).update(results.get(t, {}))
    baseline_path.write_text(json.dumps(base, indent=2) + "\n", encoding="utf-8")


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    gopath = subprocess.check_output(["go", "env", "GOPATH"], text=True).strip() if shutil.which("go") else ""
    default_warp = shutil.which("warp") or (str(Path(gopath) / "bin" / "warp") if gopath else "warp")
    default_rustfs = shutil.which("rustfs") or "/tmp/sanguine-bench-tools/rustfs"
    default_minio = shutil.which("minio") or "/opt/homebrew/bin/minio"

    ap = argparse.ArgumentParser(
        description="Run Sanguine vs RustFS vs MinIO S3 benchmarks using MinIO warp."
    )
    ap.add_argument(
        "--targets",
        default="sanguine,rustfs,minio",
        help=f"Comma-separated targets: {','.join(ALL_TARGETS)}",
    )
    ap.add_argument(
        "--suite",
        default="default",
        help=(
            "Suite preset (default,small,large,realistic,m12,jbod,head2head,all) "
            f"or comma-separated workloads: {','.join(WORKLOADS)}"
        ),
    )
    ap.add_argument("--duration", default=None, help="Override duration for all workloads (e.g. 15s, 30s)")
    ap.add_argument(
        "--autoterm",
        action="store_true",
        help="Enable warp --autoterm statistical stability auto-termination",
    )
    ap.add_argument(
        "--warmup-skip",
        default="0s",
        help="Additional leading duration passed to `warp analyze --analyze.skip` (default: 0s; warp already trims edges)",
    )
    ap.add_argument("--sanguine-bin", default=str(root / "sanguine"), help="Path to Sanguine release binary")
    ap.add_argument("--rustfs-bin", default=default_rustfs, help="Path to RustFS binary")
    ap.add_argument("--minio-bin", default=default_minio, help="Path to MinIO binary")
    ap.add_argument("--warp-bin", default=default_warp, help="Path to MinIO warp binary")
    ap.add_argument("--out", default=None, help="Output directory for results and warp .json.zst files")
    ap.add_argument(
        "--compare",
        default=None,
        help="Path to a baseline JSON file (e.g. benchmarks/baseline.json) to compare deltas against",
    )
    ap.add_argument(
        "--ratchet-pct",
        type=float,
        default=None,
        help="Fail non-zero if throughput drops or p50/p99 latency regresses beyond this %% vs --compare baseline",
    )
    ap.add_argument(
        "--update-baseline",
        default=None,
        help="Merge verified results into the given baseline JSON path (only if ratchet passes or unset)",
    )
    ap.add_argument("--base-port", type=int, default=19300, help="Base TCP port for local servers")
    ap.add_argument(
        "--sanguine-env",
        action="append",
        default=[],
        help="Extra KEY=VAL env var for Sanguine (repeatable)",
    )
    args = ap.parse_args()

    if args.ratchet_pct is not None and not args.compare:
        print("ERROR: --ratchet-pct requires --compare <baseline.json>", file=sys.stderr)
        return 2

    targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    for t in targets:
        if t not in ALL_TARGETS:
            print(f"ERROR: unknown target '{t}'. Valid: {', '.join(ALL_TARGETS)}", file=sys.stderr)
            return 2

    suite_presets = {
        "default": DEFAULT_SUITE,
        "small": SMALL_SUITE,
        "large": LARGE_SUITE,
        "realistic": REALISTIC_SUITE,
        "m12": M12_SUITE,
        "jbod": JBOD_SUITE,
        "head2head": HEAD2HEAD_SUITE,
        "all": list(WORKLOADS.keys()),
    }
    raw_suite = args.suite.strip()
    if raw_suite in suite_presets:
        suite = list(suite_presets[raw_suite])
    else:
        suite = [w.strip() for w in raw_suite.split(",") if w.strip()]
    for w in suite:
        if w not in WORKLOADS:
            print(f"ERROR: unknown workload '{w}'. Valid: {', '.join(WORKLOADS)}", file=sys.stderr)
            return 2

    sanguine_bin = Path(args.sanguine_bin).resolve()
    rustfs_bin = Path(args.rustfs_bin).resolve()
    minio_bin = Path(args.minio_bin).resolve()
    warp_bin = Path(args.warp_bin).resolve()

    if not warp_bin.exists():
        print(f"ERROR: warp binary not found at {warp_bin}", file=sys.stderr)
        return 2
    if any(t.startswith("sanguine") for t in targets) and not sanguine_bin.exists():
        print(f"ERROR: sanguine binary not found at {sanguine_bin}", file=sys.stderr)
        return 2
    if any(t.startswith("rustfs") for t in targets) and not rustfs_bin.exists():
        print(f"ERROR: rustfs binary not found at {rustfs_bin}", file=sys.stderr)
        return 2
    if any(t.startswith("minio") for t in targets) and not minio_bin.exists():
        print(f"ERROR: minio binary not found at {minio_bin}", file=sys.stderr)
        return 2

    extra_sanguine_env: dict[str, str] = {}
    for item in args.sanguine_env:
        if "=" not in item:
            print(f"ERROR: --sanguine-env expects KEY=VAL, got {item!r}", file=sys.stderr)
            return 2
        k, v = item.split("=", 1)
        extra_sanguine_env[k] = v

    if args.out:
        out_dir = Path(args.out).resolve()
    else:
        ts = time.strftime("%Y%m%d-%H%M%S")
        out_dir = Path(tempfile.gettempdir()) / f"sanguine-bench-{ts}"
    out_dir.mkdir(parents=True, exist_ok=True)

    sys_info = get_system_info(sanguine_bin, rustfs_bin, minio_bin, warp_bin)
    results: dict[str, dict[str, Any]] = {t: {} for t in targets}

    port_cursor = args.base_port
    for bench in suite:
        for target in targets:
            print(f"==> [{target}] {bench} ({WORKLOADS[bench]['desc']}) ...", flush=True)
            res = run_one_benchmark(
                target=target,
                bench_name=bench,
                warp_bin=warp_bin,
                sanguine_bin=sanguine_bin,
                rustfs_bin=rustfs_bin,
                minio_bin=minio_bin,
                out_dir=out_dir,
                base_port=port_cursor,
                duration_override=args.duration,
                autoterm=args.autoterm,
                warmup_skip=args.warmup_skip,
                extra_sanguine_env=extra_sanguine_env,
            )
            port_cursor += 6
            results[target][bench] = res
            op = res["primary_op"]
            po = res["ops"].get(op, {})
            amp = f", amp={res['storage_amp']:.2f}x" if res.get("storage_amp") is not None else ""
            print(
                f"    done in {res['wall_s']}s | {op}: {fmt_num(po.get('obj_s'))} obj/s, "
                f"{fmt_num(po.get('mib_s'))} MiB/s, p50={fmt_num(po.get('p50_ms'), 'ms')}, "
                f"p99={fmt_num(po.get('p99_ms'), 'ms')}, ttfb_p99={fmt_num(po.get('ttfb_p99_ms'), 'ms')}, "
                f"errs={res['errors']}, rss={res['peak_rss_node_mib']:.1f} MiB, "
                f"cpu={res['avg_cpu_pct']:.0f}%{amp}",
                flush=True,
            )

    payload = {
        "schema_version": 2,
        "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "system": sys_info,
        "targets": targets,
        "suite": suite,
        "workloads": {w: WORKLOADS[w] for w in suite},
        "sanguine_env": extra_sanguine_env,
        "results": results,
    }
    (out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    write_csv(out_dir / "results.csv", targets, suite, results)

    md = build_markdown(sys_info, targets, suite, results)
    ratchet_failures: list[str] = []
    if args.compare:
        cmp_md, ratchet_failures = evaluate_compare_and_ratchet(
            Path(args.compare).resolve(),
            targets,
            suite,
            results,
            args.ratchet_pct,
        )
        md += "\n" + cmp_md

    (out_dir / "results.md").write_text(md + "\n", encoding="utf-8")
    print("\n" + md)
    print(f"\nSaved full results (JSON, CSV, MD, warp .json.zst) to: {out_dir}")

    if ratchet_failures:
        print(
            f"\nRATCHET GATE FAILED ({len(ratchet_failures)} regression(s)):",
            file=sys.stderr,
        )
        for fl in ratchet_failures:
            print(f"  - {fl}", file=sys.stderr)
        return 1

    if args.update_baseline:
        bp = Path(args.update_baseline).resolve()
        merge_into_baseline(bp, sys_info, targets, suite, results)
        print(f"Updated baseline: {bp}")

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
