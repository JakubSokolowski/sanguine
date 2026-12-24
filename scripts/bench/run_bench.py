#!/usr/bin/env python3
"""Reproducible S3 benchmark harness comparing Sanguine against RustFS using MinIO warp.

Stdlib-only Python runner. Starts each target with a fresh temporary data directory per
benchmark, runs MinIO `warp`, samples process RSS memory, parses `warp analyze` output,
and writes structured JSON + Markdown reports.
"""

from __future__ import annotations

import argparse
import json
import os
import platform
import re
import shutil
import signal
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

ACCESS_KEY = "benchadmin"
SECRET_KEY = "benchsecret"

WORKLOADS: dict[str, dict[str, Any]] = {
    "put-4k": {
        "cmd": "put",
        "args": ["--obj.size", "4KiB", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Small-object PUT (4 KiB, c=16)",
        "primary_op": "PUT",
    },
    "get-4k": {
        "cmd": "get",
        "args": ["--obj.size", "4KiB", "--objects", "400", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Small-object GET (4 KiB, 400 objs, c=16)",
        "primary_op": "GET",
    },
    "put-1m": {
        "cmd": "put",
        "args": ["--obj.size", "1MiB", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Large-object PUT (1 MiB, c=16)",
        "primary_op": "PUT",
    },
    "get-1m": {
        "cmd": "get",
        "args": ["--obj.size", "1MiB", "--objects", "150", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Large-object GET (1 MiB, 150 objs, c=16)",
        "primary_op": "GET",
    },
    "stat-4k": {
        "cmd": "stat",
        "args": ["--obj.size", "4KiB", "--objects", "400", "--concurrent", "16"],
        "duration": "15s",
        "desc": "Metadata HEAD/STAT (4 KiB, 400 objs, c=16)",
        "primary_op": "STAT",
    },
    "list-1k": {
        "cmd": "list",
        "args": ["--obj.size", "1KiB", "--objects", "1000", "--max-keys", "100", "--concurrent", "8"],
        "duration": "15s",
        "desc": "ListObjectsV2 (1000 objs, max-keys=100, c=8)",
        "primary_op": "LIST",
    },
    "mixed-64k": {
        "cmd": "mixed",
        "args": ["--obj.size", "64KiB", "--objects", "250", "--concurrent", "16"],
        "duration": "20s",
        "desc": "Mixed 45% GET / 30% STAT / 15% PUT / 10% DEL (64 KiB, c=16)",
        "primary_op": "Total",
    },
    # M12.1: Streaming Chunked Large-Object I/O (>32 MiB, Bounded RAM)
    "put-64m": {
        "cmd": "put",
        "args": ["--disable-multipart", "--obj.size", "64MiB", "--concurrent", "4"],
        "duration": "20s",
        "desc": "M12.1 Streaming single-PUT (64 MiB, 16x4 MiB chunks, c=4)",
        "primary_op": "PUT",
    },
    "get-64m": {
        "cmd": "get",
        "args": ["--disable-multipart", "--obj.size", "64MiB", "--objects", "8", "--concurrent", "4"],
        "duration": "20s",
        "desc": "M12.1 Streaming full GET (64 MiB, 8 objs, c=4)",
        "primary_op": "GET",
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
        "desc": "M12.1 Random 256 KiB Range GET on 64 MiB chunked objects (c=8)",
        "primary_op": "GET",
    },
    "multipart-64m": {
        "cmd": "multipart-put",
        "args": ["--parts", "8", "--part.size", "8MiB", "--part.concurrent", "4", "--concurrent", "2"],
        "duration": "20s",
        "desc": "M12.1 Streaming Multipart PUT (64 MiB = 8x8 MiB parts, c=2x4)",
        "primary_op": "PUT",
    },
    # M12.3: On-Disk Metadata Store (pkg/kv) Large-Namespace Paginated Listing
    "list-5k": {
        "cmd": "list",
        "args": ["--obj.size", "1KiB", "--objects", "5000", "--max-keys", "100", "--concurrent", "8"],
        "duration": "15s",
        "desc": "M12.3 Large-namespace ListObjectsV2 (5000 objs, max-keys=100, c=8)",
        "primary_op": "LIST",
    },
    "list-versions-4k": {
        "cmd": "list",
        "args": ["--obj.size", "1KiB", "--objects", "2000", "--versions", "2", "--max-keys", "100", "--concurrent", "8"],
        "duration": "15s",
        "desc": "M12.3 Versioned ListObjectVersions (2000 objs x 2 versions, max-keys=100, c=8)",
        "primary_op": "LIST",
    },
}

DEFAULT_SUITE = ["put-4k", "get-4k", "put-1m", "get-1m", "stat-4k", "list-1k", "mixed-64k"]
M12_SUITE = ["put-64m", "get-64m", "range-64m", "multipart-64m", "list-5k", "list-versions-4k"]
JBOD_SUITE = ["put-1m", "get-1m", "put-64m", "get-64m", "range-64m", "mixed-64k"]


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
    """Parse `warp analyze --no-color` report blocks into per-op metrics."""
    ops: dict[str, dict[str, Any]] = {}
    current_op: str | None = None

    for raw_line in text.splitlines():
        line = raw_line.strip()
        m_rep = re.match(r"^Report:\s+([A-Za-z0-9_-]+)\b(?:\s+\((\d+)\s+reqs\))?", line)
        if m_rep:
            current_op = m_rep.group(1)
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
            }
            continue

        if current_op is None:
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
            ]:
                m_lat = re.search(rf"{re.escape(label)}:\s*([0-9]+(?:\.[0-9]+)?(?:ns|µs|us|ms|s|m))", line)
                if m_lat:
                    parsed = parse_duration_ms(m_lat.group(1))
                    if parsed is not None:
                        ops[current_op][key] = round(parsed, 3)

    return ops


def sample_rss_mib(pids: list[int]) -> tuple[float, float]:
    """Return (sum_rss_mib, max_single_rss_mib) across pids."""
    if not pids:
        return (0.0, 0.0)
    try:
        out = subprocess.check_output(
            ["ps", "-o", "rss=", "-p", ",".join(str(p) for p in pids)],
            stderr=subprocess.DEVNULL,
            text=True,
        )
    except subprocess.SubprocessError:
        return (0.0, 0.0)
    vals = []
    for line in out.splitlines():
        s = line.strip()
        if s.isdigit():
            vals.append(int(s) / 1024.0)
    if not vals:
        return (0.0, 0.0)
    return (sum(vals), max(vals))


class RssMonitor:
    def __init__(self, pids: list[int], interval_s: float = 0.2):
        self.pids = pids
        self.interval_s = interval_s
        self.peak_total_mib = 0.0
        self.peak_node_mib = 0.0
        self._stop = threading.Event()
        self._thread = threading.Thread(target=self._run, daemon=True)

    def start(self) -> None:
        self._thread.start()

    def _run(self) -> None:
        while not self._stop.is_set():
            tot, mx = sample_rss_mib(self.pids)
            if tot > self.peak_total_mib:
                self.peak_total_mib = tot
            if mx > self.peak_node_mib:
                self.peak_node_mib = mx
            self._stop.wait(self.interval_s)

    def stop(self) -> tuple[float, float]:
        self._stop.set()
        self._thread.join(timeout=2.0)
        return (round(self.peak_total_mib, 1), round(self.peak_node_mib, 1))


@dataclass
class RunningTarget:
    name: str
    hosts: list[str]
    procs: list[subprocess.Popen[bytes]]
    work_dir: Path
    log_files: list[Path] = field(default_factory=list)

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


def wait_http_ready(url: str, predicate, timeout_s: float = 20.0) -> None:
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
    base_port: int,
    extra_sanguine_env: dict[str, str],
) -> RunningTarget:
    work_dir = Path(tempfile.mkdtemp(prefix=f"sanguine-bench-{target}-"))
    procs: list[subprocess.Popen[bytes]] = []
    log_files: list[Path] = []

    try:
        if target in ("sanguine", "sanguine-jbod4"):
            data_dir = work_dir / "data"
            data_dir.mkdir()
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
                    "SANGUINE_STORAGE_MODE": "replicated",
                }
            )
            if target == "sanguine-jbod4":
                drives = []
                for di in range(4):
                    dd = work_dir / f"disk{di}"
                    dd.mkdir()
                    drives.append(str(dd))
                env["DATA_DIRS"] = ",".join(drives)
            env.update(extra_sanguine_env)
            lf = open(log_path, "wb")
            p = subprocess.Popen([str(sanguine_bin)], env=env, stdout=lf, stderr=subprocess.STDOUT)
            lf.close()
            procs.append(p)
            wait_http_ready(
                f"http://127.0.0.1:{base_port}/healthz",
                lambda code, body: code == 200 and '"leader_id":1' in body,
            )
            return RunningTarget(target, [f"127.0.0.1:{base_port}"], procs, work_dir, log_files)

        if target in ("sanguine-3node", "sanguine-3node-leader"):
            ports = [base_port, base_port + 1, base_port + 2]
            hosts = [f"127.0.0.1:{pt}" for pt in ports]
            for idx, pt in enumerate(ports, start=1):
                data_dir = work_dir / f"n{idx}"
                data_dir.mkdir()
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
                        "SANGUINE_STORAGE_MODE": "ec",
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
            return RunningTarget(target, hosts, procs, work_dir, log_files)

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
                    vol_args.append(str(dd))
            else:
                data_dir = work_dir / "data"
                data_dir.mkdir()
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
            return RunningTarget(target, [f"127.0.0.1:{base_port}"], procs, work_dir, log_files)

        raise ValueError(f"Unknown target: {target}")
    except Exception:
        for p in procs:
            try:
                p.kill()
            except OSError:
                pass
        shutil.rmtree(work_dir, ignore_errors=True)
        raise


def run_one_benchmark(
    target: str,
    bench_name: str,
    warp_bin: Path,
    sanguine_bin: Path,
    rustfs_bin: Path,
    out_dir: Path,
    base_port: int,
    duration_override: str | None,
    extra_sanguine_env: dict[str, str],
) -> dict[str, Any]:
    spec = WORKLOADS[bench_name]
    duration = duration_override or spec["duration"]
    bench_prefix = out_dir / f"{target}_{bench_name}"
    running = start_target(target, sanguine_bin, rustfs_bin, base_port, extra_sanguine_env)
    rss = RssMonitor([p.pid for p in running.procs])
    try:
        rss.start()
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
        if len(running.hosts) > 1:
            cmd.extend(["--host-select", "roundrobin"])
        cmd.extend(spec["args"])

        t0 = time.monotonic()
        proc = subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        elapsed_s = round(time.monotonic() - t0, 2)
        peak_total_mib, peak_node_mib = rss.stop()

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

        analyze = subprocess.run(
            [str(warp_bin), "analyze", "--no-color", str(data_file)],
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

        return {
            "target": target,
            "benchmark": bench_name,
            "desc": spec["desc"],
            "duration": duration,
            "wall_s": elapsed_s,
            "errors": errors,
            "peak_rss_total_mib": peak_total_mib,
            "peak_rss_node_mib": peak_node_mib,
            "primary_op": primary_op,
            "ops": parsed_ops,
            "benchdata": str(data_file.name),
        }
    finally:
        rss.stop()
        running.stop()


def get_system_info(sanguine_bin: Path, rustfs_bin: Path, warp_bin: Path) -> dict[str, Any]:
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
    info["sanguine_bin_bytes"] = sanguine_bin.stat().st_size if sanguine_bin.exists() else None
    info["rustfs_bin_bytes"] = rustfs_bin.stat().st_size if rustfs_bin.exists() else None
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


def build_markdown(
    sys_info: dict[str, Any],
    targets: list[str],
    suite: list[str],
    results: dict[str, dict[str, Any]],
) -> str:
    lines: list[str] = []
    lines.append("# Sanguine vs RustFS S3 Benchmark Baseline")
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
    if sys_info.get("sanguine_bin_bytes") and sys_info.get("rustfs_bin_bytes"):
        s_mb = sys_info["sanguine_bin_bytes"] / (1024 * 1024)
        r_mb = sys_info["rustfs_bin_bytes"] / (1024 * 1024)
        lines.append(f"- **Binary size**: Sanguine `{s_mb:.1f} MiB` vs RustFS `{r_mb:.1f} MiB`")
    lines.append("")

    has_pair = "sanguine" in targets and "rustfs" in targets
    has_jbod_pair = "sanguine-jbod4" in targets and "rustfs-jbod4" in targets

    def _emit_pair_table(title: str, left_t: str, right_t: str, left_lbl: str, right_lbl: str) -> None:
        lines.append(f"## {title}")
        lines.append("")
        lines.append(
            f"| Benchmark | {left_lbl} (obj/s) | {right_lbl} (obj/s) | Ratio (S/R) | "
            f"{left_lbl} (MiB/s) | {right_lbl} (MiB/s) | {left_lbl} p50 / p99 | {right_lbl} p50 / p99 | Peak RSS (S / R) |"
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

    if has_pair:
        _emit_pair_table("Summary Comparison", "sanguine", "rustfs", "Sanguine", "RustFS")
    if has_jbod_pair:
        _emit_pair_table(
            "4-Drive JBOD Comparison (`sanguine-jbod4` vs `rustfs-jbod4`)",
            "sanguine-jbod4",
            "rustfs-jbod4",
            "Sanguine JBOD4",
            "RustFS JBOD4",
        )

    if "mixed-64k" in suite and has_pair:
        s_mix = results.get("sanguine", {}).get("mixed-64k")
        r_mix = results.get("rustfs", {}).get("mixed-64k")
        if s_mix and r_mix:
            lines.append("## Mixed Workload Breakdown (`mixed-64k`)")
            lines.append("")
            lines.append(
                "| Operation | Sanguine (obj/s) | RustFS (obj/s) | Ratio | "
                "Sanguine p50 / p99 | RustFS p50 / p99 |"
            )
            lines.append("|---|---:|---:|---:|---:|---:|")
            for op in ("GET", "STAT", "PUT", "DELETE", "Total"):
                so = s_mix["ops"].get(op, {})
                ro = r_mix["ops"].get(op, {})
                if not so and not ro:
                    continue
                s_lat = f"{fmt_num(so.get('p50_ms'), 'ms')} / {fmt_num(so.get('p99_ms'), 'ms')}"
                r_lat = f"{fmt_num(ro.get('p50_ms'), 'ms')} / {fmt_num(ro.get('p99_ms'), 'ms')}"
                lines.append(
                    f"| `{op}` | {fmt_num(so.get('obj_s'))} | {fmt_num(ro.get('obj_s'))} | "
                    f"**{fmt_ratio(so.get('obj_s'), ro.get('obj_s'))}** | {s_lat} | {r_lat} |"
                )
            lines.append("")

    for cluster_t in ("sanguine-3node", "sanguine-3node-leader"):
        if cluster_t in targets:
            lines.append(f"## Sanguine 3-Node EC (2+1) Cluster Baseline (`{cluster_t}`)")
            lines.append("")
            lines.append(
                "| Benchmark | 3-Node EC (obj/s) | 3-Node EC (MiB/s) | p50 / p99 | "
                "vs 1-Node Sanguine | Peak RSS (per-node / total) |"
            )
            lines.append("|---|---:|---:|---:|---:|---:|")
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
                lines.append(
                    f"| `{bench}` | {fmt_num(co.get('obj_s'))} | {fmt_num(co.get('mib_s'))} | "
                    f"{c_lat} | {fmt_ratio(co.get('obj_s'), s1_obj)} | {rss_col} |"
                )
            lines.append("")

    return "\n".join(lines)


def build_compare_markdown(
    baseline_path: Path,
    targets: list[str],
    suite: list[str],
    results: dict[str, dict[str, Any]],
) -> str:
    base = json.loads(baseline_path.read_text(encoding="utf-8"))
    base_results = base.get("results", {})
    base_commit = base.get("system", {}).get("git_commit", "baseline")
    lines: list[str] = [f"## Delta vs Baseline (`{base_commit}`)", ""]
    lines.append(
        "| Target | Benchmark | Baseline (obj/s) | Current (obj/s) | Delta | "
        "Baseline p50 | Current p50 | Peak RSS |"
    )
    lines.append("|---|---|---:|---:|---:|---:|---:|---:|")
    for target in targets:
        for bench in suite:
            cur = results.get(target, {}).get(bench)
            prev = base_results.get(target, {}).get(bench)
            if not cur or not prev:
                continue
            op = cur["primary_op"]
            co = cur["ops"].get(op, {})
            po = prev["ops"].get(op, {})
            c_obj, p_obj = co.get("obj_s"), po.get("obj_s")
            delta = f"{((c_obj - p_obj) / p_obj) * 100:+.1f}%" if (c_obj is not None and p_obj) else "—"
            lines.append(
                f"| `{target}` | `{bench}` | {fmt_num(p_obj)} | {fmt_num(c_obj)} | **{delta}** | "
                f"{fmt_num(po.get('p50_ms'), 'ms')} | {fmt_num(co.get('p50_ms'), 'ms')} | "
                f"{cur['peak_rss_node_mib']:.1f} MiB |"
            )
    lines.append("")
    return "\n".join(lines)


def main() -> int:
    root = Path(__file__).resolve().parents[2]
    gopath = subprocess.check_output(["go", "env", "GOPATH"], text=True).strip() if shutil.which("go") else ""
    default_warp = shutil.which("warp") or (str(Path(gopath) / "bin" / "warp") if gopath else "warp")
    default_rustfs = shutil.which("rustfs") or "/tmp/sanguine-bench-tools/rustfs"

    ap = argparse.ArgumentParser(description="Run Sanguine vs RustFS S3 benchmarks using warp.")
    ap.add_argument(
        "--targets",
        default="sanguine,rustfs",
        help="Comma-separated targets: sanguine,rustfs,sanguine-jbod4,rustfs-jbod4,sanguine-3node,sanguine-3node-leader",
    )
    ap.add_argument(
        "--suite",
        default=",".join(DEFAULT_SUITE),
        help=f"Suite preset (default,m12,jbod,all) or comma-separated workloads: {','.join(WORKLOADS)}",
    )
    ap.add_argument("--duration", default=None, help="Override duration for all workloads (e.g. 10s, 30s)")
    ap.add_argument("--sanguine-bin", default=str(root / "sanguine"), help="Path to Sanguine release binary")
    ap.add_argument("--rustfs-bin", default=default_rustfs, help="Path to RustFS binary")
    ap.add_argument("--warp-bin", default=default_warp, help="Path to MinIO warp binary")
    ap.add_argument("--out", default=None, help="Output directory for results and warp .json.zst files")
    ap.add_argument("--compare", default=None, help="Path to a baseline JSON file (e.g. benchmarks/baseline.json) to print deltas against")
    ap.add_argument("--base-port", type=int, default=19300, help="Base TCP port for local servers")
    ap.add_argument(
        "--sanguine-env",
        action="append",
        default=[],
        help="Extra KEY=VAL env var for Sanguine (repeatable)",
    )
    args = ap.parse_args()

    targets = [t.strip() for t in args.targets.split(",") if t.strip()]
    suite_presets = {
        "default": DEFAULT_SUITE,
        "m12": M12_SUITE,
        "jbod": JBOD_SUITE,
        "all": DEFAULT_SUITE + M12_SUITE,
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

    sys_info = get_system_info(sanguine_bin, rustfs_bin, warp_bin)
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
                out_dir=out_dir,
                base_port=port_cursor,
                duration_override=args.duration,
                extra_sanguine_env=extra_sanguine_env,
            )
            port_cursor += 5
            results[target][bench] = res
            op = res["primary_op"]
            po = res["ops"].get(op, {})
            print(
                f"    done in {res['wall_s']}s | {op}: {fmt_num(po.get('obj_s'))} obj/s, "
                f"{fmt_num(po.get('mib_s'))} MiB/s, p50={fmt_num(po.get('p50_ms'), 'ms')}, "
                f"p99={fmt_num(po.get('p99_ms'), 'ms')}, errs={res['errors']}, "
                f"peak_rss={res['peak_rss_node_mib']:.1f} MiB",
                flush=True,
            )

    payload = {
        "schema_version": 1,
        "recorded_at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "system": sys_info,
        "targets": targets,
        "suite": suite,
        "workloads": {w: WORKLOADS[w] for w in suite},
        "sanguine_env": extra_sanguine_env,
        "results": results,
    }
    (out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    md = build_markdown(sys_info, targets, suite, results)
    if args.compare:
        md += "\n" + build_compare_markdown(Path(args.compare).resolve(), targets, suite, results)
    (out_dir / "results.md").write_text(md + "\n", encoding="utf-8")

    print("\n" + md)
    print(f"\nSaved full results and warp benchdata to: {out_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
