#!/usr/bin/env python3
"""Paired benchmarks of two Sanguine builds, with the provenance of every single run.

Runs base and new back to back, alternating which goes first, and appends each result to one JSON file
as soon as it exists. A run that fails or hangs becomes a row under `failed`, and the campaign goes on.
Started again with the same file and commits, it only does the runs that are still missing. Every row carries the exact commit, the power source and the load at that moment,
so rows taken under different conditions can never be mixed up later. Nothing is averaged or dropped
here: `render_results.py` turns the file into the tables of docs/performance-north-star.md.

    python3 scripts/bench/paired_bench.py --base-bin B --base-sha SHA --new-bin N --new-sha SHA \
        --suites single,jbod,ec3,rep3,cas,faults,kernels,rss --rounds 3 --out benchmarks/post_refactor_results.json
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
from pathlib import Path
from typing import Any

SCRIPT_DIR = Path(__file__).resolve().parent
sys.path.insert(0, str(SCRIPT_DIR))

import run_bench as rb
from s3_client import KeepAliveS3Client

WARP_SUITES: dict[str, tuple[str, list[str]]] = {
    "single": (
        "sanguine",
        ["stat-4k", "get-4k", "put-4k", "put-64k", "put-1m", "put-16m", "put-64m", "get-1m", "get-16m",
         "range-64m", "list-1k", "list-10k", "mixed-64k"],
    ),
    "jbod": ("sanguine-jbod4-ec", ["put-1m", "put-64m", "get-64m", "range-64m"]),
    "ec3": ("sanguine-3node", ["put-4k", "put-1m", "put-64m", "get-4k", "stat-4k", "list-1k", "get-64m", "range-64m"]),
    "rep3": ("sanguine-3node-rep", ["put-4k", "put-64m"]),
}
FAULTS = ["follower_kill", "leader_kill", "membership", "gc_churn", "jbod4_ec"]


def power_state() -> str:
    """`AC` or `battery NN%`, with Low Power Mode spelled out, as macOS reports it right now."""
    if platform.system() != "Darwin":
        return "unknown (not macOS)"
    batt = subprocess.run(["pmset", "-g", "batt"], capture_output=True, text=True).stdout
    custom = subprocess.run(["pmset", "-g"], capture_output=True, text=True).stdout
    pct = re.search(r"(\d+)%", batt)
    state = "AC" if "AC Power" in batt else f"battery {pct.group(1) if pct else '?'}%"
    return state + (", Low Power Mode" if re.search(r"lowpowermode\s+1", custom) else "")


def conditions() -> dict[str, Any]:
    return {
        "at": time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
        "power": power_state(),
        "load1": round(os.getloadavg()[0], 1),
    }


class Results:
    """The output file. Rewritten after every run, so an interrupted campaign keeps what it has."""

    def __init__(self, path: Path, head: dict[str, Any]):
        self.path = path
        self.data: dict[str, Any] = json.loads(path.read_text()) if path.exists() else {}
        self.data.update(head)

    def has(self, section: str, commit: str, round_no: int, **what: str) -> bool:
        """Whether this very run is already in the file."""
        want = {"commit": commit, "round": round_no, **what}
        return any(all(row.get(k) == v for k, v in want.items()) for row in self.data.get(section, []))

    def add(self, section: str, row: dict[str, Any]) -> None:
        self.data.setdefault(section, []).append(row)
        tmp = self.path.with_suffix(".tmp")
        tmp.write_text(json.dumps(self.data, indent=1) + "\n", encoding="utf-8")
        tmp.replace(self.path)


def warp_row(res: dict[str, Any]) -> dict[str, Any]:
    op = (res.get("ops") or {}).get(res.get("primary_op")) or {}
    if op.get("obj_s") is None:
        # Never let a run without a result pass for one without errors.
        raise RuntimeError(f"warp reported no throughput for {res['target']}/{res['benchmark']}; use a longer --duration")
    return {
        "op": res["primary_op"],
        "obj_s": op.get("obj_s"),
        "mib_s": op.get("mib_s"),
        "p50_ms": op.get("p50_ms"),
        "p99_ms": op.get("p99_ms"),
        "warp_errors": res["errors"],
        "server_errors": res["server_errors"],
        "rss_setup_peak_mib": res["setup_peak_rss_node_mib"],
        "rss_measured_peak_mib": res["measured_peak_rss_node_mib"],
        "rss_measured_start_mib": res["measured_start_rss_node_mib"],
        "rss_run_peak_mib": res["peak_rss_node_mib"],
        "cpu_pct": res["avg_cpu_pct"],
        "disk_mib": res["disk_mib"],
        "storage_amp": res["storage_amp"],
        "wall_s": res["wall_s"],
    }


def rss_over_a_long_read(binary: Path, port: int) -> dict[str, Any]:
    """Peak RSS of the largest of three EC nodes while four clients upload 64 MiB objects and then read them for 38 s."""
    none = Path("/nonexistent")
    running = rb.start_target("sanguine-3node", binary, none, none, port, {})
    try:
        pids = [p.pid for p in running.procs]
        body = os.urandom(64 << 20)
        peaks: dict[str, float] = {}
        failed: list[int] = []

        def client(i: int) -> KeepAliveS3Client:
            return KeepAliveS3Client(running.hosts[i % 3], rb.ACCESS_KEY, rb.SECRET_KEY, timeout=120.0)

        def put(i: int, _end: float) -> None:
            c = client(i)
            failed.extend(st for k in range(3) if (st := c.put_object("rss", f"o{i}-{k}", body)[0]) != 200)

        def get(i: int, end: float) -> None:
            c, k = client(i), 0
            while time.monotonic() < end:
                st = c.get_object("rss", f"o{(i + k) % 4}-{k % 3}")[0]
                if st != 200:
                    failed.append(st)
                k += 1

        client(0).create_bucket("rss")
        for name, work, secs in (("upload", put, 0), ("read 0-3 s", get, 3), ("read 3-8 s", get, 5),
                                 ("read 8-18 s", get, 10), ("read 18-38 s", get, 20)):
            workers = [threading.Thread(target=work, args=(i, time.monotonic() + secs)) for i in range(4)]
            for t in workers:
                t.start()
            peak = 0.0
            while any(t.is_alive() for t in workers):
                peak = max(peak, rb.sample_proc_resources(pids)[1])
                time.sleep(0.1)
            peaks[name] = round(peak, 1)
        return {"peak_rss_node_mib": peaks, "failed_requests": len(failed)}
    finally:
        running.stop()


def parse_kernels(text: str) -> dict[str, float]:
    got = {m.group(1): float(m.group(2).replace(",", "")) for m in re.finditer(r"\b(bench_\w+)\s+([\d,]+)", text)}
    if not got:
        raise RuntimeError(f"blood bench printed no results: {text[-300:]}")
    return got


def pair_order(round_no: int) -> list[str]:
    return ["base", "new"] if round_no % 2 == 0 else ["new", "base"]


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    for side in ("base", "new"):
        ap.add_argument(f"--{side}-bin", required=True)
        ap.add_argument(f"--{side}-sha", required=True, help="full commit the binary was built from")
        ap.add_argument(f"--{side}-tree", default=None, help="checkout of that commit, for the kernel benches")
    ap.add_argument("--suites", default="single,jbod,ec3,rep3,cas,faults,kernels,rss")
    ap.add_argument("--workloads", default=None, help="limit the warp suites to these workloads")
    ap.add_argument("--rounds", type=int, default=3)
    ap.add_argument("--duration", default="7s")
    ap.add_argument("--base-port", type=int, default=24300)
    ap.add_argument("--require-ac", action="store_true", help="stop before a run that would not be on AC power")
    ap.add_argument("--out", required=True)
    args = ap.parse_args()

    bins = {"base": Path(args.base_bin).resolve(), "new": Path(args.new_bin).resolve()}
    shas = {"base": args.base_sha, "new": args.new_sha}
    trees = {"base": args.base_tree, "new": args.new_tree}
    for side in ("base", "new"):
        if not re.fullmatch(r"[0-9a-f]{40}", shas[side]):
            ap.error(f"--{side}-sha must be a full 40-digit commit")
        if not bins[side].exists():
            ap.error(f"no binary at {bins[side]}")
    if Path(args.out).exists() and json.loads(Path(args.out).read_text()).get("schema") != 3:
        ap.error(f"{args.out} has another format; write to a new file")
    unknown = [w for _, wls in WARP_SUITES.values() for w in wls if w not in rb.WORKLOADS]
    if unknown:
        ap.error(f"unknown workloads: {', '.join(unknown)}")
    if "kernels" in args.suites and not (trees["base"] and trees["new"]):
        ap.error("the kernels suite needs --base-tree and --new-tree")
    warp = Path(shutil.which("warp") or Path.home() / "go/bin/warp")
    only = set(args.workloads.split(",")) if args.workloads else None
    out = Results(
        Path(args.out).resolve(),
        {
            "schema": 3,
            "about": "Paired back-to-back runs; the order alternates per round. One row per run, nothing averaged or left out.",
            "builds": {side: {"commit": shas[side], "bytes": bins[side].stat().st_size} for side in ("base", "new")},
            "host": rb.get_system_info(bins["new"], Path("/nonexistent"), Path("/nonexistent"), warp),
        },
    )
    work = Path(tempfile.mkdtemp(prefix="sanguine-paired-"))
    port = args.base_port

    def begin(what: str, side: str, round_no: int) -> dict[str, Any]:
        cond = conditions()
        if args.require_ac and not cond["power"].startswith("AC"):
            raise SystemExit(f"not on AC power ({cond['power']}); stopped before {what}")
        print(f"[{cond['at']} {cond['power']} load {cond['load1']}] {what} round {round_no} {side}", flush=True)
        return {"build": side, "commit": shas[side], "round": round_no, **cond}

    def run_limited(cmd: list[str], limit_s: float, **kw: Any) -> str:
        """Runs `cmd`; when it takes too long, kills it together with the servers it has started."""
        p = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, start_new_session=True, **kw)
        try:
            text, _ = p.communicate(timeout=limit_s)
        except subprocess.TimeoutExpired:
            os.killpg(p.pid, signal.SIGKILL)
            p.communicate()
            raise RuntimeError(f"no result within {limit_s:.0f} s") from None
        if p.returncode != 0:
            raise RuntimeError(f"exit {p.returncode}: {text[-600:]}")
        return text

    def run_script(script: str, extra: list[str], limit_s: float) -> dict[str, Any]:
        d = Path(tempfile.mkdtemp(dir=work))
        run_limited([sys.executable, str(SCRIPT_DIR / script), *extra, "--base-port", str(port), "--out", str(d)], limit_s)
        return json.loads(next(d.glob("*_results.json")).read_text())

    def record(section: str, row: dict[str, Any], what: str, run: Any) -> None:
        try:
            row.update(run())
        except (RuntimeError, OSError, subprocess.SubprocessError, StopIteration, KeyError, ValueError) as exc:
            print(f"    FAILED: {exc}", flush=True)
            out.add("failed", {**row, "what": what, "error": str(exc)[-600:]})
            return
        out.add(section, row)

    try:
        for suite in [s.strip() for s in args.suites.split(",") if s.strip()]:
            for round_no in range(args.rounds):
                if suite in WARP_SUITES:
                    target, workloads = WARP_SUITES[suite]
                    for wl in workloads:
                        if only and wl not in only:
                            continue
                        for side in pair_order(round_no):
                            if out.has("warp", shas[side], round_no, target=target, workload=wl, duration=args.duration):
                                continue
                            row = begin(f"{target} {wl}", side, round_no)
                            port = args.base_port + (port - args.base_port + 10) % 2000
                            record("warp", row, f"{target} {wl}", lambda: {
                                "target": target,
                                "workload": wl,
                                "duration": args.duration,
                                **warp_row(rb.run_one_benchmark(
                                    target, wl, warp, bins[side], Path("/nonexistent"), Path("/nonexistent"),
                                    Path(tempfile.mkdtemp(dir=work)), port, args.duration, False, None, {},
                                )),
                            })
                            print(f"    {row.get('obj_s')} obj/s, {row.get('mib_s')} MiB/s, p99 {row.get('p99_ms')} ms, "
                                  f"errors {row.get('warp_errors')} {row.get('server_errors')}", flush=True)
                elif suite == "cas" and round_no < 2:
                    for target in ("sanguine", "sanguine-3node"):
                        for side in pair_order(round_no):
                            if out.has("cas", shas[side], round_no, target=target):
                                continue
                            row = begin(f"cas {target}", side, round_no)
                            port = args.base_port + (port - args.base_port + 10) % 2000
                            record("cas", row, f"cas {target}", lambda: {
                                "target": target,
                                **run_script("cas_bench.py", ["--sanguine-bin", str(bins[side]), "--targets", target,
                                                              "--list-keys", "2000"], 300.0)[target],
                            })
                elif suite == "faults" and round_no < 2:
                    for name in FAULTS:
                        for side in pair_order(round_no):
                            if out.has("faults", shas[side], round_no, name=name):
                                continue
                            row = begin(f"fault {name}", side, round_no)
                            port = args.base_port + (port - args.base_port + 10) % 2000
                            record("faults", row, f"fault {name}", lambda: {
                                "name": name,
                                "result": next(iter(run_script(
                                    "degraded_bench.py", ["--sanguine-bin", str(bins[side]), "--only", name], 240.0).values())),
                            })
                elif suite == "rss" and round_no < 2:
                    for side in pair_order(round_no):
                        if out.has("rss", shas[side], round_no):
                            continue
                        row = begin("rss over a long read", side, round_no)
                        port = args.base_port + (port - args.base_port + 10) % 2000
                        record("rss", row, "rss", lambda: rss_over_a_long_read(bins[side], port))
                elif suite == "kernels" and round_no < 1:
                    for side in pair_order(round_no):
                        if out.has("kernels", shas[side], round_no):
                            continue
                        row = begin("kernels", side, round_no)
                        bench_rel = "apps/bench/core_bench.blood"
                        if not (trees[side] / bench_rel).exists():
                            raise FileNotFoundError(f"missing {trees[side] / bench_rel}")
                        record("kernels", row, "kernels", lambda br=bench_rel: {"ns_per_iter": parse_kernels(run_limited(
                            ["blood", "bench", br, "--samples", "7", "--min-ms", "100"],
                            600.0, cwd=trees[side]))})
    finally:
        shutil.rmtree(work, ignore_errors=True)
    print(f"saved {out.path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
