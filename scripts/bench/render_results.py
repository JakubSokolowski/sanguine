#!/usr/bin/env python3
"""Writes section 8 of docs/performance-north-star.md from benchmarks/post_refactor_results.json.

Every number between the markers in the document comes from the file, so the two cannot disagree.
`--check` changes nothing and fails when the document is out of date.
"""

from __future__ import annotations

import argparse
import json
import re
import statistics
import sys
from pathlib import Path
from typing import Any, Callable

ROOT = Path(__file__).resolve().parents[2]
BEGIN = "<!-- BEGIN GENERATED: scripts/bench/render_results.py -->"
END = "<!-- END GENERATED -->"
TARGETS = {
    "sanguine": "1 node, replicated",
    "sanguine-jbod4-ec": "1 node, 4 drives, EC 2+2",
    "sanguine-3node": "3 nodes, EC 2+1",
    "sanguine-3node-rep": "3 nodes, replicated",
}


def num(v: float | None) -> str:
    if v is None:
        return "—"
    if abs(v) >= 1000:
        return f"{v:,.0f}"
    return f"{v:.0f}" if abs(v) >= 100 else f"{v:.1f}" if abs(v) >= 10 else f"{v:.2f}"


def med(rows: list[dict[str, Any]], key: str) -> float | None:
    vals = [r[key] for r in rows if r.get(key) is not None]
    return statistics.median(vals) if vals else None


def spread(rows: list[dict[str, Any]], key: str) -> str:
    vals = [r[key] for r in rows if r.get(key) is not None]
    if not vals:
        return "—"
    if len(vals) == 1:
        return f"`{num(vals[0])}`"
    return f"`{num(statistics.median(vals))}` [{num(min(vals))}–{num(max(vals))}]"


def ratio(new: float | None, base: float | None) -> str:
    if not new or not base:
        return "—"
    r = new / base
    text = f"{r:.2f}×"
    return f"**{text}**" if r >= 1.10 else f"{text} ⚠" if r < 0.97 else text


def split(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    return [r for r in rows if r["build"] == "base"], [r for r in rows if r["build"] == "new"]


def powers(rows: list[dict[str, Any]]) -> str:
    kinds = sorted({re.sub(r"battery \d+%", "battery", r["power"]) for r in rows})
    levels = [int(m.group(1)) for r in rows if (m := re.search(r"battery (\d+)%", r["power"]))]
    tail = f" (charge {min(levels)}–{max(levels)}%)" if levels else ""
    loads = [r["load1"] for r in rows]
    return f"{'; '.join(kinds)}{tail}, load {min(loads)}–{max(loads)}"


def http_503(rows: list[dict[str, Any]]) -> int:
    return sum((r["server_errors"] or {}).get("http_503", 0) for r in rows)


def warp_tables(d: dict[str, Any]) -> list[str]:
    out: list[str] = []
    for target, title in TARGETS.items():
        rows = [r for r in d.get("warp", []) if r["target"] == target]
        if not rows:
            continue
        out += [
            f"**{title}** — {len(rows)} runs of {rows[0]['duration']}; power: {powers(rows)}",
            "",
            "| Workload | Unit | Base: median [min–max] | New: median [min–max] | Ratio | p50 ms | p99 ms | Errors | `503` |",
            "|---|---|---:|---:|---:|---:|---:|---:|---:|",
        ]
        for wl in dict.fromkeys(r["workload"] for r in rows):
            b, n = split([r for r in rows if r["workload"] == wl])
            key, unit = ("mib_s", "MiB/s") if re.search(r"-(\d+m)$", wl) and med(b, "mib_s") else ("obj_s", "obj/s")
            out.append(
                f"| `{wl}` | {unit} | {spread(b, key)} | {spread(n, key)} | {ratio(med(n, key), med(b, key))} "
                f"| {num(med(b, 'p50_ms'))} → {num(med(n, 'p50_ms'))} | {num(med(b, 'p99_ms'))} → {num(med(n, 'p99_ms'))} "
                f"| {sum(r['warp_errors'] for r in b)} / {sum(r['warp_errors'] for r in n)} | {http_503(b)} / {http_503(n)} |"
            )
        out.append("")
    return out


def memory_table(d: dict[str, Any]) -> list[str]:
    rows = d.get("warp", [])
    out = [
        "| Workload | Setup peak, MiB | Measured phase: start, MiB | Measured phase: peak, MiB | Storage amplification |",
        "|---|---:|---:|---:|---:|",
    ]
    for target in TARGETS:
        for wl in dict.fromkeys(r["workload"] for r in rows if r["target"] == target):
            b, n = split([r for r in rows if r["target"] == target and r["workload"] == wl])
            cells = [
                f"{num(med(b, k))} → {num(med(n, k))}"
                for k in ("rss_setup_peak_mib", "rss_measured_start_mib", "rss_measured_peak_mib")
            ]
            amp = [med(b, "storage_amp"), med(n, "storage_amp")]
            # A mixed run writes and deletes far more than the objects it prepared, so there is no payload to compare with.
            cells.append(f"{amp[0]:.2f}× → {amp[1]:.2f}×" if all(amp) and not wl.startswith("mixed") else "—")
            out.append(f"| {TARGETS[target]}: `{wl}` | " + " | ".join(cells) + " |")
    return out + [""]


def rss_table(d: dict[str, Any]) -> list[str]:
    rows = d.get("rss", [])
    if not rows:
        return []
    phases = list(rows[0]["peak_rss_node_mib"])
    out = [
        f"Memory over a long read — 3 nodes, EC 2+1, four clients upload 64 MiB objects and then read them for 38 s. "
        f"Peak MiB of the largest node per phase, every run listed; power: {powers(rows)}; failed requests: {sum(r['failed_requests'] for r in rows)}",
        "",
        "| Build | Round | " + " | ".join(phases) + " |",
        "|---|---:|" + "---:|" * len(phases),
    ]
    for r in sorted(rows, key=lambda r: (r["build"], r["round"])):
        out.append(f"| {r['build']} | {r['round'] + 1} | " + " | ".join(num(r["peak_rss_node_mib"][ph]) for ph in phases) + " |")
    return out + [""]


def cas_table(d: dict[str, Any]) -> list[str]:
    rows = d.get("cas", [])
    if not rows:
        return []
    out = [
        f"Conditional writes and open-loop reads — {len(rows)} runs, every run listed; power: {powers(rows)}",
        "",
        "| Nodes | Measurement | Base, by round | New, by round | Ratio of medians |",
        "|---|---|---:|---:|---:|",
    ]
    measures: list[tuple[str, Callable[[dict[str, Any]], float], bool]] = [
        ("`If-None-Match: *`, commits/s", lambda r: r["cas_if_none_match"]["commits_s"], True),
        ("`If-None-Match: *`, p50 ms", lambda r: r["cas_if_none_match"]["latency"]["p50_ms"], False),
        ("`If-None-Match: *`, p99 ms", lambda r: r["cas_if_none_match"]["latency"]["p99_ms"], False),
        ("`If-Match`, commits/s", lambda r: r["cas_if_match_counter"]["commits_s"], True),
        ("`If-Match`, p99 ms", lambda r: r["cas_if_match_counter"]["commit_latency"]["p99_ms"], False),
        ("Open-loop GET, p99 ms", lambda r: r["open_loop_get"]["coordinated_omission_free_latency"]["p99_ms"], False),
        ("Open-loop GET, p99.9 ms", lambda r: r["open_loop_get"]["coordinated_omission_free_latency"]["p999_ms"], False),
    ]
    for target, nodes in (("sanguine", "1"), ("sanguine-3node", "3")):
        b, n = split([r for r in rows if r["target"] == target])
        if not b or not n:
            continue
        for name, get, higher in measures:
            vb, vn = [get(r) for r in b], [get(r) for r in n]
            mb, mn = statistics.median(vb), statistics.median(vn)
            shown = ratio(mn, mb) if higher else f"{mn / mb:.2f}×"
            out.append(f"| {nodes} | {name} | {' / '.join(num(v) for v in vb)} | {' / '.join(num(v) for v in vn)} | {shown} |")
    bad = [r for r in rows if not (r["cas_if_none_match"]["linearizable"] and r["cas_if_match_counter"]["linearizable"])]
    t503 = [sum(r["cas_if_none_match"]["transient_503"] for r in side) for side in split(rows)]
    unexpected = [
        sum(r["cas_if_none_match"]["unexpected_errors"] + r["cas_if_match_counter"]["errors"] + r["open_loop_get"]["errors"] for r in side)
        for side in split(rows)
    ]
    out += [
        "",
        f"Runs that were not linearizable: {len(bad)}. `503`s, base / new: {t503[0]} / {t503[1]}. "
        f"Other errors, base / new: {unexpected[0]} / {unexpected[1]}.",
        "",
    ]
    return out


def answers(a: dict[str, Any] | None) -> str:
    if not a:
        return "—"
    return ", ".join(f"{v}× `{k}`" for k, v in a["by_status"].items()) + f" (`503`: {a['http_503']})"


def faults_table(d: dict[str, Any]) -> list[str]:
    rows = d.get("faults", [])
    if not rows:
        return []

    def reads(r: dict[str, Any]) -> str:
        g = r["degraded_reads"]
        return f"{num(g['ops_s'])} ops/s, p99 {num(g['latency']['p99_ms'])} ms, {answers(g['answers'])}, {g['corrupt']} corrupt, lost data: {r['data_loss']}"

    show: dict[str, tuple[str, Callable[[dict[str, Any]], str]]] = {
        "follower_kill": ("Follower `SIGKILL`: degraded EC reads", reads),
        "leader_kill": (
            "Leader `SIGKILL`: writes to the groups it led",
            lambda r: f"first commit after {num(r['failover_mttr_ms'])} ms, {answers(r['post_kill_answers'])}, "
            f"{r['lost_committed_writes']} lost, {r['stale_reads']} stale",
        ),
        "membership": (
            "Membership `3 → 4 → 3` under load",
            lambda r: f"{num(r['foreground_ops_s'])} ops/s, {answers(r['foreground_answers'])}, {r['lost_writes']} lost",
        ),
        "gc_churn": (
            "Churn, then GC",
            lambda r: f"{r['peak_disk_mib']} → {r['post_gc_disk_mib']} MiB (−{r['disk_reclaimed_pct']}%, {r['gc_blobs_reclaimed_total']} blobs) "
            f"after {r['gc_settled_s_after_deletes']} s; {r['disk_mib_3_5s_after_deletes']} MiB at 3.5 s",
        ),
        "jbod4_ec": ("JBOD `2+2`, one drive lost: reads", reads),
    }
    out = [
        f"Fault injection — {len(rows)} runs, every run listed; power: {powers(rows)}",
        "",
        "| Scenario | Round | Base | New |",
        "|---|---:|---|---|",
    ]
    for name, (title, describe) in show.items():
        for rnd in sorted({r["round"] for r in rows if r["name"] == name}):
            cell = {r["build"]: describe(r["result"]) for r in rows if r["name"] == name and r["round"] == rnd}
            out.append(f"| {title} | {rnd + 1} | {cell.get('base', '—')} | {cell.get('new', '—')} |")
    return out + [""]


def kernels_table(d: dict[str, Any]) -> list[str]:
    rows = d.get("kernels", [])
    if not rows:
        return []

    by = {r["build"]: r["ns_per_iter"] for r in rows}
    out = [f"Kernels (`blood bench`) — power: {powers(rows)}", "", "| Kernel | Base, µs | New, µs | Base / new |", "|---|---:|---:|---:|"]
    for name in sorted(set(by.get("base", {})) | set(by.get("new", {}))):
        b, n = by.get("base", {}).get(name), by.get("new", {}).get(name)
        out.append(
            f"| `{name}` | {num(b / 1000) if b else '—'} | {num(n / 1000) if n else '—'} | {f'{b / n:.2f}×' if b and n else 'new only' if n else '—'} |"
        )
    return out + [""]


def slower(d: dict[str, Any]) -> list[str]:
    found: list[str] = []
    rows = d.get("warp", [])
    for target in TARGETS:
        for wl in dict.fromkeys(r["workload"] for r in rows if r["target"] == target):
            b, n = split([r for r in rows if r["target"] == target and r["workload"] == wl])
            mb, mn = med(b, "obj_s"), med(n, "obj_s")
            if mb and mn and mn / mb < 0.97:
                vb, vn = [r["obj_s"] for r in b], [r["obj_s"] for r in n]
                apart = "the ranges do not overlap" if max(vn) < min(vb) else "the ranges overlap"
                found.append(f"`{wl}` on {TARGETS[target]} ({mn / mb:.2f}×; {apart})")
    return found


def history(d: dict[str, Any]) -> list[str]:
    out: list[str] = []
    for h in d.get("history", []):
        rows = h["rows"]
        names = list(h["labels"])
        out += [f"**{h['title']}** ({h['provenance']})", "", "| Workload | " + " | ".join(h["labels"][n] for n in names) + " |",
                "|---|" + "---:|" * len(names)]
        for wl in dict.fromkeys(r["w"] for r in rows):
            cells = []
            for n in names:
                vals = [r["obj"] for r in rows if r["w"] == wl and r["b"] == n and r["obj"] is not None]
                cells.append(f"{num(statistics.median(vals))} obj/s ({len(vals)} runs)" if vals else "—")
            out.append(f"| `{wl}` | " + " | ".join(cells) + " |")
        out.append("")
    return out


def render(d: dict[str, Any]) -> str:
    warp = d.get("warp", [])
    b, n = split(warp)
    errs = [sum(r["warp_errors"] for r in side) for side in (b, n)]
    slow = slower(d)
    lines = [
        BEGIN,
        "",
        f"Base is `{d['builds']['base']['commit']}` (`origin/main` after PR #32), new is `{d['builds']['new']['commit']}`. "
        f"Host: {d['host'].get('cpu', '?')}, {d['host'].get('os', '?')}. One SSD and `lo0` are shared by all nodes and by the load generator.",
        "",
        f"Healthy workloads: {len(warp)} runs. Client errors, base / new: {errs[0]} / {errs[1]}. "
        f"`503`s, base / new: {http_503(b)} / {http_503(n)}. Runs without a result: "
        + ("; ".join(f"{f['what']}, {f['build']}, round {f['round'] + 1}: {f['error'].splitlines()[0][:120]}" for f in d.get("failed", [])) or "none")
        + ".",
        "",
        "### 8.1 Throughput and Latency",
        "",
        *warp_tables(d),
        "Slower than base by more than 3%: " + ("; ".join(slow) if slow else "none") + ".",
        "",
        "### 8.2 Memory and Storage",
        "",
        "Base → new, medians, RSS of the largest node. `warp` first uploads the objects a read workload needs. That memory stays resident, "
        "so the setup peak says what uploads cost, and only the measured phase says what the workload itself adds.",
        "",
        *memory_table(d),
        *rss_table(d),
        "### 8.3 Conditional Writes, Faults and Kernels",
        "",
        *cas_table(d),
        *faults_table(d),
        *kernels_table(d),
        *(["### 8.4 Earlier Measurements", "", "Not repeated in this campaign and not comparable with the tables above.", "", *history(d)] if d.get("history") else []),
        END,
    ]
    return "\n".join(lines)


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--results", default=str(ROOT / "benchmarks/post_refactor_results.json"))
    ap.add_argument("--doc", default=str(ROOT / "docs/performance-north-star.md"))
    ap.add_argument("--check", action="store_true")
    args = ap.parse_args()
    doc = Path(args.doc)
    text = doc.read_text(encoding="utf-8")
    if BEGIN not in text or END not in text:
        raise SystemExit(f"{doc}: markers not found")
    new = text[: text.index(BEGIN)] + render(json.loads(Path(args.results).read_text())) + text[text.index(END) + len(END):]
    if args.check:
        print("up to date" if new == text else f"{doc} does not match {args.results}")
        return 0 if new == text else 1
    doc.write_text(new, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
