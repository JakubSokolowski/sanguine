#!/usr/bin/env python3
"""Repository architectural hygiene guardrail.

Enforces:
- Zero milestone-named source or test files (m[0-9]*.blood).
- Zero decorative banner comment lines (// =====, // -----, # =====).
- Zero dead Blood definitions (`blood lint --dead`).
- Valid Python and Bash syntax for scripts.
- Strict TypeScript typecheck for `driver/` when dependencies are installed.
"""

from pathlib import Path
import py_compile
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parent.parent
MILESTONE_FILE_RE = re.compile(r"^m\d+(_tests)?\.blood$")
BANNER_RE = re.compile(r"^\s*(//|#)\s*(=|-){5,}")


def check_filenames_and_banners() -> list[str]:
    errors: list[str] = []
    scan_dirs = [
        "sanguine-core",
        "sanguine-raft",
        "sanguine-store",
        "sanguine-server",
        "sanguine-sim",
        "driver/src",
        "scripts",
    ]
    for rel in scan_dirs:
        base = ROOT / rel
        if not base.exists():
            continue
        for p in sorted(base.rglob("*")):
            if not p.is_file():
                continue
            if p.suffix not in {".blood", ".ts", ".py", ".sh"}:
                continue
            if MILESTONE_FILE_RE.match(p.name):
                errors.append(f"milestone-named file forbidden: {p.relative_to(ROOT)}")
            if p.name == "check_hygiene.py":
                continue
            for lineno, line in enumerate(p.read_text(errors="replace").splitlines(), 1):
                if BANNER_RE.match(line):
                    errors.append(
                        f"banner comment forbidden: {p.relative_to(ROOT)}:{lineno}"
                    )
    return errors


def check_blood_dead() -> list[str]:
    proc = subprocess.run(
        [
            "blood",
            "lint",
            "--dead",
            "sanguine-core",
            "sanguine-raft",
            "sanguine-store",
            "sanguine-server",
            "sanguine-sim",
        ],
        cwd=ROOT,
        capture_output=True,
        text=True,
    )
    if proc.returncode != 0:
        dead_lines = [
            l for l in (proc.stdout + proc.stderr).splitlines() if "dead" in l.lower()
        ]
        return ["blood lint --dead reported dead definitions:"] + dead_lines[:20]
    return []


def check_scripts_and_driver() -> list[str]:
    errors: list[str] = []
    for py_file in sorted((ROOT / "scripts").rglob("*.py")):
        try:
            compile(py_file.read_text(encoding="utf-8"), str(py_file), "exec")
        except SyntaxError as exc:
            errors.append(f"python syntax check failed for {py_file.relative_to(ROOT)}: {exc}")
    for sh_file in sorted((ROOT / "scripts").rglob("*.sh")):
        proc = subprocess.run(["bash", "-n", str(sh_file)], capture_output=True, text=True)
        if proc.returncode != 0:
            errors.append(f"bash -n failed for {sh_file.relative_to(ROOT)}: {proc.stderr.strip()}")
    if (ROOT / "driver/node_modules").exists():
        proc = subprocess.run(
            ["bun", "run", "typecheck"],
            cwd=ROOT / "driver",
            capture_output=True,
            text=True,
        )
        if proc.returncode != 0:
            errors.append(f"driver typecheck failed:\n{proc.stdout}\n{proc.stderr}")
    return errors


def main() -> int:
    errors = []
    errors.extend(check_filenames_and_banners())
    errors.extend(check_blood_dead())
    errors.extend(check_scripts_and_driver())
    if errors:
        for err in errors:
            print(f"FAIL: {err}", file=sys.stderr)
        return 1
    print("OK: hygiene checks passed (0 milestone files, 0 banners, 0 dead Blood defs, syntax & typecheck clean)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
