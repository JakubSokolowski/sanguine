#!/usr/bin/env bash
set -euo pipefail

# Strict Blood lint gate: fails on any error, warning, advice, or dead definition.
# Usage: ./scripts/ci/blood_lint_strict.sh

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT_DIR"

check_json() {
  local label="$1"
  local expect_dead="$2"
  shift 2
  local tmp_json rc=0
  tmp_json="$(mktemp)"
  trap 'rm -f "$tmp_json"' RETURN
  blood lint --json "$@" >"$tmp_json" || rc=$?
  python3 - "$label" "$rc" "$expect_dead" "$tmp_json" <<'PY'
import json, sys

label = sys.argv[1]
rc = int(sys.argv[2])
expect_dead = sys.argv[3] == "1"
with open(sys.argv[4], "r", encoding="utf-8") as fh:
    raw = fh.read()

try:
    data = json.loads(raw)
except json.JSONDecodeError as exc:
    print(f"ERROR [{label}]: blood lint --json did not return valid JSON (rc={rc}): {exc}", file=sys.stderr)
    print(raw, file=sys.stderr)
    sys.exit(1)

if not isinstance(data, dict):
    print(f"ERROR [{label}]: expected JSON object from blood lint --json", file=sys.stderr)
    sys.exit(1)

for key in ("errors", "warnings", "advice"):
    if key not in data or not isinstance(data[key], int) or isinstance(data[key], bool):
        print(f"ERROR [{label}]: missing or non-integer `{key}` in blood lint --json output", file=sys.stderr)
        sys.exit(1)
if "findings" not in data or not isinstance(data["findings"], list):
    print(f"ERROR [{label}]: missing or non-list `findings` in blood lint --json output", file=sys.stderr)
    sys.exit(1)

errors = data["errors"]
warnings = data["warnings"]
advice = data["advice"]
findings = data["findings"]

dead_count = 0
dead_list = []
if expect_dead:
    dead_info = data.get("dead")
    if not isinstance(dead_info, dict):
        print(f"ERROR [{label}]: missing `dead` report in blood lint --json --dead output", file=sys.stderr)
        sys.exit(1)
    if "dead_count" not in dead_info or not isinstance(dead_info["dead_count"], int) or isinstance(dead_info["dead_count"], bool):
        print(f"ERROR [{label}]: missing or non-integer `dead.dead_count`", file=sys.stderr)
        sys.exit(1)
    if "dead" not in dead_info or not isinstance(dead_info["dead"], list):
        print(f"ERROR [{label}]: missing or non-list `dead.dead`", file=sys.stderr)
        sys.exit(1)
    dead_count = dead_info["dead_count"]
    dead_list = dead_info["dead"]

if rc != 0 or errors > 0 or warnings > 0 or advice > 0 or len(findings) > 0 or dead_count > 0 or len(dead_list) > 0:
    print(
        f"FAIL [{label}]: rc={rc} errors={errors} warnings={warnings} advice={advice} dead={dead_count}",
        file=sys.stderr,
    )
    for f in findings:
        span = f.get("span") or {}
        loc = f"{span.get('file', '?')}:{span.get('line', '?')}:{span.get('col', '?')}"
        print(f"  [{f.get('severity')}] {f.get('rule')} {loc}: {f.get('message')}", file=sys.stderr)
    for d in dead_list:
        print(f"  [dead] {d.get('name')} {d.get('file')}:{d.get('line')}", file=sys.stderr)
    sys.exit(1)

print(f"ok [{label}]: 0 errors, 0 warnings, 0 advice, 0 dead")
PY
}

# libs/savescum is a reusable SUT SDK exporting public APIs not all consumed by apps/server yet.
check_json "libs/savescum" 0 libs/savescum

lint_pkgs=()
while IFS= read -r pkg; do
  lint_pkgs+=("$pkg")
done < <(sed -n '/members:[[:space:]]*\[/,/\]/p' workspace.blood | sed -nE 's/^[[:space:]]*"([^"]+)".*/\1/p' | grep -vxF 'libs/savescum')
if [[ "${#lint_pkgs[@]}" -eq 0 ]]; then
  echo "ERROR: failed to parse workspace members from workspace.blood" >&2
  exit 1
fi

check_json "workspace --dead" 1 --dead "${lint_pkgs[@]}"
