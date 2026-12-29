#!/usr/bin/env bash
set -euo pipefail

# Non-Blood CI guardrails (TypeScript driver, Python scripts, benchmark docs).
# Blood workspace, manifest, capability, dependency DAG, XML prologue, and codec
# guardrails live in `apps/lint` (`blood run sanguine.lint.main -- --check .`).

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT_DIR"

fail=0

err() {
  echo "ARCH CHECK FAILED: $*" >&2
  fail=1
}

# 1. Driver raw-TCP HTTP & crypto boundaries:
#    - Zero outbound fetch() calls in driver/src/ (Bun 1.2.9 TCP RST auto-retry bug; Bun.serve's `async fetch(` is allowed).
#    - Zero direct node:crypto imports outside driver/src/crypto.ts.
if hits="$(grep -rnE '(^|[^a-zA-Z0-9_.])fetch\(' driver/src | grep -vE 'async[[:space:]]+fetch\(' || true)"; [[ -n "$hits" ]]; then
  err "Outbound fetch() banned in driver/src/ (use rawHttpRequest / signedRawRequest):
$hits"
fi

if hits="$(grep -rn 'node:crypto' driver/src | grep -v '^driver/src/crypto\.ts:' || true)"; [[ -n "$hits" ]]; then
  err "Direct node:crypto import outside driver/src/crypto.ts:
$hits"
fi

# 2. Python script syntax check & generated benchmark docs freshness.
py_files=()
while IFS= read -r f; do
  py_files+=("$f")
done < <(find scripts -name '*.py' | sort)

if [[ ${#py_files[@]} -gt 0 ]]; then
  if ! python3 -B -c 'import sys; [compile(open(p, "rb").read(), p, "exec") for p in sys.argv[1:]]' "${py_files[@]}"; then
    err "Python syntax check failed"
  fi
fi

if ! python3 scripts/bench/render_results.py --check >/dev/null; then
  err "docs/performance-north-star.md is out of date with benchmarks/post_refactor_results.json (run scripts/bench/render_results.py)"
fi

if [[ "$fail" -ne 0 ]]; then
  exit 1
fi
echo "ok: non-blood guardrails passed"
