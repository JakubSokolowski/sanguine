#!/usr/bin/env bash
set -euo pipefail

# Automated architectural anti-regression guardrails for the Sanguine workspace.
# Runs in CI (`workflow-lint`) and locally in <1s without building Blood binaries.

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT_DIR"

fail=0

err() {
  echo "ARCH CHECK FAILED: $*" >&2
  fail=1
}

# 1. Blood toolchain version parity across .blood-version, workspace.blood, and Dockerfile.
ver_file="$(tr -d '[:space:]' < .blood-version)"
ver_ws="$(sed -nE 's/^[[:space:]]*toolchain:[[:space:]]*"([^"]+)".*/\1/p' workspace.blood | head -n1)"
ver_docker="$(sed -nE 's/^ARG[[:space:]]+BLOOD_VERSION=([^[:space:]]+).*/\1/p' Dockerfile | head -n1)"
if [[ -z "$ver_file" || "$ver_file" != "$ver_ws" || "$ver_file" != "$ver_docker" ]]; then
  err "Blood version drift: .blood-version='$ver_file' workspace.blood='$ver_ws' Dockerfile='$ver_docker'"
fi

# 1b. Every workspace member in workspace.blood must be copied into Dockerfile.
while IFS= read -r member; do
  if ! grep -qE "^COPY[[:space:]]+${member}[[:space:]]+\\./${member}$" Dockerfile; then
    err "Workspace member '${member}' in workspace.blood is missing 'COPY ${member} ./${member}' in Dockerfile"
  fi
done < <(sed -n '/members:[[:space:]]*\[/,/\]/p' workspace.blood | sed -nE 's/^[[:space:]]*"([^"]+)".*/\1/p')

# 2. Driver raw-TCP HTTP & crypto boundaries:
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

# 3. Single canonical S3 XML prologue (`S3_XML_PROLOGUE`) in sanguine-core production files.
xml_prod_files=()
while IFS= read -r f; do
  xml_prod_files+=("$f")
done < <(find sanguine-core -maxdepth 1 -name '*.blood' ! -name '*_tests.blood' | sort)

if [[ ${#xml_prod_files[@]} -gt 0 ]]; then
  if hits="$(grep -nF '<?xml' "${xml_prod_files[@]}" | grep -v 'S3_XML_PROLOGUE' || true)"; [[ -n "$hits" ]]; then
    err "Hardcoded XML prologue outside S3_XML_PROLOGUE in sanguine-core/:
$hits"
  fi
fi

# 4. All wire-decode Vec.with_capacity<...> allocations in codecs must use bounded_capacity/reader_capacity.
codec_files=(
  sanguine-core/binary_codec.blood
  sanguine-core/command_codec.blood
  sanguine-core/snapshot_codec.blood
  sanguine-core/shard_rpc.blood
  sanguine-raft/codec.blood
)
if hits="$(grep -n 'Vec\.with_capacity<' "${codec_files[@]}" | grep -vE '(bounded_capacity|reader_capacity)\(' || true)"; [[ -n "$hits" ]]; then
  err "Unguarded Vec.with_capacity<...> in wire-decode codec:
$hits"
fi

# 5. Python script syntax check & generated benchmark docs freshness.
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
echo "ok: architecture guardrails passed"
