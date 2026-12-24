#!/usr/bin/env bash
set -euo pipefail

# Fast CI E2E smoke test: spawn a local 3-node EC (2+1) Sanguine cluster
# using the built binary and run the stdlib-only Python S3 conformance suite.

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
SANGUINE_BIN="${SANGUINE_BIN:-$ROOT_DIR/sanguine}"
AK="${SANGUINE_ACCESS_KEY:-sanguine-dev}"
SK="${SANGUINE_SECRET_KEY:-sanguine-dev-secret}"
PORT1="${SANGUINE_SMOKE_PORT1:-19101}"
PORT2="${SANGUINE_SMOKE_PORT2:-19102}"
PORT3="${SANGUINE_SMOKE_PORT3:-19103}"

if [ ! -x "$SANGUINE_BIN" ]; then
  echo "ERROR: sanguine binary not executable at $SANGUINE_BIN" >&2
  exit 1
fi

# shellcheck source=../lib/cluster_3node.sh
source "$ROOT_DIR/scripts/lib/cluster_3node.sh"

TMPDIR_WORK="$(mktemp -d /tmp/sanguine-ci-smoke.XXXXXX)"

cleanup() {
  local rc=$?
  sanguine_cluster_stop
  if [ "$rc" -ne 0 ]; then
    echo "=== E2E smoke test failed (exit $rc); node logs ===" >&2
    sanguine_cluster_dump_logs "$TMPDIR_WORK"
  fi
  rm -rf "$TMPDIR_WORK"
  exit "$rc"
}
trap cleanup EXIT

sanguine_cluster_start "$SANGUINE_BIN" "$TMPDIR_WORK" "$AK" "$SK" "$PORT1" "$PORT2" "$PORT3"

if ! sanguine_cluster_wait_ready "$PORT1" 80; then
  echo "ERROR: Sanguine cluster failed to elect a leader" >&2
  exit 1
fi

SANGUINE_ENDPOINTS="http://127.0.0.1:$PORT1,http://127.0.0.1:$PORT2,http://127.0.0.1:$PORT3" \
SANGUINE_ACCESS_KEY="$AK" \
SANGUINE_SECRET_KEY="$SK" \
  python3 "$ROOT_DIR/scripts/compat/s3_conformance.py"
