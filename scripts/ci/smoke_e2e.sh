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

PIDS=()
TMPDIR_WORK="$(mktemp -d /tmp/sanguine-ci-smoke.XXXXXX)"

cleanup() {
  local rc=$?
  local pid
  for pid in "${PIDS[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  for pid in "${PIDS[@]:-}"; do
    if [ -n "$pid" ]; then
      wait "$pid" 2>/dev/null || true
    fi
  done
  if [ "$rc" -ne 0 ]; then
    echo "=== E2E smoke test failed (exit $rc); node logs ===" >&2
    for i in 1 2 3; do
      if [ -f "$TMPDIR_WORK/n${i}.log" ]; then
        echo "--- sanguine-${i} ---" >&2
        tail -n 100 "$TMPDIR_WORK/n${i}.log" >&2 || true
      fi
    done
  fi
  rm -rf "$TMPDIR_WORK"
  exit "$rc"
}
trap cleanup EXIT

mkdir -p "$TMPDIR_WORK/n1" "$TMPDIR_WORK/n2" "$TMPDIR_WORK/n3"

common_env=(
  SANGUINE_ACCESS_KEY="$AK"
  SANGUINE_SECRET_KEY="$SK"
  SANGUINE_AUTH_MODE="sigv4"
  SANGUINE_STORAGE_MODE="ec"
  SANGUINE_EC_DATA_SHARDS="2"
  SANGUINE_EC_PARITY_SHARDS="1"
  SANGUINE_SNAPSHOT_THRESHOLD="32"
  SANGUINE_GC_INTERVAL_MS="300"
  SANGUINE_GC_GRACE_MS="1000"
  SANGUINE_REPAIR_INTERVAL_MS="300"
  SANGUINE_LIFECYCLE_DAY_MS="1000"
)

env "${common_env[@]}" NODE_ID="sanguine-1" PORT="$PORT1" \
  PEERS="sanguine-2@127.0.0.1:$PORT2,sanguine-3@127.0.0.1:$PORT3" \
  DATA_DIR="$TMPDIR_WORK/n1" "$SANGUINE_BIN" >"$TMPDIR_WORK/n1.log" 2>&1 &
PIDS+=($!)

env "${common_env[@]}" NODE_ID="sanguine-2" PORT="$PORT2" \
  PEERS="sanguine-1@127.0.0.1:$PORT1,sanguine-3@127.0.0.1:$PORT3" \
  DATA_DIR="$TMPDIR_WORK/n2" "$SANGUINE_BIN" >"$TMPDIR_WORK/n2.log" 2>&1 &
PIDS+=($!)

env "${common_env[@]}" NODE_ID="sanguine-3" PORT="$PORT3" \
  PEERS="sanguine-1@127.0.0.1:$PORT1,sanguine-2@127.0.0.1:$PORT2" \
  DATA_DIR="$TMPDIR_WORK/n3" "$SANGUINE_BIN" >"$TMPDIR_WORK/n3.log" 2>&1 &
PIDS+=($!)

READY=0
for _ in $(seq 1 80); do
  if curl -fsS "http://127.0.0.1:$PORT1/healthz" 2>/dev/null | grep -q '"leader_id":[1-3]'; then
    READY=1
    break
  fi
  sleep 0.15
done

if [ "$READY" != "1" ]; then
  echo "ERROR: Sanguine cluster failed to elect a leader" >&2
  exit 1
fi

SANGUINE_ENDPOINTS="http://127.0.0.1:$PORT1,http://127.0.0.1:$PORT2,http://127.0.0.1:$PORT3" \
SANGUINE_ACCESS_KEY="$AK" \
SANGUINE_SECRET_KEY="$SK" \
  python3 "$ROOT_DIR/scripts/compat/s3_conformance.py"
