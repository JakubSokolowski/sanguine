#!/usr/bin/env bash
set -euo pipefail

# Reproducible Third-Party Ecosystem Conformance Runner for Sanguine:
#   - Core wire conformance (scripts/compat/s3_conformance.py)
#   - boto3 SDK conformance (scripts/compat/ecosystem_boto3_suite.py)
#   - Upstream Ceph s3-tests (pytest filtered to Sanguine's implemented S3 surface)
#   - MinIO mint compatibility suite (via docker minio/mint if available)
#   - Real-world workload smoke tests: restic, duckdb (Parquet over S3), litestream (SQLite WAL)
#
# Usage:
#   ./scripts/compat/run_ecosystem_compat.sh [--suite all|conformance|boto3|ceph-s3-tests|mint|restic|duckdb|litestream]
#
# Environment variables:
#   SANGUINE_ENDPOINT   Use an already-running cluster instead of spawning a local 3-node EC cluster.
#   SANGUINE_BIN        Path to built sanguine binary (default: /tmp/sanguine).
#   CEPH_S3_TESTS_DIR   Path to local checkout of ceph/s3-tests (optional).
#   STRICT_ECOSYSTEM    Set to 1 to fail when a selected third-party tool is missing instead of skipping.

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
SANGUINE_BIN="${SANGUINE_BIN:-/tmp/sanguine}"
AK="${SANGUINE_ACCESS_KEY:-sanguine-dev}"
SK="${SANGUINE_SECRET_KEY:-sanguine-dev-secret}"
STRICT_ECOSYSTEM="${STRICT_ECOSYSTEM:-0}"
MINT_IMAGE="${MINT_IMAGE:-minio/mint@sha256:f80ec8f981a5b54d98c1bbbbe7a191e5a2c696c5f45f4d18f712c418cec6e61d}"
SUITE="all"
RUN_ID="$(date +%s)-$$"

while [[ $# -gt 0 ]]; do
  case "$1" in
    --suite)
      SUITE="${2:-all}"
      shift 2
      ;;
    *)
      echo "Unknown argument: $1" >&2
      exit 2
      ;;
  esac
done

case "$SUITE" in
  all|conformance|boto3|ceph-s3-tests|mint|restic|duckdb|litestream) ;;
  *)
    echo "ERROR: unknown --suite '${SUITE}' (expected: all|conformance|boto3|ceph-s3-tests|mint|restic|duckdb|litestream)" >&2
    exit 2
    ;;
esac

# shellcheck source=../lib/cluster_3node.sh
source "$ROOT_DIR/scripts/lib/cluster_3node.sh"

TMPDIR_WORK="$(mktemp -d /tmp/sanguine-ecosystem.XXXXXX)"

cleanup() {
  local rc=$?
  sanguine_cluster_stop
  if [[ "$rc" -ne 0 && -d "$TMPDIR_WORK" ]]; then
    echo "=== Ecosystem conformance failed (exit $rc); node logs ===" >&2
    sanguine_cluster_dump_logs "$TMPDIR_WORK"
  fi
  rm -rf "$TMPDIR_WORK"
  exit "$rc"
}
trap cleanup EXIT

if [[ -z "${SANGUINE_ENDPOINT:-}" ]]; then
  if [[ ! -x "$SANGUINE_BIN" ]]; then
    echo "==> Building sanguine server binary -> $SANGUINE_BIN"
    (cd "$ROOT_DIR" && BLOOD_CPU=generic blood build sanguine.server.main -o "$SANGUINE_BIN")
  fi
  PORT1="${SANGUINE_COMPAT_PORT1:-19201}"
  PORT2="${SANGUINE_COMPAT_PORT2:-19202}"
  PORT3="${SANGUINE_COMPAT_PORT3:-19203}"
  echo "==> Starting local 3-node Sanguine EC (2+1) cluster on ports $PORT1, $PORT2, $PORT3..."
  sanguine_cluster_start "$SANGUINE_BIN" "$TMPDIR_WORK" "$AK" "$SK" "$PORT1" "$PORT2" "$PORT3"
  SANGUINE_ENDPOINT="http://127.0.0.1:$PORT1"
  SANGUINE_ENDPOINTS="http://127.0.0.1:$PORT1,http://127.0.0.1:$PORT2,http://127.0.0.1:$PORT3"
  if ! sanguine_cluster_wait_all_ready "$PORT1" "$PORT2" "$PORT3" 80; then
    echo "ERROR: Sanguine cluster failed to reach healthy 3-node quorum" >&2
    exit 1
  fi
else
  SANGUINE_ENDPOINTS="${SANGUINE_ENDPOINTS:-$SANGUINE_ENDPOINT}"
fi

EP_HOSTPORT="${SANGUINE_ENDPOINT#http://}"
EP_HOSTPORT="${EP_HOSTPORT#https://}"
EP_HOST="${EP_HOSTPORT%%:*}"
EP_PORT="${EP_HOSTPORT##*:}"
if [[ "$EP_PORT" == "$EP_HOST" ]]; then
  EP_PORT="80"
fi

declare -a MATRIX_ROWS=()
FAILED_COUNT=0

record_result() {
  local name="$1"
  local status="$2"
  local detail="$3"
  MATRIX_ROWS+=("$(printf '%-18s | %-6s | %s' "$name" "$status" "$detail")")
  if [[ "$status" == "FAIL" ]]; then
    FAILED_COUNT=$((FAILED_COUNT + 1))
  elif [[ "$status" == "SKIP" && "$STRICT_ECOSYSTEM" == "1" ]]; then
    FAILED_COUNT=$((FAILED_COUNT + 1))
  fi
}

should_run() {
  local target="$1"
  [[ "$SUITE" == "all" || "$SUITE" == "$target" ]]
}

# 1. Core Python wire conformance suite (stdlib only, always runs)
if should_run "conformance"; then
  echo "==> [ecosystem:conformance] Running scripts/compat/s3_conformance.py..."
  if SANGUINE_ENDPOINTS="$SANGUINE_ENDPOINTS" SANGUINE_ACCESS_KEY="$AK" SANGUINE_SECRET_KEY="$SK" \
      python3 "$ROOT_DIR/scripts/compat/s3_conformance.py"; then
    record_result "s3_conformance" "PASS" "All 9 S3 wire/XML/WORM/Notification/Streaming sections"
  else
    record_result "s3_conformance" "FAIL" "s3_conformance.py exited non-zero"
  fi
fi

# 2. boto3 SDK conformance suite
if should_run "boto3"; then
  if python3 -c "import boto3" >/dev/null 2>&1; then
    echo "==> [ecosystem:boto3] Running scripts/compat/ecosystem_boto3_suite.py..."
    if SANGUINE_ENDPOINT="$SANGUINE_ENDPOINT" SANGUINE_ACCESS_KEY="$AK" SANGUINE_SECRET_KEY="$SK" \
        python3 "$ROOT_DIR/scripts/compat/ecosystem_boto3_suite.py"; then
      record_result "boto3" "PASS" "SDK CRUD, MPU, Checksums, Policy, Object Lock, Notifications"
    else
      record_result "boto3" "FAIL" "ecosystem_boto3_suite.py exited non-zero"
    fi
  else
    record_result "boto3" "SKIP" "python3 boto3 not installed"
  fi
fi

# 3. Upstream Ceph s3-tests (pytest filtered to implemented S3 API surface)
if should_run "ceph-s3-tests"; then
  S3_TESTS_DIR="${CEPH_S3_TESTS_DIR:-}"
  if [[ -n "$S3_TESTS_DIR" && -d "$S3_TESTS_DIR/s3tests_boto3" ]] && command -v pytest >/dev/null 2>&1; then
    echo "==> [ecosystem:ceph-s3-tests] Running filtered Ceph s3-tests..."
    cat > "$TMPDIR_WORK/s3tests.conf" <<EOF
[DEFAULT]
host = $EP_HOST
port = $EP_PORT
is_secure = False

[fixtures]
bucket prefix = sanguine-ceph-{random}-

[s3 main]
display_name = sanguine
user_id = sanguine
email = sanguine@example.com
access_key = $AK
secret_key = $SK
api_name = default

[s3 alt]
display_name = sanguine-alt
user_id = sanguine-alt
email = alt@example.com
access_key = $AK
secret_key = $SK
EOF
    CEPH_FILTER="test_bucket_list_empty or test_bucket_create_delete or test_object_write_read_update_read_delete or test_multipart_upload_empty or test_versioning_bucket_create_suspend or test_bucket_policy or test_object_lock"
    if S3TEST_CONF="$TMPDIR_WORK/s3tests.conf" pytest -q "$S3_TESTS_DIR/s3tests_boto3/functional" -k "$CEPH_FILTER"; then
      record_result "ceph-s3-tests" "PASS" "Filtered upstream Ceph s3-tests passed"
    else
      record_result "ceph-s3-tests" "FAIL" "Filtered Ceph s3-tests failed"
    fi
  else
    record_result "ceph-s3-tests" "SKIP" "Set CEPH_S3_TESTS_DIR and install pytest to run"
  fi
fi

# 4. MinIO mint compatibility checks
if should_run "mint"; then
  if command -v docker >/dev/null 2>&1 && docker info >/dev/null 2>&1; then
    echo "==> [ecosystem:mint] Running MinIO mint (aws-sdk-go / minio-go / awscli)..."
    MINT_NET_FLAGS=()
    if [[ "$(uname -s)" == "Linux" ]]; then
      MINT_EP="$EP_HOSTPORT"
      MINT_NET_FLAGS+=(--network host)
    else
      MINT_EP="${EP_HOSTPORT/127.0.0.1/host.docker.internal}"
      MINT_EP="${MINT_EP/localhost/host.docker.internal}"
    fi
    if docker run --rm "${MINT_NET_FLAGS[@]}" \
      -e "SERVER_ENDPOINT=$MINT_EP" \
      -e "ACCESS_KEY=$AK" \
      -e "SECRET_KEY=$SK" \
      -e "ENABLE_HTTPS=0" \
      "$MINT_IMAGE" aws-sdk-go; then
      record_result "minio-mint" "PASS" "MinIO mint aws-sdk-go suite passed"
    else
      record_result "minio-mint" "FAIL" "MinIO mint exited non-zero"
    fi
  else
    record_result "minio-mint" "SKIP" "docker daemon unavailable"
  fi
fi

# 5. restic encrypted backup / check / restore smoke test
if should_run "restic"; then
  if command -v restic >/dev/null 2>&1; then
    echo "==> [ecosystem:restic] Running encrypted backup/check/restore..."
    RESTIC_BKT="restic-compat-${RUN_ID}"
    mkdir -p "$TMPDIR_WORK/restic-src/nested" "$TMPDIR_WORK/restic-restore"
    printf "restic-file-alpha-%s\n" "$RUN_ID" > "$TMPDIR_WORK/restic-src/alpha.txt"
    dd if=/dev/urandom of="$TMPDIR_WORK/restic-src/blob.bin" bs=65536 count=16 2>/dev/null
    printf "nested-data\n" > "$TMPDIR_WORK/restic-src/nested/leaf.txt"
    if (
      export AWS_ACCESS_KEY_ID="$AK"
      export AWS_SECRET_ACCESS_KEY="$SK"
      export RESTIC_PASSWORD="sanguine-compat-password"
      export RESTIC_REPOSITORY="s3:${SANGUINE_ENDPOINT}/${RESTIC_BKT}"
      restic init \
        && restic backup "$TMPDIR_WORK/restic-src" \
        && restic check --read-data \
        && restic restore latest --target "$TMPDIR_WORK/restic-restore" \
        && diff -r "$TMPDIR_WORK/restic-src" "$TMPDIR_WORK/restic-restore/$TMPDIR_WORK/restic-src"
    ); then
      record_result "restic" "PASS" "Encrypted init + backup + check --read-data + restore diff"
    else
      record_result "restic" "FAIL" "restic workflow failed"
    fi
  else
    record_result "restic" "SKIP" "restic binary not installed"
  fi
fi

# 6. DuckDB Parquet-over-S3 read/write query test
if should_run "duckdb"; then
  if command -v duckdb >/dev/null 2>&1; then
    echo "==> [ecosystem:duckdb] Running DuckDB Parquet write/read over S3..."
    DUCK_BKT="duckdb-compat-${RUN_ID}"
    python3 - "$SANGUINE_ENDPOINT" "$DUCK_BKT" "$AK" "$SK" <<'PY'
import sys
sys.path.insert(0, "scripts/compat")
from s3_conformance import S3Client
c = S3Client(sys.argv[1], sys.argv[3], sys.argv[4])
st, _, _ = c.request("PUT", f"/{sys.argv[2]}")
assert st in (200, 409), f"create bucket failed: {st}"
PY
    DUCK_SQL="
INSTALL httpfs; LOAD httpfs;
SET s3_endpoint='${EP_HOSTPORT}';
SET s3_access_key_id='${AK}';
SET s3_secret_access_key='${SK}';
SET s3_region='us-east-1';
SET s3_use_ssl=false;
SET s3_url_style='path';
COPY (SELECT i AS id, 'row-' || i::VARCHAR AS label, i * 10 AS val FROM range(1, 1001) t(i))
  TO 's3://${DUCK_BKT}/analytics/metrics.parquet' (FORMAT PARQUET);
SELECT COUNT(*), SUM(val) FROM read_parquet('s3://${DUCK_BKT}/analytics/metrics.parquet');
"
    if DUCK_OUT="$(duckdb -csv -noheader -c "$DUCK_SQL" 2>&1)" && echo "$DUCK_OUT" | grep -qx "1000,5005000"; then
      record_result "duckdb" "PASS" "Parquet COPY + read_parquet over S3 (1000 rows, sum=5005000)"
    else
      echo "DuckDB output: $DUCK_OUT" >&2
      record_result "duckdb" "FAIL" "DuckDB Parquet-over-S3 query failed"
    fi
  else
    record_result "duckdb" "SKIP" "duckdb binary not installed"
  fi
fi

# 7. Litestream SQLite WAL replication & restore smoke test
if should_run "litestream"; then
  if command -v litestream >/dev/null 2>&1 && command -v sqlite3 >/dev/null 2>&1; then
    echo "==> [ecosystem:litestream] Running SQLite WAL replication & restore..."
    LS_BKT="litestream-compat-${RUN_ID}"
    python3 - "$SANGUINE_ENDPOINT" "$LS_BKT" "$AK" "$SK" <<'PY'
import sys
sys.path.insert(0, "scripts/compat")
from s3_conformance import S3Client
c = S3Client(sys.argv[1], sys.argv[3], sys.argv[4])
st, _, _ = c.request("PUT", f"/{sys.argv[2]}")
assert st in (200, 409), f"create bucket failed: {st}"
PY
    sqlite3 "$TMPDIR_WORK/app.db" "PRAGMA journal_mode=WAL; CREATE TABLE kv(k TEXT PRIMARY KEY, v TEXT); INSERT INTO kv VALUES ('hello','sanguine');"
    cat > "$TMPDIR_WORK/litestream.yml" <<EOF
dbs:
  - path: $TMPDIR_WORK/app.db
    replicas:
      - type: s3
        bucket: $LS_BKT
        path: app-db
        endpoint: $SANGUINE_ENDPOINT
        region: us-east-1
        access-key-id: $AK
        secret-access-key: $SK
        force-path-style: true
        sync-interval: 200ms
EOF
    if (
      LS_PID=""
      trap 'if [[ -n "${LS_PID:-}" ]]; then kill -TERM "$LS_PID" 2>/dev/null || true; wait "$LS_PID" 2>/dev/null || true; fi' EXIT
      litestream replicate -config "$TMPDIR_WORK/litestream.yml" >"$TMPDIR_WORK/litestream.log" 2>&1 &
      LS_PID=$!
      sleep 2 \
        && sqlite3 "$TMPDIR_WORK/app.db" "INSERT INTO kv VALUES ('after','wal-sync');" \
        && sleep 2 \
        && { kill -TERM "$LS_PID" 2>/dev/null || true; wait "$LS_PID" 2>/dev/null || true; LS_PID=""; } \
        && litestream restore -config "$TMPDIR_WORK/litestream.yml" -o "$TMPDIR_WORK/restored.db" "$TMPDIR_WORK/app.db" \
        && RESTORED_CNT="$(sqlite3 "$TMPDIR_WORK/restored.db" "SELECT COUNT(*) FROM kv;")" \
        && test "$RESTORED_CNT" -eq 2
    ); then
      record_result "litestream" "PASS" "SQLite WAL replication + restore verified (2/2 rows)"
    else
      record_result "litestream" "FAIL" "litestream WAL replicate/restore failed"
    fi
  else
    record_result "litestream" "SKIP" "litestream or sqlite3 binary not installed"
  fi
fi

echo ""
echo "================ Sanguine Ecosystem Conformance Matrix ================"
printf '%-18s | %-6s | %s\n' "Suite" "Status" "Details"
printf '%s\n' "-------------------+--------+------------------------------------------"
for row in "${MATRIX_ROWS[@]}"; do
  printf '%s\n' "$row"
done
echo "======================================================================="

if [[ "$FAILED_COUNT" -ne 0 ]]; then
  exit 1
fi
