#!/usr/bin/env bash
set -euo pipefail

# Fast CI E2E smoke test: spawn a local 3-node Sanguine cluster using the built
# binary, run the stdlib-only Python S3 conformance suite across all 3 nodes,
# then verify follower SIGKILL failover + recovery and strict graceful SIGTERM
# drain + full-cluster restart persistence.

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
SANGUINE_BIN="${SANGUINE_BIN:-$ROOT_DIR/sanguine}"
AK="${SANGUINE_ACCESS_KEY:-sanguine-dev}"
SK="${SANGUINE_SECRET_KEY:-sanguine-dev-secret}"
PORT1="${SANGUINE_SMOKE_PORT1:-19101}"
PORT2="${SANGUINE_SMOKE_PORT2:-19102}"
PORT3="${SANGUINE_SMOKE_PORT3:-19103}"
LOG_DIR="${SANGUINE_SMOKE_LOG_DIR:-}"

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
    if [ -n "$LOG_DIR" ]; then
      sanguine_cluster_save_logs "$TMPDIR_WORK" "$LOG_DIR"
    fi
  fi
  rm -rf "$TMPDIR_WORK"
  exit "$rc"
}
trap cleanup EXIT

ENDPOINTS="http://127.0.0.1:$PORT1,http://127.0.0.1:$PORT2,http://127.0.0.1:$PORT3"

sanguine_cluster_start "$SANGUINE_BIN" "$TMPDIR_WORK" "$AK" "$SK" "$PORT1" "$PORT2" "$PORT3"

if ! sanguine_cluster_wait_all_ready "$PORT1" "$PORT2" "$PORT3" 80; then
  echo "ERROR: Sanguine cluster failed to reach healthy 3-node quorum" >&2
  exit 1
fi

SANGUINE_ENDPOINTS="$ENDPOINTS" \
SANGUINE_ACCESS_KEY="$AK" \
SANGUINE_SECRET_KEY="$SK" \
SANGUINE_EXPECT_DRIVES="2" \
  python3 "$ROOT_DIR/scripts/compat/s3_conformance.py"

echo "==> Verifying follower SIGKILL degraded read/write, restart recovery, and strict SIGTERM drain..."
SENTINEL_BKT="smoke-lifecycle-verify"

# Seed sentinel object and discover a follower index (1..3) to kill.
FOLLOWER_IDX="$(
  python3 - "$ROOT_DIR/scripts/compat" "$ENDPOINTS" "$AK" "$SK" "$SENTINEL_BKT" <<'PY'
import json, sys
sys.path.insert(0, sys.argv[1])
from s3_conformance import S3Client

eps = sys.argv[2].split(",")
ak, sk, bkt = sys.argv[3], sys.argv[4], sys.argv[5]
clients = [S3Client(ep, ak, sk) for ep in eps]

follower_idx = None
for idx, cli in enumerate(clients, start=1):
    st, _, body = cli.request("GET", "/healthz", sign=False)
    assert st == 200, f"node {idx} healthz failed: {st}"
    info = json.loads(body.decode("utf-8"))
    if (info.get("role") or "").lower() != "leader" and follower_idx is None:
        follower_idx = idx
assert follower_idx is not None, "no follower found in 3-node cluster"

payload = b"smoke-sentinel-payload-" * 2048
assert clients[0].request("PUT", f"/{bkt}")[0] == 200, "create sentinel bucket failed"
assert clients[0].request("PUT", f"/{bkt}/sentinel.bin", body=payload)[0] == 200, "put sentinel failed"
for idx, cli in enumerate(clients, start=1):
    st, _, got = cli.request("GET", f"/{bkt}/sentinel.bin")
    assert st == 200 and got == payload, f"node {idx} sentinel readback failed (status={st})"
print(follower_idx)
PY
)"

FOLLOWER_PID="${SANGUINE_CLUSTER_PIDS[FOLLOWER_IDX - 1]}"
kill -KILL "$FOLLOWER_PID"
wait "$FOLLOWER_PID" 2>/dev/null || true

# Verify degraded read + new write succeed across the surviving 2 nodes.
python3 - "$ROOT_DIR/scripts/compat" "$ENDPOINTS" "$AK" "$SK" "$SENTINEL_BKT" "$FOLLOWER_IDX" <<'PY'
import sys, time
sys.path.insert(0, sys.argv[1])
from s3_conformance import S3Client

eps = sys.argv[2].split(",")
ak, sk, bkt = sys.argv[3], sys.argv[4], sys.argv[5]
dead_idx = int(sys.argv[6])
survivors = [S3Client(ep, ak, sk) for i, ep in enumerate(eps, start=1) if i != dead_idx]

sentinel = b"smoke-sentinel-payload-" * 2048
degraded = b"smoke-degraded-write-" * 1024

def retry_503(fn, desc: str):
    deadline = time.monotonic() + 8.0
    last = None
    while time.monotonic() < deadline:
        st, hdrs, body = fn()
        last = (st, hdrs, body)
        if st != 503:
            return st, hdrs, body
        time.sleep(0.2)
    raise AssertionError(f"{desc} stayed 503 after retries: {last[0] if last else None}")

for cli in survivors:
    st, _, got = retry_503(lambda c=cli: c.request("GET", f"/{bkt}/sentinel.bin"), f"degraded GET on {cli.host_port}")
    assert st == 200 and got == sentinel, f"degraded sentinel read failed on {cli.host_port}: {st}"

st, _, body = retry_503(lambda: survivors[0].request("PUT", f"/{bkt}/degraded.bin", body=degraded), "degraded PUT")
assert st == 200, f"degraded PUT failed: {(st, body[:200])}"

st, _, got = retry_503(lambda: survivors[1].request("GET", f"/{bkt}/degraded.bin"), f"degraded GET on {survivors[1].host_port}")
assert st == 200 and got == degraded, f"degraded GET failed on {survivors[1].host_port}: {st}"
PY

# Restart killed follower on its existing data dir and verify it rejoins & serves both objects.
sanguine_cluster_start_node "$FOLLOWER_IDX" "$SANGUINE_BIN" "$TMPDIR_WORK" "$AK" "$SK" "$PORT1" "$PORT2" "$PORT3"
if ! sanguine_cluster_wait_all_ready "$PORT1" "$PORT2" "$PORT3" 80; then
  echo "ERROR: restarted follower ${FOLLOWER_IDX} failed to rejoin cluster" >&2
  exit 1
fi

python3 - "$ROOT_DIR/scripts/compat" "$ENDPOINTS" "$AK" "$SK" "$SENTINEL_BKT" "$FOLLOWER_IDX" <<'PY'
import sys, time
sys.path.insert(0, sys.argv[1])
from s3_conformance import S3Client

eps = sys.argv[2].split(",")
ak, sk, bkt = sys.argv[3], sys.argv[4], sys.argv[5]
rejoined = S3Client(eps[int(sys.argv[6]) - 1], ak, sk)

for key, want in [
    ("sentinel.bin", b"smoke-sentinel-payload-" * 2048),
    ("degraded.bin", b"smoke-degraded-write-" * 1024),
]:
    deadline = time.monotonic() + 8.0
    st, got = 503, b""
    while time.monotonic() < deadline:
        st, _, got = rejoined.request("GET", f"/{bkt}/{key}")
        if st != 503:
            break
        time.sleep(0.2)
    assert st == 200 and got == want, f"rejoined follower readback failed for {key}: status={st}"
PY

# Assert strict graceful SIGTERM shutdown (all 3 nodes exit 0 within 10s + log clean drain).
sanguine_cluster_stop_strict 10 "$TMPDIR_WORK"

# Restart all 3 nodes from the same data dirs and confirm durable recovery.
sanguine_cluster_start "$SANGUINE_BIN" "$TMPDIR_WORK" "$AK" "$SK" "$PORT1" "$PORT2" "$PORT3"
if ! sanguine_cluster_wait_all_ready "$PORT1" "$PORT2" "$PORT3" 80; then
  echo "ERROR: cluster failed to recover after graceful SIGTERM restart" >&2
  exit 1
fi

python3 - "$ROOT_DIR/scripts/compat" "$ENDPOINTS" "$AK" "$SK" "$SENTINEL_BKT" <<'PY'
import sys, time
sys.path.insert(0, sys.argv[1])
from s3_conformance import S3Client

eps = sys.argv[2].split(",")
ak, sk, bkt = sys.argv[3], sys.argv[4], sys.argv[5]
clients = [S3Client(ep, ak, sk) for ep in eps]
for idx, cli in enumerate(clients, start=1):
    for key, want in [
        ("sentinel.bin", b"smoke-sentinel-payload-" * 2048),
        ("degraded.bin", b"smoke-degraded-write-" * 1024),
    ]:
        deadline = time.monotonic() + 8.0
        st, got = 503, b""
        while time.monotonic() < deadline:
            st, _, got = cli.request("GET", f"/{bkt}/{key}")
            if st != 503:
                break
            time.sleep(0.2)
        assert st == 200 and got == want, f"post-restart node {idx} readback failed for {key}: status={st}"
PY

sanguine_cluster_stop_strict 10 "$TMPDIR_WORK"
echo "PASS: E2E smoke, follower failover, and strict SIGTERM restart verified"
