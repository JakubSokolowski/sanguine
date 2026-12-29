#!/usr/bin/env bash
# Shared local 3-node Sanguine cluster lifecycle helpers for CI and compat harnesses.

SANGUINE_CLUSTER_PIDS=()

sanguine_cluster_stop() {
  local pid
  for pid in "${SANGUINE_CLUSTER_PIDS[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  local deadline=$((SECONDS + 10))
  while [ "$SECONDS" -lt "$deadline" ]; do
    local any_alive=0
    for pid in "${SANGUINE_CLUSTER_PIDS[@]:-}"; do
      if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        any_alive=1
        break
      fi
    done
    if [ "$any_alive" -eq 0 ]; then
      break
    fi
    sleep 0.1
  done
  for pid in "${SANGUINE_CLUSTER_PIDS[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -KILL "$pid" 2>/dev/null || true
    fi
    if [ -n "$pid" ]; then
      wait "$pid" 2>/dev/null || true
    fi
  done
  SANGUINE_CLUSTER_PIDS=()
}

# Strict graceful SIGTERM shutdown: every tracked node must be alive before
# signaling, exit within timeout_s (default 10s), and return exit status 0.
sanguine_cluster_stop_strict() {
  local timeout_s="${1:-10}"
  local workdir="${2:-}"
  local failed=0
  local idx=0
  local pid

  if [ "${#SANGUINE_CLUSTER_PIDS[@]}" -eq 0 ]; then
    echo "ERROR: sanguine_cluster_stop_strict called with no running nodes" >&2
    return 1
  fi

  local -a before_shutdown_counts=(0 0 0)
  if [ -n "$workdir" ]; then
    local i
    for i in 1 2 3; do
      if [ -f "$workdir/n${i}.log" ]; then
        before_shutdown_counts[i - 1]="$(grep -Fc "graceful shutdown complete" "$workdir/n${i}.log" || true)"
      fi
    done
  fi

  for pid in "${SANGUINE_CLUSTER_PIDS[@]}"; do
    idx=$((idx + 1))
    if [ -z "$pid" ] || ! kill -0 "$pid" 2>/dev/null; then
      echo "ERROR: node ${idx} (pid=${pid:-none}) was not running before SIGTERM" >&2
      failed=1
    else
      kill -TERM "$pid"
    fi
  done

  local deadline=$((SECONDS + timeout_s))
  while [ "$SECONDS" -lt "$deadline" ]; do
    local any_alive=0
    for pid in "${SANGUINE_CLUSTER_PIDS[@]}"; do
      if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
        any_alive=1
        break
      fi
    done
    if [ "$any_alive" -eq 0 ]; then
      break
    fi
    sleep 0.1
  done

  idx=0
  for pid in "${SANGUINE_CLUSTER_PIDS[@]}"; do
    idx=$((idx + 1))
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      echo "ERROR: node ${idx} (pid=${pid}) did not exit within ${timeout_s}s after SIGTERM" >&2
      kill -KILL "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
      failed=1
    elif [ -n "$pid" ]; then
      local rc=0
      wait "$pid" || rc=$?
      if [ "$rc" -ne 0 ]; then
        echo "ERROR: node ${idx} (pid=${pid}) exited with status ${rc} on SIGTERM (expected 0)" >&2
        failed=1
      fi
    fi
  done

  if [ -n "$workdir" ]; then
    local i after_cnt
    for i in 1 2 3; do
      after_cnt=0
      if [ -f "$workdir/n${i}.log" ]; then
        after_cnt="$(grep -Fc "graceful shutdown complete" "$workdir/n${i}.log" || true)"
      fi
      if [ "$after_cnt" -le "${before_shutdown_counts[i - 1]}" ]; then
        echo "ERROR: node ${i} log missing new 'graceful shutdown complete' after SIGTERM (before=${before_shutdown_counts[i - 1]}, after=${after_cnt})" >&2
        failed=1
      fi
    done
  fi

  SANGUINE_CLUSTER_PIDS=()
  return "$failed"
}

sanguine_cluster_dump_logs() {
  local workdir="$1"
  local i
  for i in 1 2 3; do
    if [ -f "$workdir/n${i}.log" ]; then
      echo "--- sanguine-${i} ---" >&2
      tail -n 100 "$workdir/n${i}.log" >&2 || true
    fi
  done
}

sanguine_cluster_save_logs() {
  local workdir="$1"
  local dest="$2"
  mkdir -p "$dest"
  local i
  for i in 1 2 3; do
    if [ -f "$workdir/n${i}.log" ]; then
      cp "$workdir/n${i}.log" "$dest/sanguine-${i}.log"
    fi
  done
}

# Usage: sanguine_cluster_start_node <idx:1|2|3> <bin> <workdir> <ak> <sk> <port1> <port2> <port3>
sanguine_cluster_start_node() {
  local idx="$1"
  local bin="$2"
  local workdir="$3"
  local ak="$4"
  local sk="$5"
  local port1="$6"
  local port2="$7"
  local port3="$8"
  local storage_mode="${SANGUINE_STORAGE_MODE:-ec}"

  mkdir -p "$workdir/n${idx}"

  local common_env=(
    SANGUINE_ACCESS_KEY="$ak"
    SANGUINE_SECRET_KEY="$sk"
    SANGUINE_AUTH_MODE="sigv4"
    SANGUINE_STORAGE_MODE="$storage_mode"
    SANGUINE_EC_DATA_SHARDS="2"
    SANGUINE_EC_PARITY_SHARDS="1"
    SANGUINE_SNAPSHOT_THRESHOLD="32"
    SANGUINE_GC_INTERVAL_MS="300"
    SANGUINE_GC_GRACE_MS="1000"
    SANGUINE_REPAIR_INTERVAL_MS="300"
    SANGUINE_LIFECYCLE_DAY_MS="1000"
    SANGUINE_CHUNK_SIZE="262144"
  )

  local port peers
  case "$idx" in
    1)
      port="$port1"
      peers="sanguine-2@127.0.0.1:$port2,sanguine-3@127.0.0.1:$port3"
      ;;
    2)
      port="$port2"
      peers="sanguine-1@127.0.0.1:$port1,sanguine-3@127.0.0.1:$port3"
      ;;
    3)
      port="$port3"
      peers="sanguine-1@127.0.0.1:$port1,sanguine-2@127.0.0.1:$port2"
      ;;
    *)
      echo "ERROR: invalid node index '$idx' (expected 1, 2, or 3)" >&2
      return 1
      ;;
  esac

  env "${common_env[@]}" NODE_ID="sanguine-${idx}" PORT="$port" \
    PEERS="$peers" \
    DATA_DIR="$workdir/n${idx}" DATA_DIRS="$workdir/n${idx}/d0,$workdir/n${idx}/d1" \
    "$bin" >>"$workdir/n${idx}.log" 2>&1 &
  SANGUINE_CLUSTER_PIDS[idx - 1]=$!
}

# Usage: sanguine_cluster_start <bin> <workdir> <ak> <sk> <port1> <port2> <port3>
sanguine_cluster_start() {
  local bin="$1"
  local workdir="$2"
  local ak="$3"
  local sk="$4"
  local port1="$5"
  local port2="$6"
  local port3="$7"

  SANGUINE_CLUSTER_PIDS=()
  sanguine_cluster_start_node 1 "$bin" "$workdir" "$ak" "$sk" "$port1" "$port2" "$port3"
  sanguine_cluster_start_node 2 "$bin" "$workdir" "$ak" "$sk" "$port1" "$port2" "$port3"
  sanguine_cluster_start_node 3 "$bin" "$workdir" "$ak" "$sk" "$port1" "$port2" "$port3"
}

# Usage: sanguine_cluster_wait_ready <port1> [attempts]
sanguine_cluster_wait_ready() {
  local port1="$1"
  local attempts="${2:-80}"
  local i
  for ((i = 1; i <= attempts; i++)); do
    if curl --connect-timeout 1 --max-time 2 -fsS "http://127.0.0.1:$port1/healthz" 2>/dev/null | grep -q '"leader_id":[1-3]'; then
      return 0
    fi
    sleep 0.15
  done
  return 1
}

# Verify all 3 nodes are alive, respond 200 on /healthz, and agree on one leader.
# Usage: sanguine_cluster_wait_all_ready <port1> <port2> <port3> [attempts]
sanguine_cluster_wait_all_ready() {
  local port1="$1"
  local port2="$2"
  local port3="$3"
  local attempts="${4:-80}"
  local i
  for ((i = 1; i <= attempts; i++)); do
    local pid all_alive=1
    for pid in "${SANGUINE_CLUSTER_PIDS[@]:-}"; do
      if [ -z "$pid" ] || ! kill -0 "$pid" 2>/dev/null; then
        all_alive=0
        break
      fi
    done
    if [ "$all_alive" -eq 0 ]; then
      echo "ERROR: a Sanguine node exited unexpectedly while waiting for readiness" >&2
      return 1
    fi

    local h1 h2 h3
    h1="$(curl --connect-timeout 1 --max-time 2 -fsS "http://127.0.0.1:$port1/healthz" 2>/dev/null || true)"
    h2="$(curl --connect-timeout 1 --max-time 2 -fsS "http://127.0.0.1:$port2/healthz" 2>/dev/null || true)"
    h3="$(curl --connect-timeout 1 --max-time 2 -fsS "http://127.0.0.1:$port3/healthz" 2>/dev/null || true)"
    if [ -n "$h1" ] && [ -n "$h2" ] && [ -n "$h3" ]; then
      if python3 - "$h1" "$h2" "$h3" <<'PY'
import json, sys
docs = [json.loads(arg) for arg in sys.argv[1:]]
leaders = {d.get("leader_id") for d in docs}
roles = [(d.get("role") or "").lower() for d in docs]
ok = (
    all(d.get("status") == "ok" for d in docs)
    and len(leaders) == 1
    and next(iter(leaders)) in (1, 2, 3)
    and roles.count("leader") == 1
)
sys.exit(0 if ok else 1)
PY
      then
        return 0
      fi
    fi
    sleep 0.15
  done
  return 1
}
