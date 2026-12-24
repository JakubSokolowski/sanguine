#!/usr/bin/env bash
# Shared local 3-node Sanguine EC (2+1) cluster lifecycle helpers for CI and compat harnesses.

SANGUINE_CLUSTER_PIDS=()

sanguine_cluster_stop() {
  local pid
  for pid in "${SANGUINE_CLUSTER_PIDS[@]:-}"; do
    if [ -n "$pid" ] && kill -0 "$pid" 2>/dev/null; then
      kill -TERM "$pid" 2>/dev/null || true
    fi
  done
  for pid in "${SANGUINE_CLUSTER_PIDS[@]:-}"; do
    if [ -n "$pid" ]; then
      wait "$pid" 2>/dev/null || true
    fi
  done
  SANGUINE_CLUSTER_PIDS=()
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

# Usage: sanguine_cluster_start <bin> <workdir> <ak> <sk> <port1> <port2> <port3>
sanguine_cluster_start() {
  local bin="$1"
  local workdir="$2"
  local ak="$3"
  local sk="$4"
  local port1="$5"
  local port2="$6"
  local port3="$7"

  mkdir -p "$workdir/n1" "$workdir/n2" "$workdir/n3"

  local common_env=(
    SANGUINE_ACCESS_KEY="$ak"
    SANGUINE_SECRET_KEY="$sk"
    SANGUINE_AUTH_MODE="sigv4"
    SANGUINE_STORAGE_MODE="ec"
    SANGUINE_EC_DATA_SHARDS="2"
    SANGUINE_EC_PARITY_SHARDS="1"
    SANGUINE_SNAPSHOT_THRESHOLD="32"
    SANGUINE_GC_INTERVAL_MS="300"
    SANGUINE_GC_GRACE_MS="1000"
    SANGUINE_REPAIR_INTERVAL_MS="300"
    SANGUINE_LIFECYCLE_DAY_MS="1000"
    SANGUINE_CHUNK_SIZE="262144"
  )

  env "${common_env[@]}" NODE_ID="sanguine-1" PORT="$port1" \
    PEERS="sanguine-2@127.0.0.1:$port2,sanguine-3@127.0.0.1:$port3" \
    DATA_DIR="$workdir/n1" DATA_DIRS="$workdir/n1/d0,$workdir/n1/d1" \
    "$bin" >"$workdir/n1.log" 2>&1 &
  SANGUINE_CLUSTER_PIDS+=($!)

  env "${common_env[@]}" NODE_ID="sanguine-2" PORT="$port2" \
    PEERS="sanguine-1@127.0.0.1:$port1,sanguine-3@127.0.0.1:$port3" \
    DATA_DIR="$workdir/n2" DATA_DIRS="$workdir/n2/d0,$workdir/n2/d1" \
    "$bin" >"$workdir/n2.log" 2>&1 &
  SANGUINE_CLUSTER_PIDS+=($!)

  env "${common_env[@]}" NODE_ID="sanguine-3" PORT="$port3" \
    PEERS="sanguine-1@127.0.0.1:$port1,sanguine-2@127.0.0.1:$port2" \
    DATA_DIR="$workdir/n3" DATA_DIRS="$workdir/n3/d0,$workdir/n3/d1" \
    "$bin" >"$workdir/n3.log" 2>&1 &
  SANGUINE_CLUSTER_PIDS+=($!)
}

# Usage: sanguine_cluster_wait_ready <port1> [attempts]
sanguine_cluster_wait_ready() {
  local port1="$1"
  local attempts="${2:-80}"
  local i
  for ((i = 1; i <= attempts; i++)); do
    if curl -fsS "http://127.0.0.1:$port1/healthz" 2>/dev/null | grep -q '"leader_id":[1-3]'; then
      return 0
    fi
    sleep 0.15
  done
  return 1
}
