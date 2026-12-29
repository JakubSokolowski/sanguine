#!/usr/bin/env bash
set -euo pipefail

# Single source of truth for Blood CI test sharding and shard-union verification.
# Usage: ./scripts/ci/blood_shards.sh <unit|sim|chaos-main|chaos-sweep|verify-union> [extra blood test args...]

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
cd "$ROOT_DIR"

mode="${1:-}"
if [[ -z "$mode" ]]; then
  echo "Usage: $0 <unit|sim|chaos-main|chaos-sweep|verify-union> [args...]" >&2
  exit 2
fi
shift

parse_unit_pkgs() {
  local -a pkgs=()
  local pkg
  while IFS= read -r pkg; do
    pkgs+=("$pkg")
  done < <(sed -n '/members:[[:space:]]*\[/,/\]/p' workspace.blood | sed -nE 's/^[[:space:]]*"([^"]+)".*/\1/p' | grep -vxF 'apps/sim')
  if [[ "${#pkgs[@]}" -eq 0 ]]; then
    echo "ERROR: failed to parse workspace members from workspace.blood" >&2
    exit 1
  fi
  printf '%s\n' "${pkgs[@]}"
}

run_shard() {
  local shard="$1"
  shift
  case "$shard" in
    unit)
      local -a unit_pkgs=()
      local p
      while IFS= read -r p; do
        unit_pkgs+=("$p")
      done < <(parse_unit_pkgs)
      blood test "${unit_pkgs[@]}" "$@"
      ;;
    sim)
      blood test apps/sim --skip-tag chaos "$@"
      ;;
    chaos-main)
      blood test apps/sim --tag chaos --skip-tag chaos-sweep "$@"
      ;;
    chaos-sweep)
      blood test apps/sim --tag chaos-sweep "$@"
      ;;
    chaos-only-sweep)
      blood test apps/sim --tag chaos --tag chaos-sweep "$@"
      ;;
    *)
      echo "ERROR: unknown shard '${shard}'" >&2
      exit 2
      ;;
  esac
}

case "$mode" in
  unit|sim|chaos-main|chaos-sweep)
    run_shard "$mode" "$@"
    ;;
  verify-union)
    total_all="$(blood test --list | grep -c '(depth ')"
    total_unit="$(run_shard unit --list | grep -c '(depth ')"
    total_sim="$(run_shard sim --list | grep -c '(depth ')"
    total_chaos_main="$(run_shard chaos-main --list | grep -c '(depth ')"
    total_chaos_sweep="$(run_shard chaos-only-sweep --list | grep -c '(depth ')"
    covered=$((total_unit + total_sim + total_chaos_main + total_chaos_sweep))
    echo "test inventory: all=${total_all} unit=${total_unit} sim=${total_sim} chaos_main=${total_chaos_main} chaos_sweep=${total_chaos_sweep} covered=${covered}"
    if [[ "$total_all" -eq 0 || "$covered" -ne "$total_all" ]]; then
      echo "ERROR: shard union (${covered}) does not match workspace test count (${total_all})" >&2
      exit 1
    fi
    ;;
  *)
    echo "ERROR: unknown mode '${mode}'" >&2
    exit 2
    ;;
esac
