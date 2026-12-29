#!/usr/bin/env bash
set -euo pipefail

# Install (if not cached) and configure the pinned Blood toolchain for CI.

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
BLOOD_VERSION="${BLOOD_VERSION:-$(tr -d '[:space:]' < "$ROOT_DIR/.blood-version")}"
INSTALL_DIR="${BLOOD_INSTALL_DIR:-$HOME/.local/blood}"

if [ -z "$BLOOD_VERSION" ]; then
  echo "ERROR: .blood-version is empty" >&2
  exit 1
fi

verify_sha256() {
  local expected="$1"
  local file="$2"
  if command -v sha256sum >/dev/null 2>&1; then
    printf '%s  %s\n' "$expected" "$file" | sha256sum -c -
  else
    printf '%s  %s\n' "$expected" "$file" | shasum -a 256 -c -
  fi
}

find_clang() {
  local candidate
  for candidate in clang-18 clang-19 clang-20 clang; do
    if command -v "$candidate" >/dev/null 2>&1; then
      printf '%s\n' "$candidate"
      return 0
    fi
  done
  return 1
}

os="$(uname -s)"
arch="$(uname -m)"

BLOOD_CC="$(find_clang || true)"
if [ -z "$BLOOD_CC" ]; then
  if [ "$os" = "Linux" ]; then
    sudo apt-get update
    sudo apt-get install -y --no-install-recommends --no-upgrade clang-18 lld-18
    BLOOD_CC="$(find_clang)"
  else
    echo "ERROR: clang is required on ${os}:${arch}" >&2
    exit 1
  fi
fi
"$BLOOD_CC" --version

installed_matches() {
  [ -x "$INSTALL_DIR/blood" ] \
    && [ -s "$INSTALL_DIR/std-store/sysroot.k2" ] \
    && "$INSTALL_DIR/blood" --version 2>/dev/null | grep -Fq "blood ${BLOOD_VERSION}"
}

if ! installed_matches; then
  case "${os}:${arch}" in
    Linux:x86_64)
      host="linux-x86_64"
      pinned_sha256="48d8559540831112ae35d5699db990eec5176566eee8e3ac29505fd34e62c1e6"
      ;;
    Linux:aarch64|Linux:arm64)
      host="linux-arm64"
      pinned_sha256="5dfb7513c951b806aa32caf6c2bfedefd07e509571634624f5f27062ad219870"
      ;;
    Darwin:arm64)
      host="macos-arm64"
      pinned_sha256="d057a989731a975d68da322a5cee546b72dff5a0553ae9a7df0bf3cdbe2bf028"
      ;;
    *)
      echo "ERROR: unsupported platform: ${os}:${arch}" >&2
      exit 1
      ;;
  esac

  if [ "$BLOOD_VERSION" != "0.0.26" ]; then
    echo "ERROR: update pinned Blood SHA-256 digests in scripts/ci/install_blood.sh for version ${BLOOD_VERSION}" >&2
    exit 1
  fi

  archive="blood-${BLOOD_VERSION}-${host}.tar.gz"
  base="https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}"
  tmp="$(mktemp -d)"
  cleanup() {
    rm -rf "$tmp"
  }
  trap cleanup EXIT

  curl --retry 3 --retry-all-errors -fsSL "${base}/${archive}" -o "${tmp}/${archive}"
  verify_sha256 "$pinned_sha256" "${tmp}/${archive}"

  rm -rf "$INSTALL_DIR"
  mkdir -p "$INSTALL_DIR"
  tar -xzf "${tmp}/${archive}" -C "$INSTALL_DIR"
fi

if ! installed_matches; then
  echo "ERROR: Blood installation at $INSTALL_DIR does not match expected version ${BLOOD_VERSION}" >&2
  exit 1
fi

if [ -n "${GITHUB_PATH:-}" ]; then
  printf '%s\n' "$INSTALL_DIR" >> "$GITHUB_PATH"
fi

if [ -n "${GITHUB_ENV:-}" ]; then
  {
    printf 'BLOOD_CC=%s\n' "$BLOOD_CC"
    printf 'BLOOD_TOOLCHAIN=%s\n' "$BLOOD_VERSION"
    printf 'BLOOD_TOOLCHAIN_AUTO=0\n'
  } >> "$GITHUB_ENV"
fi

"$INSTALL_DIR/blood" --version
