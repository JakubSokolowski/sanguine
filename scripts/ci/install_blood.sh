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

BLOOD_CC="$(find_clang || true)"
if [ -z "$BLOOD_CC" ]; then
  sudo apt-get update
  sudo apt-get install -y --no-install-recommends --no-upgrade clang-18
  BLOOD_CC="$(find_clang)"
fi
"$BLOOD_CC" --version

if [ ! -x "$INSTALL_DIR/blood" ] || [ ! -s "$INSTALL_DIR/std-store/sysroot.k2" ]; then
  arch="$(uname -m)"
  case "$arch" in
    x86_64) host="linux-x86_64" ;;
    aarch64|arm64) host="linux-arm64" ;;
    *)
      echo "ERROR: unsupported architecture: $arch" >&2
      exit 1
      ;;
  esac

  archive="blood-${BLOOD_VERSION}-${host}.tar.gz"
  base="https://github.com/anomalyco/blood/releases/download/v${BLOOD_VERSION}"
  tmp="$(mktemp -d)"
  cleanup() {
    rm -rf "$tmp"
  }
  trap cleanup EXIT

  curl -fsSL "${base}/${archive}" -o "${tmp}/${archive}"
  curl -fsSL "${base}/SHA256SUMS.txt" -o "${tmp}/SHA256SUMS.txt"
  (
    cd "$tmp"
    grep "  ${archive}\$" SHA256SUMS.txt > archive.sha256
    sha256sum -c archive.sha256
  )

  rm -rf "$INSTALL_DIR"
  mkdir -p "$INSTALL_DIR"
  tar -xzf "${tmp}/${archive}" -C "$INSTALL_DIR"
  test -x "$INSTALL_DIR/blood"
  test -s "$INSTALL_DIR/std-store/sysroot.k2"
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
