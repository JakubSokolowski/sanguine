#!/usr/bin/env bash
set -euo pipefail

# Lint GitHub Actions workflows with pinned, SHA-256-verified actionlint
# and validate CI shell scripts with shellcheck.

ROOT_DIR="$(cd "$(dirname "$0")/../.." && pwd)"
ACTIONLINT_VERSION="1.7.12"

verify_sha256() {
  local expected="$1"
  local file="$2"
  if command -v sha256sum >/dev/null 2>&1; then
    printf '%s  %s\n' "$expected" "$file" | sha256sum -c -
  else
    printf '%s  %s\n' "$expected" "$file" | shasum -a 256 -c -
  fi
}

os="$(uname -s)"
arch="$(uname -m)"
case "${os}:${arch}" in
  Linux:x86_64)
    target="linux_amd64"
    sha256="8aca8db96f1b94770f1b0d72b6dddcb1ebb8123cb3712530b08cc387b349a3d8"
    ;;
  Linux:aarch64|Linux:arm64)
    target="linux_arm64"
    sha256="325e971b6ba9bfa504672e29be93c24981eeb1c07576d730e9f7c8805afff0c6"
    ;;
  Darwin:arm64)
    target="darwin_arm64"
    sha256="aba9ced2dee8d27fecca3dc7feb1a7f9a52caefa1eb46f3271ea66b6e0e6953f"
    ;;
  Darwin:x86_64)
    target="darwin_amd64"
    sha256="5b44c3bc2255115c9b69e30efc0fecdf498fdb63c5d58e17084fd5f16324c644"
    ;;
  *)
    echo "ERROR: unsupported platform ${os}:${arch}" >&2
    exit 1
    ;;
esac

tmp="$(mktemp -d)"
cleanup() {
  rm -rf "$tmp"
}
trap cleanup EXIT

archive="actionlint_${ACTIONLINT_VERSION}_${target}.tar.gz"
url="https://github.com/rhysd/actionlint/releases/download/v${ACTIONLINT_VERSION}/${archive}"

curl -fsSL "$url" -o "$tmp/$archive"
verify_sha256 "$sha256" "$tmp/$archive"
tar -xzf "$tmp/$archive" -C "$tmp" actionlint

cd "$ROOT_DIR"
"$tmp/actionlint" -color

if command -v shellcheck >/dev/null 2>&1; then
  shellcheck -x -P SCRIPTDIR scripts/ci/*.sh scripts/compat/*.sh scripts/lib/*.sh
else
  echo "ERROR: shellcheck is required" >&2
  exit 1
fi
