#!/bin/sh
# Banbot installer for macOS and Linux.
#
#   curl -fsSL https://raw.githubusercontent.com/banbox/banbot/main/scripts/install/install.sh | sh
#   sh install.sh --dry-run          # show what would happen, change nothing
#
# Options:
#   --version vX.Y.Z   release tag to install (default: latest release)
#   --dir DIR          install directory (default: $HOME/.local/bin)
#   --sudo             allow `sudo` when DIR is not writable (never used otherwise)
#   --dry-run          print the plan and exit without downloading or writing
#   -h, --help         show this help
#
# Release asset convention this script expects (publish these with each release):
#   banbot_<tag>_<os>_<arch>.tar.gz   os: linux|darwin   arch: amd64|arm64
#   containing an executable named `bot` (or `banbot`)
#   checksums.txt                     `sha256sum` format, one line per asset
# The strategy-specific binary you compile yourself is unaffected; this generic
# binary is enough for `bot mcp connect`, `bot mcp doctor` and `bot mcp skills`.
set -eu

REPO="${BANBOT_REPO:-banbox/banbot}"
VERSION=""
DIR="${HOME}/.local/bin"
USE_SUDO=0
DRY_RUN=0

say() { printf '%s\n' "$*"; }
die() { printf 'install: %s\n' "$*" >&2; exit 1; }

while [ $# -gt 0 ]; do
  case "$1" in
    --version) [ $# -ge 2 ] || die "--version needs a value"; VERSION="$2"; shift 2 ;;
    --dir) [ $# -ge 2 ] || die "--dir needs a value"; DIR="$2"; shift 2 ;;
    --sudo) USE_SUDO=1; shift ;;
    --dry-run) DRY_RUN=1; shift ;;
    -h|--help) sed -n '2,22p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) die "unknown option: $1 (try --help)" ;;
  esac
done

case "$(uname -s)" in
  Linux) OS=linux ;;
  Darwin) OS=darwin ;;
  *) die "unsupported OS $(uname -s); on Windows use install.ps1" ;;
esac
case "$(uname -m)" in
  x86_64|amd64) ARCH=amd64 ;;
  arm64|aarch64) ARCH=arm64 ;;
  *) die "unsupported CPU $(uname -m)" ;;
esac

fetch() { # fetch URL [OUTPUT]
  if command -v curl >/dev/null 2>&1; then
    if [ $# -ge 2 ]; then curl -fsSL "$1" -o "$2"; else curl -fsSL "$1"; fi
  elif command -v wget >/dev/null 2>&1; then
    if [ $# -ge 2 ]; then wget -q "$1" -O "$2"; else wget -qO- "$1"; fi
  else
    die "curl or wget is required"
  fi
}

if [ -z "$VERSION" ]; then
  if [ "$DRY_RUN" = 1 ]; then
    VERSION="<latest release tag>"
  else
    VERSION="$(fetch "https://api.github.com/repos/${REPO}/releases/latest" | sed -n 's/.*"tag_name": *"\([^"]*\)".*/\1/p' | head -n1)"
    [ -n "$VERSION" ] || die "cannot determine the latest release of ${REPO}; pass --version"
  fi
fi

ASSET="banbot_${VERSION}_${OS}_${ARCH}.tar.gz"
BASE="https://github.com/${REPO}/releases/download/${VERSION}"

say "Platform:   ${OS}/${ARCH}"
say "Release:    ${VERSION}"
say "Download:   ${BASE}/${ASSET}"
say "Checksums:  ${BASE}/checksums.txt"
say "Install to: ${DIR}/bot"
if [ "$DRY_RUN" = 1 ]; then
  say "Dry run: nothing was downloaded or written."
  exit 0
fi

TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT INT TERM

fetch "${BASE}/${ASSET}" "${TMP}/${ASSET}" || die "download failed (HTTP 404 means ${VERSION} has no generic binary ${ASSET}). Try an older release with --version vX.Y.Z (see https://github.com/${REPO}/releases), or build from source: go install github.com/${REPO}@${VERSION} (binary is named banbot; copy it to ${DIR}/bot)"

if fetch "${BASE}/checksums.txt" "${TMP}/checksums.txt" 2>/dev/null; then
  WANT="$(grep " ${ASSET}\$" "${TMP}/checksums.txt" | awk '{print $1}' | head -n1)"
  [ -n "$WANT" ] || die "checksums.txt has no entry for ${ASSET}"
  if command -v sha256sum >/dev/null 2>&1; then
    GOT="$(sha256sum "${TMP}/${ASSET}" | awk '{print $1}')"
  else
    GOT="$(shasum -a 256 "${TMP}/${ASSET}" | awk '{print $1}')"
  fi
  [ "$WANT" = "$GOT" ] || die "checksum mismatch for ${ASSET}; refusing to install"
  say "Checksum OK"
else
  die "checksums.txt is not published for ${VERSION}; refusing to install an unverified binary"
fi

tar -xzf "${TMP}/${ASSET}" -C "$TMP"
BIN=""
for name in bot banbot; do
  [ -f "${TMP}/${name}" ] && BIN="${TMP}/${name}" && break
done
[ -n "$BIN" ] || die "the archive does not contain an executable named bot or banbot"
chmod 0755 "$BIN"

SUDO=""
if ! mkdir -p "$DIR" 2>/dev/null || [ ! -w "$DIR" ]; then
  [ "$USE_SUDO" = 1 ] || die "${DIR} is not writable; choose --dir or re-run with --sudo to allow sudo"
  SUDO="sudo"
fi
$SUDO mkdir -p "$DIR"
$SUDO install -m 0755 "$BIN" "${DIR}/bot"

say "Installed ${DIR}/bot"
case ":${PATH}:" in
  *":${DIR}:"*) ;;
  *) say "Note: ${DIR} is not on your PATH. Add it, e.g.: export PATH=\"${DIR}:\$PATH\"" ;;
esac
say "Next: run   bot mcp connect <pairing-code> --client auto"
say "(the code comes from the Banbot web page: Agent settings -> Connect an Agent)"
