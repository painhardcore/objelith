#!/bin/sh
# Install the latest (or a pinned) objelith release binary on Linux (amd64 / arm64).
# Usage:
#   curl -fsSL https://raw.githubusercontent.com/painhardcore/objelith/master/scripts/install.sh | sh
#   curl -fsSL https://raw.githubusercontent.com/painhardcore/objelith/master/scripts/install.sh | VERSION=v1.2.1 sh
#   INSTALL_DIR=$HOME/.local/bin sh scripts/install.sh
set -eu

say() {
  printf 'objelith-install: %s\n' "$*"
}

fail() {
  printf 'objelith-install: error: %s\n' "$*" >&2
  exit 1
}

need() {
  command -v "$1" >/dev/null 2>&1 || fail "missing required command: $1"
}

main() {
  REPO=${OBJELITH_REPO:-painhardcore/objelith}
  VERSION=${VERSION:-latest}
  INSTALL_DIR=${INSTALL_DIR:-/usr/local/bin}

  need curl
  need tar

  os=$(uname -s)
  [ "$os" = "Linux" ] || fail "objelith server binaries are for Linux (found $os). On macOS or Windows, run the Docker image: docker run ... ghcr.io/$REPO"

  machine=$(uname -m)
  case "$machine" in
    x86_64 | amd64) arch=amd64 ;;
    aarch64 | arm64) arch=arm64 ;;
    *) fail "unsupported CPU architecture: $machine (supported: amd64, arm64)" ;;
  esac

  if [ "$VERSION" = "latest" ]; then
    # Resolve the newest release tag via GitHub's redirect to avoid API rate limits.
    latest_url=$(curl -fsSL -o /dev/null -w '%{url_effective}' "https://github.com/$REPO/releases/latest")
    VERSION=${latest_url##*/}
    [ -n "$VERSION" ] && [ "$VERSION" != "latest" ] || fail "could not determine latest release tag"
  else
    case "$VERSION" in
      v*) ;;
      *) VERSION="v$VERSION" ;;
    esac
  fi

  name="objelith-$VERSION-linux-$arch"
  archive="$name.tar.gz"
  base_url="https://github.com/$REPO/releases/download/$VERSION"

  tmp=$(mktemp -d)
  trap 'rm -rf "$tmp"' EXIT
  trap 'exit 1' INT TERM

  say "downloading $archive from $REPO ($VERSION)..."
  curl -fsSL -o "$tmp/$archive" "$base_url/$archive"
  curl -fsSL -o "$tmp/$archive.sha256" "$base_url/$archive.sha256"

  say "verifying SHA-256 checksum..."
  if command -v sha256sum >/dev/null 2>&1; then
    (cd "$tmp" && sha256sum -c "$archive.sha256" >/dev/null)
  elif command -v shasum >/dev/null 2>&1; then
    (cd "$tmp" && shasum -a 256 -c "$archive.sha256" >/dev/null)
  else
    fail "neither sha256sum nor shasum is installed"
  fi

  tar -xzf "$tmp/$archive" -C "$tmp"
  [ -f "$tmp/$name/objelith" ] || fail "archive did not contain $name/objelith"

  if [ ! -d "$INSTALL_DIR" ]; then
    if mkdir -p "$INSTALL_DIR" 2>/dev/null; then
      :
    elif command -v sudo >/dev/null 2>&1; then
      sudo mkdir -p "$INSTALL_DIR"
    else
      fail "cannot create $INSTALL_DIR (try INSTALL_DIR=\$HOME/.local/bin)"
    fi
  fi

  if [ -w "$INSTALL_DIR" ]; then
    install -m 0755 "$tmp/$name/objelith" "$INSTALL_DIR/objelith"
  elif command -v sudo >/dev/null 2>&1; then
    say "installing to $INSTALL_DIR with sudo..."
    sudo install -m 0755 "$tmp/$name/objelith" "$INSTALL_DIR/objelith"
  else
    fail "$INSTALL_DIR is not writable and sudo is unavailable (try INSTALL_DIR=\$HOME/.local/bin)"
  fi

  # Verify the binary runs on this host (--help works on every release and never starts a server).
  "$INSTALL_DIR/objelith" --help >/dev/null || fail "installed binary cannot run on this system (requires Linux with glibc 2.34+)"

  say "installed objelith $VERSION to $INSTALL_DIR/objelith"
  case ":${PATH:-}:" in
    *":$INSTALL_DIR:"*) ;;
    *) say "note: $INSTALL_DIR is not in your PATH; add it or run $INSTALL_DIR/objelith" ;;
  esac
  say "next: OBJELITH_ACCESS_KEY=admin OBJELITH_SECRET_KEY=change-me-please OBJELITH_CONSOLE_LISTEN=0.0.0.0:9001 objelith /path/to/data"
}

main "$@"
