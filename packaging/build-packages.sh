#!/bin/sh
# Build .deb and .rpm packages for objelith using nfpm (native or via Docker).
# Required environment variables:
#   VERSION                Semver without leading "v" (e.g. 1.2.1)
#   ARCH                   amd64 or arm64
#   BINARY_PATH            Path to the compiled Linux objelith binary
#   LICENSES_PATH          Path to THIRD-PARTY-LICENSES
#   CONSOLE_LICENSES_PATH  Path to CONSOLE-THIRD-PARTY-LICENSES.md
# Optional:
#   OUT_DIR                Output directory (default: .)
#   NFPM_IMAGE             Docker image when nfpm is not on PATH
set -eu

: "${VERSION:?VERSION is required}"
: "${ARCH:?ARCH is required (amd64 or arm64)}"
: "${BINARY_PATH:?BINARY_PATH is required}"
: "${LICENSES_PATH:?LICENSES_PATH is required}"
: "${CONSOLE_LICENSES_PATH:?CONSOLE_LICENSES_PATH is required}"
OUT_DIR=${OUT_DIR:-.}
NFPM_IMAGE=${NFPM_IMAGE:-goreleaser/nfpm:v2.45.0}

[ -f "$BINARY_PATH" ] || { echo "build-packages: missing binary $BINARY_PATH" >&2; exit 1; }
[ -f "$LICENSES_PATH" ] || { echo "build-packages: missing licenses $LICENSES_PATH" >&2; exit 1; }
[ -f "$CONSOLE_LICENSES_PATH" ] || { echo "build-packages: missing console licenses $CONSOLE_LICENSES_PATH" >&2; exit 1; }

mkdir -p "$OUT_DIR"
out_abs=$(cd "$OUT_DIR" && pwd)

# Stage inputs under a temporary directory inside the repo so Docker mounts work identically
# whether paths were originally inside or outside the working tree.
stage=$(mktemp -d "${PWD}/.nfpm-stage.XXXXXX")
trap 'rm -rf "$stage"' EXIT
trap 'exit 1' INT TERM

cp "$BINARY_PATH" "$stage/objelith"
chmod 0755 "$stage/objelith"
cp "$LICENSES_PATH" "$stage/THIRD-PARTY-LICENSES"
cp "$CONSOLE_LICENSES_PATH" "$stage/CONSOLE-THIRD-PARTY-LICENSES.md"

stage_rel=${stage#"$PWD/"}

sed \
  -e "s|\${VERSION}|$VERSION|g" \
  -e "s|\${ARCH}|$ARCH|g" \
  -e "s|\${BINARY_PATH}|$stage_rel/objelith|g" \
  -e "s|\${LICENSES_PATH}|$stage_rel/THIRD-PARTY-LICENSES|g" \
  -e "s|\${CONSOLE_LICENSES_PATH}|$stage_rel/CONSOLE-THIRD-PARTY-LICENSES.md|g" \
  packaging/nfpm.yaml > "$stage/nfpm.yaml"

for pkg in deb rpm; do
  if command -v nfpm >/dev/null 2>&1; then
    nfpm package -f "$stage/nfpm.yaml" -p "$pkg" -t "$out_abs"
  else
    docker run --rm \
      -v "$PWD:/work" -v "$out_abs:/out" -w /work \
      "$NFPM_IMAGE" package -f "$stage_rel/nfpm.yaml" -p "$pkg" -t /out
  fi
done
