#!/bin/sh
# Build static binaries for supported arches and write line-wrapped base64 text artifacts.
# The raw binaries are never left in the tree (see detector/.gitignore, ENGINEERING_DECISIONS D-012b).
set -eu
cd "$(dirname "$0")/.."
mkdir -p bin
for arch in amd64 arm64; do
  CGO_ENABLED=0 GOOS=linux GOARCH=$arch go build -trimpath -buildvcs=false -ldflags="-s -w" -o "bin/detector.$arch" ./cmd/detector
  base64 -w 76 "bin/detector.$arch" > "bin/detector.$arch.b64"
  rm -f "bin/detector.$arch"
done
ls -l bin
