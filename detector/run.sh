#!/bin/sh
# Entry point: needs SEED_TREE and SCANNER_SOCKET. Runs the static Go detector.
# Binary delivery: shipped as base64 text per arch (survives text-only patches); decoded to a temp dir.
set -eu
here=$(cd "$(dirname "$0")" && pwd)
: "${SEED_TREE:?SEED_TREE not set}" "${SCANNER_SOCKET:?SCANNER_SOCKET not set}"
case "$(uname -m)" in
  x86_64|amd64) arch=amd64 ;;
  aarch64|arm64) arch=arm64 ;;
  *) arch= ;;
esac
tmp=$(mktemp -d "${TMPDIR:-/tmp}/detector.XXXXXX")
trap 'rm -rf "$tmp"' EXIT INT TERM HUP
bin=
if [ -n "$arch" ] && [ -f "$here/bin/detector.$arch.b64" ]; then
  python3 -c 'import base64,sys; open(sys.argv[2],"wb").write(base64.b64decode(open(sys.argv[1],"rb").read()))' \
    "$here/bin/detector.$arch.b64" "$tmp/detector" && chmod +x "$tmp/detector" && bin="$tmp/detector"
fi
if [ -z "$bin" ] && command -v go >/dev/null 2>&1; then
  (cd "$here" && CGO_ENABLED=0 go build -o "$tmp/detector" ./cmd/detector) && bin="$tmp/detector"
fi
[ -n "$bin" ] || { echo "run.sh: no usable detector binary for arch '$(uname -m)'" >&2; exit 1; }
# run as child (not exec) so the EXIT trap cleans the temp dir; forward termination signals
"$bin" &
pid=$!
trap 'kill -TERM "$pid" 2>/dev/null' INT TERM HUP
wait "$pid"; rc=$?
# a signal interrupts the first wait; reap the child so cleanup is orderly
wait "$pid" 2>/dev/null || true
exit "$rc"
