#!/bin/sh
# Final submission verification (D-021): ALL detector/ changes vs original baseline, produced by the
# UNMODIFIED supplied make-submission.sh, applied to a fresh baseline clone, then exercised with the
# supplied fixtures. usage: verify_submission.sh [work-branch]   (run from anywhere inside the package repo)
set -eu
BASE=d15f70fbf24535e601f9154a4e1f6e1d409c1c98
BR=${1:-work}
REPO=$(git rev-parse --show-toplevel)
S=$(mktemp -d "${TMPDIR:-/tmp}/verify.XXXXXX")
echo "scratch: $S"
git clone -q "$REPO" "$S/a" && git -C "$S/a" checkout -q "$BASE"
git -C "$REPO" archive "$BR" detector | tar -x -C "$S/a" --overwrite
git -C "$S/a" config user.email v@v && git -C "$S/a" config user.name v
(cd "$S/a" && ./packaging/make-submission.sh) && cp "$S/a/submission.patch" "$S/submission.patch"
echo "patch: $(wc -l < "$S/submission.patch") lines, binary hunks: $(grep -c '^Binary files' "$S/submission.patch" || true)"
git clone -q "$REPO" "$S/b" && git -C "$S/b" checkout -q "$BASE"
git -C "$S/b" apply "$S/submission.patch" && echo "APPLY_OK"
test -x "$S/b/detector/run.sh" || { echo "run.sh not executable after apply"; exit 1; }
(cd "$S/b" && git status --porcelain | grep -v '^?? detector\|^ M\|^A ' || true)
# same tree as the work branch?
git -C "$REPO" archive "$BR" detector | tar -x -C "$S" && diff -r "$S/detector" "$S/b/detector" && echo "TREE_IDENTICAL"
# shipped binaries must correspond to the shipped source (reproducible build)
cp -r "$S/b/detector/bin" "$S/bin.shipped" && (cd "$S/b/detector" && ./tools/build.sh >/dev/null) && diff -r "$S/bin.shipped" "$S/b/detector/bin" && echo "BINARIES_MATCH_SOURCE"
(cd "$S/b" && python3 detector/tests/e2e.py --scenario "${SCENARIO:-steady}" --duration "${DURATION:-20}")
for sc in ${P2_SCENARIOS:-baseline offline sigkill}; do (cd "$S/b" && python3 detector/tests/p2_e2e.py "$sc" | tail -1); done
echo "patch at $S/submission.patch"
