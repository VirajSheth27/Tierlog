#!/usr/bin/env bash
# Writes ~/.cache/tierlog-aws/overlay.json, which swaps aws/patches/ into V1's
# source tree at build/test time (go -overlay). V1's files are never edited.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CACHE="${TIERLOG_AWS_CACHE:-$HOME/.cache/tierlog-aws}"
mkdir -p "$CACHE"
want="$(cat "$ROOT/aws/patches/objstore/UPSTREAM_SHA256")"
have="$(shasum -a 256 "$ROOT/internal/objstore/s3.go" | cut -d' ' -f1)"
if [[ "$want" != "$have" ]]; then
  echo "overlay.sh: internal/objstore/s3.go changed upstream; refresh aws/patches/objstore/s3.go and UPSTREAM_SHA256" >&2
  exit 1
fi
cat > "$CACHE/overlay.json" <<JSON
{"Replace":{
 "$ROOT/internal/objstore/s3.go":"$ROOT/aws/patches/objstore/s3.go",
 "$ROOT/internal/objstore/s3_iam_test.go":"$ROOT/aws/patches/objstore/s3_iam_test.go"
}}
JSON
echo "$CACHE/overlay.json"
