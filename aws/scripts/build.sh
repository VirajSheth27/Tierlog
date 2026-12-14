#!/usr/bin/env bash
# Builds V1's 4 programs for Linux x86-64 with the aws/patches overlay.
# Output: ~/.cache/tierlog-aws/dist/ (outside the repo). V1's files are never edited.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CACHE="${TIERLOG_AWS_CACHE:-$HOME/.cache/tierlog-aws}"
OV="$(bash "$ROOT/aws/scripts/overlay.sh")"
mkdir -p "$CACHE/dist"
cd "$ROOT"   # V1's module
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -trimpath -overlay="$OV" -o "$CACHE/dist/" ./cmd/...
ls -l "$CACHE/dist/"
