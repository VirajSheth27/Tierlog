#!/usr/bin/env bash
# Quick check that the cluster, the load generator and the loss checker work.
# Takes about 2 minutes. Run this before the long experiments.
source "$(dirname "$0")/lib.sh"
OUT=$(results_dir smoke)
build_tools
cluster_fresh
create_topic smoke 3 3
"$BENCH" produce --topic smoke --rate 1000 --duration 30s --warmup 5s --out "$OUT/produce"
"$BENCH" verify --topic smoke --acked "$OUT/produce/acked.csv" --out "$OUT/verify.json"
"$BENCH" state --topic smoke
log "smoke test passed. Results: $OUT"
