#!/usr/bin/env bash
# E1 Scaling: throughput and latency as partitions and brokers are added.
#   Series A: 3 brokers, rf=3, acks=all, partitions 1/3/6/12
#   Series B: 1/3/6 brokers, 12 partitions, rf=1, acks=1 (isolates horizontal scaling)
# Each run sends as fast as possible (closed loop, MAX_INFLIGHT outstanding).
# ~20 minutes.
source "$(dirname "$0")/lib.sh"
OUT=$(results_dir e1)
DUR=${DUR:-60s}; WARM=${WARM:-15s}; MAX_INFLIGHT=${MAX_INFLIGHT:-20000}; PRODUCERS=${PRODUCERS:-4}
build_tools

run_max() { # <topic> <acks> <outdir>
  "$BENCH" produce --topic "$1" --rate 0 --max-inflight "$MAX_INFLIGHT" --producers "$PRODUCERS" \
    --acks "$2" --size 1024 --duration "$DUR" --warmup "$WARM" --out "$3"
}

log "Series A: partitions on 3 brokers"
cluster_fresh
for P in 1 3 6 12; do
  create_topic "e1p$P" "$P" 3
  run_max "e1p$P" all "$OUT/partitions-$P"
done

log "Series B: brokers (rf=1, 12 partitions)"
for B in 1 3 6; do
  if [[ $B == 6 ]]; then PROFILES+=(--profile six); fi
  cluster_fresh
  if [[ $B == 1 ]]; then
    compose stop broker-2 broker-3
    sleep 15   # let the controller fence the stopped brokers
  fi
  create_topic "e1b$B" 12 1
  "$BENCH" state --topic "e1b$B" > "$OUT/brokers-$B-placement.json"
  run_max "e1b$B" 1 "$OUT/brokers-$B"
done
log "E1 done: $OUT"
