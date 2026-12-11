#!/usr/bin/env bash
# E2 Safe vs. fast: acks=1 vs. acks=all.
#   Part 1: latency at fixed rates (open loop) for each acks setting.
#   Part 2: loss under a leader crash: kill the leader mid-run, then run the loss checker.
# ~15 minutes.
source "$(dirname "$0")/lib.sh"
OUT=$(results_dir e2)
RATES=${RATES:-"2000 5000 10000"}; TRIALS=${TRIALS:-3}
build_tools
cluster_fresh
create_topic e2 6 3

for A in 1 all; do
  for R in $RATES; do
    "$BENCH" produce --topic e2 --acks "$A" --rate "$R" --size 1024 --duration 45s --warmup 10s \
      --out "$OUT/latency-acks$A-rate$R"
  done
done

for A in 1 all; do
  for T in $(seq 1 "$TRIALS"); do
    topic="e2c-$A-$T"
    create_topic "$topic" 3 3
    D="$OUT/crash-acks$A-trial$T"
    "$BENCH" produce --topic "$topic" --acks "$A" --rate 5000 --size 1024 --duration 40s --warmup 5s \
      --delivery-timeout 60s --out "$D" &
    PID=$!
    sleep 15
    L=$(leader_of "$topic" 0)
    log "acks=$A trial $T: killing leader broker-$L"
    echo "$(now_ms),$L" > "$D.kill"
    compose kill broker-"$L"
    sleep 8
    compose start broker-"$L"
    wait $PID || true
    "$BENCH" state --topic "$topic" --wait-isr 3 --timeout 120s >/dev/null || true
    "$BENCH" verify --topic "$topic" --acked "$D/acked.csv" --out "$D/verify.json" || true
  done
done
log "E2 done: $OUT"
