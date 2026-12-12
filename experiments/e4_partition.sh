#!/usr/bin/env bash
# E4 Network split: isolate the leader of partition 0 from its followers and
# from the controllers, using TierLog's built-in failpoints:
#   replication.drop-fetch      the leader drops its followers' fetches
#   broker.drop-controller-rpc  the leader cannot heartbeat to the controller
# Expected: the old leader stops acknowledging acks=all writes once its ISR
# shrinks below min ISR, the controller elects a new leader, and no
# acknowledged record is lost after healing. ~4 minutes.
source "$(dirname "$0")/lib.sh"
OUT=$(results_dir e4)
HOLD=${HOLD:-30}; TRIALS=${TRIALS:-3}
build_tools
cluster_fresh
create_topic e4 3 3
echo "trial,broker,isolate_unix_ms,new_leader_ms,heal_unix_ms,rejoin_isr_ms" > "$OUT/splits.csv"

DUR=$(( TRIALS * (HOLD + 60) + 30 ))
"$BENCH" produce --topic e4 --acks all --rate 2000 --size 1024 --duration "${DUR}s" --warmup 10s \
  --delivery-timeout 90s --out "$OUT/produce" &
PID=$!
sleep 20
for T in $(seq 1 "$TRIALS"); do
  L=$(leader_of e4 0)
  t=$(now_ms)
  fp_arm "$L" replication.drop-fetch error
  fp_arm "$L" broker.drop-controller-rpc error
  elect=$("$BENCH" state --topic e4 --partition 0 --wait-leader-not "$L" --timeout 90s --poll 50ms 2>/dev/null || echo -1)
  log "split $T: isolated broker-$L, new leader after ${elect}ms; holding ${HOLD}s"
  sleep "$HOLD"
  fp_clear "$L"
  th=$(now_ms)
  rejoin=$("$BENCH" state --topic e4 --wait-in-isr "$L" --timeout 120s 2>/dev/null || echo -1)
  echo "$T,$L,$t,$elect,$th,$rejoin" >> "$OUT/splits.csv"
  log "split $T healed; broker-$L back in ISR after ${rejoin}ms"
  sleep 20
done
wait $PID || true
"$BENCH" verify --topic e4 --acked "$OUT/produce/acked.csv" --out "$OUT/verify.json" || true
log "E4 done: $OUT"
