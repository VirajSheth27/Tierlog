#!/usr/bin/env bash
# E3 Crash recovery: kill -9 the leader of partition 0 KILLS times under steady
# acks=all load; measure time to a new leader, client outage, and loss.
# ~15 minutes for 20 kills. Try TIERLOG_SESSION_TIMEOUT=3s ./experiments/e3_crash.sh
# to see the detection-speed trade-off.
source "$(dirname "$0")/lib.sh"
OUT=$(results_dir e3)
KILLS=${KILLS:-20}; RATE=${RATE:-2000}
build_tools
cluster_fresh
create_topic e3 3 3
echo "session_timeout=${TIERLOG_SESSION_TIMEOUT:-6s}" > "$OUT/config.txt"

DUR=$(( KILLS * 40 + 30 ))
"$BENCH" produce --topic e3 --acks all --rate "$RATE" --size 1024 --duration "${DUR}s" --warmup 10s \
  --delivery-timeout 60s --out "$OUT/produce" &
PID=$!
echo "kill,broker,kill_unix_ms,new_leader_ms,rejoin_isr_ms" > "$OUT/kills.csv"
sleep 15
for i in $(seq 1 "$KILLS"); do
  L=$(leader_of e3 0)
  t=$(now_ms)
  compose kill broker-"$L" >/dev/null 2>&1
  elect=$("$BENCH" state --topic e3 --partition 0 --wait-leader-not "$L" --timeout 60s --poll 50ms 2>/dev/null || echo -1)
  sleep 10
  compose start broker-"$L" >/dev/null 2>&1
  rejoin=$("$BENCH" state --topic e3 --wait-in-isr "$L" --timeout 120s 2>/dev/null || echo -1)
  echo "$i,$L,$t,$elect,$rejoin" >> "$OUT/kills.csv"
  log "kill $i/$KILLS: broker-$L, new leader after ${elect}ms, rejoined ISR ${rejoin}ms after restart"
  sleep 5
done
wait $PID || true
"$BENCH" state --topic e3 --wait-isr 3 --timeout 120s >/dev/null || true
"$BENCH" verify --topic e3 --acked "$OUT/produce/acked.csv" --out "$OUT/verify.json" || true
log "E3 done: $OUT"
