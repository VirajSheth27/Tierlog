#!/usr/bin/env bash
# E8 Crash during a move: crash the leader at each step of moving a segment to
# object storage, using TierLog's failpoints, while it keeps receiving writes:
#   tiered.after-upload-before-index   between the .log and .index uploads
#   tiered.before-commit               uploaded, not yet recorded in the controller
#   tiered.before-local-delete         recorded, local copy not yet deleted
# Then check: no acknowledged record lost (reading through object storage), and
# leftover (orphaned) uploads are cleaned up by the controller. ~6 minutes.
source "$(dirname "$0")/lib.sh"
OUT=$(results_dir e8)
export TIERLOG_LOCAL_RETENTION=${TIERLOG_LOCAL_RETENTION:-20s}
export TIERLOG_ORPHAN_GRACE=${TIERLOG_ORPHAN_GRACE:-30s}
ROUNDS=${ROUNDS:-2}
POINTS=(tiered.after-upload-before-index tiered.before-commit tiered.before-local-delete)
build_tools
cluster_fresh
create_topic e8 1 3
echo "round,failpoint,broker,armed_unix_ms,crashed,rejoin_isr_ms" > "$OUT/crashes.csv"

DUR=$(( ROUNDS * ${#POINTS[@]} * 45 + 40 ))
"$BENCH" produce --topic e8 --acks all --rate 3000 --size 1024 --duration "${DUR}s" --warmup 5s \
  --delivery-timeout 90s --out "$OUT/produce" &
PID=$!
sleep 20
for R in $(seq 1 "$ROUNDS"); do
  for FP in "${POINTS[@]}"; do
    L=$(leader_of e8 0)
    before=$(container_started_at broker-"$L")
    t=$(now_ms)
    fp_arm "$L" "$FP" '1*crash'
    crashed=no
    if wait_restarted broker-"$L" "$before"; then crashed=yes; fi
    compose start broker-"$L" >/dev/null 2>&1 || true
    rejoin=$("$BENCH" state --topic e8 --wait-in-isr "$L" --timeout 120s 2>/dev/null || echo -1)
    echo "$R,$FP,$L,$t,$crashed,$rejoin" >> "$OUT/crashes.csv"
    log "round $R $FP on broker-$L: crashed=$crashed, back in ISR after ${rejoin}ms"
    sleep 15
  done
done
wait $PID || true

log "waiting 90s for tiering and orphan cleanup"
sleep 90
orphans=0; committed=0
for p in $(controller_ports); do
  orphans=$(( orphans + $(metric_sum "$p" '^tierlog_orphans_deleted_total') ))
  committed=$(( committed > $(metric_sum "$p" '^tierlog_remote_segments_committed_total') ? committed : $(metric_sum "$p" '^tierlog_remote_segments_committed_total') ))
done
uploads_failed=0
for B in 1 2 3; do
  uploads_failed=$(( uploads_failed + $(metric_sum "$(admin_port $B)" '^tierlog_tiered_uploads_total\{.*result="error"') ))
done
"$TL" topic describe e8 > "$OUT/describe.txt" 2>&1 || true
cat > "$OUT/tiering.json" <<JSON
{"orphans_deleted": $orphans, "remote_segments_committed": $committed, "upload_errors": $uploads_failed,
 "object_storage_bytes": $(disk_bytes minio /data/tierlog)}
JSON
"$BENCH" verify --topic e8 --acked "$OUT/produce/acked.csv" --out "$OUT/verify.json" || true
log "E8 done: $OUT"
