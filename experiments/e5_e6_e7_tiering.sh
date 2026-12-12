#!/usr/bin/env bash
# E5 Storage savings, E6 Reading old data, E7 Replacing a broker.
# Runs the same workload twice, tiering ON and OFF:
#   1. write DUR seconds of 1 KB records at RATE/s (acks=all, rf=3)
#   2. wait for tiering to move old segments to object storage
#   3. E5: measure local disk per broker and object-storage bytes
#   4. E6 (tiering on only): read latency for old (remote) vs. recent (local) data,
#      cold cache and warm cache
#   5. E7: wipe broker-3's disk, start it again, time until it is back in every ISR
#      and count the bytes it had to copy
#   6. loss checker over the whole topic (also proves tiered reads are correct)
# ~20 minutes with the defaults.
source "$(dirname "$0")/lib.sh"
OUT=$(results_dir e5e6e7)
RATE=${RATE:-5000}; DUR=${DUR:-90}
export TIERLOG_LOCAL_RETENTION=${TIERLOG_LOCAL_RETENTION:-30s}
build_tools

for MODE in on off; do
  D="$OUT/tiering-$MODE"; mkdir -p "$D"
  if [[ $MODE == on ]]; then export TIERLOG_TIERING=true; else export TIERLOG_TIERING=false; fi
  log "=== tiering $MODE ==="
  cluster_fresh
  create_topic e5 3 3
  "$BENCH" produce --topic e5 --acks all --rate "$RATE" --size 1024 --duration "${DUR}s" --warmup 5s --out "$D/produce"

  # Tiering uploads segments, then deletes local copies older than local retention.
  log "waiting 90s for tiering to settle"
  sleep 90

  # ---- E5: storage ----
  b1=$(disk_bytes broker-1 /data); b2=$(disk_bytes broker-2 /data); b3=$(disk_bytes broker-3 /data)
  remote=$(disk_bytes minio /data/tierlog)
  m_local=0; m_remote=0
  for B in 1 2 3; do
    m_local=$(( m_local + $(metric_sum "$(admin_port $B)" '^tierlog_storage_bytes\{.*tier="local"') ))
    m_remote=$(( m_remote + $(metric_sum "$(admin_port $B)" '^tierlog_storage_bytes\{.*tier="remote"') ))
  done
  cat > "$D/storage.json" <<JSON
{"tiering": "$MODE", "local_bytes_by_broker": [$b1, $b2, $b3], "local_bytes_total": $((b1 + b2 + b3)),
 "object_storage_bytes": $remote, "metric_local_bytes": $m_local, "metric_remote_bytes": $m_remote,
 "rate": $RATE, "duration_s": $DUR, "record_bytes": 1024, "local_retention": "$TIERLOG_LOCAL_RETENTION"}
JSON
  log "E5 tiering $MODE: local disk $(( (b1 + b2 + b3) / 1048576 )) MiB total, object storage $(( remote / 1048576 )) MiB"

  # ---- E6: reads (only meaningful with tiering on) ----
  if [[ $MODE == on ]]; then
    "$BENCH" read --topic e5 --partition 0 --from remote --count 1000 --trials 30 --seed 1 --out "$D/read-remote-cold.json" || true
    "$BENCH" read --topic e5 --partition 0 --from remote --count 1000 --trials 30 --seed 1 --out "$D/read-remote-warm.json" || true
    # Recent data: everything older than local retention has moved to object
    # storage by now, so write 15 s of fresh records and read them while they
    # are still on the leader's disk.
    "$BENCH" produce --topic e5 --acks all --rate "$RATE" --size 1024 --duration 15s --warmup 0s --out "$D/produce-fresh"
    "$BENCH" read --topic e5 --partition 0 --from local  --count 1000 --trials 30 --seed 1 --out "$D/read-local.json" || true
  fi

  # ---- E7: replace broker-3 with an empty disk ----
  log "E7: replacing broker-3 with an empty disk"
  compose stop broker-3
  # Wait until the controller has removed broker-3 from every ISR; otherwise
  # the "back in ISR" check below passes immediately on stale membership.
  "$BENCH" state --topic e5 --wait-not-in-isr 3 --timeout 120s >/dev/null || log "warning: broker-3 still listed in an ISR"
  compose rm -f broker-3
  docker volume rm tierlog_broker3-data >/dev/null
  t0=$(now_ms)
  compose up -d --no-deps broker-3
  rejoin=$("$BENCH" state --topic e5 --wait-in-isr 3 --timeout 30m --poll 500ms 2>/dev/null || echo -1)
  fetched=$(metric_sum 39100 '^tierlog_replica_fetched_bytes_total')
  after=$(disk_bytes broker-3 /data)
  cat > "$D/replace.json" <<JSON
{"tiering": "$MODE", "rejoin_ms": $rejoin, "start_unix_ms": $t0, "fetched_bytes": $fetched, "disk_bytes_after": $after}
JSON
  log "E7 tiering $MODE: broker-3 back in every ISR after ${rejoin}ms, copied $(( fetched / 1048576 )) MiB"

  ACKED="$D/produce/acked.csv"
  [[ -f "$D/produce-fresh/acked.csv" ]] && ACKED="$ACKED,$D/produce-fresh/acked.csv"
  "$BENCH" verify --topic e5 --acked "$ACKED" --out "$D/verify.json" || true
done
unset TIERLOG_TIERING
log "E5/E6/E7 done: $OUT"
