#!/usr/bin/env bash
# Shared helpers for the TierLog experiments. Source it from a script in experiments/.
# Requires: docker compose, go, curl, python3 (for charts only).
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
BIN="$ROOT/bin"
TL="$BIN/tierlog"
BENCH="$BIN/tierlog-bench"
export TIERLOG_BOOTSTRAP="${TIERLOG_BOOTSTRAP:-localhost:19092,localhost:29092,localhost:39092}"
COMPOSE=(docker compose -f docker-compose.yml -f experiments/compose.experiments.yml)
PROFILES=()                     # e.g. PROFILES=(--profile six --profile monitoring)
[[ "${MONITORING:-0}" == 1 ]] && PROFILES+=(--profile monitoring)

compose() { "${COMPOSE[@]}" "${PROFILES[@]}" "$@"; }
now_ms()  { date +%s%3N; }
log()     { echo "[$(date +%H:%M:%S)] $*" >&2; }

build_tools() {
  log "building CLI + bench tool"
  go build -o "$BIN/" ./cmd/tierlog ./cmd/tierlog-bench
}

# cluster_fresh: wipe all data and start a new cluster. Extra env vars
# (TIERLOG_TIERING, TIERLOG_LOCAL_RETENTION, ...) are picked up by compose.
cluster_fresh() {
  log "starting a fresh cluster ${PROFILES[*]:-}"
  "${COMPOSE[@]}" --profile six --profile monitoring down -v --remove-orphans >/dev/null 2>&1 || true
  compose up -d --build --wait
  sleep 5   # let brokers register with the controller
}

# results_dir <experiment>: creates and prints results/<experiment>/<timestamp>
results_dir() {
  local d
  d="$ROOT/results/$1/$(date +%Y%m%d-%H%M%S)"
  mkdir -p "$d"
  echo "$d"
}

# create_topic <name> <partitions> <rf> [extra flags]
create_topic() {
  local name=$1 parts=$2 rf=$3; shift 3
  for _ in $(seq 1 20); do
    if "$TL" topic create "$name" --partitions "$parts" --rf "$rf" "$@" >/dev/null 2>&1; then
      "$BENCH" state --topic "$name" --wait-isr "$rf" --timeout 60s >/dev/null
      log "topic $name: $parts partitions, rf=$rf"
      return 0
    fi
    sleep 2
  done
  echo "could not create topic $name" >&2
  return 1
}

leader_of() { "$BENCH" state --topic "$1" --partition "$2" --field leader; }

# Host port of a broker's admin endpoint (/metrics, /failpoints).
admin_port() {
  case $1 in
    1) echo 19100 ;; 2) echo 29100 ;; 3) echo 39100 ;;
    4) echo 44100 ;; 5) echo 45100 ;; 6) echo 46100 ;;
    *) echo "unknown broker $1" >&2; return 1 ;;
  esac
}
controller_ports() { echo 19200 29200 39200; }

# fp_arm <broker> <failpoint> <spec>   e.g. fp_arm 2 tiered.before-commit '1*crash'
fp_arm()   { curl -fsS -X PUT --data "$3" "http://localhost:$(admin_port "$1")/failpoints/$2"; }
fp_clear() { curl -fsS -X DELETE "http://localhost:$(admin_port "$1")/failpoints" || true; }

# metric_sum <port> <regex on the full sample name incl. labels>
metric_sum() {
  curl -fsS "http://localhost:$1/metrics" 2>/dev/null |
    awk -v re="$2" '$0 !~ /^#/ && $1 ~ re { s += $2 } END { printf "%.0f\n", s + 0 }'
}

# disk_bytes <service> <path>: bytes used inside a container (du -sk * 1024)
disk_bytes() {
  local kb
  kb=$(compose exec -T "$1" du -sk "$2" 2>/dev/null | awk '{print $1}')
  echo $(( ${kb:-0} * 1024 ))
}

container_started_at() {
  local id; id=$(compose ps -q "$1")
  [[ -n "$id" ]] && docker inspect -f '{{.State.StartedAt}}' "$id" || echo none
}

# wait_restarted <service> <old StartedAt>: wait until the container crashed
# (and was restarted by its restart policy, or is stopped).
wait_restarted() {
  local svc=$1 old=$2 id
  for _ in $(seq 1 120); do
    id=$(compose ps -q "$svc")
    if [[ -z "$id" ]] || [[ "$(docker inspect -f '{{.State.Running}}' "$id")" != true ]] ||
       [[ "$(docker inspect -f '{{.State.StartedAt}}' "$id")" != "$old" ]]; then
      return 0
    fi
    sleep 0.5
  done
  return 1
}
