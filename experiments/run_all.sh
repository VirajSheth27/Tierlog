#!/usr/bin/env bash
# Runs every experiment in priority order (correctness and tiering first),
# then draws the charts. About 1.5 hours. Each script can also run alone.
set -uo pipefail
cd "$(dirname "$0")" || exit 1
for s in smoke.sh e3_crash.sh e8_tier_crash.sh e5_e6_e7_tiering.sh e4_partition.sh e2_acks.sh e1_scaling.sh; do
  echo "################ $s ################"
  bash "$s" || echo "!!! $s failed (continuing)"
done
python3 charts.py
