#!/usr/bin/env bash
# Destroys one env and checks that nothing tagged project=tierlog is left.
set -euo pipefail
ENV="${1:?usage: session-end.sh basic|scaled}"
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export AWS_REGION=us-east-1
bash "$ROOT/aws/scripts/tf.sh" "$ENV" destroy -auto-approve -no-color | tail -3
for i in $(seq 1 12); do
  live=$(bash "$ROOT/aws/scripts/leftovers.sh" "$ENV")
  [[ -z "$live" ]] && { echo "OK: nothing tagged project=tierlog env=$ENV is left."; break; }
  [[ $i == 12 ]] && { echo "LEFTOVERS: $live" >&2; exit 1; }
  sleep 10
done
cd "$ROOT"; git diff --quiet && echo "V1 guard: no tracked file changed." || { echo "V1 guard FAILED" >&2; exit 1; }
echo "Reminder: check the Learner Lab spent amount."
