#!/usr/bin/env bash
# Pre-flight for one AWS session. Usage: SPENT=<dollars spent so far> session-start.sh basic|scaled
set -euo pipefail
ENV="${1:?usage: SPENT=<dollars> session-start.sh basic|scaled}"
OTHER=$([[ "$ENV" == basic ]] && echo scaled || echo basic)
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
export AWS_REGION=us-east-1
: "${SPENT:?set SPENT to the Learner Lab amount spent so far (e.g. SPENT=0.40)}"
if awk -v s="$SPENT" 'BEGIN{exit !(s > 12)}'; then
  echo "STOP: \$$SPENT spent is above the \$12 stop rule (ADR 0009). Destroy everything and stop." >&2; exit 1
fi
aws sts get-caller-identity --query Arn --output text >/dev/null || { echo "AWS credentials missing or expired" >&2; exit 1; }
left=$(bash "$ROOT/aws/scripts/leftovers.sh" "$OTHER")
if [[ -n "$left" ]]; then echo "STOP: '$OTHER' resources still exist; run session-end.sh $OTHER first: $left" >&2; exit 1; fi
[[ -x "$HOME/.cache/tierlog-aws/dist/tierlog-broker" ]] || { echo "Run aws/scripts/build.sh first" >&2; exit 1; }
cd "$ROOT"
git diff --quiet || { echo "V1 guard: a tracked file changed; stop" >&2; exit 1; }
echo "OK: credentials valid, \$$SPENT spent (≤ \$12), no '$OTHER' resources, binaries built, V1 untouched."
