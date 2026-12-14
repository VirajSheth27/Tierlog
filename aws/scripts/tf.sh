#!/usr/bin/env bash
# Runs Terraform for one env with state, plugins and SSH key kept outside the repo.
#   aws/scripts/tf.sh basic plan | apply | destroy | output [-json] ...
set -euo pipefail
ENV="${1:?usage: tf.sh basic|scaled <terraform command> [args]}"; shift
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
CACHE="${TIERLOG_AWS_CACHE:-$HOME/.cache/tierlog-aws}"
export TF_DATA_DIR="$CACHE/terraform/$ENV"
export TF_IN_AUTOMATION=1
mkdir -p "$CACHE/ssh" "$CACHE/state" "$TF_DATA_DIR"
[[ -f "$CACHE/ssh/id_ed25519" ]] || ssh-keygen -q -t ed25519 -N "" -C tierlog-aws -f "$CACHE/ssh/id_ed25519"
export TF_VAR_ssh_public_key="$(cat "$CACHE/ssh/id_ed25519.pub")"
export TF_VAR_dist_dir="$CACHE/dist"
export TF_VAR_my_ip="${MY_IP:-$(curl -fsS --max-time 10 https://checkip.amazonaws.com | tr -d '[:space:]')}"
TF=(terraform -chdir="$ROOT/aws/terraform")
"${TF[@]}" init -input=false -reconfigure -backend-config="path=$CACHE/state/$ENV.tfstate" >/dev/null
cmd="$1"; shift
case "$cmd" in
  apply) bash "$ROOT/aws/scripts/bucket.sh" "$ENV" create; "${TF[@]}" apply -input=false -var-file="envs/$ENV.tfvars" "$@" ;;
  destroy) "${TF[@]}" destroy -input=false -var-file="envs/$ENV.tfvars" "$@"
           [[ "$*" == *-target* ]] || bash "$ROOT/aws/scripts/bucket.sh" "$ENV" delete ;;
  plan) "${TF[@]}" plan -input=false -var-file="envs/$ENV.tfvars" "$@" ;;
  *) "${TF[@]}" "$cmd" "$@" ;;
esac
