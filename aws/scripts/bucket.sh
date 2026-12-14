#!/usr/bin/env bash
# Creates or deletes the env's two S3 buckets with the AWS CLI (see aws/terraform/storage.tf).
#   bucket.sh basic|scaled create|delete
set -euo pipefail
ENV="${1:?env}"; ACTION="${2:?create|delete}"
export AWS_REGION=us-east-1
ACCT=$(aws sts get-caller-identity --query Account --output text)
for kind in data artifacts; do
  b="tierlog-$kind-$ACCT-$ENV"
  if [[ "$ACTION" == create ]]; then
    aws s3api head-bucket --bucket "$b" 2>/dev/null || aws s3api create-bucket --bucket "$b" >/dev/null
    aws s3api put-bucket-tagging --bucket "$b" --tagging "TagSet=[{Key=project,Value=tierlog},{Key=env,Value=$ENV}]"
    [[ "$kind" == data ]] && aws s3api put-bucket-lifecycle-configuration --bucket "$b" \
      --lifecycle-configuration '{"Rules":[{"ID":"expire-1-day","Status":"Enabled","Filter":{},"Expiration":{"Days":1}}]}'
    echo "bucket ready: $b"
  else
    if aws s3api head-bucket --bucket "$b" 2>/dev/null; then aws s3 rb "s3://$b" --force >/dev/null && echo "bucket deleted: $b"; fi
  fi
done
