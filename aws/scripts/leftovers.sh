#!/usr/bin/env bash
# Prints ARNs of resources tagged project=tierlog env=<env> that still really exist.
# The tagging index lags behind deletes, so instances, volumes and endpoints are checked directly.
set -euo pipefail
ENV="${1:?env}"; export AWS_REGION=us-east-1
for arn in $(aws resourcegroupstaggingapi get-resources --tag-filters Key=project,Values=tierlog Key=env,Values="$ENV" --query 'ResourceTagMappingList[].ResourceARN' --output text); do
  id="${arn##*/}"
  case "$arn" in
    *":instance/"*) st=$(aws ec2 describe-instances --instance-ids "$id" --query 'Reservations[0].Instances[0].State.Name' --output text 2>/dev/null || echo gone)
                    [[ "$st" == terminated || "$st" == gone || "$st" == None || -z "$st" ]] && continue ;;
    *":volume/"*) aws ec2 describe-volumes --volume-ids "$id" >/dev/null 2>&1 || continue ;;
    *":vpc-endpoint/"*) st=$(aws ec2 describe-vpc-endpoints --vpc-endpoint-ids "$id" --query 'VpcEndpoints[0].State' --output text 2>/dev/null || echo gone)
                        [[ "$st" == gone || "$st" == deleted ]] && continue ;;
    *":security-group/"*) aws ec2 describe-security-groups --group-ids "$id" >/dev/null 2>&1 || continue ;;
    *":key-pair/"*) aws ec2 describe-key-pairs --key-pair-ids "$id" >/dev/null 2>&1 || continue ;;
    arn:aws:s3:::*) aws s3api head-bucket --bucket "${arn#arn:aws:s3:::}" >/dev/null 2>&1 || continue ;;
    *":dashboard/"*) aws cloudwatch get-dashboard --dashboard-name "$id" >/dev/null 2>&1 || continue ;;
  esac
  echo "$arn"
done
