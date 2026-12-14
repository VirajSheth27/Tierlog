locals {
  data_bucket      = "tierlog-data-${data.aws_caller_identity.me.account_id}-${var.env}"
  artifacts_bucket = "tierlog-artifacts-${data.aws_caller_identity.me.account_id}-${var.env}"
  binaries         = ["tierlog", "tierlog-bench", "tierlog-broker", "tierlog-controller"]
  grafana_dir      = "${path.module}/../monitoring/grafana"
}

# The two buckets are created and deleted by aws/scripts/bucket.sh (AWS CLI), not by
# Terraform: Learner Lab's service control policy denies s3:GetBucketObjectLockConfiguration,
# which the AWS provider calls after creating an aws_s3_bucket.

resource "aws_s3_object" "bin" {
  for_each    = toset(local.binaries)
  bucket      = local.artifacts_bucket
  key         = "bin/${each.key}"
  source      = "${var.dist_dir}/${each.key}"
  source_hash = filemd5("${var.dist_dir}/${each.key}")
}

resource "aws_s3_object" "grafana" {
  for_each    = fileset(local.grafana_dir, "**")
  bucket      = local.artifacts_bucket
  key         = "grafana/${each.key}"
  source      = "${local.grafana_dir}/${each.key}"
  source_hash = filemd5("${local.grafana_dir}/${each.key}")
}
