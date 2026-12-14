locals {
  ids = { for k, v in aws_instance.this : k => v.id }
  widget = { for m in ["CPUUtilization", "CPUCreditBalance", "NetworkIn", "NetworkOut", "EBSWriteBytes", "EBSWriteOps"] : m => {
    type   = "metric"
    width  = 12
    height = 6
    properties = {
      title   = m
      region  = var.region
      stat    = contains(["CPUUtilization", "CPUCreditBalance"], m) ? "Average" : "Sum"
      period  = 60
      view    = "timeSeries"
      metrics = [for k, id in local.ids : ["AWS/EC2", m, "InstanceId", id, { label = k }]]
    }
  } }
}

resource "aws_cloudwatch_dashboard" "this" {
  dashboard_name = "tierlog-${var.env}"
  dashboard_body = jsonencode({ widgets = values(local.widget) })
}
