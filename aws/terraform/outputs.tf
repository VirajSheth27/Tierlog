output "loadgen1_public_ip" {
  value = aws_instance.this["loadgen-1"].public_ip
}

output "private_ips" {
  value = { for k, v in aws_instance.this : k => v.private_ip }
}

output "instance_ids" {
  value = { for k, v in aws_instance.this : k => v.id }
}

output "data_bucket" {
  value = local.data_bucket
}

output "dashboard" {
  value = aws_cloudwatch_dashboard.this.dashboard_name
}

output "bootstrap_servers" {
  value = join(",", [for id, ip in local.brokers : "${ip}:9092"])
}

output "controller_addrs" {
  value = local.controller_addrs
}
