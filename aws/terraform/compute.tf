data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-x86_64"
}

resource "aws_key_pair" "this" {
  key_name   = "tierlog-${var.env}"
  public_key = var.ssh_public_key
}

locals {
  cidr = data.aws_subnet.az.cidr_block
  ip   = { for n in [11, 12, 13, 21, 22, 23, 24, 25, 26, 50, 51] : n => cidrhost(local.cidr, n) }

  # monolith: one machine runs controller c1 + broker 1. split: 3 controllers + 6 brokers.
  controllers = var.topology == "monolith" ? { c1 = local.ip[11] } : { c1 = local.ip[11], c2 = local.ip[12], c3 = local.ip[13] }
  brokers     = var.topology == "monolith" ? { 1 = local.ip[11] } : { for i in range(1, var.broker_count + 1) : i => local.ip[20 + i] }

  peers            = join(",", [for id, ip in local.controllers : "${id}=${ip}:9094=${ip}:9093"])
  controller_addrs = join(",", [for id, ip in local.controllers : "${ip}:9093"])

  tierlog_nodes = var.topology == "monolith" ? {
    node-1 = { ip = local.ip[11], controller_id = "c1", broker_id = "1" }
    } : merge(
    { for id, ip in local.controllers : "controller-${trimprefix(id, "c")}" => { ip = ip, controller_id = id, broker_id = "" } },
    { for id, ip in local.brokers : "broker-${id}" => { ip = ip, controller_id = "", broker_id = tostring(id) } },
  )
  loadgens  = { for i in range(1, var.loadgen_count + 1) : "loadgen-${i}" => { ip = local.ip[49 + i], controller_id = "", broker_id = "" } }
  instances = merge(local.tierlog_nodes, local.loadgens)

  prom_targets_brokers     = join(", ", [for id, ip in local.brokers : "\"${ip}:9100\""])
  prom_targets_controllers = join(", ", [for id, ip in local.controllers : "\"${ip}:9200\""])
}

resource "aws_instance" "this" {
  for_each = local.instances

  ami                                  = data.aws_ssm_parameter.al2023.value
  instance_type                        = var.instance_type
  subnet_id                            = data.aws_subnet.az.id
  private_ip                           = each.value.ip
  associate_public_ip_address          = each.key == "loadgen-1"
  vpc_security_group_ids               = each.key == "loadgen-1" ? [aws_security_group.cluster.id, aws_security_group.admin.id] : [aws_security_group.cluster.id]
  iam_instance_profile                 = "LabInstanceProfile"
  key_name                             = aws_key_pair.this.key_name
  monitoring                           = var.detailed_monitoring
  instance_initiated_shutdown_behavior = "terminate"

  credit_specification {
    cpu_credits = "unlimited"
  }
  metadata_options {
    http_tokens = "required"
  }
  root_block_device {
    volume_type = "gp3"
    volume_size = 8
  }

  user_data_replace_on_change = true
  user_data = templatefile("${path.module}/templates/bootstrap.sh.tftpl", {
    name                     = each.key
    ip                       = each.value.ip
    controller_id            = each.value.controller_id
    broker_id                = each.value.broker_id
    peers                    = local.peers
    controller_addrs         = local.controller_addrs
    region                   = var.region
    data_bucket              = local.data_bucket
    artifacts_bucket         = local.artifacts_bucket
    ttl_hours                = var.ttl_hours
    prom_targets_brokers     = local.prom_targets_brokers
    prom_targets_controllers = local.prom_targets_controllers
  })

  tags = { Name = "tierlog-${var.env}-${each.key}", role = each.key }

  depends_on = [aws_vpc_endpoint.s3, aws_s3_object.bin, aws_s3_object.grafana]
}
