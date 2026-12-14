variable "env" {
  type        = string
  description = "basic or scaled"
}

variable "topology" {
  type        = string
  description = "monolith (1 node: controller + broker) or split (3 controllers + 6 brokers)"
  validation {
    condition     = contains(["monolith", "split"], var.topology)
    error_message = "topology must be monolith or split"
  }
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "az" {
  type    = string
  default = "us-east-1a"
}

variable "instance_type" {
  type    = string
  default = "t3.micro"
}

variable "loadgen_count" {
  type    = number
  default = 2
}

variable "detailed_monitoring" {
  type    = bool
  default = false
}

variable "ttl_hours" {
  type    = number
  default = 3
}

variable "my_ip" {
  type        = string
  description = "Owner's public IP, for SSH and Grafana on loadgen-1 (set by aws/scripts/tf.sh)"
}

variable "ssh_public_key" {
  type        = string
  description = "Public key for SSH (set by aws/scripts/tf.sh)"
}

variable "dist_dir" {
  type        = string
  description = "Directory with the 4 Linux binaries (set by aws/scripts/tf.sh)"
}

variable "broker_count" {
  type        = number
  default     = 6
  description = "Brokers in the split topology (Learner Lab caps running instances at 9: 3 controllers + 4 brokers + 2 loadgens)"
}
