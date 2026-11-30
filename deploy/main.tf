# 5 EC2 instances for the HW10 cluster (AWS Academy Learner Lab).
# Each instance installs Docker, clones the repo and builds the node image.
# The containers are started later by scripts/aws_cluster.sh, once every
# node's private IP is known (that is how nodes discover each other).

terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  default = "us-east-1"
}

variable "repo_url" {
  description = "HTTPS URL of your PUBLIC GitHub repo"
  type        = string
}

variable "key_name" {
  description = "Learner Lab key pair"
  default     = "vockey"
}

variable "my_ip_cidr" {
  description = "Your laptop's IP as x.x.x.x/32 (curl ifconfig.me)"
  type        = string
}

variable "instance_type" {
  default = "t3.micro"
}

data "aws_vpc" "default" {
  default = true
}

data "aws_ami" "al2023" {
  most_recent = true
  owners      = ["amazon"]
  filter {
    name   = "name"
    values = ["al2023-ami-2023*-x86_64"]
  }
}

resource "aws_security_group" "kv" {
  name_prefix = "hw10-kv-"
  vpc_id      = data.aws_vpc.default.id

  ingress {
    description = "SSH from my laptop"
    from_port   = 22
    to_port     = 22
    protocol    = "tcp"
    cidr_blocks = [var.my_ip_cidr]
  }
  ingress {
    description = "KV API from my laptop (load tester)"
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    cidr_blocks = [var.my_ip_cidr]
  }
  ingress {
    description = "Node-to-node replication"
    from_port   = 8080
    to_port     = 8080
    protocol    = "tcp"
    self        = true
  }
  egress {
    from_port   = 0
    to_port     = 0
    protocol    = "-1"
    cidr_blocks = ["0.0.0.0/0"]
  }
}

resource "aws_instance" "node" {
  count                       = 5
  ami                         = data.aws_ami.al2023.id
  instance_type               = var.instance_type
  key_name                    = var.key_name
  vpc_security_group_ids      = [aws_security_group.kv.id]
  associate_public_ip_address = true

  user_data = <<-EOT
    #!/bin/bash
    set -eux
    dnf install -y docker git
    systemctl enable --now docker
    git clone ${var.repo_url} /opt/app
    docker build -t kv-replication:latest /opt/app
    touch /opt/ready
  EOT

  tags = {
    Name = "hw10-node${count.index + 1}"
  }
}

output "public_ips" {
  value = aws_instance.node[*].public_ip
}

output "private_ips" {
  value = aws_instance.node[*].private_ip
}
