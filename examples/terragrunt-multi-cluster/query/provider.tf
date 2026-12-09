# Provider for the query example: read-only access to the perf cluster.
# Query support requires Terraform >= 1.14; OpenTofu does not implement
# `terraform query` yet. No version constraint on purpose: constraints do
# not work together with dev_overrides (see dev.tfrc.example) — pin a
# version here when you run without dev overrides.
terraform {
  required_providers {
    kafka = {
      source = "registry.terraform.io/armitageee/kafka"
    }
  }
}

provider "kafka" {
  bootstrap_servers = ["localhost:19094"]
  kafka_version     = "4.3.1"
  tls_enabled       = false
}
