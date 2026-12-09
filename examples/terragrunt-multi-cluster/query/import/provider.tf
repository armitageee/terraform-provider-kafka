# Provider for the import example (the perf cluster by default).
# No version constraint on purpose: constraints do not work together with
# dev_overrides — pin a version when running without dev overrides.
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
