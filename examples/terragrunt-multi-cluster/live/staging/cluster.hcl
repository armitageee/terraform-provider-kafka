# Cluster-level config, included by every unit under this directory via
# find_in_parent_folders("cluster.hcl"). One directory per Kafka cluster;
# bootstrap_servers and kafka_version live here and nowhere else.
#
# When TF_CLI_CONFIG_FILE is set (see dev.tfrc.example), the provider is
# expected to come from dev_overrides of a locally built binary, so the
# version constraint is omitted — tofu/terraform refuse to match a
# constraint against development overrides.

locals {
  bootstrap_servers = ["localhost:19092"]
  kafka_version     = "3.9.1"
  dev_overrides     = get_env("TF_CLI_CONFIG_FILE", "") != ""
  version_line      = local.dev_overrides ? "" : "version = \"~> 0.20\""
}

generate "provider" {
  path      = "provider.tf"
  if_exists = "overwrite_terragrunt"
  contents  = <<-EOF
  terraform {
    required_providers {
      kafka = {
        source  = "registry.terraform.io/armitageee/kafka"
        ${local.version_line}
      }
      random = {
        source  = "hashicorp/random"
        version = "~> 3.7"
      }
    }
  }

  provider "kafka" {
    bootstrap_servers = ${jsonencode(local.bootstrap_servers)}
    kafka_version     = "${local.kafka_version}"
    tls_enabled       = false
  }
  EOF
}
