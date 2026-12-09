locals {
  bootstrap_servers = ["localhost:19093"]
  kafka_version     = "4.3.1"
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
