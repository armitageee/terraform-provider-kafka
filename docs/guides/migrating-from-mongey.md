---
page_title: "Migrating from Mongey/kafka"
subcategory: ""
description: |-
  How to switch an existing configuration and state from Mongey/kafka to the armitageee/kafka fork.
---

# Migrating from Mongey/kafka

This provider is a fork of [Mongey/terraform-provider-kafka](https://github.com/Mongey/terraform-provider-kafka),
published to the Terraform Registry as `armitageee/kafka`. It is a drop-in replacement:
same resources and data sources, same state format, plus fork-only features
(Kerberos/SASL-GSSAPI, `kafka_broker_config`, topic adoption, list resources).

## Version mapping

The fork continues the upstream version numbering. Upstream releases end at
`v0.13.2`; fork releases start at `v0.14.0`:

| You are on (Mongey/kafka) | Switch to (armitageee/kafka) |
| ------------------------- | ---------------------------- |
| `<= 0.13.2`               | `>= 0.14.0` (latest recommended) |

Since `0.18.0` the provider speaks plugin protocol 6 (Terraform Framework):
any Terraform >= 1.0 and any OpenTofu version work.

## Migrating the configuration

### Terraform

```hcl
terraform {
  required_providers {
    kafka = {
      source  = "armitageee/kafka" # was "Mongey/kafka"
      version = "~> 0.20"
    }
  }
}
```

Then re-initialize and point the state at the new provider address:

```sh
terraform init -upgrade
terraform state replace-provider registry.terraform.io/Mongey/kafka registry.terraform.io/armitageee/kafka
```

### OpenTofu

The fork is not listed in the OpenTofu Registry, so use the full Terraform
Registry address:

```hcl
terraform {
  required_providers {
    kafka = {
      source  = "registry.terraform.io/armitageee/kafka" # was "Mongey/kafka"
      version = "~> 0.20"
    }
  }
}
```

```sh
tofu init -upgrade
tofu state replace-provider registry.opentofu.org/Mongey/kafka registry.terraform.io/armitageee/kafka
```

Note the addresses in the `replace-provider` call are the ones stored in your
state, not the ones in your configuration: OpenTofu records
`registry.opentofu.org/...` even when the provider came from the Terraform
Registry. Check with `tofu state list` / inspect the state file's
`resources[].provider` if unsure.

## Verifying the migration

A clean migration shows no changes:

```sh
terraform plan # or: tofu plan
# expected: "No changes. Your infrastructure matches the configuration."
```

`state replace-provider` only rewrites the provider address in the state; it
does not touch Kafka itself. A refresh-only plan afterwards confirms the new
provider reads the existing objects correctly.

## Rollback

The migration is fully reversible:

```sh
terraform state replace-provider registry.terraform.io/armitageee/kafka registry.terraform.io/Mongey/kafka
```

and revert the `source` in `required_providers`. Objects created with
fork-only resources (`kafka_broker_config`) have no upstream equivalent —
`terraform state rm` them before rolling back.

## After the migration

- Fork-only features are off by default; see the README section
  "What this fork adds" for `adopt_existing`, `kafka_broker_config`,
  Kerberos and list resources.
- Documentation for the fork is rendered from the release tag on the
  [Terraform Registry](https://registry.terraform.io/providers/armitageee/kafka/latest/docs).
