# Multi-cluster Terragrunt example

A reference layout for managing several Kafka clusters with
[armitageee/kafka](https://registry.terraform.io/providers/armitageee/kafka/latest),
driven by [Terragrunt](https://terragrunt.gruntwork.io/) and applied against
three throwaway local clusters.

## What is here

```
├── docker-compose.yaml      # 3 single-broker clusters (PLAINTEXT, localhost only)
├── root.hcl                 # included by every unit; local state (playground)
├── _envcommon/
│   └── platform-users.hcl   # SCRAM users shared by every long-lived cluster
├── modules/
│   ├── topics/              # explicit topic map + generated N topics (scale tests)
│   ├── acls/                # list of kafka_acl entries
│   ├── quotas/              # list of kafka_quota entries
│   ├── scram-users/         # SCRAM users, generated passwords via password_wo
│   └── broker-config/       # dynamic broker configuration (cluster or per-broker)
└── live/
    ├── staging/      localhost:19092, Kafka 3.9.1 — topics, acls, quotas, scram
    ├── production/   localhost:19093, Kafka 4.3.1 — + broker-config
    └── perf/         localhost:19094, Kafka 4.3.1 — 1500 generated topics
```

Each cluster directory holds a `cluster.hcl` with its `bootstrap_servers` and
`kafka_version`; units inherit it via `find_in_parent_folders("cluster.hcl")`
and get their `provider.tf` generated from that file. New cluster = new
directory with a `cluster.hcl`, nothing else changes.

## Quick start

Prerequisites: Docker, Terragrunt 1.2+ and Terraform or OpenTofu.
(Developed and verified against Terragrunt 1.2.4 / OpenTofu 1.13.1 /
Terraform 1.16.5.)

```sh
# 1. Start the local clusters
docker compose up -d --wait

# 2. Apply everything (from this directory)
export TG_TF_PATH="$(command -v tofu || command -v terraform)"
terragrunt run --all --non-interactive -- apply -auto-approve

# 3. Check the result — the perf unit holds 1500 generated topics in state
terragrunt run --non-interactive -- state list -state="$(pwd)/live/perf/topics/$(ls live/perf/topics | grep .terragrunt-cache)/terraform.tfstate" | grep -c kafka_topic
```

The clusters run `apache/kafka-native` (GraalVM), which ships no CLI scripts
like `kafka-topics.sh`. Verify from the broker side through the provider
itself: a clean `plan` after apply means the state matches the cluster.

Apply only one cluster or component with `--filter`:

```sh
terragrunt run --all --non-interactive --filter 'staging/...' -- apply -auto-approve
```

## Evaluating provider performance

`live/perf/topics` creates 1500 topics through the same code paths as any other
topic. Useful measurements:

```sh
time terragrunt run --all --non-interactive --filter 'perf/...' -- apply -auto-approve
time terragrunt run --all --non-interactive --filter 'perf/...' -- plan
```

Adjust the count with the `generated.count` input. A plan over 1500 topics
mostly measures refresh time — that is where provider-side batching (or its
absence) shows up.

## Querying and importing existing topics

[query/README.md](query/README.md) shows how to use `terraform query`
(Terraform >= 1.14) with the provider's list resources: explore what exists
in a cluster, generate `import` blocks plus full resource configuration for
existing topics (`Plan: 1500 to import, 0 to add, 0 to change, 0 to destroy`
on the perf cluster), and turn live cluster state into Terragrunt `topics`
inputs with `jq`.

## Notes

- Clusters are PLAINTEXT on localhost ports 19092-19094. Do not expose them.
- staging/production enable Kafka's StandardAuthorizer with
  `super.users=User:ANONYMOUS`, so ACLs stored on the cluster can never cut
  the (anonymous) provider client off its own resources.
- State stays local inside each unit's `.terragrunt-cache/` — deleting that
  directory forgets everything Terraform knows.
- `scram-users` passes passwords through the provider's write-only
  `password_wo` attribute; the value still lives in state via
  `random_password` — swap for an external secret source in real use.
- Clean up: `terragrunt run --all --non-interactive -- destroy` then
  `docker compose down -v`.
