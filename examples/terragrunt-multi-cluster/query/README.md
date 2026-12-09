# Querying and importing existing topics

`terraform query` (Terraform >= 1.14) talks to a live cluster through the
provider's list resources. It can list what exists, generate `import` blocks
with full resource configuration, and feed scripts that generate Terragrunt
inputs. OpenTofu does not implement `query` yet, so this example uses
Terraform.

Run everything from `examples/terragrunt-multi-cluster/`. The commands below
expect the perf cluster (`localhost:19094`) from the root `docker-compose.yaml`
to be up, and a locally built provider via `dev_overrides`:

```sh
docker compose up -d --wait
export TF_CLI_CONFIG_FILE="$PWD/dev.tfrc"   # from the repo root; not needed for registry builds
```

## 1. Explore what exists

```sh
cd query/
terraform query          # human-readable list
terraform query -json    # JSON event stream for scripts
```

`topics.tfquery.hcl` shows the three shapes of list blocks:

- `all` — every topic; note `limit = 2000`: **list blocks are capped at 100
  results by default**, raise `limit` for bigger clusters.
- `by_prefix` — filtered with `config { name_prefix = ... }`.
- `with_config` — `include_resource = true` also returns partitions,
  replication_factor and config for every match.

Available filters: `name_prefix`, `name_regex`, `include_internal`.

## 2. Import existing topics into Terraform state

`import/topics.tfquery.hcl` holds a single wide block (generate-config writes
resources for *every* list block in the directory, so it lives alone):

```sh
cd query/import/
terraform query -generate-config-out=generated.tf
terraform plan    # expect: 1500 to import, 0 to add, 0 to change, 0 to destroy
terraform apply
```

`generated.tf` is generated per run and gitignored. `terraform apply` here
imports into a throwaway local state inside this directory — in real life,
review the generated file, move the resource blocks into your module or unit,
and let the `import` blocks bring them into that state.

## 3. Generate Terragrunt inputs from a live cluster

Turn query results into the exact `topics` map the `modules/topics` unit
consumes:

```sh
cd query/
terraform query -json | jq -s '
  [ .[] | select(.type=="list_resource_found"
        and .list_resource_found.address=="list.kafka_topic.with_config")
    | .list_resource_found.resource_object | select(. != null)
    | { (.name): { partitions: .partitions,
                   replication_factor: .replication_factor,
                   config: .config } } ]
  | add' > ../../live/perf/topics/topics.json
```

Then read the file from the unit:

```hcl
inputs = {
  topics = jsondecode(file("${get_terragrunt_dir()}/topics.json"))
}
```

For a real existing cluster you would typically commit the generated
`topics.json` (or generate it in CI) and set `adopt_existing = true` on the
topic resource for the first apply, so pre-existing topics are adopted instead
of failing with `TOPIC_ALREADY_EXISTS`.
