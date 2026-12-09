# Query blocks for `terraform query` (Terraform >= 1.14; OpenTofu does not
# implement `query` yet). Run from this directory; see README.md for commands.

# Every topic in the cluster. Terraform caps list blocks at 100 results by
# default — raise `limit` to see everything.
list "kafka_topic" "all" {
  provider = kafka
  limit    = 2000
}

# Filtered views: the same filters drive import and config generation.
list "kafka_topic" "by_prefix" {
  provider = kafka

  config {
    name_prefix = "perf-000"
  }
}

# include_resource = true also fetches partitions/replication_factor/config,
# so results can be turned into full resource configuration (see import/).
list "kafka_topic" "with_config" {
  provider         = kafka
  include_resource = true

  config {
    name_regex = "^perf-000[0-9]$"
  }
}
