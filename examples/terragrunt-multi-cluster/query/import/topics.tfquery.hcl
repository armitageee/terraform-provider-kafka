# Import example: turn every topic that already exists in the cluster into
# import blocks plus full resource configuration.
#
# `terraform query -generate-config-out` writes resources for every list
# block in the directory, so this directory keeps exactly one block; use
# ../topics.tfquery.hcl for interactive exploration.
list "kafka_topic" "existing" {
  provider         = kafka
  include_resource = true
  limit            = 2000

  config {
    name_regex = "^perf-"
  }
}
