include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "cluster" {
  path = find_in_parent_folders("cluster.hcl")
}

terraform {
  source = "${dirname(find_in_parent_folders("root.hcl"))}/modules/topics"
}

# Scale test: 1500 generated topics to evaluate how the provider copes
# with large topic counts (apply time, refresh time, plan size).
inputs = {
  generated = {
    count              = 1500
    prefix             = "perf"
    partitions         = 3
    replication_factor = 1
    config = {
      "retention.ms" = "3600000"
    }
  }
}
