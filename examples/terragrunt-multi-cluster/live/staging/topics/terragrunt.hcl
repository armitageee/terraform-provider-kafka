include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "cluster" {
  path = find_in_parent_folders("cluster.hcl")
}

terraform {
  source = "${dirname(find_in_parent_folders("root.hcl"))}/modules/topics"
}

inputs = {
  topics = {
    "staging.orders" = {
      partitions = 6
    }
    "staging.payments" = {}
    "staging.notifications" = {
      config = {
        "retention.ms" = "86400000"
      }
    }
    "staging.dlq.orders" = {
      partitions = 1
      config = {
        "cleanup.policy" = "compact"
      }
    }
    "staging.audit" = {}
  }
}
