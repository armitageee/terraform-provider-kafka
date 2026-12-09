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
  default_config = {
    "retention.ms"     = "604800000"
    "compression.type" = "lz4"
  }

  topics = {
    "prod.orders" = {
      partitions = 12
    }
    "prod.orders.retry" = {
      partitions = 6
      config = {
        "retention.ms" = "86400000"
      }
    }
    "prod.payments" = {
      partitions = 12
    }
    "prod.fraud.signals" = {
      partitions = 24
      config = {
        "cleanup.policy" = "compact"
        "retention.ms"   = "2592000000"
      }
    }
    "prod.notifications" = {}
    "prod.dlq.orders" = {
      partitions = 3
    }
  }
}
