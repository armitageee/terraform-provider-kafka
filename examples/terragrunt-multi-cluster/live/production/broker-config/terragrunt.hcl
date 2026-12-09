include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "cluster" {
  path = find_in_parent_folders("cluster.hcl")
}

terraform {
  source = "${dirname(find_in_parent_folders("root.hcl"))}/modules/broker-config"
}

# Cluster-wide dynamic defaults (broker_id = null). These override
# server.properties and survive broker restarts.
inputs = {
  config = {
    # canonical dynamic-config names; log.retention.hours is a
    # server.properties alias and is rejected as a dynamic default
    "log.retention.ms" = "604800000"
    "compression.type" = "lz4"
  }
}
