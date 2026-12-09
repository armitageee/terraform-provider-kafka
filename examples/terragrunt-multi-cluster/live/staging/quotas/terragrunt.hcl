include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "cluster" {
  path = find_in_parent_folders("cluster.hcl")
}

terraform {
  source = "${dirname(find_in_parent_folders("root.hcl"))}/modules/quotas"
}

inputs = {
  quotas = [
    {
      entity_type = "client-id"
      entity_name = "app-producer"
      config = {
        "producer_byte_rate" = "1048576"
      }
    },
    {
      entity_type = "user"
      entity_name = "staging-reader"
      config = {
        "consumer_byte_rate" = "524288"
      }
    },
  ]
}
