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
      entity_type = "user"
      entity_name = "payments-service"
      config = {
        "producer_byte_rate" = "10485760"
        "consumer_byte_rate" = "20971520"
      }
    },
    {
      entity_type = "client-id"
      entity_name = "fraud-detector"
      config = {
        "producer_byte_rate" = "5242880"
      }
    },
  ]
}
