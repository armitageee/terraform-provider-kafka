include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "cluster" {
  path = find_in_parent_folders("cluster.hcl")
}

terraform {
  source = "${dirname(find_in_parent_folders("root.hcl"))}/modules/acls"
}

inputs = {
  acls = [
    {
      resource_name = "staging.orders"
      acl_principal = "User:app-producer"
      acl_operation = "Write"
    },
    {
      resource_name = "staging.orders"
      acl_principal = "User:app-consumer"
      acl_operation = "Read"
    },
    {
      resource_name                = "staging."
      resource_pattern_type_filter = "Prefixed"
      acl_principal                = "User:staging-reader"
      acl_operation                = "Read"
    },
  ]
}
