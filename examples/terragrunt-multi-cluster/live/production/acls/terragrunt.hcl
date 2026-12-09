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
      resource_name = "prod.orders"
      acl_principal = "User:orders-service"
      acl_operation = "All"
    },
    {
      resource_name = "prod.payments"
      acl_principal = "User:payments-service"
      acl_operation = "All"
    },
    {
      resource_name = "prod.fraud.signals"
      acl_principal = "User:fraud-detector"
      acl_operation = "Write"
    },
    {
      resource_name                = "prod."
      resource_pattern_type_filter = "Prefixed"
      acl_principal                = "User:sre"
      acl_operation                = "Read"
    },
  ]
}
