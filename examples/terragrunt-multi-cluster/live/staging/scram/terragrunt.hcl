include "root" {
  path = find_in_parent_folders("root.hcl")
}

include "cluster" {
  path = find_in_parent_folders("cluster.hcl")
}

include "platform_users" {
  path = "${dirname(find_in_parent_folders("root.hcl"))}/_envcommon/platform-users.hcl"
}

terraform {
  source = "${dirname(find_in_parent_folders("root.hcl"))}/modules/scram-users"
}
