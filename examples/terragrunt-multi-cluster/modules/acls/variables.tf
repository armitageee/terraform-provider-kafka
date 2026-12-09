variable "acls" {
  description = "ACL entries to create on the cluster."
  type = list(object({
    resource_name                = string
    acl_principal                = string
    acl_operation                = string
    resource_type                = optional(string, "Topic")
    resource_pattern_type_filter = optional(string, "Literal")
    acl_host                     = optional(string, "*")
    acl_permission_type          = optional(string, "Allow")
  }))
  default = []
}
