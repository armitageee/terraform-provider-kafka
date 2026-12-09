resource "kafka_acl" "this" {
  for_each = {
    for a in var.acls :
    "${a.resource_type}|${a.resource_name}|${a.acl_principal}|${a.acl_operation}|${a.acl_permission_type}" => a
  }

  resource_name                = each.value.resource_name
  resource_type                = each.value.resource_type
  resource_pattern_type_filter = each.value.resource_pattern_type_filter
  acl_principal                = each.value.acl_principal
  acl_host                     = each.value.acl_host
  acl_operation                = each.value.acl_operation
  acl_permission_type          = each.value.acl_permission_type
}
