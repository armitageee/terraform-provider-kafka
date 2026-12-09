resource "kafka_quota" "this" {
  for_each = {
    for q in var.quotas :
    "${q.entity_type}|${q.entity_name}" => q
  }

  entity_type = each.value.entity_type
  entity_name = each.value.entity_name
  config      = each.value.config
}
