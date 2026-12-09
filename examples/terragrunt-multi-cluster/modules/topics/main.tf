locals {
  # terraform's range() refuses more than 1024 values, so build the index
  # list in chunks of 1000
  generated_chunks = var.generated.count == 0 ? [] : range(ceil(var.generated.count / 1000))
  generated_indices = flatten([
    for c in local.generated_chunks : [
      for i in range(min(1000, var.generated.count - c * 1000)) : c * 1000 + i
    ]
  ])
}

resource "kafka_topic" "explicit" {
  for_each = var.topics

  name               = each.key
  partitions         = coalesce(each.value.partitions, var.default_partitions)
  replication_factor = coalesce(each.value.replication_factor, var.default_replication_factor)
  config             = merge(var.default_config, coalesce(each.value.config, {}))
}

resource "kafka_topic" "generated" {
  for_each = toset([
    for i in local.generated_indices :
    format("%s-%04d", var.generated.prefix, i)
  ])

  name               = each.value
  partitions         = var.generated.partitions
  replication_factor = var.generated.replication_factor
  config             = var.generated.config
}
