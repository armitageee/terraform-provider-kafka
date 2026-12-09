resource "kafka_broker_config" "this" {
  broker_id = var.broker_id
  config    = var.config
}
