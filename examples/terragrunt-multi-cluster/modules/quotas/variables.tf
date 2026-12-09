variable "quotas" {
  description = "Quota entries. entity_type: client-id, user or ip."
  type = list(object({
    entity_type = string
    entity_name = string
    config      = map(string)
  }))
  default = []
}
