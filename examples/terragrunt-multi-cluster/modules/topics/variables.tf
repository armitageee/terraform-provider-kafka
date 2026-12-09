variable "topics" {
  description = "Explicitly declared topics, keyed by topic name."
  type = map(object({
    partitions         = optional(number)
    replication_factor = optional(number)
    config             = optional(map(string))
  }))
  default = {}
}

variable "generated" {
  description = "Generate <count> topics named <prefix>-0000 .. <prefix>-(count-1). Used to evaluate the provider at scale."
  type = object({
    count              = optional(number, 0)
    prefix             = optional(string, "generated")
    partitions         = optional(number, 3)
    replication_factor = optional(number, 1)
    config             = optional(map(string), {})
  })
  default = {}
}

variable "default_partitions" {
  type    = number
  default = 3
}

variable "default_replication_factor" {
  type    = number
  default = 1
}

variable "default_config" {
  type    = map(string)
  default = {}
}
