variable "broker_id" {
  description = "Broker to configure. Null means the cluster-wide dynamic default."
  type        = number
  default     = null
}

variable "config" {
  description = "Dynamic broker configuration keys (override server.properties)."
  type        = map(string)
}
