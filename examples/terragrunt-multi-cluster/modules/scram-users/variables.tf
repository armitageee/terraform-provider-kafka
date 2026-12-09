variable "users" {
  description = "SCRAM users to create, keyed by username. Passwords are generated per user."
  type = map(object({
    scram_mechanism  = optional(string, "SCRAM-SHA-512")
    scram_iterations = optional(number, 4096)
  }))
  default = {}
}
