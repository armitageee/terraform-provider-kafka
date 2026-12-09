# Shared SCRAM users that exist on every long-lived cluster.
# Units include this file without overrides, so changes here roll out to all clusters.

inputs = {
  users = {
    monitoring = { scram_mechanism = "SCRAM-SHA-256" }
    backup     = { scram_iterations = 8192 }
  }
}
