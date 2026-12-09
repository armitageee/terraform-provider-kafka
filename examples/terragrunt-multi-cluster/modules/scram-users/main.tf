# SCRAM users with randomly generated passwords.
#
# The password reaches the provider through the write-only attribute
# password_wo; password_wo_version changes whenever the random password
# is regenerated, which rotates the credential on the next apply.

resource "random_password" "this" {
  for_each = var.users

  length           = 24
  special          = true
  override_special = "_-"
}

resource "kafka_user_scram_credential" "this" {
  for_each = var.users

  username            = each.key
  scram_mechanism     = each.value.scram_mechanism
  scram_iterations    = each.value.scram_iterations
  password_wo         = random_password.this[each.key].result
  password_wo_version = random_password.this[each.key].result
}
