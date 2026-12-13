# Batch 4 (PR 2) fixture: Redshift Data API statement.
#
# The emulator records statements and reports them finished. Terraform's
# aws_redshiftdata_statement create/read path must see the same database,
# workgroup and SQL it wrote, and destroy must not call an unsupported delete.

resource "aws_redshiftdata_statement" "compat" {
  database       = "dev"
  workgroup_name = "jaiscloud-tf-redshift-${var.run_id}"
  sql            = "select 1"
}
