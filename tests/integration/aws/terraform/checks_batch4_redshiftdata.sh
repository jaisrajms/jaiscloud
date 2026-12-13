# Batch 4 — Redshift Data statement checks. Sourced by run.sh.

check_state "Redshift Data statement round-trips" aws_redshiftdata_statement.compat \
  'database *= *"dev"' \
  'workgroup_name *= *"jaiscloud-tf-redshift-' \
  'sql *= *"select 1"'
