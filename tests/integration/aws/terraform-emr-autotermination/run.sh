#!/usr/bin/env bash
# Regression for hashicorp/aws 4.67.0 aws_emr_cluster refresh against JaisCloud.
# The provider calls GetAutoTerminationPolicy even when the configuration has no
# policy. A failed read taints the newly created cluster.
set -euo pipefail

ENDPOINT="${1:-http://localhost:4566}"
TF="${TF_BIN:-terraform}"
DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

if ! command -v "$TF" >/dev/null 2>&1; then
  echo "SKIP: '$TF' not installed"
  exit 0
fi

rm -rf "$DIR/.terraform" "$DIR/terraform.tfstate" "$DIR/terraform.tfstate.backup"
tf() { "$TF" -chdir="$DIR" "$@"; }

"$TF" -chdir="$DIR" init -input=false -no-color >/dev/null
tf apply -input=false -auto-approve -no-color -var="endpoint=$ENDPOINT"

# A tainted resource in state forces replacement on the next plan.
if tf state pull | grep -Eq '"status"[[:space:]]*:[[:space:]]*"tainted"|"tainted"[[:space:]]*:[[:space:]]*true'; then
  echo "FAIL: aws_emr_cluster is tainted after apply" >&2
  exit 1
fi

set +e
tf plan -input=false -no-color -refresh=true -detailed-exitcode -var="endpoint=$ENDPOINT" >"$DIR/plan.log" 2>&1
plan_rc=$?
set -e
cat "$DIR/plan.log"
if [[ "$plan_rc" -eq 1 ]] || grep -q "is tainted, so must be replaced" "$DIR/plan.log"; then
  echo "FAIL: aws_emr_cluster plan failed or proposed replacement of a tainted resource" >&2
  exit 1
fi
# Exit code 2 means unrelated EMR field normalization still differs; refresh
# itself succeeded and the cluster is not tainted, which is this regression.
echo "PASS: aws_emr_cluster applied and re-planned without taint"
