# Sourced by run.sh after the main fixture checks. Exercises the AWS provider's
# aws_security_group cleanup path with a detached Lambda VPC ENI.
echo "== $TF: security-group cleanup with detached Lambda ENIs"

sg_id="$(tf output -raw eni_cleanup_sg_id 2>/dev/null || true)"
fn_name="$(tf output -raw eni_cleanup_function_name 2>/dev/null || true)"

if [[ -z "$sg_id" || -z "$fn_name" ]]; then
  printf '  [FAIL] ENI cleanup fixture outputs missing (sg=%q fn=%q)\n' "$sg_id" "$fn_name"
  FAIL=$((FAIL + 1))
else
  # Remove the function first so its VPC ENI is left detached (legacy).
  if tf destroy -input=false -auto-approve -no-color "${TF_VARS[@]}" \
      -target=aws_lambda_function.eni_cleanup >/tmp/jaiscloud-aws-tf-eni-fn-destroy.log 2>&1; then
    printf '  [PASS] Lambda function destroyed leaving detached ENI\n'
    PASS=$((PASS + 1))
  else
    printf '  [FAIL] Lambda function destroy failed:\n'
    sed 's/^/        /' /tmp/jaiscloud-aws-tf-eni-fn-destroy.log
    FAIL=$((FAIL + 1))
  fi

  # When the AWS CLI is available, prove the interface is detached and still
  # associated with the retired security group before cleanup.
  if command -v aws >/dev/null 2>&1; then
    eni_json="$(AWS_ACCESS_KEY_ID="${AWS_ACCESS_KEY_ID:-test}" \
      AWS_SECRET_ACCESS_KEY="${AWS_SECRET_ACCESS_KEY:-test}" \
      AWS_DEFAULT_REGION="${AWS_DEFAULT_REGION:-us-east-1}" \
      aws --endpoint-url "$ENDPOINT" ec2 describe-network-interfaces \
        --filters "Name=group-id,Values=$sg_id" --output json 2>/dev/null || true)"
    if grep -q '"Status": "available"' <<<"$eni_json"; then
      printf '  [PASS] detached Lambda ENI is visible for the retired security group\n'
      PASS=$((PASS + 1))
    else
      printf '  [FAIL] expected a detached ENI for security group %s (got: %s)\n' "$sg_id" "$eni_json"
      FAIL=$((FAIL + 1))
    fi
  fi

  # Terraform's security-group delete path lists ENIs for the group, deletes
  # eligible (detached) ones via DeleteNetworkInterface, then deletes the group.
  if tf destroy -input=false -auto-approve -no-color "${TF_VARS[@]}" \
      -target=aws_security_group.eni_cleanup >/tmp/jaiscloud-aws-tf-eni-sg-destroy.log 2>&1; then
    if tf state list 2>/dev/null | grep -qx 'aws_security_group.eni_cleanup'; then
      printf '  [FAIL] security group still present in state after targeted destroy\n'
      FAIL=$((FAIL + 1))
    else
      printf '  [PASS] security group deleted after detached ENI cleanup\n'
      PASS=$((PASS + 1))
    fi
  else
    printf '  [FAIL] security group cleanup failed:\n'
    sed 's/^/        /' /tmp/jaiscloud-aws-tf-eni-sg-destroy.log
    FAIL=$((FAIL + 1))
  fi
fi
