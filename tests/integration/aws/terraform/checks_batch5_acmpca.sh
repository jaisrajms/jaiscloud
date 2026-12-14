# Batch 5 — ACM Private CA readback checks.

check_state "ACM PCA certificate authority round-trips" aws_acmpca_certificate_authority.compat \
  'arn *= *"arn:aws:acm-pca:' \
  'serial *= *"[0-9A-F]' \
  'certificate_signing_request *= *' \
  'type *= *"ROOT"' \
  'usage_mode *= *"GENERAL_PURPOSE"' \
  'enabled *= *true' \
  '"env" *= *"compat-test"' \
  '"rev" *= *"2"'
