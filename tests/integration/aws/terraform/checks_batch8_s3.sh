# Batch 8 — S3 notification readback and versioned-object cleanup.
check_state "S3 notification queue ARN, events and filters round-trip" aws_s3_bucket_notification.compat \
  'queue_arn *= *"arn:aws:sqs:' \
  's3:ObjectCreated:\*' \
  'filter_prefix *= *"rev2-"' \
  'filter_suffix *= *".json"'
check_state "S3 object in the versioned bucket round-trips" aws_s3_object.batch8_file \
  'key *= *"batch8/a.txt"'
check_state "trailing-slash key round-trips" aws_s3_object.batch8_trailing_slash \
  'key *= *"batch8/stats/"'
