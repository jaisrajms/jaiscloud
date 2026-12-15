# Batch 9 — S3 CopyObject in a versioned bucket.
check_state "S3 copied object round-trips" aws_s3_object_copy.batch9_copy \
  'key *= *"batch9/copied.txt"' \
  'version_id *= *"'
check_state "S3 copy source and etag are recorded" aws_s3_object_copy.batch9_copy \
  'source *= *".*batch9/source.txt"' \
  'etag *= *"'
