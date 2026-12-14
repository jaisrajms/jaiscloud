# Batch 8 — S3 notification readback and versioned-bucket emptying.
#
# The notification block must round-trip through
# Put/GetBucketNotificationConfiguration, including the queue ARN, event list and
# both key filters. The two objects live in the versioned bucket above so the
# destroy path has to list versions and delete them through DeleteObjects with
# VersionId before force_destroy can remove the bucket.
resource "aws_s3_bucket_notification" "compat" {
  bucket = aws_s3_bucket.compat.id

  queue {
    id            = "batch8-queue"
    queue_arn     = aws_sqs_queue.compat.arn
    events        = ["s3:ObjectCreated:*"]
    filter_prefix = "rev${var.rev}-"
    filter_suffix = ".json"
  }

  depends_on = [aws_s3_bucket_versioning.compat]
}

resource "aws_s3_object" "batch8_file" {
  bucket  = aws_s3_bucket.compat.id
  key     = "batch8/a.txt"
  content = "batch8"
}

resource "aws_s3_object" "batch8_trailing_slash" {
  bucket     = aws_s3_bucket.compat.id
  key        = "batch8/stats/"
  content    = "batch8"
  depends_on = [aws_s3_bucket_versioning.compat]
}
