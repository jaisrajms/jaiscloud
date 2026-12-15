# Batch 9 — CopyObject source resolution in a versioned bucket.
#
# The source lives in the versioned bucket above, and the copy destination is
# in the same versioned bucket. The provider reads the destination back through
# HeadObject and stores the version id returned by CopyObject; a missing
# x-amz-version-id or a failed source lookup shows up as a plan/read failure.
resource "aws_s3_object" "batch9_source" {
  bucket       = aws_s3_bucket.compat.id
  key          = "batch9/source.txt"
  content      = "batch9 source"
  content_type = "text/plain"
  depends_on   = [aws_s3_bucket_versioning.compat]
}

resource "aws_s3_object_copy" "batch9_copy" {
  bucket        = aws_s3_bucket.compat.id
  key           = "batch9/copied.txt"
  source        = "${aws_s3_bucket.compat.id}/batch9/source.txt"
  content_type  = "text/plain"
  force_destroy = true
  depends_on    = [aws_s3_bucket_versioning.compat, aws_s3_object.batch9_source]
}
