# data: output and checkpoints (HANDOFF.md 4.7, 5.5). ops: the images and
# deploy scripts the instances fetch, and Athena query results.
# force_destroy lets `terraform destroy` remove a demo's objects; the system
# itself never overwrites or deletes output (HANDOFF.md 12).
locals {
  data_bucket = "${var.name}-data-${data.aws_caller_identity.me.account_id}-${var.region}"
  ops_bucket  = "${var.name}-ops-${data.aws_caller_identity.me.account_id}-${var.region}"
  table       = "${var.name}-partitions"
}

resource "aws_s3_bucket" "data" {
  bucket        = local.data_bucket
  force_destroy = true
}

resource "aws_s3_bucket" "ops" {
  bucket        = local.ops_bucket
  force_destroy = true
}

resource "aws_s3_bucket_public_access_block" "all" {
  for_each                = { data = aws_s3_bucket.data.id, ops = aws_s3_bucket.ops.id }
  bucket                  = each.value
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_lifecycle_configuration" "ops" {
  bucket = aws_s3_bucket.ops.id
  rule {
    id     = "athena-results"
    status = "Enabled"
    filter {
      prefix = "athena-results/"
    }
    expiration {
      days = 1
    }
  }
}

resource "aws_s3_object" "images" {
  bucket = aws_s3_bucket.ops.id
  key    = "artifacts/images.tar.gz"
  source = var.images_path
  # Multipart upload: the ETag is not the file's MD5, so track the file.
  source_hash = filemd5(var.images_path)
}

resource "aws_s3_object" "create_topics" {
  bucket = aws_s3_bucket.ops.id
  key    = "deploy/create-topics.sh"
  source = "${path.module}/../kafka/create-topics.sh"
  etag   = filemd5("${path.module}/../kafka/create-topics.sh")
}

# Partition ownership (HANDOFF.md 5.4), as deploy/localstack creates it.
resource "aws_dynamodb_table" "partitions" {
  name         = local.table
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "pk"
  attribute {
    name = "pk"
    type = "S"
  }
}
