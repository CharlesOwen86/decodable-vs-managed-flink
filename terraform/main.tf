locals {
  name = "${var.project_name}-${var.environment}"
  tags = merge(
    {
      Project     = var.project_name
      Environment = var.environment
      ManagedBy   = "terraform"
    },
    var.tags,
  )
  prefixes = [
    "artifacts/",
    "checkpoints/",
    "lake/",
    "search/",
    "postgres/",
    "delta/",
    "druid/",
    "logs/",
  ]
}

resource "random_id" "bucket_suffix" {
  count       = var.enable_s3 && var.bucket_name == "" ? 1 : 0
  byte_length = 4
}

resource "aws_s3_bucket" "data" {
  count  = var.enable_s3 ? 1 : 0
  bucket = var.bucket_name != "" ? var.bucket_name : "${local.name}-${random_id.bucket_suffix[0].hex}"
  tags   = local.tags
}

resource "aws_s3_bucket_public_access_block" "data" {
  count                   = var.enable_s3 ? 1 : 0
  bucket                  = aws_s3_bucket.data[0].id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_server_side_encryption_configuration" "data" {
  count  = var.enable_s3 ? 1 : 0
  bucket = aws_s3_bucket.data[0].id
  rule {
    apply_server_side_encryption_by_default {
      sse_algorithm = "AES256"
    }
  }
}

resource "aws_s3_object" "prefixes" {
  for_each = var.enable_s3 ? toset(local.prefixes) : toset([])
  bucket   = aws_s3_bucket.data[0].id
  key      = each.value
  content  = ""
}

data "aws_iam_policy_document" "msf_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["kinesisanalytics.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "msf" {
  count              = var.enable_msf ? 1 : 0
  name               = "${local.name}-msf"
  assume_role_policy = data.aws_iam_policy_document.msf_assume.json
  tags               = local.tags
}

data "aws_iam_policy_document" "msf" {
  count = var.enable_msf && var.enable_s3 ? 1 : 0
  statement {
    sid       = "S3Lake"
    actions   = ["s3:GetBucketLocation", "s3:ListBucket"]
    resources = [aws_s3_bucket.data[0].arn]
  }
  statement {
    sid = "S3Objects"
    actions = [
      "s3:GetObject",
      "s3:PutObject",
      "s3:DeleteObject",
    ]
    resources = ["${aws_s3_bucket.data[0].arn}/*"]
  }
}

resource "aws_iam_role_policy" "msf" {
  count  = var.enable_msf && var.enable_s3 ? 1 : 0
  name   = "${local.name}-msf"
  role   = aws_iam_role.msf[0].id
  policy = data.aws_iam_policy_document.msf[0].json
}

resource "aws_kinesisanalyticsv2_application" "flink" {
  count                 = var.enable_msf && var.enable_s3 ? 1 : 0
  name                  = "${local.name}-msf"
  runtime_environment   = var.flink_runtime
  service_execution_role = aws_iam_role.msf[0].arn
  tags                  = local.tags
}
