# Optional Kinesis Data Streams — video sources (25:21). enable_kinesis defaults to false.
# The recording uses temp_stream / humidity_stream / energy_stream; this bake-off
# uses the shared clickstream + iot schema from amazon-managed-flink.

resource "aws_kinesis_stream" "clickstream" {
  count            = var.enable_kinesis ? 1 : 0
  name             = "${local.name}-clickstream"
  retention_period = 24
  shard_count      = var.kinesis_stream_mode == "PROVISIONED" ? var.kinesis_shard_count : null
  stream_mode_details {
    stream_mode = var.kinesis_stream_mode
  }
  tags = local.tags
}

resource "aws_kinesis_stream" "iot" {
  count            = var.enable_kinesis ? 1 : 0
  name             = "${local.name}-iot"
  retention_period = 24
  shard_count      = var.kinesis_stream_mode == "PROVISIONED" ? var.kinesis_shard_count : null
  stream_mode_details {
    stream_mode = var.kinesis_stream_mode
  }
  tags = local.tags
}
