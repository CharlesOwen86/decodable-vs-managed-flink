variable "project_name" {
  type        = string
  description = "Name prefix for AWS resources"
  default     = "decodable-msf"
}

variable "environment" {
  type        = string
  default     = "dev"
}

variable "aws_region" {
  type        = string
  default     = "us-east-1"
}

variable "bucket_name" {
  type        = string
  description = "Optional S3 bucket name. Leave empty to generate a unique name when enable_s3 is true."
  default     = ""
}

variable "enable_s3" {
  type        = bool
  description = "Create the lake/artifact bucket. Default off."
  default     = false
}

variable "enable_kinesis" {
  type        = bool
  description = "Create clickstream + iot Kinesis streams (video sources). Default off."
  default     = false
}

variable "kinesis_stream_mode" {
  type        = string
  description = "ON_DEMAND or PROVISIONED"
  default     = "ON_DEMAND"
}

variable "kinesis_shard_count" {
  type        = number
  description = "Used only when kinesis_stream_mode is PROVISIONED"
  default     = 1
}

variable "enable_msf" {
  type        = bool
  description = "Create a Managed Flink application stub. Default off. Requires enable_s3."
  default     = false
}

variable "flink_runtime" {
  type        = string
  default     = "FLINK-1_18"
}

variable "tags" {
  type    = map(string)
  default = {}
}
