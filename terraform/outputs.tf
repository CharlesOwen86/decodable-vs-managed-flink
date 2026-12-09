output "s3_bucket" {
  value       = try(aws_s3_bucket.data[0].id, null)
  description = "Null unless enable_s3 is true"
}

output "kinesis_clickstream" {
  value       = try(aws_kinesis_stream.clickstream[0].name, null)
  description = "Null unless enable_kinesis is true"
}

output "kinesis_iot" {
  value       = try(aws_kinesis_stream.iot[0].name, null)
  description = "Null unless enable_kinesis is true"
}

output "msf_application_name" {
  value       = try(aws_kinesisanalyticsv2_application.flink[0].name, null)
  description = "Null unless enable_msf and enable_s3 are true"
}

output "msf_role_arn" {
  value       = try(aws_iam_role.msf[0].arn, null)
  description = "Null unless enable_msf is true"
}
