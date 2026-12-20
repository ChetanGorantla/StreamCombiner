output "region" { value = var.region }
output "run_id" { value = var.run_id }
output "partitions" { value = var.partitions }
output "data_bucket" { value = aws_s3_bucket.data.id }
output "infra_instance_id" { value = aws_instance.infra.id }
output "app_instance_id" { value = aws_instance.app.id }
output "infra_ip" { value = local.infra_ip }
output "lambda" { value = aws_lambda_function.reconcile.function_name }
output "alarms" { value = [for a in aws_cloudwatch_metric_alarm.reconcile : a.alarm_name] }
output "athena" {
  value = {
    database  = aws_glue_catalog_database.this.name
    table     = aws_glue_catalog_table.output.name
    workgroup = aws_athena_workgroup.this.name
  }
}
output "dashboard_url" {
  value = var.admin_cidr == "" ? null : "http://${aws_instance.app.public_ip}:8080"
}
