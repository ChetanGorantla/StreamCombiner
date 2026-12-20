# The output as a table for the reconcile Lambda (HANDOFF.md 9). Partition
# projection: run_id is injected (every query names it), so no crawler or
# partition maintenance. Only the columns reconciliation reads are declared;
# the JSON SerDe ignores the rest.
locals {
  athena_actions = ["athena:StartQueryExecution", "athena:GetQueryExecution", "athena:GetQueryResults", "athena:GetWorkGroup"]
  glue_actions   = ["glue:GetDatabase", "glue:GetTable", "glue:GetPartition", "glue:GetPartitions"]
  glue_resources = [
    "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:catalog",
    "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:database/${aws_glue_catalog_database.this.name}",
    "arn:aws:glue:${var.region}:${data.aws_caller_identity.me.account_id}:table/${aws_glue_catalog_database.this.name}/${aws_glue_catalog_table.output.name}",
  ]
  output_columns = {
    status                   = "string"
    click_id                 = "string"
    campaign_id              = "bigint"
    cost_micros              = "bigint"
    click_time_ms            = "bigint"
    batch_seq                = "bigint"
    cover_start_imp_offset   = "bigint"
    cover_start_click_offset = "bigint"
    end_imp_offset           = "bigint"
    end_click_offset         = "bigint"
    in_impressions           = "bigint"
    in_clicks                = "bigint"
    in_heartbeats            = "bigint"
    in_quarantined           = "bigint"
    billable                 = "bigint"
    non_billable             = "bigint"
    unjoined                 = "bigint"
    invalid                  = "bigint"
    quarantined              = "bigint"
    pending_clicks           = "bigint"
  }
}

resource "aws_glue_catalog_database" "this" {
  name = replace(var.name, "-", "_")
}

resource "aws_glue_catalog_table" "output" {
  name          = "output"
  database_name = aws_glue_catalog_database.this.name
  table_type    = "EXTERNAL_TABLE"
  parameters = {
    classification              = "json"
    "projection.enabled"        = "true"
    "projection.run_id.type"    = "injected"
    "storage.location.template" = "s3://${aws_s3_bucket.data.id}/$${run_id}/output/v2/"
  }
  partition_keys {
    name = "run_id"
    type = "string"
  }
  storage_descriptor {
    location      = "s3://${aws_s3_bucket.data.id}/"
    input_format  = "org.apache.hadoop.mapred.TextInputFormat"
    output_format = "org.apache.hadoop.hive.ql.io.HiveIgnoreKeyTextOutputFormat"
    ser_de_info {
      serialization_library = "org.openx.data.jsonserde.JsonSerDe"
    }
    dynamic "columns" {
      for_each = local.output_columns
      content {
        name = columns.key
        type = columns.value
      }
    }
  }
}

resource "aws_athena_workgroup" "this" {
  name          = var.name
  force_destroy = true
  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.ops.id}/athena-results/"
    }
  }
}
