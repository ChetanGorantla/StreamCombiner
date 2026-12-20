# The reconcile Lambda on a 5-minute EventBridge schedule (HANDOFF.md 9). It
# runs in the VPC to reach Redis.
resource "aws_iam_role" "lambda" {
  name = "${var.name}-reconcile"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "lambda.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "lambda_vpc" {
  role       = aws_iam_role.lambda.name
  policy_arn = "arn:aws:iam::aws:policy/service-role/AWSLambdaVPCAccessExecutionRole"
}

resource "aws_iam_role_policy" "lambda" {
  role = aws_iam_role.lambda.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = local.athena_actions, Resource = aws_athena_workgroup.this.arn },
      { Effect = "Allow", Action = local.glue_actions, Resource = local.glue_resources },
      # Athena reads the output and writes results with the caller's rights.
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = [aws_s3_bucket.data.arn, aws_s3_bucket.ops.arn] },
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = "${aws_s3_bucket.data.arn}/*" },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject", "s3:AbortMultipartUpload"], Resource = "${aws_s3_bucket.ops.arn}/athena-results/*" },
      { Effect = "Allow", Action = "cloudwatch:PutMetricData", Resource = "*", Condition = { StringEquals = { "cloudwatch:namespace" = "Reconcile" } } },
    ]
  })
}

resource "aws_cloudwatch_log_group" "reconcile" {
  name              = "/aws/lambda/${var.name}-reconcile"
  retention_in_days = 7
}

resource "aws_lambda_function" "reconcile" {
  function_name    = "${var.name}-reconcile"
  role             = aws_iam_role.lambda.arn
  runtime          = "provided.al2023"
  architectures    = ["arm64"]
  handler          = "bootstrap"
  filename         = var.lambda_zip_path
  source_code_hash = filebase64sha256(var.lambda_zip_path)
  memory_size      = 512
  timeout          = 300
  vpc_config {
    subnet_ids         = [aws_subnet.public.id]
    security_group_ids = [aws_security_group.lambda.id]
  }
  environment {
    variables = {
      RUN_ID           = var.run_id
      REDIS_ADDR       = "${local.infra_ip}:6379"
      ATHENA_DATABASE  = aws_glue_catalog_database.this.name
      ATHENA_TABLE     = aws_glue_catalog_table.output.name
      ATHENA_WORKGROUP = aws_athena_workgroup.this.name
      LATENESS_MS      = "5000"  # L, as the workers' default
      GRACE_MS         = "10000" # G
    }
  }
  depends_on = [aws_cloudwatch_log_group.reconcile, aws_iam_role_policy_attachment.lambda_vpc]
}

resource "aws_cloudwatch_event_rule" "reconcile" {
  name                = "${var.name}-reconcile"
  schedule_expression = "rate(5 minutes)"
}

resource "aws_cloudwatch_event_target" "reconcile" {
  rule = aws_cloudwatch_event_rule.reconcile.name
  arn  = aws_lambda_function.reconcile.arn
}

resource "aws_lambda_permission" "events" {
  statement_id  = "events"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.reconcile.function_name
  principal     = "events.amazonaws.com"
  source_arn    = aws_cloudwatch_event_rule.reconcile.arn
}
