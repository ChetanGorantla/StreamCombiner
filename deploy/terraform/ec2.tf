# Two instances: infra (Kafka, Redis) and app (3 workers, the generator, the
# dashboard), all as Docker containers. The app's images come from the ops
# bucket (built locally by `make aws-build`, arm64 like Graviton).
data "aws_ssm_parameter" "al2023" {
  name = "/aws/service/ami-amazon-linux-latest/al2023-ami-kernel-default-arm64"
}

locals {
  # Fixed, so the app's config can name the broker before infra boots.
  infra_ip = cidrhost(aws_subnet.public.cidr_block, 10)
  worker_json = jsonencode({
    run_id       = var.run_id
    core         = { num_partitions = var.partitions }
    brokers      = "${local.infra_ip}:9092"
    redis_addr   = "${local.infra_ip}:6379"
    aws_region   = var.region
    bucket       = aws_s3_bucket.data.id
    table        = aws_dynamodb_table.partitions.name
    admin_addr   = "0.0.0.0:9100"
    metrics_addr = "0.0.0.0:9101"
  })
}

resource "aws_iam_role" "instance" {
  name = "${var.name}-instance"
  assume_role_policy = jsonencode({
    Version   = "2012-10-17"
    Statement = [{ Effect = "Allow", Action = "sts:AssumeRole", Principal = { Service = "ec2.amazonaws.com" } }]
  })
}

resource "aws_iam_role_policy_attachment" "ssm" {
  role       = aws_iam_role.instance.name
  policy_arn = "arn:aws:iam::aws:policy/AmazonSSMManagedInstanceCore"
}

# Workers: output, checkpoints, ownership. Tools on the app instance
# (reconcile, rebuild-spend) read the same, and query Athena.
resource "aws_iam_role_policy" "instance" {
  role = aws_iam_role.instance.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      { Effect = "Allow", Action = ["s3:ListBucket", "s3:GetBucketLocation"], Resource = [aws_s3_bucket.data.arn, aws_s3_bucket.ops.arn] },
      { Effect = "Allow", Action = ["s3:GetObject", "s3:PutObject"], Resource = ["${aws_s3_bucket.data.arn}/*", "${aws_s3_bucket.ops.arn}/athena-results/*"] },
      { Effect = "Allow", Action = ["s3:GetObject"], Resource = ["${aws_s3_bucket.ops.arn}/artifacts/*", "${aws_s3_bucket.ops.arn}/deploy/*"] },
      { Effect = "Allow", Action = ["dynamodb:GetItem", "dynamodb:UpdateItem"], Resource = aws_dynamodb_table.partitions.arn },
      { Effect = "Allow", Action = local.athena_actions, Resource = aws_athena_workgroup.this.arn },
      { Effect = "Allow", Action = local.glue_actions, Resource = local.glue_resources },
    ]
  })
}

resource "aws_iam_instance_profile" "instance" {
  name = "${var.name}-instance"
  role = aws_iam_role.instance.name
}

resource "aws_instance" "infra" {
  ami                    = data.aws_ssm_parameter.al2023.value
  instance_type          = var.infra_instance_type
  subnet_id              = aws_subnet.public.id
  private_ip             = local.infra_ip
  vpc_security_group_ids = [aws_security_group.infra.id]
  iam_instance_profile   = aws_iam_instance_profile.instance.name
  root_block_device {
    volume_size = 20
    volume_type = "gp3"
  }
  metadata_options {
    http_tokens = "required"
  }
  user_data = templatefile("${path.module}/templates/infra.sh.tftpl", {
    ops_bucket = aws_s3_bucket.ops.id
    infra_ip   = local.infra_ip
    partitions = var.partitions
  })
  user_data_replace_on_change = true
  depends_on                  = [aws_s3_object.create_topics, aws_vpc_endpoint.gateway]
  tags                        = { Name = "${var.name}-infra" }
}

resource "aws_instance" "app" {
  ami                    = data.aws_ssm_parameter.al2023.value
  instance_type          = var.app_instance_type
  subnet_id              = aws_subnet.public.id
  vpc_security_group_ids = [aws_security_group.app.id]
  iam_instance_profile   = aws_iam_instance_profile.instance.name
  root_block_device {
    volume_size = 20
    volume_type = "gp3"
  }
  metadata_options {
    http_tokens = "required"
    # The workers reach the instance role from inside containers (one hop
    # more than the host).
    http_put_response_hop_limit = 2
  }
  user_data = templatefile("${path.module}/templates/app.sh.tftpl", {
    ops_bucket  = aws_s3_bucket.ops.id
    infra_ip    = local.infra_ip
    region      = var.region
    run_id      = var.run_id
    partitions  = var.partitions
    rate        = var.impressions_per_sec
    worker_json = local.worker_json
    images_etag = filemd5(var.images_path) # new images replace the instance
  })
  user_data_replace_on_change = true
  depends_on                  = [aws_instance.infra, aws_vpc_endpoint.gateway, aws_s3_object.images]
  tags                        = { Name = "${var.name}-app" }
}
