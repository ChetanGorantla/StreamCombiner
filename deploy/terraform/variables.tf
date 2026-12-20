variable "region" {
  type    = string
  default = "us-east-1"
}

variable "profile" {
  description = "AWS CLI profile to deploy with."
  type        = string
  default     = "streamcombiner"
}

variable "name" {
  description = "Prefix for every resource name."
  type        = string
  default     = "streamcombiner"
}

variable "run_id" {
  type    = string
  default = "aws"
}

variable "partitions" {
  description = "Partitions of both topics (HANDOFF.md 3.2 says 256 at load scale; 16 keeps the demo cheap, D-049)."
  type        = number
  default     = 16
}

variable "impressions_per_sec" {
  description = "Live generator rate."
  type        = number
  default     = 2000
}

variable "infra_instance_type" {
  description = "Kafka and Redis."
  type        = string
  default     = "t4g.medium"
}

variable "app_instance_type" {
  description = "Three workers, the generator and the dashboard. 8 GB: at 20K impressions/s the 1 h window's state plus a rebalance's restores exceeded 4 GB (t4g.medium OOM-killed the workers)."
  type        = string
  default     = "t4g.large"
}

variable "admin_cidr" {
  description = "If set (e.g. 203.0.113.7/32), opens the dashboard port 8080 to it. Empty: no inbound access; use SSM."
  type        = string
  default     = ""
}

variable "images_path" {
  description = "docker save of streamcombiner-worker and streamcombiner-go (make aws-build)."
  type        = string
  default     = "../../build/aws/images.tar.gz"
}

variable "lambda_zip_path" {
  description = "The reconcile Lambda (make aws-build)."
  type        = string
  default     = "../../build/aws/reconcile-lambda.zip"
}
