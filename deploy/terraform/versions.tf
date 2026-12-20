# StreamCombiner on AWS (HANDOFF.md 1, phase 6). Local state; see README.md
# "AWS" for the build, apply, demo and destroy steps.
terraform {
  required_version = ">= 1.6"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.0"
    }
  }
}

provider "aws" {
  region  = var.region
  profile = var.profile
  default_tags {
    tags = { Project = var.name }
  }
}

data "aws_caller_identity" "me" {}
