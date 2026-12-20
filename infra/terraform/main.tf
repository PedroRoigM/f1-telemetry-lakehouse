terraform {
  required_version = ">= 1.7.0"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
  }
}

provider "aws" {
  region = var.aws_region
}

resource "aws_s3_bucket" "lakehouse_warehouse" {
  bucket = "${var.project_prefix}-warehouse-${var.environment}"
}

resource "aws_s3_bucket_versioning" "lakehouse_versioning" {
  bucket = aws_s3_bucket.lakehouse_warehouse.id
  versioning_configuration {
    status = "Enabled"
  }
}

resource "aws_s3_bucket_public_access_block" "lakehouse_block_public" {
  bucket                  = aws_s3_bucket.lakehouse_warehouse.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_glue_catalog_database" "f1_silver" {
  name         = "${replace(var.project_prefix, "-", "_")}_silver_${var.environment}"
  location_uri = "s3://${aws_s3_bucket.lakehouse_warehouse.bucket}/silver/"
}

resource "aws_glue_catalog_database" "f1_gold" {
  name         = "${replace(var.project_prefix, "-", "_")}_gold_${var.environment}"
  location_uri = "s3://${aws_s3_bucket.lakehouse_warehouse.bucket}/gold/"
}

resource "aws_athena_workgroup" "analytics" {
  name = "${var.project_prefix}-analytics-${var.environment}"

  configuration {
    enforce_workgroup_configuration = true
    result_configuration {
      output_location = "s3://${aws_s3_bucket.lakehouse_warehouse.bucket}/athena-results/"
    }
  }
}
