variable "aws_region" {
  description = "AWS region for the Lakehouse deployment."
  type        = string
  default     = "eu-west-1"
}

variable "project_prefix" {
  description = "Resource naming prefix."
  type        = string
  default     = "f1-telemetry-lakehouse"
}

variable "environment" {
  description = "Target environment (dev, staging, prod)."
  type        = string
  default     = "dev"
}
