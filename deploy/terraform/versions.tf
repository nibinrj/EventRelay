terraform {
  required_version = ">= 1.6.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.70"
    }
  }

  # Configure remote S3 backend in production:
  # backend "s3" {
  #   bucket         = "eventrelay-tfstate-<account-id>"
  #   key            = "prod/terraform.tfstate"
  #   region         = "us-east-1"
  #   dynamodb_table = "eventrelay-tfstate-lock"
  #   encrypt        = true
  # }
}

provider "aws" {
  region = var.aws_region

  default_tags {
    tags = {
      Project     = "EventRelay"
      Environment = var.environment
      ManagedBy   = "Terraform"
    }
  }
}
