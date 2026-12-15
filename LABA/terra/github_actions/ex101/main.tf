terraform {
  required_version = ">= 1.10.0"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = ">= 5.0"
    }
  }

  # Create this bucket before the first run. See README.md.
  backend "s3" {
    bucket       = "sio-datalake"
    key          = "github-actions/ex101/terraform.tfstate"
    # Region where the Terraform state bucket lives; this is independent of var.aws_region.
    region       = "eu-north-1"
    use_lockfile = true
    encrypt      = true
  }
}

provider "aws" {
  region = var.aws_region
}

resource "aws_s3_bucket" "demo" {
  # Change this literal if the name is already taken in the global S3 namespace.
  bucket = "de-ex101-terraform-demo-20261215-a7c29f"

  tags = {
    Name        = "de-ex101-terraform-demo-20261215-a7c29f"
    Environment = "demo"
    ManagedBy   = "Terraform"
  }
}

resource "aws_s3_bucket_public_access_block" "demo" {
  bucket = aws_s3_bucket.demo.id

  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}
