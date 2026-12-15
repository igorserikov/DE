terraform {
  required_providers {
    local = {
      source  = "hashicorp/local"
      version = "~> 2.5"
    }
  }
}

locals {
  project     = "demo"
  environment = "dev"
  filename    = "${local.project}-${local.environment}.txt"
  content     = "Project: ${local.project}"
}

variable "file_content" {
  default = "Hello Terraform!"
}

resource "local_file" "sec" {
  filename = local.filename
  content  = "This is my second file"
}

output "file_name" {
  value = local_file.sec.filename
}
