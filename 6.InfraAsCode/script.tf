terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
  required_version = ">= 1.6.0"
}

provider "aws" {
  region = var.region
}

variable "region"      { type = string }
variable "role_arn"    { type = string }
variable "job_name"    { type = string   default = "etl-clientes" }
variable "script_s3"   { type = string }
variable "temp_dir_s3" { type = string }

resource "aws_glue_job" "etl_clientes" {
  name               = var.job_name
  role_arn           = var.role_arn
  glue_version       = "5.0"
  number_of_workers  = 10
  worker_type        = "G.1X"

  command {
    name            = "glueetl"
    script_location = var.script_s3
    python_version  = "3"
  }

  default_arguments = {
    "--enable-glue-datacatalog" = "true"
    "--TempDir"                 = var.temp_dir_s3
    "--job-bookmark-option"     = "job-bookmark-enable"
  }

  tags = {
    projeto = "teste_eng_dados"
  }
}