terraform {
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "= 4.67.0"
    }
  }
}

variable "endpoint" {
  type = string
}

provider "aws" {
  region                      = "us-east-1"
  access_key                  = "test"
  secret_key                  = "test"
  skip_credentials_validation = true
  skip_metadata_api_check     = true
  skip_requesting_account_id  = true

  endpoints {
    emr = var.endpoint
  }
}

# No auto_termination_policy: the v4.67 provider still calls
# GetAutoTerminationPolicy while refreshing this resource.
resource "aws_emr_cluster" "test" {
  name                              = "tf-auto-termination-read"
  release_label                     = "emr-6.10.0"
  service_role                      = "EMR_DefaultRole"
  applications                      = ["Spark"]
  keep_job_flow_alive_when_no_steps = true

  master_instance_group {
    instance_type = "m5.xlarge"
  }

  core_instance_group {
    instance_type  = "m5.xlarge"
    instance_count = 1
  }
}
