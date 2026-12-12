terraform {
  required_version = ">= 1.10"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 6.75"
    }
  }

  # State stays local (gitignored): one person applies from one machine,
  # and no CI applies. An S3 backend (with lockfile locking) earns its place
  # only when a second applier appears; see ADR 0012.
}

provider "aws" {
  region = var.region

  # Every resource carries the project tag: cost reports and clean-up
  # find everything by it.
  default_tags {
    tags = {
      project = "agentrelay"
    }
  }
}
