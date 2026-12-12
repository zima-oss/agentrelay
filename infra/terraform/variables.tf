variable "region" {
  description = "AWS region. The project rules pin it to us-east-1."
  type        = string
  default     = "us-east-1"

  validation {
    condition     = var.region == "us-east-1"
    error_message = "agentrelay runs in us-east-1 only."
  }
}

variable "name" {
  description = "Name prefix of every resource."
  type        = string
  default     = "agentrelay"
}

variable "task_timeout_seconds" {
  description = "The longest a task may run (the solve tool: 5 min). The queue's visibility timeout is set above it, so a running task's message is not handed to a second worker."
  type        = number
  default     = 300
}

variable "max_receives" {
  description = "Deliveries of one message before it moves to the dead-letter queue."
  type        = number
  default     = 5
}

variable "budget_email" {
  description = "If set, an AWS Budget of budget_usd a month mails this address at 80% (forecast) and 100% (actual). Budgets themselves are free. Activate the 'project' cost-allocation tag in Billing once it appears (up to 24 h after apply), or the budget reads $0."
  type        = string
  default     = ""
  sensitive   = true
}

variable "budget_usd" {
  description = "Monthly budget for the project tag, in USD."
  type        = number
  default     = 5
}

variable "lambda_zip" {
  description = "The Lambda package `just lambda-build` makes: the binary as `bootstrap`, linux/arm64."
  type        = string
  default     = "../../dist/agentrelay-lambda.zip"
}

variable "traces_enabled" {
  description = "Send spans to X-Ray's OTLP endpoint (into the spans log group: about $0.50 per GB ingested, a few KB per task)."
  type        = bool
  default     = true
}

variable "sandbox_enabled" {
  description = "The VPC interface endpoints the Fargate sandbox needs to pull images and write logs (ecr.api, ecr.dkr, logs). They are the one hourly cost here: 3 x $0.01/h, about $0.72 a day or $22 a month. Without them run_code fails with the image-pull reason; everything else works. Turn on to use run_code, off again after."
  type        = bool
  default     = false
}

variable "sandbox_az_id" {
  description = "The one availability zone of the sandbox subnet, by ID (names like us-east-1a map to different zones in each account; use1-az3 lacks Fargate). Each interface endpoint is billed per AZ."
  type        = string
  default     = "use1-az1"
}

variable "sandbox_image_tags" {
  description = "ECR tags of the sandbox images. `just image-mirror` pushes the pinned Docker Hub digests of internal/sandbox/docker under these tags; the repositories are immutable, so a tag always means one image."
  type        = map(string)
  default = {
    python = "3.14-alpine-fc403c2c50f4"
    node   = "24-alpine-0b019592717d"
  }
}
