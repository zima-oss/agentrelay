# agentrelay on Lambda: one binary, two functions.
#
#   http    behind a public Function URL: the REST API and MCP. It submits
#           tasks (DynamoDB + SQS) and waits for them by reading the store.
#   worker  fed by the task queue (an SQS event source mapping): runs one
#           task per message, run_code calls as Fargate tasks.
#
# Both run outside any VPC: they reach AWS APIs over the internet like any
# client, so there is no NAT. Idle, both cost nothing; billed per request and
# per GB-second while they run (arm64, 256 MB: about $0.0000033 a second).

data "aws_caller_identity" "current" {}
data "aws_partition" "current" {}

locals {
  account = data.aws_caller_identity.current.account_id
  # A Function URL's host, unknown until it exists; the guard takes the
  # whole Lambda URL domain of the region (the bearer token still applies).
  url_hosts = "*.lambda-url.${var.region}.on.aws"
  spans_on  = var.traces_enabled
  lambda_env = merge(
    {
      AGENTRELAY_DYNAMODB_TABLE     = aws_dynamodb_table.events.name
      AGENTRELAY_SQS_QUEUE_URL      = aws_sqs_queue.tasks.url
      AGENTRELAY_SECRET_ARN         = aws_secretsmanager_secret.app.arn
      AGENTRELAY_ALLOWED_HOSTS      = local.url_hosts
      AGENTRELAY_LOG_FORMAT         = "json"
      AGENTRELAY_TASK_TIMEOUT       = "${var.task_timeout_seconds}s"
      AGENTRELAY_SANDBOX            = "ecs"
      AGENTRELAY_ECS_CLUSTER        = aws_ecs_cluster.sandbox.name
      AGENTRELAY_ECS_TASK_PYTHON    = aws_ecs_task_definition.sandbox["python"].family
      AGENTRELAY_ECS_TASK_NODE      = aws_ecs_task_definition.sandbox["node"].family
      AGENTRELAY_ECS_SUBNETS        = aws_subnet.sandbox.id
      AGENTRELAY_ECS_SECURITY_GROUP = aws_security_group.sandbox_task.id
      AGENTRELAY_ECS_LOG_GROUP      = aws_cloudwatch_log_group.sandbox.name
      OTEL_SERVICE_NAME             = var.name
    },
    local.spans_on ? {
      OTEL_EXPORTER_OTLP_TRACES_ENDPOINT = "https://xray.${var.region}.amazonaws.com/v1/traces"
      AGENTRELAY_XRAY_LOG_GROUP          = aws_cloudwatch_log_group.spans.name
    } : {},
  )
  # The worker gets the whole task, the HTTP function the longest wait a
  # tool makes (solve: 5 min + 10 s); both stay below the queue's
  # visibility timeout (task timeout + 60 s), as Lambda requires.
  lambda_timeout = var.task_timeout_seconds + 30
}

# ---- the secret ----

# One secret, a JSON object: {"anthropic_api_key": "...", "auth_token": "..."}.
# Terraform makes it empty; the operator puts the value in with the CLI, so it
# never lands in Terraform's state. $0.40 a month, plus $0.05 per 10,000 reads
# (one read per cold start).
resource "aws_secretsmanager_secret" "app" {
  name        = "${var.name}/app"
  description = "agentrelay: anthropic_api_key and auth_token, as JSON"
  # 0: deleted at once on destroy, so a destroy and a new apply can reuse
  # the name. The value has to be put back.
  recovery_window_in_days = 0
}

# ---- logs ----

resource "aws_cloudwatch_log_group" "lambda" {
  for_each          = toset(["http", "worker"])
  name              = "/aws/lambda/${var.name}-${each.key}"
  retention_in_days = 7
}

# X-Ray writes our spans here (the x-aws-log-group header): no Transaction
# Search needed. The group must exist before the first span.
resource "aws_cloudwatch_log_group" "spans" {
  name              = "/${var.name}/spans"
  retention_in_days = 7
}

# ---- roles ----

data "aws_iam_policy_document" "lambda_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    # No aws:SourceAccount condition: Lambda's docs do not promise it is
    # set when the service assumes an execution role, and a condition that
    # never matches would fail CreateFunction. iam:PassRole is the guard.
    principals {
      type        = "Service"
      identifiers = ["lambda.amazonaws.com"]
    }
  }
}

resource "aws_iam_role" "lambda" {
  for_each           = toset(["http", "worker"])
  name               = "${var.name}-${each.key}"
  assume_role_policy = data.aws_iam_policy_document.lambda_assume.json
}

# What both functions need: their own logs, the secret, the spans.
data "aws_iam_policy_document" "lambda_common" {
  for_each = toset(["http", "worker"])

  statement {
    sid       = "OwnLogs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.lambda[each.key].arn}:*"]
  }

  statement {
    sid       = "Secret"
    actions   = ["secretsmanager:GetSecretValue"]
    resources = [aws_secretsmanager_secret.app.arn]
  }

  # PutTraceSegments has no resource type: "*" is the only form IAM takes.
  statement {
    sid       = "Traces"
    actions   = ["xray:PutTraceSegments"]
    resources = ["*"]
  }

  statement {
    sid       = "Spans"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = [aws_cloudwatch_log_group.spans.arn, "${aws_cloudwatch_log_group.spans.arn}:*"]
  }
}

resource "aws_iam_role_policy" "lambda_common" {
  for_each = toset(["http", "worker"])
  name     = "common"
  role     = aws_iam_role.lambda[each.key].id
  policy   = data.aws_iam_policy_document.lambda_common[each.key].json
}

# The HTTP function submits and reads: no receiving or deleting messages.
data "aws_iam_policy_document" "http" {
  statement {
    sid = "EventStore"
    actions = [
      "dynamodb:ConditionCheckItem",
      "dynamodb:PutItem",
      "dynamodb:Query",
      "dynamodb:Scan",
    ]
    resources = [aws_dynamodb_table.events.arn]
  }

  statement {
    sid       = "Submit"
    actions   = ["sqs:SendMessage"]
    resources = [aws_sqs_queue.tasks.arn]
  }
}

resource "aws_iam_role_policy" "http" {
  name   = "submit"
  role   = aws_iam_role.lambda["http"].id
  policy = data.aws_iam_policy_document.http.json
}

# The worker: the relay policy (main.tf), what the event source mapping
# calls on its behalf, and the sandbox.
resource "aws_iam_role_policy_attachment" "worker_relay" {
  role       = aws_iam_role.lambda["worker"].name
  policy_arn = aws_iam_policy.relay.arn
}

data "aws_iam_policy_document" "worker" {
  statement {
    sid       = "EventSourceMapping"
    actions   = ["sqs:GetQueueAttributes", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:ChangeMessageVisibility"]
    resources = [aws_sqs_queue.tasks.arn]
  }

  # Start the two sandbox task definitions (any revision), on our cluster only.
  statement {
    sid       = "RunSandbox"
    actions   = ["ecs:RunTask"]
    resources = [for td in aws_ecs_task_definition.sandbox : "arn:${data.aws_partition.current.partition}:ecs:${var.region}:${local.account}:task-definition/${td.family}:*"]
    condition {
      test     = "ArnEquals"
      variable = "ecs:cluster"
      values   = [aws_ecs_cluster.sandbox.arn]
    }
  }

  statement {
    sid       = "WatchSandbox"
    actions   = ["ecs:DescribeTasks", "ecs:StopTask"]
    resources = ["arn:${data.aws_partition.current.partition}:ecs:${var.region}:${local.account}:task/${aws_ecs_cluster.sandbox.name}/*"]
    condition {
      test     = "ArnEquals"
      variable = "ecs:cluster"
      values   = [aws_ecs_cluster.sandbox.arn]
    }
  }

  # RunTask hands the execution role to ECS; only to ECS.
  statement {
    sid       = "PassExecutionRole"
    actions   = ["iam:PassRole"]
    resources = [aws_iam_role.sandbox_execution.arn]
    condition {
      test     = "StringEquals"
      variable = "iam:PassedToService"
      values   = ["ecs-tasks.amazonaws.com"]
    }
  }

  statement {
    sid       = "SandboxOutput"
    actions   = ["logs:GetLogEvents"]
    resources = ["${aws_cloudwatch_log_group.sandbox.arn}:log-stream:*"]
  }
}

resource "aws_iam_role_policy" "worker" {
  name   = "worker"
  role   = aws_iam_role.lambda["worker"].id
  policy = data.aws_iam_policy_document.worker.json
}

# ---- the functions ----

resource "aws_lambda_function" "app" {
  for_each = toset(["http", "worker"])

  function_name    = "${var.name}-${each.key}"
  role             = aws_iam_role.lambda[each.key].arn
  filename         = var.lambda_zip
  source_code_hash = filebase64sha256(var.lambda_zip)
  runtime          = "provided.al2023"
  handler          = "bootstrap"
  architectures    = ["arm64"]
  memory_size      = 256
  timeout          = local.lambda_timeout

  environment {
    variables = merge(local.lambda_env, { AGENTRELAY_MODE = "lambda-${each.key}" })
  }

  logging_config {
    log_format = "Text" # the app writes JSON lines itself
    log_group  = aws_cloudwatch_log_group.lambda[each.key].name
  }

  # Policies first: a cold start reads the secret at once.
  depends_on = [aws_iam_role_policy.lambda_common, aws_iam_role_policy.http, aws_iam_role_policy.worker]
}

# Public URL, no IAM auth: Claude Code cannot sign SigV4. The app checks a
# bearer token (auth_token in the secret) on every route but /healthz.
resource "aws_lambda_function_url" "http" {
  function_name      = aws_lambda_function.app["http"].function_name
  authorization_type = "NONE"
  invoke_mode        = "BUFFERED" # MCP answers with plain JSON, no streams
}

# A NONE Function URL needs both grants to anyone (the second since 2025).
resource "aws_lambda_permission" "url" {
  statement_id           = "FunctionURLAllowPublicAccess"
  action                 = "lambda:InvokeFunctionUrl"
  function_name          = aws_lambda_function.app["http"].function_name
  principal              = "*"
  function_url_auth_type = "NONE"
}

resource "aws_lambda_permission" "url_invoke" {
  statement_id             = "FunctionURLInvokeAllowPublicAccess"
  action                   = "lambda:InvokeFunction"
  function_name            = aws_lambda_function.app["http"].function_name
  principal                = "*"
  invoked_via_function_url = true
}

# One message per invocation; a failed task goes back to the queue alone
# (ReportBatchItemFailures). At most two workers at once: two Fargate runs
# at a time, and a cap on what a flood of tasks can cost.
resource "aws_lambda_event_source_mapping" "tasks" {
  event_source_arn        = aws_sqs_queue.tasks.arn
  function_name           = aws_lambda_function.app["worker"].arn
  batch_size              = 1
  function_response_types = ["ReportBatchItemFailures"]

  scaling_config {
    maximum_concurrency = 2
  }
}
