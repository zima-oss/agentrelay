# The AWS data plane of agentrelay: the event table, the task queue with
# its dead-letter queue, and the least-privilege policy the relay runs
# with. Nothing here costs money while idle: the table is on-demand, SQS
# bills per request, and there is no NAT, load balancer or running service.

# Events, one item per event, keyed (stream, version). See
# internal/eventstore/dynamodb for how appends use it.
resource "aws_dynamodb_table" "events" {
  name         = "${var.name}-events"
  billing_mode = "PAY_PER_REQUEST" # on-demand: no provisioned capacity to pay for
  hash_key     = "stream"
  range_key    = "version"

  attribute {
    name = "stream"
    type = "S"
  }

  attribute {
    name = "version"
    type = "N"
  }

  # Encryption at rest with the AWS-owned key (the default, free). Point-in-
  # time recovery is off: it is billed per GB-month and this is a demo.
  server_side_encryption {
    enabled = false # false = AWS-owned key; true would mean a KMS key, billed
  }
  point_in_time_recovery {
    enabled = false
  }
}

# Messages that failed max_receives times wait here for a person.
resource "aws_sqs_queue" "tasks_dlq" {
  name                      = "${var.name}-tasks-dlq"
  message_retention_seconds = 1209600 # 14 days, the maximum
  sqs_managed_sse_enabled   = true
}

resource "aws_sqs_queue" "tasks" {
  name = "${var.name}-tasks"
  # A claimed message stays hidden this long. Longer than the longest task
  # plus a margin, or a second worker would get it while the first runs.
  visibility_timeout_seconds = var.task_timeout_seconds + 60
  receive_wait_time_seconds  = 20     # long polling by default
  message_retention_seconds  = 345600 # 4 days
  sqs_managed_sse_enabled    = true

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.tasks_dlq.arn
    maxReceiveCount     = var.max_receives
  })
}

# Only the task queue may send to the dead-letter queue.
resource "aws_sqs_queue_redrive_allow_policy" "tasks_dlq" {
  queue_url = aws_sqs_queue.tasks_dlq.id
  redrive_allow_policy = jsonencode({
    redrivePermission = "byQueue"
    sourceQueueArns   = [aws_sqs_queue.tasks.arn]
  })
}

# What the relay may do, and nothing more: the four DynamoDB actions the
# adapter sends (a transaction is checked as its ConditionCheck and Put
# parts) on this one table, and the four SQS actions on this one queue.
# No DeleteItem, no table or queue management, no wildcard resources.
data "aws_iam_policy_document" "relay" {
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
    sid = "TaskQueue"
    actions = [
      "sqs:SendMessage",
      "sqs:ReceiveMessage",
      "sqs:DeleteMessage",
      "sqs:ChangeMessageVisibility",
    ]
    resources = [aws_sqs_queue.tasks.arn]
  }
}

# Attached to the worker Lambda's role (lambda.tf). The by-hand tests run
# as the operator's own identity.
resource "aws_iam_policy" "relay" {
  name        = "${var.name}-relay"
  description = "agentrelay: read and append events, send and take tasks"
  policy      = data.aws_iam_policy_document.relay.json
}

# A guard on spend: mails at 80% of the forecast and 100% of the actual.
resource "aws_budgets_budget" "monthly" {
  count = var.budget_email == "" ? 0 : 1

  name         = "${var.name}-monthly"
  budget_type  = "COST"
  limit_amount = tostring(var.budget_usd)
  limit_unit   = "USD"
  time_unit    = "MONTHLY"

  cost_filter {
    name   = "TagKeyValue"
    values = ["user:project$agentrelay"]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 80
    threshold_type             = "PERCENTAGE"
    notification_type          = "FORECASTED"
    subscriber_email_addresses = [var.budget_email]
  }

  notification {
    comparison_operator        = "GREATER_THAN"
    threshold                  = 100
    threshold_type             = "PERCENTAGE"
    notification_type          = "ACTUAL"
    subscriber_email_addresses = [var.budget_email]
  }
}
