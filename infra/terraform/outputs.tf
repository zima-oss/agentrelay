# The two values the relay needs, ready to export:
#   export AGENTRELAY_DYNAMODB_TABLE=$(terraform output -raw table_name)
#   export AGENTRELAY_SQS_QUEUE_URL=$(terraform output -raw queue_url)
output "table_name" {
  value = aws_dynamodb_table.events.name
}

output "queue_url" {
  value = aws_sqs_queue.tasks.url
}

output "dlq_url" {
  value = aws_sqs_queue.tasks_dlq.url
}

output "relay_policy_arn" {
  value = aws_iam_policy.relay.arn
}

# Where to reach it and what the operator fills in.
output "function_url" {
  description = "The MCP endpoint is this plus mcp (Claude Code: claude mcp add --transport http ...)."
  value       = aws_lambda_function_url.http.function_url
}

output "secret_arn" {
  value = aws_secretsmanager_secret.app.arn
}

output "sandbox_repositories" {
  value = { for lang, repo in aws_ecr_repository.sandbox : lang => "${repo.repository_url}:${var.sandbox_image_tags[lang]}" }
}

# The environment of the Fargate contract test (`just test-aws-sandbox`).
output "sandbox_env" {
  value = {
    AGENTRELAY_ECS_CLUSTER        = aws_ecs_cluster.sandbox.name
    AGENTRELAY_ECS_SUBNETS        = aws_subnet.sandbox.id
    AGENTRELAY_ECS_SECURITY_GROUP = aws_security_group.sandbox_task.id
    AGENTRELAY_ECS_LOG_GROUP      = aws_cloudwatch_log_group.sandbox.name
    AGENTRELAY_ECS_TASK_PYTHON    = aws_ecs_task_definition.sandbox["python"].family
    AGENTRELAY_ECS_TASK_NODE      = aws_ecs_task_definition.sandbox["node"].family
  }
}
