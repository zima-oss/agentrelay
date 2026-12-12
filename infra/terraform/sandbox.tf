# The Fargate sandbox: run_code as one short ECS task per run, started by the
# worker with RunTask (internal/sandbox/ecs). No service, nothing running
# between runs. A run costs Fargate's one-minute minimum or more:
# 0.25 vCPU + 0.5 GB on arm64 is about $0.0098 an hour, so about $0.0002 a run.
#
# The task reaches nothing but what it needs to start: a VPC with no internet
# gateway and no NAT, one private subnet, and a security group whose only way
# out is HTTPS to the VPC endpoints (ECR, Logs) and to S3 for the image layers.
# The code inside gets no AWS credentials: the task has no task role.

resource "aws_vpc" "sandbox" {
  cidr_block           = "10.42.0.0/24"
  enable_dns_support   = true # both, for the endpoints' private DNS names
  enable_dns_hostnames = true
  tags                 = { Name = "${var.name}-sandbox" }
}

resource "aws_subnet" "sandbox" {
  vpc_id               = aws_vpc.sandbox.id
  cidr_block           = "10.42.0.0/25"
  availability_zone_id = var.sandbox_az_id
  tags                 = { Name = "${var.name}-sandbox" }
}

# The subnet's own route table: the local route and the S3 gateway, nothing else.
resource "aws_route_table" "sandbox" {
  vpc_id = aws_vpc.sandbox.id
  tags   = { Name = "${var.name}-sandbox" }
}

resource "aws_route_table_association" "sandbox" {
  subnet_id      = aws_subnet.sandbox.id
  route_table_id = aws_route_table.sandbox.id
}

# The default security group allows all traffic inside itself; leave it
# with no rules at all, so nothing ends up in it by accident.
resource "aws_default_security_group" "sandbox" {
  vpc_id = aws_vpc.sandbox.id
}

resource "aws_security_group" "sandbox_task" {
  name        = "${var.name}-sandbox-task"
  description = "Sandbox tasks: HTTPS to the endpoints and S3 only"
  vpc_id      = aws_vpc.sandbox.id
}

resource "aws_security_group" "endpoints" {
  name        = "${var.name}-endpoints"
  description = "VPC interface endpoints: HTTPS from sandbox tasks"
  vpc_id      = aws_vpc.sandbox.id
}

resource "aws_vpc_security_group_egress_rule" "task_to_endpoints" {
  security_group_id            = aws_security_group.sandbox_task.id
  referenced_security_group_id = aws_security_group.endpoints.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

resource "aws_vpc_security_group_egress_rule" "task_to_s3" {
  security_group_id = aws_security_group.sandbox_task.id
  prefix_list_id    = aws_vpc_endpoint.s3.prefix_list_id
  ip_protocol       = "tcp"
  from_port         = 443
  to_port           = 443
}

resource "aws_vpc_security_group_ingress_rule" "endpoints_from_tasks" {
  security_group_id            = aws_security_group.endpoints.id
  referenced_security_group_id = aws_security_group.sandbox_task.id
  ip_protocol                  = "tcp"
  from_port                    = 443
  to_port                      = 443
}

# S3 gateway endpoint (free): ECR keeps image layers in S3. Its policy lets
# the VPC read ECR's layer bucket and nothing else in S3.
resource "aws_vpc_endpoint" "s3" {
  vpc_id            = aws_vpc.sandbox.id
  service_name      = "com.amazonaws.${var.region}.s3"
  vpc_endpoint_type = "Gateway"
  route_table_ids   = [aws_route_table.sandbox.id]
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Sid       = "EcrLayers"
      Effect    = "Allow"
      Principal = "*"
      Action    = "s3:GetObject"
      Resource  = "arn:${data.aws_partition.current.partition}:s3:::prod-${var.region}-starport-layer-bucket/*"
    }]
  })
}

# The hourly part: three interface endpoints, $0.01 an hour each in one AZ
# (plus $0.01 per GB through them). Only while sandbox_enabled is true.
resource "aws_vpc_endpoint" "interface" {
  for_each = var.sandbox_enabled ? toset(["ecr.api", "ecr.dkr", "logs"]) : toset([])

  vpc_id              = aws_vpc.sandbox.id
  service_name        = "com.amazonaws.${var.region}.${each.key}"
  vpc_endpoint_type   = "Interface"
  subnet_ids          = [aws_subnet.sandbox.id]
  security_group_ids  = [aws_security_group.endpoints.id]
  private_dns_enabled = true
  tags                = { Name = "${var.name}-${each.key}" }
}

# ---- images ----

# Private copies of the pinned Docker Hub images (`just image-mirror`):
# Fargate here cannot reach Docker Hub. Storage: about 0.1 GB, $0.01 a month.
resource "aws_ecr_repository" "sandbox" {
  for_each             = var.sandbox_image_tags
  name                 = "${var.name}/sandbox-${each.key}"
  image_tag_mutability = "IMMUTABLE"
  force_delete         = true # destroy takes the copies with it
}

# ---- the tasks ----

resource "aws_ecs_cluster" "sandbox" {
  name = "${var.name}-sandbox"
  # Container Insights costs per metric; off.
  setting {
    name  = "containerInsights"
    value = "disabled"
  }
}

resource "aws_cloudwatch_log_group" "sandbox" {
  name              = "/${var.name}/sandbox"
  retention_in_days = 7
}

data "aws_iam_policy_document" "ecs_tasks_assume" {
  statement {
    actions = ["sts:AssumeRole"]
    principals {
      type        = "Service"
      identifiers = ["ecs-tasks.amazonaws.com"]
    }
    condition {
      test     = "StringEquals"
      variable = "aws:SourceAccount"
      values   = [local.account]
    }
  }
}

# The role ECS itself uses to start a task: pull the image, open the log
# stream. The code in the container never sees it.
resource "aws_iam_role" "sandbox_execution" {
  name               = "${var.name}-sandbox-execution"
  assume_role_policy = data.aws_iam_policy_document.ecs_tasks_assume.json
}

data "aws_iam_policy_document" "sandbox_execution" {
  # GetAuthorizationToken has no resource type: "*" is the only form.
  statement {
    sid       = "EcrLogin"
    actions   = ["ecr:GetAuthorizationToken"]
    resources = ["*"]
  }

  statement {
    sid       = "EcrPull"
    actions   = ["ecr:BatchGetImage", "ecr:GetDownloadUrlForLayer"]
    resources = [for repo in aws_ecr_repository.sandbox : repo.arn]
  }

  statement {
    sid       = "Logs"
    actions   = ["logs:CreateLogStream", "logs:PutLogEvents"]
    resources = ["${aws_cloudwatch_log_group.sandbox.arn}:*"]
  }
}

resource "aws_iam_role_policy" "sandbox_execution" {
  name   = "pull-and-log"
  role   = aws_iam_role.sandbox_execution.id
  policy = data.aws_iam_policy_document.sandbox_execution.json
}

# One task definition per language. The worker overrides the command (the
# wrapper in internal/sandbox/ecs) and the environment (the code).
#
# Not readonlyRootFilesystem: a Fargate bind volume for /tmp is owned by
# root (0755), so user 65534 could not write it. The image's own /tmp is
# world-writable (1777), and as 65534 nothing else on the root is.
resource "aws_ecs_task_definition" "sandbox" {
  for_each = var.sandbox_image_tags

  family                   = "${var.name}-sandbox-${each.key}"
  requires_compatibilities = ["FARGATE"]
  network_mode             = "awsvpc"
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.sandbox_execution.arn
  # No task_role_arn: the code gets no AWS credentials.

  runtime_platform {
    operating_system_family = "LINUX"
    cpu_architecture        = "ARM64"
  }

  container_definitions = jsonencode([{
    name      = "sandbox"
    image     = "${aws_ecr_repository.sandbox[each.key].repository_url}:${each.value}"
    essential = true
    user      = "65534:65534"
    command   = ["sh", "-c", "echo 'started without the agentrelay override' >&2; exit 64"]
    linuxParameters = {
      initProcessEnabled = true # reaps what the code forks
      capabilities       = { drop = ["ALL"] }
    }
    logConfiguration = {
      logDriver = "awslogs"
      options = {
        awslogs-group         = aws_cloudwatch_log_group.sandbox.name
        awslogs-region        = var.region
        awslogs-stream-prefix = "run" # internal/sandbox/ecs StreamPrefix
      }
    }
  }])
}
