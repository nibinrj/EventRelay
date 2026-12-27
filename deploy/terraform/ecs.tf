resource "aws_cloudwatch_log_group" "eventrelay" {
  name              = "/ecs/${local.name_prefix}"
  retention_in_days = var.environment == "prod" ? 30 : 7
}

resource "aws_ecs_cluster" "main" {
  name = "${local.name_prefix}-cluster"

  setting {
    name  = "containerInsights"
    value = "enabled"
  }
}

locals {
  redis_addr = "${aws_elasticache_cluster.redis.cache_nodes[0].address}:${aws_elasticache_cluster.redis.cache_nodes[0].port}"

  common_env = [
    { name = "REDIS_ADDR", value = local.redis_addr },
    { name = "KAFKA_BROKERS", value = var.kafka_brokers },
    { name = "KAFKA_TOPIC", value = var.kafka_topic },
    { name = "OTEL_EXPORTER_OTLP_ENDPOINT", value = var.otel_exporter_otlp_endpoint },
    { name = "SUBSCRIBER_CACHE_ENABLED", value = tostring(var.subscriber_cache_enabled) },
    { name = "SUBSCRIBER_INFLIGHT_CAP", value = tostring(var.subscriber_inflight_cap) },
  ]

  common_secrets = [
    { name = "DATABASE_URL", valueFrom = var.database_url_secret_arn },
    { name = "JWT_SECRET", valueFrom = var.jwt_secret_arn },
    { name = "ENCRYPTION_KEY", valueFrom = var.encryption_key_arn },
  ]
}

resource "aws_ecs_task_definition" "api" {
  family                   = "${local.name_prefix}-api"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([
    {
      name      = "api"
      image     = "${aws_ecr_repository.service["api"].repository_url}:${var.image_tag}"
      essential = true
      portMappings = [
        {
          containerPort = 8080
          hostPort      = 8080
          protocol      = "tcp"
        }
      ]
      environment = concat(local.common_env, [
        { name = "HTTP_ADDR", value = ":8080" },
        { name = "RATE_LIMIT_RPS", value = "1000" },
        { name = "RATE_LIMIT_BURST", value = "2000" },
      ])
      secrets = local.common_secrets
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.eventrelay.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "api"
        }
      }
    }
  ])
}

resource "aws_ecs_task_definition" "publisher" {
  family                   = "${local.name_prefix}-publisher"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "256"
  memory                   = "512"
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([
    {
      name      = "publisher"
      image     = "${aws_ecr_repository.service["publisher"].repository_url}:${var.image_tag}"
      essential = true
      portMappings = [
        {
          containerPort = 9101
          hostPort      = 9101
          protocol      = "tcp"
        }
      ]
      environment = concat(local.common_env, [
        { name = "METRICS_ADDR", value = ":9101" },
        { name = "OUTBOX_POLL_INTERVAL", value = "100ms" },
        { name = "LEASE_TTL", value = "30s" },
      ])
      secrets = local.common_secrets
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.eventrelay.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "publisher"
        }
      }
    }
  ])
}

resource "aws_ecs_task_definition" "worker" {
  family                   = "${local.name_prefix}-worker"
  network_mode             = "awsvpc"
  requires_compatibilities = ["FARGATE"]
  cpu                      = "512"
  memory                   = "1024"
  execution_role_arn       = aws_iam_role.ecs_execution.arn
  task_role_arn            = aws_iam_role.ecs_task.arn

  container_definitions = jsonencode([
    {
      name      = "worker"
      image     = "${aws_ecr_repository.service["worker"].repository_url}:${var.image_tag}"
      essential = true
      portMappings = [
        {
          containerPort = 9102
          hostPort      = 9102
          protocol      = "tcp"
        }
      ]
      environment = concat(local.common_env, [
        { name = "METRICS_ADDR", value = ":9102" },
        { name = "WORKER_CONCURRENCY", value = tostring(var.worker_concurrency) },
        { name = "DELIVERY_POLL_INTERVAL", value = "100ms" },
        { name = "MAX_ATTEMPTS", value = "5" },
        { name = "BASE_BACKOFF", value = "1s" },
        { name = "MAX_BACKOFF", value = "60s" },
        { name = "WEBHOOK_TIMEOUT", value = "5s" },
        { name = "LEASE_TTL", value = "30s" },
      ])
      secrets = local.common_secrets
      logConfiguration = {
        logDriver = "awslogs"
        options = {
          awslogs-group         = aws_cloudwatch_log_group.eventrelay.name
          awslogs-region        = var.aws_region
          awslogs-stream-prefix = "worker"
        }
      }
    }
  ])
}

resource "aws_ecs_service" "api" {
  name            = "${local.name_prefix}-api"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.api.arn
  desired_count   = var.api_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = false
  }

  load_balancer {
    target_group_arn = aws_lb_target_group.api.arn
    container_name   = "api"
    container_port   = 8080
  }

  depends_on = [aws_lb_listener.http]
}

resource "aws_ecs_service" "publisher" {
  name            = "${local.name_prefix}-publisher"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.publisher.arn
  desired_count   = var.publisher_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = false
  }
}

resource "aws_ecs_service" "worker" {
  name            = "${local.name_prefix}-worker"
  cluster         = aws_ecs_cluster.main.id
  task_definition = aws_ecs_task_definition.worker.arn
  desired_count   = var.worker_desired_count
  launch_type     = "FARGATE"

  network_configuration {
    subnets          = aws_subnet.private[*].id
    security_groups  = [aws_security_group.ecs_tasks.id]
    assign_public_ip = false
  }
}
