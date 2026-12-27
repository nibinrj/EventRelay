variable "aws_region" {
  description = "AWS region for all EventRelay resources."
  type        = string
  default     = "us-east-1"
}

variable "environment" {
  description = "Deployment environment name (e.g. dev, staging, prod)."
  type        = string
  default     = "dev"
}

variable "vpc_cidr" {
  description = "CIDR block for the EventRelay VPC."
  type        = string
  default     = "10.20.0.0/16"
}

variable "availability_zones" {
  description = "Availability zones for public and private subnets."
  type        = list(string)
  default     = ["us-east-1a", "us-east-1b"]
}

variable "image_tag" {
  description = "Container image tag to deploy from ECR."
  type        = string
  default     = "latest"
}

variable "db_name" {
  description = "PostgreSQL database name."
  type        = string
  default     = "eventrelay"
}

variable "db_username" {
  description = "PostgreSQL master username."
  type        = string
  default     = "eventrelay"
}

variable "db_instance_class" {
  description = "RDS PostgreSQL instance class."
  type        = string
  default     = "db.t4g.micro"
}

variable "db_allocated_storage" {
  description = "Allocated storage in GB for RDS PostgreSQL."
  type        = number
  default     = 20
}

variable "redis_node_type" {
  description = "ElastiCache Redis node type."
  type        = string
  default     = "cache.t4g.micro"
}

variable "kafka_brokers" {
  description = "Comma-separated Kafka/MSK bootstrap brokers."
  type        = string
}

variable "kafka_topic" {
  description = "Kafka topic name for EventRelay events."
  type        = string
  default     = "eventrelay.events"
}

variable "api_desired_count" {
  description = "Desired task count for the API ECS service."
  type        = number
  default     = 2
}

variable "publisher_desired_count" {
  description = "Desired task count for the outbox publisher ECS service."
  type        = number
  default     = 1
}

variable "worker_desired_count" {
  description = "Desired task count for the delivery worker ECS service."
  type        = number
  default     = 2
}

variable "worker_concurrency" {
  description = "Per-worker concurrent delivery goroutines."
  type        = number
  default     = 16
}

variable "subscriber_inflight_cap" {
  description = "Default max concurrent in-flight deliveries per subscriber."
  type        = number
  default     = 16
}

variable "subscriber_cache_enabled" {
  description = "Enable Redis caching of encrypted subscriber configs."
  type        = bool
  default     = true
}

variable "jwt_secret_arn" {
  description = "AWS Secrets Manager ARN storing JWT_SECRET."
  type        = string
}

variable "encryption_key_arn" {
  description = "AWS Secrets Manager ARN storing base64 32-byte ENCRYPTION_KEY."
  type        = string
}

variable "database_url_secret_arn" {
  description = "AWS Secrets Manager ARN storing full PostgreSQL DATABASE_URL."
  type        = string
}

variable "db_password_secret_arn" {
  description = "AWS Secrets Manager ARN storing the RDS master password."
  type        = string
  default     = ""
}

variable "db_password" {
  description = "Initial RDS master password (prefer supplying via TF_VAR_db_password or Secrets Manager in production)."
  type        = string
  sensitive   = true
}

variable "otel_exporter_otlp_endpoint" {
  description = "Optional OTLP gRPC collector endpoint."
  type        = string
  default     = ""
}

variable "acm_certificate_arn" {
  description = "Optional ACM certificate ARN to enable HTTPS listener on ALB."
  type        = string
  default     = ""
}
