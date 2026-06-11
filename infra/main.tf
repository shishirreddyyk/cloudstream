###############################################################################
# CloudStream - AWS infrastructure as code (Terraform)
#
# Provisions the real pipeline:
#   S3 (ingest bucket) --ObjectCreated--> Ingest Lambda
#   Ingest Lambda --fan out--> SQS work queue
#   SQS work queue --event source mapping--> Processor Lambda --> DynamoDB
#   SQS redrive policy --after N receives--> SQS dead-letter queue
#   DLQ --> DLQ Retry Lambda (scheduled)
#   CloudWatch log groups + alarms for observability
#
# The handler code in ../src is identical to what runs locally; only the client
# wiring (src/lib/clients.js) differs. `terraform apply` after zipping the
# handlers deploys the same logic you tested with `npm test`.
#
# This is a reference topology. Review IAM scoping and tagging before any real
# production use.
###############################################################################

terraform {
  required_version = ">= 1.5"
  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.0"
    }
  }
}

provider "aws" {
  region = var.region
}

variable "region" {
  type    = string
  default = "us-east-1"
}

variable "name_prefix" {
  type    = string
  default = "cloudstream"
}

variable "max_receive_count" {
  description = "Deliveries attempted before a message is moved to the DLQ"
  type        = number
  default     = 4
}

# --------------------------------------------------------------------------- #
# S3 ingest bucket
# --------------------------------------------------------------------------- #
resource "aws_s3_bucket" "ingest" {
  bucket = "${var.name_prefix}-ingest"
}

resource "aws_s3_bucket_notification" "ingest_events" {
  bucket = aws_s3_bucket.ingest.id

  lambda_function {
    lambda_function_arn = aws_lambda_function.ingest.arn
    events              = ["s3:ObjectCreated:*"]
  }

  depends_on = [aws_lambda_permission.allow_s3_invoke]
}

# --------------------------------------------------------------------------- #
# SQS work queue + dead-letter queue (with redrive policy)
# --------------------------------------------------------------------------- #
resource "aws_sqs_queue" "dlq" {
  name                      = "${var.name_prefix}-dlq"
  message_retention_seconds = 1209600 # 14 days - time to investigate/replay
}

resource "aws_sqs_queue" "work" {
  name                       = "${var.name_prefix}-work"
  visibility_timeout_seconds = 60

  redrive_policy = jsonencode({
    deadLetterTargetArn = aws_sqs_queue.dlq.arn
    maxReceiveCount     = var.max_receive_count
  })
}

# --------------------------------------------------------------------------- #
# DynamoDB table - recordId partition key enables the idempotent conditional
# write (attribute_not_exists(recordId)).
# --------------------------------------------------------------------------- #
resource "aws_dynamodb_table" "records" {
  name         = "${var.name_prefix}-records"
  billing_mode = "PAY_PER_REQUEST"
  hash_key     = "recordId"

  attribute {
    name = "recordId"
    type = "S"
  }
}

# --------------------------------------------------------------------------- #
# IAM role shared by the Lambdas (scope down per-function for production)
# --------------------------------------------------------------------------- #
resource "aws_iam_role" "lambda" {
  name = "${var.name_prefix}-lambda-role"
  assume_role_policy = jsonencode({
    Version = "2012-10-17"
    Statement = [{
      Action    = "sts:AssumeRole"
      Effect    = "Allow"
      Principal = { Service = "lambda.amazonaws.com" }
    }]
  })
}

resource "aws_iam_role_policy" "lambda" {
  name = "${var.name_prefix}-lambda-policy"
  role = aws_iam_role.lambda.id
  policy = jsonencode({
    Version = "2012-10-17"
    Statement = [
      {
        Effect   = "Allow"
        Action   = ["logs:CreateLogGroup", "logs:CreateLogStream", "logs:PutLogEvents"]
        Resource = "arn:aws:logs:*:*:*"
      },
      {
        Effect   = "Allow"
        Action   = ["s3:GetObject"]
        Resource = "${aws_s3_bucket.ingest.arn}/*"
      },
      {
        Effect = "Allow"
        Action = ["sqs:SendMessage", "sqs:ReceiveMessage", "sqs:DeleteMessage", "sqs:GetQueueAttributes"]
        Resource = [aws_sqs_queue.work.arn, aws_sqs_queue.dlq.arn]
      },
      {
        Effect   = "Allow"
        Action   = ["dynamodb:PutItem"]
        Resource = aws_dynamodb_table.records.arn
      }
    ]
  })
}

# --------------------------------------------------------------------------- #
# Lambda functions. Each expects a zip of ../src built in CI (see ci.yml).
# --------------------------------------------------------------------------- #
locals {
  lambda_zip = "${path.module}/build/handlers.zip"
  env = {
    WORK_QUEUE_URL = aws_sqs_queue.work.id
    TABLE_NAME     = aws_dynamodb_table.records.name
  }
}

resource "aws_lambda_function" "ingest" {
  function_name    = "${var.name_prefix}-ingest"
  role             = aws_iam_role.lambda.arn
  runtime          = "nodejs20.x"
  handler          = "src/entrypoints/ingest.handler"
  filename         = local.lambda_zip
  source_code_hash = filebase64sha256(local.lambda_zip)
  timeout          = 30
  environment { variables = local.env }
}

resource "aws_lambda_function" "processor" {
  function_name    = "${var.name_prefix}-processor"
  role             = aws_iam_role.lambda.arn
  runtime          = "nodejs20.x"
  handler          = "src/entrypoints/processor.handler"
  filename         = local.lambda_zip
  source_code_hash = filebase64sha256(local.lambda_zip)
  timeout          = 30
  environment { variables = local.env }
}

resource "aws_lambda_function" "dlq_retry" {
  function_name    = "${var.name_prefix}-dlq-retry"
  role             = aws_iam_role.lambda.arn
  runtime          = "nodejs20.x"
  handler          = "src/entrypoints/dlqRetry.handler"
  filename         = local.lambda_zip
  source_code_hash = filebase64sha256(local.lambda_zip)
  timeout          = 60
  environment { variables = local.env }
}

resource "aws_lambda_permission" "allow_s3_invoke" {
  statement_id  = "AllowS3Invoke"
  action        = "lambda:InvokeFunction"
  function_name = aws_lambda_function.ingest.function_name
  principal     = "s3.amazonaws.com"
  source_arn    = aws_s3_bucket.ingest.arn
}

# SQS -> Processor event source mapping (this is the "trigger" AWS manages).
resource "aws_lambda_event_source_mapping" "work_to_processor" {
  event_source_arn = aws_sqs_queue.work.arn
  function_name    = aws_lambda_function.processor.arn
  batch_size       = 10
}

# --------------------------------------------------------------------------- #
# CloudWatch alarm: alert when the DLQ is non-empty (something is stuck).
# --------------------------------------------------------------------------- #
resource "aws_cloudwatch_metric_alarm" "dlq_not_empty" {
  alarm_name          = "${var.name_prefix}-dlq-not-empty"
  namespace           = "AWS/SQS"
  metric_name         = "ApproximateNumberOfMessagesVisible"
  dimensions          = { QueueName = aws_sqs_queue.dlq.name }
  statistic           = "Maximum"
  period              = 60
  evaluation_periods  = 1
  threshold           = 0
  comparison_operator = "GreaterThanThreshold"
}

output "ingest_bucket" { value = aws_s3_bucket.ingest.bucket }
output "work_queue_url" { value = aws_sqs_queue.work.id }
output "dynamodb_table" { value = aws_dynamodb_table.records.name }
