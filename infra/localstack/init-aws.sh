#!/bin/sh
set -e

ENDPOINT="${AWS_ENDPOINT_URL:-http://localstack:4566}"
REGION="${AWS_DEFAULT_REGION:-us-east-1}"
ACCOUNT="000000000000"

echo "==> Criando as DLQs..."
aws --endpoint-url="$ENDPOINT" --region="$REGION" sqs create-queue --queue-name raw-events-dlq
aws --endpoint-url="$ENDPOINT" --region="$REGION" sqs create-queue --queue-name processed-events-dlq

echo "==> Criando filas SQS com Redrive..."
aws --endpoint-url="$ENDPOINT" --region="$REGION" sqs create-queue \
  --queue-name raw-events \
  --attributes "{\"RedrivePolicy\":\"{\\\"deadLetterTargetArn\\\":\\\"arn:aws:sqs:${REGION}:${ACCOUNT}:raw-events-dlq\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"}"

aws --endpoint-url="$ENDPOINT" --region="$REGION" sqs create-queue \
  --queue-name processed-events \
  --attributes "{\"RedrivePolicy\":\"{\\\"deadLetterTargetArn\\\":\\\"arn:aws:sqs:${REGION}:${ACCOUNT}:processed-events-dlq\\\",\\\"maxReceiveCount\\\":\\\"3\\\"}\"}"

echo "==> Criando tabelas do DynamoDB..."
aws --endpoint-url="$ENDPOINT" --region="$REGION" dynamodb create-table \
  --table-name events \
  --attribute-definitions AttributeName=event_id,AttributeType=S \
  --key-schema AttributeName=event_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

aws --endpoint-url="$ENDPOINT" --region="$REGION" dynamodb create-table \
  --table-name developer_summary \
  --attribute-definitions AttributeName=developer_id,AttributeType=S \
  --key-schema AttributeName=developer_id,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST

echo "==> Recursos do LocalStack criados com sucesso!"
