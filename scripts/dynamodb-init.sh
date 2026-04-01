#!/bin/sh
# DynamoDB table initialisation — runs once via docker-compose dynamodb-init service.
# Idempotent: uses || true so re-runs don't fail on existing tables.

ENDPOINT="http://dynamodb:8000"
AWS="aws --endpoint-url $ENDPOINT"

echo ">>> Creating Events table..."
$AWS dynamodb create-table \
  --table-name Events \
  --attribute-definitions \
    AttributeName=symbol,AttributeType=S \
    AttributeName=timestampSeqId,AttributeType=S \
  --key-schema \
    AttributeName=symbol,KeyType=HASH \
    AttributeName=timestampSeqId,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST \
  --global-secondary-indexes '[
    {
      "IndexName": "eventId-index",
      "KeySchema": [{"AttributeName":"symbol","KeyType":"HASH"}],
      "Projection": {"ProjectionType":"ALL"}
    }
  ]' 2>/dev/null || true

# Enable TTL on Events (expiresAt attribute)
$AWS dynamodb update-time-to-live \
  --table-name Events \
  --time-to-live-specification "Enabled=true,AttributeName=expiresAt" 2>/dev/null || true

echo ">>> Creating Aggregations table..."
$AWS dynamodb create-table \
  --table-name Aggregations \
  --attribute-definitions \
    AttributeName=symbolWindow,AttributeType=S \
    AttributeName=timestamp,AttributeType=S \
  --key-schema \
    AttributeName=symbolWindow,KeyType=HASH \
    AttributeName=timestamp,KeyType=RANGE \
  --billing-mode PAY_PER_REQUEST 2>/dev/null || true

$AWS dynamodb update-time-to-live \
  --table-name Aggregations \
  --time-to-live-specification "Enabled=true,AttributeName=expiresAt" 2>/dev/null || true

echo ">>> Creating ConsumerOffsets table..."
$AWS dynamodb create-table \
  --table-name ConsumerOffsets \
  --attribute-definitions \
    AttributeName=partitionId,AttributeType=S \
  --key-schema \
    AttributeName=partitionId,KeyType=HASH \
  --billing-mode PAY_PER_REQUEST 2>/dev/null || true

echo ">>> Seeding ConsumerOffsets with initial offset..."
$AWS dynamodb put-item \
  --table-name ConsumerOffsets \
  --item '{
    "partitionId": {"S": "consumer-0"},
    "lastSequenceId": {"N": "0"},
    "lastUpdated": {"S": "1970-01-01T00:00:00Z"}
  }' 2>/dev/null || true

echo ">>> Done. Tables ready."
