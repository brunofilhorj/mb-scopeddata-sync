#!/usr/bin/env bash
set -euo pipefail

EVENTS_TOPIC=$(awslocal sns create-topic --name entity-positions --query TopicArn --output text)
REQUESTS_TOPIC=$(awslocal sns create-topic --name entity-positions-snapshot-requests --query TopicArn --output text)

EVENTS_QUEUE_URL=$(awslocal sqs create-queue --queue-name positions-api-entity-positions --query QueueUrl --output text)
REQUESTS_QUEUE_URL=$(awslocal sqs create-queue --queue-name positions-snapshot-requests --query QueueUrl --output text)

EVENTS_QUEUE_ARN=$(awslocal sqs get-queue-attributes \
  --queue-url "$EVENTS_QUEUE_URL" \
  --attribute-names QueueArn \
  --query Attributes.QueueArn \
  --output text)
REQUESTS_QUEUE_ARN=$(awslocal sqs get-queue-attributes \
  --queue-url "$REQUESTS_QUEUE_URL" \
  --attribute-names QueueArn \
  --query Attributes.QueueArn \
  --output text)

# LocalStack accepts SNS→SQS without an explicit queue policy for this local sample.
# The C# bootstrap also sets Policy when the host starts.
awslocal sns subscribe \
  --topic-arn "$EVENTS_TOPIC" \
  --protocol sqs \
  --notification-endpoint "$EVENTS_QUEUE_ARN" \
  --attributes RawMessageDelivery=false

awslocal sns subscribe \
  --topic-arn "$REQUESTS_TOPIC" \
  --protocol sqs \
  --notification-endpoint "$REQUESTS_QUEUE_ARN" \
  --attributes RawMessageDelivery=false

echo "SNS/SQS ready: events=${EVENTS_TOPIC} requests=${REQUESTS_TOPIC}"
