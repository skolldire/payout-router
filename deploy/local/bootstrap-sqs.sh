#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."
source deploy/local/emulator-env.sh
export AWS_PAGER=""
export AWS_CLI_AUTO_PROMPT=off

if ! command -v aws >/dev/null; then
  echo "AWS CLI is required to bootstrap the local SQS queues." >&2
  exit 1
fi

# Pin requests to the emulator and verify its generated CA.
sqs() {
  aws --endpoint-url "$AWS_ENDPOINT_URL" --ca-bundle "$AWS_CA_BUNDLE" \
    --region "$AWS_REGION" sqs "$@"
}

# The emulator writes its credentials and CA shortly after startup.
ready=false
for ((attempt=0; attempt<60; attempt++)); do
  if [[ -r "$AWS_SHARED_CREDENTIALS_FILE" && -r "$AWS_CA_BUNDLE" ]] &&
    sqs list-queues --max-results 1 >/dev/null 2>&1; then
    ready=true
    break
  fi
  sleep 1
done
if [[ "$ready" != true ]]; then
  echo "AWS Emulator SQS did not become ready." >&2
  exit 1
fi

queue_name=payout-router-events
dlq_url=$(sqs create-queue --queue-name "$queue_name-dlq" --query QueueUrl --output text)
dlq_arn=$(sqs get-queue-attributes --queue-url "$dlq_url" --attribute-names QueueArn \
  --query Attributes.QueueArn --output text)
if [[ -z "$dlq_arn" || "$dlq_arn" == None ]]; then
  echo "AWS Emulator did not return the dead-letter queue ARN." >&2
  exit 1
fi

attributes="VisibilityTimeout=30,RedrivePolicy='{\"deadLetterTargetArn\":\"$dlq_arn\",\"maxReceiveCount\":2}'"
queue_url=$(sqs create-queue --queue-name "$queue_name" --attributes "$attributes" \
  --query QueueUrl --output text)
printf 'Queue %s\nDLQ %s\n' "$queue_url" "$dlq_url"
