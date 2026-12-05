#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
: "${AWS_ACCESS_KEY_ID:?Use a local MinIO access key}"
: "${AWS_SECRET_ACCESS_KEY:?Use a local MinIO secret key}"
export AWS_DEFAULT_REGION=us-east-1
docker compose up -d
for attempt in {1..30}; do
  if curl -fsS http://127.0.0.1:9000/minio/health/ready >/dev/null; then break; fi
  sleep 1
done
curl -fsS http://127.0.0.1:9000/minio/health/ready >/dev/null
bucket="lake-test-$(date +%s)-${RANDOM}"
aws --endpoint-url http://127.0.0.1:9000 s3 mb "s3://$bucket"
export LAKE_TEST_ROOT="s3a://$bucket"
export LAKE_MINIO=1 LAKE_S3_COMMITTERS=1
sbt test
