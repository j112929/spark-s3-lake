#!/usr/bin/env bash
set -euo pipefail
root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
spark_version="${LAKE_SPARK_VERSION:-4.3.0}"
# spark-hadoop-cloud brings Hadoop AWS and its selected SDK. Use the stock
# Spark distribution for this version, or supply matching preinstalled jars.
packages="${LAKE_PACKAGES-org.apache.spark:spark-hadoop-cloud_2.13:$spark_version}"
extras=(--properties-file "$root/conf/application.conf")
if [[ -n "$packages" ]]; then extras+=(--packages "$packages"); fi
if [[ -n "${LAKE_MINIO:-}" ]]; then
  while read -r key value; do extras+=(--conf "$key=$value"); done < "$root/conf/minio.conf"
fi
if [[ -n "${LAKE_S3_COMMITTERS:-}" ]]; then
  while read -r key value; do extras+=(--conf "$key=$value"); done < "$root/conf/s3-committers.conf"
fi
exec "${SPARK_HOME:?Set SPARK_HOME to the matching Spark distribution}/bin/spark-submit" \
  "${extras[@]}" "$@"
