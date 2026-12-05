#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
: "${1:?Provide a fresh base URI}"
jar="target/scala-2.13/spark-s3-lake_2.13-0.1.0.jar"
for size in ${LAKE_BENCH_BYTES:-100000000 1000000000 10000000000 100000000000}; do
  scripts/submit.sh --master "${LAKE_MASTER:-local[*]}" --class lake.LakeBenchmark \
    "$jar" "${1%/}/$size" "$size" "${LAKE_BENCH_PARTITIONS:-32}"
done
