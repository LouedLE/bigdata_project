#!/usr/bin/env bash
# Lance tout le pipeline et garde un journal horodate par etape dans logs/.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p logs results
STAMP=$(date '+%Y%m%d_%H%M%S')

run() {
  local name=$1; shift
  echo ">>> $name"
  "$@" 2>&1 | grep -v -E "WARN NativeCodeLoader|Picked up" | tee "logs/${STAMP}_${name}.log"
}

run 00_ingest bash src/00_ingest.sh
run 01_bronze_to_silver python3 src/01_bronze_to_silver.py
run 02_silver_to_gold python3 src/02_silver_to_gold.py
run 03_verify_duckdb python3 src/03_verify_duckdb.py
run 04_benchmark python3 src/04_benchmark.py

BUCKET="${LAB_BUCKET_NAME:-$KUBERNETES_NAMESPACE}"
echo ">>> contenu final du bucket"
aws s3 --profile "${AWS_PROFILE:-default}" ls "s3://$BUCKET/${PROJECT_PREFIX:-projet-tgv}/" --recursive --human-readable \
  | tee "logs/${STAMP}_s3_listing.log"
