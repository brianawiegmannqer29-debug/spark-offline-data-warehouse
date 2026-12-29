#!/usr/bin/env bash
# ============================================================================
# 生产级 Spark on YARN 调优提交脚本（支持小时级增量调度 & 幂等重跑）
# 用法: ./submit_spark_yarn.sh 2026-02-15 14
# ============================================================================
set -euo pipefail

DT=${1:-$(date -d "1 hour ago" +"%Y-%m-%d")}
HR=${2:-$(date -d "1 hour ago" +"%H")}
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(dirname "${SCRIPT_DIR}")"

echo "[INFO] Launching Spark ETL Job for partition dt=${DT}, hr=${HR} ..."

spark-submit \
  --master yarn \
  --deploy-mode cluster \
  --queue dw_offline_high \
  --name "ecom_dw_hourly_etl_${DT}_${HR}" \
  --driver-memory 4g \
  --executor-memory 8g \
  --executor-cores 4 \
  --num-executors 6 \
  --conf spark.executor.memoryOverhead=2g \
  --conf spark.dynamicAllocation.enabled=true \
  --conf spark.dynamicAllocation.minExecutors=2 \
  --conf spark.dynamicAllocation.maxExecutors=12 \
  --conf spark.sql.adaptive.enabled=true \
  --conf spark.sql.adaptive.skewJoin.enabled=true \
  --conf spark.sql.adaptive.coalescePartitions.enabled=true \
  --conf spark.sql.shuffle.partitions=128 \
  --conf spark.sql.autoBroadcastJoinThreshold=67108864 \
  --conf spark.serializer=org.apache.spark.serializer.KryoSerializer \
  --conf spark.yarn.maxAppAttempts=2 \
  "${PROJECT_ROOT}/spark_jobs/dwd_order_etl_tuned.py" \
  --dt "${DT}" \
  --hr "${HR}"

echo "[INFO] Spark ETL Job finished successfully for dt=${DT}, hr=${HR}."
