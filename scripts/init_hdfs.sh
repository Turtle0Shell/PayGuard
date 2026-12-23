#!/usr/bin/env bash
set -euo pipefail

echo "[init] Checking raw dataset..."
python3 /scripts/download_data.py

echo "[init] Waiting for HDFS NameNode to exit safemode..."
until hdfs dfsadmin -safemode wait >/dev/null 2>&1; do
  sleep 3
done

echo "[init] Creating Medallion directory structure in HDFS..."
hdfs dfs -mkdir -p \
  /data/bronze/transactions \
  /data/bronze/users \
  /data/bronze/cards \
  /data/bronze/reference \
  /data/silver/transactions_clean \
  /data/silver/splits \
  /data/gold/bi_marts \
  /data/gold/ml \
  /data/gold/streaming \
  /data/artifacts/mllib_pipeline_model \
  /data/artifacts/checkpoints

upload_if_missing() {
  local src="$1"
  local dst="$2"
  if hdfs dfs -test -e "$dst"; then
    echo "[skip] Already in HDFS: $dst"
  else
    echo "[upload] $src -> $dst"
    hdfs dfs -put "$src" "$dst"
  fi
}

upload_if_missing /raw_data/credit_card_transactions-ibm_v2.csv /data/bronze/transactions/credit_card_transactions-ibm_v2.csv
upload_if_missing /raw_data/sd254_users.csv                      /data/bronze/users/sd254_users.csv
upload_if_missing /raw_data/sd254_cards.csv                      /data/bronze/cards/sd254_cards.csv
upload_if_missing /raw_data/mcc_codes.csv                        /data/bronze/reference/mcc_codes.csv

echo "[init] HDFS Bronze layer ready:"
hdfs dfs -ls -h /data/bronze/*

