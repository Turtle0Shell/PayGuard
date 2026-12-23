#!/usr/bin/env python3
"""Export a chronological multi-gateway replay feed from HDFS test_20_stream."""

import json
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

HDFS = "hdfs://namenode:9000/data"
OUT_DIR = "/workspace/streaming/replay_data"
EVENTS_PER_KNOWN_GATEWAY = 6000  # 4 x 6,000 + all 2018-2019 cold-start rows (~34K total events)

spark = (
    SparkSession.builder
    .appName("PayGuard-Phase4B-PrepReplay")
    .master("spark://spark-master:7077")
    .config("spark.driver.host", "jupyter")
    .config("spark.executor.memory", "1536m")
    .config("spark.executor.cores", "2")
    .config("spark.sql.shuffle.partitions", "16")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")
os.makedirs(OUT_DIR, exist_ok=True)

test_df = (
    spark.read.parquet(f"{HDFS}/silver/splits/test_20_stream")
    .filter(F.col("year").isin(2018, 2019))  # Active fraud-wave years in the unseen 20% test split
)

# Keep chronological order inside each gateway; retain all 2018-2019 cold-start events
w = Window.partitionBy("store_group").orderBy("event_timestamp", "user_id", "card_id")
sliced = (
    test_df
    .withColumn("rn", F.row_number().over(w))
    .filter((F.col("store_group") == "gateway_cold_start") | (F.col("rn") <= EVENTS_PER_KNOWN_GATEWAY))
    .drop("rn")
    .withColumn("event_timestamp", F.date_format("event_timestamp", "yyyy-MM-dd HH:mm:ss"))
)

cols = [
    "user_id", "card_id", "event_timestamp", "year", "month", "day", "hour",
    "day_of_week", "is_weekend", "amount", "is_refund", "use_chip", "is_online",
    "merchant_id", "merchant_city", "merchant_state", "merchant_zip",
    "mcc", "mcc_description", "errors", "has_error", "is_fraud",
    "is_unseen_store", "store_group",
]

pdf = sliced.select(*cols).orderBy("store_group", "event_timestamp").toPandas()

print("=== Exported Replay Feeds ===")
for gw, grp in pdf.groupby("store_group"):
    path = os.path.join(OUT_DIR, f"{gw}.jsonl")
    with open(path, "w", encoding="utf-8") as f:
        for rec in grp.to_dict(orient="records"):
            f.write(json.dumps(rec) + "\n")
    frauds = int(grp["is_fraud"].sum())
    print(f"  {gw:18s} | events: {len(grp):>6,} | actual frauds: {frauds:>4,} ({frauds/len(grp)*100:.3f}%) -> {path}")

spark.stop()
print("Replay feed ready.")