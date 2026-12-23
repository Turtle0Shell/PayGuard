#!/usr/bin/env python3
"""PayGuard Real-Time Fraud Defense Engine (Spark Structured Streaming + MLlib + Kafka)."""

import csv
import json
import os
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType, LongType,
)
from pyspark.ml import PipelineModel
from pyspark.ml.functions import vector_to_array

HDFS = "hdfs://namenode:9000/data"
KAFKA_BOOTSTRAP = "kafka:9092"
TOPIC_IN = "payguard.transactions.raw"
TOPIC_ALERTS = "payguard.fraud.alerts"
META_PATH = "/workspace/outputs/best_model_metadata.json"
METRICS_CSV = "/workspace/outputs/phase4b_batch_metrics.csv"

with open(META_PATH, "r", encoding="utf-8") as f:
    META = json.load(f)

OPT_THR = float(META["optimal_threshold"])
BLOCK_THR = float(META["high_risk_block_threshold"])
REVIEW_THR = float(META["review_threshold"])
GLOBAL_FRAUD_RATE = float(META["global_train_fraud_rate"])
NUMERIC_FEATURES = META["numeric_features"]
CAT_FEATURES = META["categorical_features"]

spark = (
    SparkSession.builder
    .appName("PayGuard-Phase4B-StructuredStreaming")
    .master("spark://spark-master:7077")
    .config("spark.driver.host", "jupyter")
    .config("spark.executor.memory", "1536m")
    .config("spark.executor.cores", "2")
    .config("spark.sql.shuffle.partitions", "8")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ── Load Saved MLlib PipelineModel & Broadcast Reference Tables ──
print(f"[init] Loading PipelineModel ({META['best_model_name']}) from {META['model_hdfs_path']} ...")
model = PipelineModel.load(META["model_hdfs_path"])

u_dim = spark.read.parquet(f"{HDFS}/silver/dim_users").select(
    "user_id", "gender", "user_state",
    "yearly_income", "total_debt", "fico_score", "num_credit_cards",
).cache()

c_dim = spark.read.parquet(f"{HDFS}/silver/dim_cards").select(
    "user_id", "card_id", "card_brand", "card_type",
    "has_chip", "cards_issued", "credit_limit", "card_on_dark_web",
).cache()

m_dim = spark.read.parquet(f"{HDFS}/silver/dim_merchants").select(
    "merchant_id", "store_name", "store_display_name",
).cache()

p_mcc = spark.read.parquet(f"{HDFS}/gold/ml/priors_mcc").cache()
p_usr = spark.read.parquet(f"{HDFS}/gold/ml/priors_user").cache()
p_mer = spark.read.parquet(f"{HDFS}/gold/ml/priors_merchant").cache()

# Materialize caches once before stream starts
for tbl in (u_dim, c_dim, m_dim, p_mcc, p_usr, p_mer):
    tbl.count()
print(f"[init] Broadcast tables cached. Thresholds -> REVIEW >= {REVIEW_THR:.2f} | ALERT >= {OPT_THR:.2f} | BLOCK >= {BLOCK_THR:.2f}")

# ── Event JSON Schema ──
TX_SCHEMA = StructType([
    StructField("tx_id", StringType()),
    StructField("ingested_at_ms", LongType()),
    StructField("user_id", IntegerType()),
    StructField("card_id", IntegerType()),
    StructField("event_timestamp", StringType()),
    StructField("year", IntegerType()),
    StructField("month", IntegerType()),
    StructField("day", IntegerType()),
    StructField("hour", IntegerType()),
    StructField("day_of_week", IntegerType()),
    StructField("is_weekend", IntegerType()),
    StructField("amount", DoubleType()),
    StructField("is_refund", IntegerType()),
    StructField("use_chip", StringType()),
    StructField("is_online", IntegerType()),
    StructField("merchant_id", StringType()),
    StructField("merchant_city", StringType()),
    StructField("merchant_state", StringType()),
    StructField("merchant_zip", StringType()),
    StructField("mcc", StringType()),
    StructField("mcc_description", StringType()),
    StructField("errors", StringType()),
    StructField("has_error", IntegerType()),
    StructField("is_fraud", IntegerType()),
    StructField("is_unseen_store", IntegerType()),
    StructField("store_group", StringType()),
])


def enrich_batch(df):
    """Exact Phase 4A inference-time feature builder (zero train-serve skew)."""
    enriched = (
        df.join(F.broadcast(u_dim), on="user_id", how="left")
          .join(F.broadcast(c_dim), on=["user_id", "card_id"], how="left")
          .join(F.broadcast(m_dim), on="merchant_id", how="left")
          .join(F.broadcast(p_mcc), on="mcc", how="left")
          .join(F.broadcast(p_usr), on="user_id", how="left")
          .join(F.broadcast(p_mer), on="merchant_id", how="left")
    )

    mcc_fr = F.coalesce(F.col("mcc_fraud_rate_smooth"), F.lit(GLOBAL_FRAUD_RATE))
    eff_m_cnt = F.coalesce(F.col("m_tx_cnt"), F.lit(0))
    eff_m_avg = F.coalesce(F.col("m_avg_amt"), F.col("mcc_avg_amt"), F.lit(45.0))

    out = (
        enriched
        .withColumn("label", F.col("is_fraud").cast("double"))
        .withColumn("abs_amount", F.abs(F.col("amount")))
        .withColumn("log1p_amount", F.log1p(F.col("abs_amount")))
        .withColumn("is_night", F.when((F.col("hour") >= 0) & (F.col("hour") <= 5), 1.0).otherwise(0.0))
        .withColumn("err_bad_pin", F.when(F.col("errors").contains("Bad PIN"), 1.0).otherwise(0.0))
        .withColumn("err_insufficient_bal", F.when(F.col("errors").contains("Insufficient Balance"), 1.0).otherwise(0.0))
        .withColumn("err_bad_cvv", F.when(F.col("errors").contains("Bad CVV"), 1.0).otherwise(0.0))
        .withColumn("err_tech_glitch", F.when(F.col("errors").contains("Technical Glitch"), 1.0).otherwise(0.0))
        .withColumn(
            "state_mismatch",
            F.when((F.col("is_online") == 0) & (F.col("merchant_state") != F.col("user_state")), 1.0).otherwise(0.0),
        )
        .withColumn(
            "is_foreign_country",
            F.when((F.col("is_online") == 0) & ((F.length(F.col("merchant_state")) != 2) | (F.col("merchant_state") == "INTL")), 1.0).otherwise(0.0),
        )
        .withColumn(
            "zip_missing_in_person",
            F.when((F.col("is_online") == 0) & (F.col("merchant_zip") == "UNKNOWN"), 1.0).otherwise(0.0),
        )
        .withColumn(
            "rare_foreign_for_user",
            F.when((F.col("is_foreign_country") == 1.0) & (F.coalesce(F.col("u_foreign_rate"), F.lit(0.0)) < 0.01), 1.0).otherwise(0.0),
        )
        .withColumn("debt_to_income", F.col("total_debt") / (F.coalesce(F.col("yearly_income"), F.lit(40000.0)) + F.lit(1.0)))
        .withColumn("amt_to_credit_limit", F.col("abs_amount") / (F.greatest(F.col("credit_limit"), F.lit(1.0))))
        .withColumn("mcc_fraud_rate", mcc_fr.cast("double"))
        .withColumn("amt_zscore_mcc", (F.col("amount") - F.coalesce(F.col("mcc_avg_amt"), F.lit(45.0))) / (F.coalesce(F.col("mcc_std_amt"), F.lit(50.0)) + F.lit(1.0)))
        .withColumn("amt_ratio_user", F.col("abs_amount") / (F.abs(F.coalesce(F.col("u_avg_amt"), F.lit(45.0))) + F.lit(1.0)))
        .withColumn("amt_zscore_user", (F.col("amount") - F.coalesce(F.col("u_avg_amt"), F.lit(45.0))) / (F.coalesce(F.col("u_std_amt"), F.lit(50.0)) + F.lit(1.0)))
        .withColumn("merchant_log_tx_cnt", F.log1p(eff_m_cnt.cast("double")))
        .withColumn("is_cold_start_merchant", F.when(eff_m_cnt == 0, 1.0).otherwise(0.0))
        .withColumn("amt_ratio_merchant", F.col("abs_amount") / (F.abs(eff_m_avg) + F.lit(1.0)))
        .withColumn("store_name", F.coalesce(F.col("store_name"), F.concat(F.lit("Merchant "), F.col("merchant_id"))))
        .withColumn("store_display_name", F.coalesce(F.col("store_display_name"), F.col("store_name")))
    )

    for col_name in NUMERIC_FEATURES:
        out = out.withColumn(col_name, F.coalesce(F.col(col_name).cast("double"), F.lit(0.0)))
    for col_name in CAT_FEATURES:
        out = out.withColumn(col_name, F.coalesce(F.col(col_name).cast("string"), F.lit("UNKNOWN")))
    return out


# Reset batch metrics CSV for a clean run
with open(METRICS_CSV, "w", newline="", encoding="utf-8") as f:
    csv.writer(f).writerow([
        "batch_id", "timestamp_utc", "batch_rows", "batch_sec", "throughput_tps",
        "avg_latency_ms", "p95_latency_ms", "alerts_sent", "blocks_sent",
        "cold_start_rows", "cold_start_alerts", "tp", "fp", "fn",
    ])


def process_microbatch(batch_df, batch_id: int) -> None:
    if batch_df.isEmpty():
        return

    t0 = time.perf_counter()
    enriched = enrich_batch(batch_df)
    scored_at_ms = int(time.time() * 1000)

    scored = (
        model.transform(enriched)
        .withColumn("prob_fraud", vector_to_array("probability")[1])
        .withColumn("pred_fraud", F.when(F.col("prob_fraud") >= F.lit(OPT_THR), 1).otherwise(0))
        .withColumn(
            "decision",
            F.when(F.col("prob_fraud") >= F.lit(BLOCK_THR), F.lit("BLOCK"))
             .when(F.col("prob_fraud") >= F.lit(OPT_THR), F.lit("ALERT"))
             .when(F.col("prob_fraud") >= F.lit(REVIEW_THR), F.lit("REVIEW"))
             .otherwise(F.lit("APPROVE")),
        )
        .withColumn("batch_id", F.lit(int(batch_id)))
        .withColumn("scored_at_ms", F.lit(scored_at_ms))
        .withColumn("latency_ms", F.greatest(F.lit(0), F.col("scored_at_ms") - F.col("ingested_at_ms")))
        .select(
            "batch_id", "tx_id", "event_timestamp", "store_group", "is_unseen_store",
            "user_id", "card_id", "merchant_id", "store_name", "store_display_name",
            "mcc", "mcc_description", "use_chip", "amount", "merchant_state", "errors",
            "is_fraud", "prob_fraud", "pred_fraud", "decision", "ingested_at_ms", "scored_at_ms", "latency_ms",
        )
        .cache()
    )

    # Sink 1: Write all scored transactions to HDFS Gold layer
    scored.write.mode("append").parquet(f"{HDFS}/gold/streaming/scored_transactions")

    # Sink 2: Push BLOCK / ALERT / REVIEW events to Kafka alert topic
    alerts = scored.filter(F.col("decision").isin("BLOCK", "ALERT", "REVIEW"))
    (
        alerts.select(
            F.col("merchant_id").cast("string").alias("key"),
            F.to_json(F.struct(
                "batch_id", "tx_id", "decision", "prob_fraud", "amount",
                "store_name", "store_display_name", "store_group", "is_unseen_store",
                "use_chip", "mcc", "mcc_description", "merchant_state", "errors",
                "user_id", "card_id", "is_fraud", "latency_ms", "event_timestamp",
            )).alias("value"),
        )
        .write
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", TOPIC_ALERTS)
        .save()
    )

    # Compute batch telemetry in one pass
    st = scored.agg(
        F.count("*").alias("n"),
        F.avg("latency_ms").alias("avg_lat"),
        F.expr("percentile_approx(latency_ms, 0.95)").alias("p95_lat"),
        F.sum(F.when(F.col("decision").isin("BLOCK", "ALERT", "REVIEW"), 1).otherwise(0)).alias("alerts"),
        F.sum(F.when(F.col("decision") == "BLOCK", 1).otherwise(0)).alias("blocks"),
        F.sum(F.when(F.col("is_unseen_store") == 1, 1).otherwise(0)).alias("cs_rows"),
        F.sum(F.when((F.col("is_unseen_store") == 1) & (F.col("pred_fraud") == 1), 1).otherwise(0)).alias("cs_alerts"),
        F.sum(F.when((F.col("pred_fraud") == 1) & (F.col("is_fraud") == 1), 1).otherwise(0)).alias("tp"),
        F.sum(F.when((F.col("pred_fraud") == 1) & (F.col("is_fraud") == 0), 1).otherwise(0)).alias("fp"),
        F.sum(F.when((F.col("pred_fraud") == 0) & (F.col("is_fraud") == 1), 1).otherwise(0)).alias("fn"),
    ).first()

    elapsed = time.perf_counter() - t0
    tps = st["n"] / max(elapsed, 0.001)

    with open(METRICS_CSV, "a", newline="", encoding="utf-8") as f:
        csv.writer(f).writerow([
            batch_id, time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime()),
            st["n"], round(elapsed, 3), round(tps, 1),
            round(float(st["avg_lat"] or 0), 1), round(float(st["p95_lat"] or 0), 1),
            st["alerts"], st["blocks"], st["cs_rows"], st["cs_alerts"],
            st["tp"], st["fp"], st["fn"],
        ])

    print(
        f"[batch {batch_id:>3d}] rows={st['n']:>5,} | {elapsed:4.2f}s ({tps:>6.1f} tx/s) | "
        f"p95_lat={float(st['p95_lat'] or 0):6.0f}ms | alerts={st['alerts']:>3} (blocks={st['blocks']:>2}) | "
        f"TP={st['tp']} FP={st['fp']} FN={st['fn']} | cold_start={st['cs_rows']} (flagged={st['cs_alerts']})",
        flush=True,
    )
    scored.unpersist()


# ── Read Live Kafka Stream ──
raw_kafka = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC_IN)
    .option("startingOffsets", "latest")
    .option("failOnDataLoss", "false")
    .load()
)

parsed_stream = (
    raw_kafka
    .select(
        F.col("timestamp").alias("kafka_ts"),
        F.from_json(F.col("value").cast("string"), TX_SCHEMA).alias("data"),
    )
    .select("kafka_ts", "data.*")
    .filter(F.col("tx_id").isNotNull())
)

# Query 1: Real-Time ML Fraud Inference + Kafka Alert Fan-Out + HDFS Gold Sink
q_scoring = (
    parsed_stream.writeStream
    .queryName("payguard_ml_scoring")
    .foreachBatch(process_microbatch)
    .option("checkpointLocation", f"{HDFS}/artifacts/checkpoints/ml_scoring")
    .trigger(processingTime="5 seconds")
    .start()
)

# Query 2: Native 15-seconds Tumbling Window Gateway Monitor (with Watermark)
windowed_telemetry = (
    parsed_stream
    .withWatermark("kafka_ts", "10 seconds")
    .groupBy(
        F.window("kafka_ts", "15 seconds").alias("win"),
        "store_group",
        "use_chip",
    )
    .agg(
        F.count("*").alias("tx_count"),
        F.round(F.sum("amount"), 2).alias("total_amount_usd"),
        F.round(F.avg("amount"), 2).alias("avg_amount_usd"),
        F.sum("is_unseen_store").alias("cold_start_tx"),
    )
    .select(
        F.col("win.start").alias("window_start"),
        F.col("win.end").alias("window_end"),
        "store_group", "use_chip", "tx_count", "total_amount_usd", "avg_amount_usd", "cold_start_tx",
    )
)

q_window = (
    windowed_telemetry.writeStream
    .queryName("payguard_windowed_gateway_monitor")
    .outputMode("append")
    .format("parquet")
    .option("path", f"{HDFS}/gold/streaming/windowed_gateway_metrics")
    .option("checkpointLocation", f"{HDFS}/artifacts/checkpoints/windowed_gateway")
    .trigger(processingTime="10 seconds")
    .start()
)

print("\n[LIVE] PayGuard Structured Streaming is ACTIVE. Waiting for Kafka transactions (Ctrl+C to stop)...")
try:
    spark.streams.awaitAnyTermination()
except KeyboardInterrupt:
    print("\n[stop] Shutting down streaming queries gracefully...")
    for q in spark.streams.active:
        q.stop()
    spark.stop()
    print("[stop] Done.")