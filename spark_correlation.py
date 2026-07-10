"""
spark_correlation.py
────────────────────
Edge-to-Cloud Anomaly Detection Pipeline — MVD Phase 3
-------------------------------------------------------
PySpark Structured Streaming engine that:
  1. Reads JSON events from the local file broker (stream_data/)
  2. Applies a 30-second tumbling window per event timestamp
  3. Stages per-node aggregates via foreachBatch (pivot is not
     supported in native streaming — foreachBatch gives us full
     batch DataFrame APIs including pivot, stddev, corr)
  4. Post-stream: computes cross-sectional stddev (F.stddev) and
     pairwise Pearson correlations (F.corr) across windows
  5. Writes final CSV to ./results/windowed_correlations/

Modularity note:
  All broker I/O lives in read_from_broker().
  To migrate to Kafka, change ONLY that function body.
"""

import os
import shutil
import signal
import sys

import pyspark.sql.functions as F
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.types import (
    DoubleType,
    StringType,
    StructField,
    StructType,
)

# ── File-system paths ──────────────────────────────────────────────────────
SOURCE_PATH     = "./stream_data"
STAGING_PATH    = "./results/staging"       # intermediate parquet accumulator
FINAL_PATH      = "./results/windowed_correlations"
CHECKPOINT_PATH = "./checkpoints/spark_corr"
NODE_IDS        = ["node_1", "node_2", "node_3", "node_4"]

# ── Expected schema of JSON events produced by edge_runners.py ────────────
EVENT_SCHEMA = StructType([
    StructField("timestamp",   StringType(), True),
    StructField("node_id",     StringType(), True),
    StructField("status",      StringType(), True),
    StructField("drift_score", DoubleType(), True),
    StructField("elapsed_s",   DoubleType(), True),
    StructField("scenario",    StringType(), True),
    StructField("detector",    StringType(), True),
    StructField("drift_type",  StringType(), True),
])


# ═══════════════════════════════════════════════════════════════════════════
# BROKER INTERFACE  (modular — swap for Kafka later)
# ═══════════════════════════════════════════════════════════════════════════

def read_from_broker(
    spark: SparkSession,
    source_path: str,
    schema: StructType,
) -> DataFrame:
    """Return a streaming DataFrame from the local JSON broker directory.

    MIGRATION NOTE — to swap to Kafka, replace the body with:

        return (
            spark.readStream
                .format("kafka")
                .option("kafka.bootstrap.servers", "localhost:9092")
                .option("subscribe", "iot-drift-events")
                .load()
                .select(
                    F.from_json(
                        F.col("value").cast("string"), schema
                    ).alias("d")
                )
                .select("d.*")
                .withColumn("timestamp", F.to_timestamp("timestamp"))
        )

    Args:
        spark:       Active SparkSession.
        source_path: Directory acting as the local message broker.
        schema:      Expected JSON event schema.

    Returns:
        Streaming DataFrame of raw events with a parsed timestamp column.
    """
    return (
        spark.readStream
            .option("cleanSource", "delete")   # delete files post-processing
            .schema(schema)
            .json(source_path)
            .withColumn("timestamp", F.to_timestamp("timestamp"))
    )


# ═══════════════════════════════════════════════════════════════════════════
# FOREACHBATCH HANDLER
# ═══════════════════════════════════════════════════════════════════════════

def process_batch(batch_df: DataFrame, batch_id: int) -> None:
    """Aggregate one micro-batch into 30-second windowed, per-node summaries.

    Because pivot() and F.corr() are not supported in native streaming
    aggregations, we use foreachBatch to access the full batch DataFrame
    API.  Results are staged as Parquet for post-stream correlation
    computation.

    Args:
        batch_df: Raw events for this micro-batch.
        batch_id: Sequential micro-batch identifier (0-indexed).
    """
    if batch_df.rdd.isEmpty():
        print(f"[Batch {batch_id}] Empty micro-batch — skipping.")
        return

    n = batch_df.count()
    print(f"[Batch {batch_id}] Received {n} events. Windowing...")

    # ── 30-second tumbling window × node_id ──────────────────────────────
    windowed = (
        batch_df
        .groupBy(
            F.window("timestamp", "30 seconds").alias("win"),
            "node_id",
        )
        .agg(
            F.avg("drift_score").alias("avg_drift_score"),
            F.count("*").alias("event_count"),
            F.first("status").alias("dominant_status"),
            F.first("scenario").alias("scenario"),
        )
        .select(
            F.col("win.start").cast("string").alias("window_start"),
            F.col("win.end").cast("string").alias("window_end"),
            "node_id",
            "avg_drift_score",
            "event_count",
            "dominant_status",
            "scenario",
        )
    )

    # ── Stage to Parquet (append-safe, no header duplication issues) ──────
    windowed.write.mode("append").parquet(STAGING_PATH)
    print(f"[Batch {batch_id}] Staged {windowed.count()} window-node records.")


# ═══════════════════════════════════════════════════════════════════════════
# POST-STREAM ANALYTICS
# ═══════════════════════════════════════════════════════════════════════════

def compute_final_analytics(spark: SparkSession) -> None:
    """Read staged Parquet data and compute cross-node drift analytics.

    Computes using PySpark built-in SQL functions:
      • F.stddev()  — cross-sectional stddev of drift_score across
                      all active nodes within each 30-second window
      • F.corr()    — pairwise Pearson correlation between every
                      node pair, measured across all windows

    Writes one consolidated CSV to FINAL_PATH.

    Args:
        spark: Active SparkSession.
    """
    print("\n── Post-stream batch analytics ─────────────────────────────────")

    staged = spark.read.parquet(STAGING_PATH)

    # ── Cross-sectional stddev: spread of drift scores across nodes ───────
    stddev_df = (
        staged
        .groupBy("window_start", "window_end")
        .agg(
            F.stddev("avg_drift_score").alias("cross_sectional_stddev"),
            F.count("node_id").alias("active_nodes"),
            F.first("scenario").alias("scenario"),
        )
    )

    # ── Pivot: one row per window, one column per node_id ─────────────────
    pivoted = (
        staged
        .groupBy("window_start", "window_end")
        .pivot("node_id", NODE_IDS)
        .agg(F.avg("avg_drift_score"))
    )

    # ── Join stddev with pivoted node columns ─────────────────────────────
    result = pivoted.join(stddev_df, ["window_start", "window_end"])

    # ── Pairwise Pearson correlations across all windows ──────────────────
    # F.corr(col_a, col_b) computes Pearson r across all rows (windows here)
    node_pairs = [
        ("node_1", "node_2"),
        ("node_1", "node_3"),
        ("node_1", "node_4"),
        ("node_2", "node_3"),
        ("node_2", "node_4"),
        ("node_3", "node_4"),
    ]
    corr_aliases = {
        f"corr_{a.split('_')[1]}_{b.split('_')[1]}": F.corr(a, b)
        for a, b in node_pairs
        if a in result.columns and b in result.columns
    }
    corr_row = result.agg(
        *[expr.alias(label) for label, expr in corr_aliases.items()]
    ).first()

    # ── Build final output: one row per window with all metrics ───────────
    final_df = result.select(
        "window_start",
        "window_end",
        "scenario",
        *NODE_IDS,
        "cross_sectional_stddev",
        "active_nodes",
        *[F.lit(corr_row[label]).alias(label) for label in corr_aliases],
    ).orderBy("window_start")

    # ── Write final CSV (single file via coalesce) ────────────────────────
    final_df.coalesce(1).write.mode("overwrite").csv(FINAL_PATH, header=True)
    print(f"✅ Final results written → {FINAL_PATH}/\n")

    # ── Console display ───────────────────────────────────────────────────
    print("── Windowed Drift Scores + Cross-Sectional Stddev ─────────────")
    result.select(
        "window_start", "window_end", *NODE_IDS, "cross_sectional_stddev"
    ).orderBy("window_start").show(truncate=False)

    print("── Pairwise Pearson Correlations (across all windows) ──────────")
    for label, val in corr_row.asDict().items():
        formatted = f"{val:.4f}" if val is not None else "N/A (need ≥2 windows)"
        print(f"  {label}: {formatted}")
    print()


# ═══════════════════════════════════════════════════════════════════════════
# MAIN
# ═══════════════════════════════════════════════════════════════════════════

def main() -> None:
    # Clean up prior staging data so we get a fresh run
    for path in (STAGING_PATH, CHECKPOINT_PATH):
        if os.path.exists(path):
            shutil.rmtree(path)
    os.makedirs(os.path.dirname(FINAL_PATH), exist_ok=True)

    spark = (
        SparkSession.builder
            .appName("IoT-Drift-Correlation-MVD")
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.driver.memory", "2g")
            .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    print("\n🔥 PySpark Structured Streaming engine starting...")
    print(f"   Source  : {SOURCE_PATH}")
    print(f"   Staging : {STAGING_PATH}")
    print(f"   Output  : {FINAL_PATH}\n")

    # ── Step 1: Stream — read from broker and stage windowed aggregates ───
    raw_stream = read_from_broker(spark, SOURCE_PATH, EVENT_SCHEMA)

    query = (
        raw_stream
        .writeStream
        .foreachBatch(process_batch)
        .option("checkpointLocation", CHECKPOINT_PATH)
        .trigger(processingTime="2 seconds")     # run continuously
        .start()
    )

    def signal_handler(sig, frame):
        print("\n🛑 SIGTERM received — interrupting main thread...", flush=True)
        raise KeyboardInterrupt
        
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    try:
        query.awaitTermination()
    except KeyboardInterrupt:
        print("\n🛑 KeyboardInterrupt caught in main thread. Stopping query...", flush=True)
        try:
            query.stop()
        except Exception as e:
            print(f"Exception during query.stop(): {e}", flush=True)
    except Exception as e:
        print(f"\n🛑 Exception during awaitTermination: {e}", flush=True)
        
    print("\n✅ Streaming stopped.")

    # ── Step 2: Batch — compute correlations on staged data ───────────────
    compute_final_analytics(spark)

    spark.stop()
    print("🏁 spark_correlation.py finished.\n")


if __name__ == "__main__":
    main()
