from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from apps.central_processor.classifier import ConsensusClassifier
from apps.central_processor.config import CentralConfig


LOGGER = logging.getLogger(__name__)


def telemetry_schema() -> Any:
    from pyspark.sql.types import (
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_type", StringType()),
            StructField("event_id", StringType()),
            StructField("event_time", StringType()),
            StructField("experiment_id", StringType()),
            StructField("node_id", StringType()),
            StructField("sequence", LongType()),
            StructField(
                "features",
                StructType(
                    [
                        StructField("temperature_c", DoubleType()),
                        StructField("vibration_rms", DoubleType()),
                        StructField("humidity_pct", DoubleType()),
                    ]
                ),
            ),
        ]
    )


def edge_detection_schema() -> Any:
    from pyspark.sql.types import (
        BooleanType,
        DoubleType,
        LongType,
        StringType,
        StructField,
        StructType,
    )

    return StructType(
        [
            StructField("schema_version", StringType()),
            StructField("event_type", StringType()),
            StructField("event_id", StringType()),
            StructField("event_time", StringType()),
            StructField("experiment_id", StringType()),
            StructField("node_id", StringType()),
            StructField("source_event_id", StringType()),
            StructField("sequence", LongType()),
            StructField("feature", StringType()),
            StructField("observed_value", DoubleType()),
            StructField("drift_detected", BooleanType()),
            StructField("baseline_estimate", DoubleType()),
        ]
    )


def read_kafka(spark: Any, config: CentralConfig) -> Any:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", f"{config.telemetry_topic},{config.edge_drift_topic}")
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "true")
        .load()
        .selectExpr(
            "CAST(topic AS STRING) AS topic",
            "CAST(key AS STRING) AS message_key",
            "CAST(value AS STRING) AS raw_value",
            "partition",
            "offset",
            "timestamp AS kafka_time",
        )
    )


def parsed_inputs(raw: Any, config: CentralConfig) -> tuple[Any, Any, Any]:
    from pyspark.sql import functions as F

    telemetry_parsed = raw.filter(F.col("topic") == config.telemetry_topic).withColumn(
        "event", F.from_json("raw_value", telemetry_schema())
    )
    telemetry_validity = (
        (F.col("event.schema_version") == "1.0.0")
        & (F.col("event.event_type") == "telemetry")
        & F.col("event.event_id").isNotNull()
        & F.col("event.event_time").isNotNull()
        & F.col("event.experiment_id").isNotNull()
        & F.col("event.node_id").isNotNull()
        & F.col("event.sequence").isNotNull()
        & F.col("event.features.temperature_c").isNotNull()
        & F.col("event.features.vibration_rms").isNotNull()
        & F.col("event.features.humidity_pct").isNotNull()
    )
    telemetry = (
        telemetry_parsed.filter(telemetry_validity)
        .select(
            F.col("event.event_id").alias("telemetry_event_id"),
            F.to_timestamp("event.event_time").alias("telemetry_time"),
            F.col("event.experiment_id").alias("telemetry_experiment_id"),
            F.col("event.node_id").alias("telemetry_node_id"),
            F.col("event.sequence").alias("telemetry_sequence"),
            F.col("event.features.temperature_c").alias("temperature_c"),
            F.col("event.features.vibration_rms").alias("vibration_rms"),
            F.col("event.features.humidity_pct").alias("humidity_pct"),
        )
        .withWatermark("telemetry_time", f"{config.watermark_seconds} seconds")
        .dropDuplicatesWithinWatermark(["telemetry_event_id"])
    )

    edge_parsed = raw.filter(F.col("topic") == config.edge_drift_topic).withColumn(
        "event", F.from_json("raw_value", edge_detection_schema())
    )
    edge_validity = (
        (F.col("event.schema_version") == "1.0.0")
        & (F.col("event.event_type") == "edge_detection")
        & F.col("event.event_id").isNotNull()
        & F.col("event.event_time").isNotNull()
        & F.col("event.experiment_id").isNotNull()
        & F.col("event.node_id").isNotNull()
        & F.col("event.source_event_id").isNotNull()
        & F.col("event.sequence").isNotNull()
        & F.col("event.feature").isin(
            "temperature_c", "vibration_rms", "humidity_pct"
        )
        & F.col("event.observed_value").isNotNull()
        & F.col("event.drift_detected").isNotNull()
    )
    edges = (
        edge_parsed.filter(edge_validity)
        .select(
            F.col("event.event_id").alias("edge_event_id"),
            F.to_timestamp("event.event_time").alias("edge_time"),
            F.col("event.experiment_id").alias("edge_experiment_id"),
            F.col("event.node_id").alias("edge_node_id"),
            F.col("event.source_event_id").alias("source_event_id"),
            F.col("event.sequence").alias("edge_sequence"),
            F.col("event.feature").alias("feature"),
            F.col("event.drift_detected").alias("drift_detected"),
            F.col("event.baseline_estimate").alias("baseline_estimate"),
        )
        .withWatermark("edge_time", f"{config.watermark_seconds} seconds")
        .dropDuplicatesWithinWatermark(["edge_event_id"])
    )

    invalid = telemetry_parsed.filter(~telemetry_validity).select(
        "topic", "message_key", "raw_value", "partition", "offset"
    ).unionByName(
        edge_parsed.filter(~edge_validity).select(
            "topic", "message_key", "raw_value", "partition", "offset"
        )
    )
    return telemetry, edges, invalid


def joined_windows(telemetry: Any, edges: Any, config: CentralConfig) -> Any:
    from pyspark.sql import functions as F

    tolerance = F.expr(f"INTERVAL {config.watermark_seconds} SECONDS")
    condition = (
        (telemetry.telemetry_event_id == edges.source_event_id)
        & (telemetry.telemetry_experiment_id == edges.edge_experiment_id)
        & (telemetry.telemetry_node_id == edges.edge_node_id)
        & (telemetry.telemetry_sequence == edges.edge_sequence)
        & (edges.edge_time >= telemetry.telemetry_time - tolerance)
        & (edges.edge_time <= telemetry.telemetry_time + tolerance)
    )
    joined = telemetry.join(edges, condition, "inner").select(
        F.col("telemetry_experiment_id").alias("experiment_id"),
        "telemetry_time",
        F.col("telemetry_node_id").alias("node_id"),
        "source_event_id",
        F.col("telemetry_sequence").alias("sequence"),
        "feature",
        F.when(F.col("feature") == "temperature_c", F.col("temperature_c"))
        .when(F.col("feature") == "vibration_rms", F.col("vibration_rms"))
        .otherwise(F.col("humidity_pct"))
        .alias("observed_value"),
        "baseline_estimate",
        "drift_detected",
    )
    return joined.groupBy(
        F.window("telemetry_time", f"{config.window_seconds} seconds"),
        "experiment_id",
    ).agg(
        F.collect_list(
            F.struct(
                "node_id",
                "source_event_id",
                "sequence",
                "feature",
                "observed_value",
                "baseline_estimate",
                "drift_detected",
            )
        ).alias("records")
    )


def central_batch_writer(config: CentralConfig):
    classifier = ConsensusClassifier(config)

    def write_batch(batch: Any, batch_id: int) -> None:
        Path(config.health_file).touch()
        output = []
        for row in batch.toLocalIterator():
            event = classifier.classify(
                experiment_id=row.experiment_id,
                window_start=row.window.start,
                window_end=row.window.end,
                records=[record.asDict(recursive=True) for record in row.records],
            )
            output.append((row.experiment_id, json.dumps(event, separators=(",", ":"))))
        if not output:
            return
        (
            batch.sparkSession.createDataFrame(output, "key string, value string")
            .write.format("kafka")
            .option("kafka.bootstrap.servers", config.bootstrap_servers)
            .option("topic", config.central_drift_topic)
            .save()
        )
        LOGGER.info("central batch=%s published_windows=%s", batch_id, len(output))

    return write_batch


def dead_letters(invalid: Any) -> Any:
    from pyspark.sql import functions as F

    event_time = F.date_format(
        F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'"
    )
    value = F.to_json(
        F.struct(
            F.lit("1.0.0").alias("schema_version"),
            F.lit("dead_letter").alias("event_type"),
            F.expr("uuid()").alias("event_id"),
            event_time.alias("event_time"),
            F.col("topic").alias("original_topic"),
            F.col("partition").alias("original_partition"),
            F.col("offset").alias("original_offset"),
            F.lit("central_parse").alias("failure_stage"),
            F.lit("contract_validation_error").alias("error_type"),
            F.lit("Message does not match the expected topic contract").alias(
                "error_message"
            ),
            F.col("raw_value").alias("original_payload"),
        )
    )
    return invalid.select(
        F.coalesce("message_key", F.lit("unknown")).cast("string").alias("key"),
        value.alias("value"),
    )


def main() -> None:
    from pyspark.sql import SparkSession

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    config = CentralConfig.from_environment()
    Path(config.checkpoint_root).mkdir(parents=True, exist_ok=True)
    spark = (
        SparkSession.builder.appName("iot-drift-central-processor")
        .master("local[*]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(config.expected_nodes))
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka(spark, config)
    telemetry, edges, invalid = parsed_inputs(raw, config)
    windows = joined_windows(telemetry, edges, config)

    central_query = (
        windows.writeStream.outputMode("append")
        .option("checkpointLocation", f"{config.checkpoint_root}/central")
        .foreachBatch(central_batch_writer(config))
        .queryName("central-drift-classification")
        .start()
    )
    dlq_query = (
        dead_letters(invalid)
        .writeStream.format("kafka")
        .outputMode("append")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("topic", config.dlq_topic)
        .option("checkpointLocation", f"{config.checkpoint_root}/dlq")
        .queryName("invalid-event-routing")
        .start()
    )
    # Kafka can legitimately be idle for long periods. The container runtime already
    # detects a dead Spark process, so readiness means both streaming queries started.
    Path(config.health_file).touch()
    LOGGER.info(
        "central processor started expected_nodes=%s window_seconds=%s topics=%s,%s",
        config.expected_nodes,
        config.window_seconds,
        config.telemetry_topic,
        config.edge_drift_topic,
    )
    try:
        spark.streams.awaitAnyTermination()
    finally:
        central_query.stop()
        dlq_query.stop()
        spark.stop()


if __name__ == "__main__":
    main()
