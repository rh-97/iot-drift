from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from apps.central_processor.attention import AttentionDriftClassifier
from apps.central_processor.classifier import ConsensusClassifier
from apps.central_processor.config import CentralConfig


LOGGER = logging.getLogger(__name__)


def edge_detection_batch_schema() -> Any:
    from pyspark.sql.types import (
        ArrayType,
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
            StructField(
                "neural_context",
                StructType(
                    [
                        StructField("ready", BooleanType()),
                        StructField("training_state", StringType()),
                        StructField("latent_mean", ArrayType(DoubleType())),
                        StructField("reconstruction_error", DoubleType()),
                    ]
                ),
            ),
            StructField(
                "decisions",
                ArrayType(
                    StructType(
                        [
                            StructField("event_id", StringType()),
                            StructField("feature", StringType()),
                            StructField("observed_value", DoubleType()),
                            StructField("drift_detected", BooleanType()),
                            StructField("baseline_estimate", DoubleType()),
                        ]
                    )
                ),
            ),
        ]
    )


def read_kafka(spark: Any, config: CentralConfig) -> Any:
    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", config.bootstrap_servers)
        .option("subscribe", config.edge_drift_topic)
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


def parsed_inputs(raw: Any, config: CentralConfig) -> tuple[Any, Any]:
    from pyspark.sql import functions as F

    parsed = raw.filter(F.col("topic") == config.edge_drift_topic).withColumn(
        "event", F.from_json("raw_value", edge_detection_batch_schema())
    )
    neural_schema = (
        (F.col("event.schema_version") == "3.0.0")
        & F.col("event.neural_context").isNotNull()
    )
    supported_schema = (
        neural_schema
        if config.model_name == "attention"
        else (F.col("event.schema_version") == "2.0.0") | neural_schema
    )
    validity = (
        supported_schema
        & (F.col("event.event_type") == "edge_detection_batch")
        & F.col("event.event_id").isNotNull()
        & F.col("event.event_time").isNotNull()
        & F.col("event.experiment_id").isNotNull()
        & F.col("event.node_id").isNotNull()
        & F.col("event.source_event_id").isNotNull()
        & F.col("event.sequence").isNotNull()
        & (F.size("event.decisions") == 3)
    )
    edges = (
        parsed.filter(validity)
        .select("event", F.explode("event.decisions").alias("decision"))
        .select(
            F.col("decision.event_id").alias("edge_event_id"),
            F.to_timestamp("event.event_time").alias("edge_time"),
            F.col("event.experiment_id").alias("experiment_id"),
            F.col("event.node_id").alias("node_id"),
            F.col("event.source_event_id").alias("source_event_id"),
            F.col("event.sequence").alias("sequence"),
            F.col("decision.feature").alias("feature"),
            F.col("decision.observed_value").alias("observed_value"),
            F.col("decision.drift_detected").alias("drift_detected"),
            F.col("decision.baseline_estimate").alias("baseline_estimate"),
            F.col("event.neural_context.ready").alias("neural_ready"),
            F.col("event.neural_context.training_state").alias("neural_training_state"),
            F.col("event.neural_context.latent_mean").alias("latent_mean"),
            F.col("event.neural_context.reconstruction_error").alias("reconstruction_error"),
        )
        .filter(
            F.col("feature").isin("temperature_c", "vibration_rms", "humidity_pct")
            & F.col("observed_value").isNotNull()
            & F.col("drift_detected").isNotNull()
        )
        .withWatermark("edge_time", f"{config.watermark_seconds} seconds")
        .dropDuplicatesWithinWatermark(["edge_event_id"])
    )

    invalid = parsed.filter(~validity).select(
        "topic", "message_key", "raw_value", "partition", "offset"
    )
    return edges, invalid


def edge_windows(edges: Any, config: CentralConfig) -> Any:
    from pyspark.sql import functions as F

    return edges.groupBy(
        F.window("edge_time", f"{config.window_seconds} seconds"),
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
                "neural_ready",
                "neural_training_state",
                "latent_mean",
                "reconstruction_error",
            )
        ).alias("records")
    )


def central_batch_writer(config: CentralConfig):
    classifier = (
        AttentionDriftClassifier(config)
        if config.model_name == "attention"
        else ConsensusClassifier(config)
    )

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
        .master("local[2]")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", str(config.expected_nodes))
        .config("spark.ui.port", "4040")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = read_kafka(spark, config)
    edges, invalid = parsed_inputs(raw, config)
    windows = edge_windows(edges, config)

    central_query = (
        windows.writeStream.outputMode("append")
        .option(
            "checkpointLocation",
            f"{config.checkpoint_root}/central-v2-{config.model_name}",
        )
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
        .option("checkpointLocation", f"{config.checkpoint_root}/dlq-v2")
        .queryName("invalid-event-routing")
        .start()
    )
    # Kafka can legitimately be idle for long periods. The container runtime already
    # detects a dead Spark process, so readiness means both streaming queries started.
    Path(config.health_file).touch()
    LOGGER.info(
        "central processor started expected_nodes=%s window_seconds=%s topic=%s",
        config.expected_nodes,
        config.window_seconds,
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
