from __future__ import annotations

import argparse
import logging
import os

from .config import (
    DETECTOR_NAMES,
    DRIFT_DIRECTIONS,
    DRIFT_KINDS,
    DRIFT_SHAPES,
    FEATURE_NAMES,
    SCENARIOS,
    SIGNAL_VARIABILITY_MODES,
    EdgeConfig,
)
from .kafka_publisher import KafkaPublisher
from .publishers import (
    EDGE_DRIFT_TOPIC,
    GROUND_TRUTH_TOPIC,
    TELEMETRY_TOPIC,
    JsonLinesPublisher,
)
from .service import EdgeNodeService


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


def env_bool(name: str, default: bool) -> bool:
    return env(name, str(default)).strip().lower() in {"1", "true", "yes", "on"}


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run one realistic multivariate IoT edge node."
    )
    parser.add_argument("--node-id", default=env("NODE_ID", "node_1"))
    parser.add_argument("--experiment-id", default=env("EXPERIMENT_ID", "demo-001"))
    parser.add_argument(
        "--expected-nodes", type=int, default=int(env("EXPECTED_NODES", "4"))
    )
    parser.add_argument(
        "--sample-rate-hz", type=float, default=float(env("EDGE_SAMPLE_RATE_HZ", "10"))
    )
    parser.add_argument(
        "--duration", type=float, default=float(env("EDGE_DURATION_SECONDS", "0"))
    )
    parser.add_argument(
        "--detector",
        choices=DETECTOR_NAMES,
        default=env("EDGE_MODEL", "adwin"),
    )
    parser.add_argument("--seed", type=int, default=int(env("EDGE_RANDOM_SEED", "42")))
    parser.add_argument(
        "--shared-seed", type=int, default=int(env("EDGE_SHARED_RANDOM_SEED", "42"))
    )
    parser.add_argument(
        "--signal-variability",
        choices=SIGNAL_VARIABILITY_MODES,
        default=env("SIGNAL_VARIABILITY", "realistic"),
        help="Synthetic signal model. Use simple only for historical comparisons.",
    )
    parser.add_argument(
        "--transient-rate-multiplier",
        type=float,
        default=float(env("SIGNAL_TRANSIENT_RATE_MULTIPLIER", "1.0")),
    )
    parser.add_argument(
        "--shared-environment-strength",
        type=float,
        default=float(env("SIGNAL_SHARED_ENVIRONMENT_STRENGTH", "1.0")),
    )
    parser.add_argument(
        "--scenario", choices=SCENARIOS, default=env("SCENARIO", "none")
    )
    parser.add_argument(
        "--local-drift-node", default=env("LOCAL_DRIFT_NODE", "node_1")
    )
    parser.add_argument(
        "--drift-start",
        type=float,
        default=float(env("DRIFT_START_SECONDS", "60")),
    )
    parser.add_argument(
        "--drift-shape",
        choices=DRIFT_SHAPES,
        default=env("DRIFT_SHAPE", "step"),
    )
    parser.add_argument(
        "--drift-direction",
        choices=DRIFT_DIRECTIONS,
        default=env("DRIFT_DIRECTION", "increase"),
    )
    parser.add_argument(
        "--drift-kind",
        choices=DRIFT_KINDS,
        default=env("DRIFT_KIND", "mean"),
    )
    parser.add_argument(
        "--drift-variance-multiplier",
        type=float,
        default=float(env("DRIFT_VARIANCE_MULTIPLIER", "2.0")),
    )
    parser.add_argument(
        "--drift-correlation-strength",
        type=float,
        default=float(env("DRIFT_CORRELATION_STRENGTH", "0.85")),
    )
    parser.add_argument(
        "--drift-features",
        default=env("DRIFT_FEATURES", ",".join(FEATURE_NAMES)),
        help="Comma-separated subset of temperature_c,vibration_rms,humidity_pct.",
    )
    parser.add_argument(
        "--publisher",
        choices=("jsonl", "kafka"),
        default=env("EDGE_PUBLISHER", "jsonl"),
        help="Output transport. Containers use Kafka; local inspection can use JSON Lines.",
    )
    parser.add_argument(
        "--output",
        default=os.getenv("EDGE_OUTPUT_PATH"),
        help="Optional JSON Lines file; defaults to stdout.",
    )
    parser.add_argument(
        "--health-file",
        default=os.getenv("EDGE_HEALTH_FILE"),
        help="Optional liveness file updated after every completed sample.",
    )
    parser.add_argument(
        "--vae-window-size", type=int, default=int(env("VAE_WINDOW_SIZE", "16"))
    )
    parser.add_argument(
        "--vae-warmup-samples",
        type=int,
        default=int(env("VAE_WARMUP_SAMPLES", "128")),
    )
    parser.add_argument(
        "--vae-hidden-dim", type=int, default=int(env("VAE_HIDDEN_DIM", "12"))
    )
    parser.add_argument(
        "--vae-latent-dim", type=int, default=int(env("VAE_LATENT_DIM", "6"))
    )
    parser.add_argument(
        "--vae-learning-rate",
        type=float,
        default=float(env("VAE_LEARNING_RATE", "0.002")),
    )
    parser.add_argument(
        "--vae-beta", type=float, default=float(env("VAE_BETA", "0.001"))
    )
    parser.add_argument(
        "--vae-threshold-quantile",
        type=float,
        default=float(env("VAE_THRESHOLD_QUANTILE", "0.99")),
    )
    parser.add_argument(
        "--vae-persistence", type=int, default=int(env("VAE_PERSISTENCE", "3"))
    )
    parser.add_argument(
        "--vae-online-learning",
        action=argparse.BooleanOptionalAction,
        default=env_bool("VAE_ONLINE_LEARNING", True),
    )
    parser.add_argument(
        "--vae-update-interval",
        type=int,
        default=int(env("VAE_UPDATE_INTERVAL", "10")),
    )
    parser.add_argument("--vae-model-dir", default=os.getenv("VAE_MODEL_DIR"))
    parser.add_argument(
        "--kafka-bootstrap-servers",
        default=env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
    )
    parser.add_argument(
        "--telemetry-topic",
        default=env("KAFKA_TELEMETRY_TOPIC", TELEMETRY_TOPIC),
    )
    parser.add_argument(
        "--edge-drift-topic",
        default=env("KAFKA_EDGE_DRIFT_TOPIC", EDGE_DRIFT_TOPIC),
    )
    parser.add_argument(
        "--ground-truth-topic",
        default=env("KAFKA_GROUND_TRUTH_TOPIC", GROUND_TRUTH_TOPIC),
    )
    return parser


def main() -> None:
    args = build_parser().parse_args()
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    config = EdgeConfig(
        node_id=args.node_id,
        experiment_id=args.experiment_id,
        expected_nodes=args.expected_nodes,
        sample_rate_hz=args.sample_rate_hz,
        duration_seconds=args.duration,
        detector_name=args.detector,
        random_seed=args.seed,
        shared_random_seed=args.shared_seed,
        signal_variability=args.signal_variability,
        transient_rate_multiplier=args.transient_rate_multiplier,
        shared_environment_strength=args.shared_environment_strength,
        scenario=args.scenario,
        local_drift_node=args.local_drift_node,
        drift_start_seconds=args.drift_start,
        drift_shape=args.drift_shape,
        drift_direction=args.drift_direction,
        drift_kind=args.drift_kind,
        drift_variance_multiplier=args.drift_variance_multiplier,
        drift_correlation_strength=args.drift_correlation_strength,
        drift_features=tuple(
            feature.strip()
            for feature in args.drift_features.split(",")
            if feature.strip()
        ),
        health_file=args.health_file,
        vae_window_size=args.vae_window_size,
        vae_warmup_samples=args.vae_warmup_samples,
        vae_hidden_dim=args.vae_hidden_dim,
        vae_latent_dim=args.vae_latent_dim,
        vae_learning_rate=args.vae_learning_rate,
        vae_beta=args.vae_beta,
        vae_threshold_quantile=args.vae_threshold_quantile,
        vae_persistence=args.vae_persistence,
        vae_online_learning=args.vae_online_learning,
        vae_update_interval=args.vae_update_interval,
        vae_model_dir=args.vae_model_dir,
    )
    if args.publisher == "kafka":
        publisher = KafkaPublisher.from_settings(
            bootstrap_servers=args.kafka_bootstrap_servers,
            client_id=config.node_id,
            topic_mapping={
                TELEMETRY_TOPIC: args.telemetry_topic,
                EDGE_DRIFT_TOPIC: args.edge_drift_topic,
                GROUND_TRUTH_TOPIC: args.ground_truth_topic,
            },
        )
    else:
        publisher = JsonLinesPublisher(args.output)
    EdgeNodeService(config, publisher).run()
