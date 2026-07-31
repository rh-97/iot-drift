from __future__ import annotations

import argparse
import logging
import os

from .config import (
    DETECTOR_NAMES,
    DRIFT_DIRECTIONS,
    DRIFT_SHAPES,
    FEATURE_NAMES,
    SCENARIOS,
    EdgeConfig,
)
from .publishers import JsonLinesPublisher
from .service import EdgeNodeService


def env(name: str, default: str) -> str:
    return os.getenv(name, default)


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
        "--drift-features",
        default=env("DRIFT_FEATURES", ",".join(FEATURE_NAMES)),
        help="Comma-separated subset of temperature_c,vibration_rms,humidity_pct.",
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
        scenario=args.scenario,
        local_drift_node=args.local_drift_node,
        drift_start_seconds=args.drift_start,
        drift_shape=args.drift_shape,
        drift_direction=args.drift_direction,
        drift_features=tuple(
            feature.strip()
            for feature in args.drift_features.split(",")
            if feature.strip()
        ),
        health_file=args.health_file,
    )
    EdgeNodeService(config, JsonLinesPublisher(args.output)).run()
