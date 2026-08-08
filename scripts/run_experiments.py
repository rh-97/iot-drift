#!/usr/bin/env python3
"""Run reproducible, paired model experiments against the local Compose pipeline.

The runner never deletes volumes or rows. Each case has a deterministic experiment ID,
an isolated Spark/attention checkpoint, and a versioned JSON result.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import statistics
import subprocess
import sys
import threading
import time
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_MATRIX = ROOT / "config/experiments/smoke.json"
DEFAULT_RESULTS = ROOT / "results/experiments"
EDGE_SERVICES = ("edge-1", "edge-2", "edge-3", "edge-4")
EXPERIMENT_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")
MEMORY_PATTERN = re.compile(r"^([0-9.]+)([KMGT]?i?B)$")


class ExperimentError(RuntimeError):
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def canonical_hash(value: Any) -> str:
    payload = json.dumps(value, sort_keys=True, separators=(",", ":")).encode()
    return hashlib.sha256(payload).hexdigest()


def parse_memory_mib(value: str) -> float:
    match = MEMORY_PATTERN.fullmatch(value.strip())
    if not match:
        raise ValueError(f"unsupported memory value: {value!r}")
    number, unit = match.groups()
    factors = {
        "B": 1 / 1024**2,
        "KB": 1000 / 1024**2,
        "KiB": 1 / 1024,
        "MB": 1000**2 / 1024**2,
        "MiB": 1,
        "GB": 1000**3 / 1024**2,
        "GiB": 1024,
        "TB": 1000**4 / 1024**2,
        "TiB": 1024**2,
    }
    return float(number) * factors[unit]


@dataclass(frozen=True)
class ExperimentCase:
    matrix: str
    name: str
    seed: int
    configuration: dict[str, Any]
    config_hash: str
    experiment_id: str

    @classmethod
    def create(
        cls, matrix: str, definition: dict[str, Any], defaults: dict[str, Any], seed: int
    ) -> "ExperimentCase":
        configuration = {**defaults, **definition, "seed": int(seed)}
        name = str(configuration.pop("name"))
        configuration["matrix"] = matrix
        configuration["case_name"] = name
        configuration["node_seeds"] = {
            f"node_{number}": int(seed) + number * 1009 for number in range(1, 5)
        }
        digest = canonical_hash(configuration)
        experiment_id = f"exp-{matrix}-{name}-s{seed}-{digest[:8]}".lower()
        if not EXPERIMENT_PATTERN.fullmatch(experiment_id):
            raise ExperimentError(
                f"generated experiment ID is unsafe or too long: {experiment_id!r}"
            )
        return cls(matrix, name, int(seed), configuration, digest, experiment_id)


def load_matrix(path: Path) -> tuple[dict[str, Any], list[ExperimentCase]]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if data.get("schema_version") != "1.0.0":
        raise ExperimentError("matrix schema_version must be 1.0.0")
    required = ("name", "defaults", "seeds", "experiments")
    missing = [key for key in required if key not in data]
    if missing:
        raise ExperimentError(f"matrix is missing fields: {missing}")
    if not data["seeds"] or not data["experiments"]:
        raise ExperimentError("matrix needs at least one seed and experiment")
    cases = [
        ExperimentCase.create(data["name"], definition, data["defaults"], seed)
        for seed in data["seeds"]
        for definition in data["experiments"]
    ]
    ids = [case.experiment_id for case in cases]
    if len(ids) != len(set(ids)):
        raise ExperimentError("matrix generates duplicate experiment IDs")
    for case in cases:
        validate_configuration(case.configuration)
    return data, cases


def validate_configuration(config: dict[str, Any]) -> None:
    if config.get("edge_model") not in {"adwin", "page_hinkley", "kswin", "vae"}:
        raise ExperimentError("unsupported edge_model")
    if config.get("central_model") not in {"rules", "attention"}:
        raise ExperimentError("unsupported central_model")
    if config.get("scenario") not in {"none", "local", "global", "mixed"}:
        raise ExperimentError("unsupported scenario")
    if config.get("drift_kind", "mean") not in {"mean", "variance", "correlation"}:
        raise ExperimentError("unsupported drift_kind")
    for field in ("sample_rate_hz", "measurement_seconds", "drain_seconds"):
        if float(config.get(field, 0)) <= 0:
            raise ExperimentError(f"{field} must be positive")
    drift_start = float(config.get("drift_start_seconds", 0))
    if config["scenario"] != "none" and not 0 < drift_start < float(
        config["measurement_seconds"]
    ):
        raise ExperimentError("drift_start_seconds must fall inside the measurement")
    features = config.get("drift_features", [])
    allowed = {"temperature_c", "vibration_rms", "humidity_pct"}
    if not features or not set(features) <= allowed:
        raise ExperimentError("drift_features contains an unsupported feature")


def select_cases(
    cases: list[ExperimentCase], filters: list[str], maximum: int | None
) -> list[ExperimentCase]:
    selected = cases
    if filters:
        selected = [
            case
            for case in cases
            if any(token in case.experiment_id or token == case.name for token in filters)
        ]
    return selected[:maximum] if maximum is not None else selected


class Pipeline:
    def __init__(self, *, verbose: bool = True) -> None:
        self.verbose = verbose

    def command(
        self,
        args: list[str],
        *,
        environment: dict[str, str] | None = None,
        check: bool = True,
    ) -> str:
        if self.verbose:
            print(f"  $ {' '.join(args)}", flush=True)
        completed = subprocess.run(
            args,
            cwd=ROOT,
            env=environment,
            text=True,
            capture_output=True,
        )
        if check and completed.returncode:
            detail = completed.stderr.strip() or completed.stdout.strip()
            raise ExperimentError(f"command failed ({completed.returncode}): {detail}")
        return completed.stdout.strip()

    def compose(
        self, *args: str, overrides: dict[str, str] | None = None, check: bool = True
    ) -> str:
        environment = os.environ.copy()
        environment.update(overrides or {})
        return self.command(
            ["docker", "compose", *args], environment=environment, check=check
        )

    def sql(self, query: str) -> str:
        return self.compose(
            "exec",
            "--no-TTY",
            "timescaledb",
            "psql",
            "-U",
            os.getenv("POSTGRES_USER", "iot_drift"),
            "-d",
            os.getenv("POSTGRES_DB", "iot_drift"),
            "-v",
            "ON_ERROR_STOP=1",
            "-A",
            "-t",
            "-F",
            "|",
            "-c",
            query,
        )

    def healthy(self, container: str) -> bool:
        output = self.command(
            [
                "docker",
                "inspect",
                "--format",
                "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}",
                container,
            ],
            check=False,
        )
        return output in {"healthy", "running", "exited"}

    def wait_for(self, description: str, predicate: Any, timeout: float) -> Any:
        deadline = time.monotonic() + timeout
        last: Any = None
        while time.monotonic() < deadline:
            try:
                last = predicate()
                if last:
                    return last
            except (ExperimentError, ValueError):
                pass
            time.sleep(2)
        raise ExperimentError(
            f"timed out after {timeout:.0f}s waiting for {description}; last={last!r}"
        )

    def preflight(self) -> dict[str, Any]:
        self.command(["docker", "info", "--format", "{{json .ServerVersion}}"])
        self.compose("config", "--quiet")
        memory = self.command(
            ["docker", "info", "--format", "{{json .MemTotal}}"]
        ).strip('"')
        memory_gib = int(memory) / 1024**3 if memory.isdigit() else None
        return {"docker_memory_gib": round(memory_gib, 2) if memory_gib else None}

    def build(self) -> None:
        self.compose("build", "edge-1", "central-processor", "storage-writer")

    def start_infrastructure(self) -> None:
        self.compose("up", "--detach", "--no-build", "kafka", "timescaledb")
        for container in ("iot-kafka-broker", "iot-timescaledb"):
            self.wait_for(
                f"{container} health", lambda name=container: self.healthy(name), 150
            )
        self.compose(
            "up",
            "--detach",
            "--no-build",
            "kafka-init",
            "database-migrations",
            "storage-writer",
        )
        self.wait_for(
            "storage writer health", lambda: self.healthy("iot-storage-writer"), 90
        )

    def start_central(self, case: ExperimentCase) -> dict[str, str]:
        checkpoint = f"/opt/iot-drift/checkpoints/experiments/{case.experiment_id}/spark"
        state = f"/opt/iot-drift/checkpoints/experiments/{case.experiment_id}/attention.json"
        overrides = {
            "CENTRAL_MODEL": str(case.configuration["central_model"]),
            "CENTRAL_CHECKPOINT_ROOT": checkpoint,
            "ATTENTION_STATE_PATH": state,
            "ATTENTION_ONLINE_LEARNING": bool_text(
                case.configuration.get("attention_online_learning", True)
            ),
            "CENTRAL_WINDOW_SECONDS": str(
                case.configuration.get("central_window_seconds", 10)
            ),
            "CENTRAL_WATERMARK_SECONDS": str(
                case.configuration.get("central_watermark_seconds", 10)
            ),
            "ATTENTION_WARMUP_WINDOWS": str(
                case.configuration.get("attention_warmup_windows", 3)
            ),
            "ATTENTION_THRESHOLD_QUANTILE": str(
                case.configuration.get("attention_threshold_quantile", 0.99)
            ),
            "ATTENTION_PERSISTENCE": str(
                case.configuration.get("attention_persistence", 2)
            ),
        }
        self.compose(
            "up",
            "--detach",
            "--force-recreate",
            "--no-build",
            "central-processor",
            overrides=overrides,
        )
        self.wait_for(
            "central processor health",
            lambda: self.healthy("iot-central-processor"),
            150,
        )
        return overrides

    def start_edges(self, case: ExperimentCase) -> dict[str, str]:
        config = case.configuration
        overrides = {
            "EXPERIMENT_ID": case.experiment_id,
            "EDGE_MODEL": str(config["edge_model"]),
            "SCENARIO": str(config["scenario"]),
            "EDGE_SAMPLE_RATE_HZ": str(config["sample_rate_hz"]),
            "EDGE_DURATION_SECONDS": "0",
            "DRIFT_START_SECONDS": str(config["drift_start_seconds"]),
            "DRIFT_SHAPE": str(config.get("drift_shape", "step")),
            "DRIFT_DIRECTION": str(config.get("drift_direction", "increase")),
            "DRIFT_KIND": str(config.get("drift_kind", "mean")),
            "DRIFT_VARIANCE_MULTIPLIER": str(
                config.get("drift_variance_multiplier", 2.0)
            ),
            "DRIFT_CORRELATION_STRENGTH": str(
                config.get("drift_correlation_strength", 0.85)
            ),
            "EDGE_SHARED_RANDOM_SEED": str(config["seed"]),
            "DRIFT_FEATURES": ",".join(config["drift_features"]),
            "VAE_ONLINE_LEARNING": bool_text(config.get("vae_online_learning", True)),
            "VAE_WARMUP_SAMPLES": str(config.get("vae_warmup_samples", 128)),
        }
        optional_environment = {
            "vae_window_size": "VAE_WINDOW_SIZE",
            "vae_hidden_dim": "VAE_HIDDEN_DIM",
            "vae_latent_dim": "VAE_LATENT_DIM",
            "vae_learning_rate": "VAE_LEARNING_RATE",
            "vae_beta": "VAE_BETA",
            "vae_threshold_quantile": "VAE_THRESHOLD_QUANTILE",
            "vae_persistence": "VAE_PERSISTENCE",
            "vae_update_interval": "VAE_UPDATE_INTERVAL",
            "signal_variability": "SIGNAL_VARIABILITY",
            "signal_transient_rate_multiplier": "SIGNAL_TRANSIENT_RATE_MULTIPLIER",
            "signal_shared_environment_strength": "SIGNAL_SHARED_ENVIRONMENT_STRENGTH",
        }
        for field, environment_name in optional_environment.items():
            if field in config:
                overrides[environment_name] = str(config[field])
        for node, seed in config["node_seeds"].items():
            number = node.removeprefix("node_")
            overrides[f"EDGE_{number}_RANDOM_SEED"] = str(seed)
        self.compose(
            "up",
            "--detach",
            "--force-recreate",
            "--no-build",
            "--no-deps",
            *EDGE_SERVICES,
            overrides=overrides,
        )
        for number in range(1, 5):
            container = f"iot-edge-node-{number}"
            self.wait_for(
                f"{container} health",
                lambda name=container: self.healthy(name),
                60,
            )
        return overrides

    def stop_edges(self) -> None:
        self.compose("stop", "--timeout", "20", *EDGE_SERVICES, check=False)

    def stop_all(self) -> None:
        self.compose("stop", "--timeout", "30", check=False)

    def event_span(self, experiment_id: str) -> float:
        value = self.sql(
            "SELECT COALESCE(EXTRACT(EPOCH FROM (MAX(event_time)-MIN(event_time))),0) "
            f"FROM telemetry WHERE experiment_id='{experiment_id}';"
        )
        return float(value or 0)

    def central_covers_measurement(self, experiment_id: str, seconds: float) -> bool:
        value = self.sql(
            "SELECT COALESCE(MAX(c.window_end) >= MIN(t.event_time) + "
            f"INTERVAL '{float(seconds)} seconds', FALSE) "
            "FROM telemetry t LEFT JOIN central_detections c "
            "ON c.experiment_id=t.experiment_id "
            f"WHERE t.experiment_id='{experiment_id}';"
        )
        return value == "t"

    def truth_count(self, experiment_id: str) -> int:
        return int(
            self.sql(
                "SELECT COUNT(*) FROM experiment_ground_truth "
                f"WHERE experiment_id='{experiment_id}';"
            )
            or 0
        )

    def stored_event_count(self, experiment_id: str) -> int:
        return int(
            self.sql(
                "SELECT (SELECT COUNT(*) FROM telemetry "
                f"WHERE experiment_id='{experiment_id}') + "
                "(SELECT COUNT(*) FROM edge_detections "
                f"WHERE experiment_id='{experiment_id}') + "
                "(SELECT COUNT(*) FROM central_detections "
                f"WHERE experiment_id='{experiment_id}') + "
                "(SELECT COUNT(*) FROM edge_neural_contexts "
                f"WHERE experiment_id='{experiment_id}') + "
                "(SELECT COUNT(*) FROM experiment_ground_truth "
                f"WHERE experiment_id='{experiment_id}');"
            )
            or 0
        )


def bool_text(value: Any) -> str:
    return "true" if bool(value) else "false"


class ResourceSampler:
    def __init__(self, pipeline: Pipeline, interval: float = 5.0) -> None:
        self.pipeline = pipeline
        self.interval = interval
        self.samples: list[dict[str, Any]] = []
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def start(self) -> None:
        self._thread = threading.Thread(target=self._run, daemon=True)
        self._thread.start()

    def _run(self) -> None:
        wanted = re.compile(r"^iot-(?:edge|central|kafka|storage|timescale)")
        while not self._stop.is_set():
            completed = subprocess.run(
                [
                    "docker",
                    "stats",
                    "--no-stream",
                    "--format",
                    "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
                ],
                cwd=ROOT,
                text=True,
                capture_output=True,
            )
            output = completed.stdout
            captured = utc_now()
            for line in output.splitlines():
                try:
                    name, cpu, memory = line.split("|", 2)
                    used = memory.split("/", 1)[0].strip()
                    if wanted.match(name):
                        self.samples.append(
                            {
                                "at": captured,
                                "container": name,
                                "cpu_percent": float(cpu.rstrip("%")),
                                "memory_mib": parse_memory_mib(used),
                            }
                        )
                except ValueError:
                    continue
            self._stop.wait(self.interval)

    def finish(self) -> dict[str, Any]:
        self._stop.set()
        if self._thread:
            self._thread.join(timeout=self.interval + 5)
        by_container: dict[str, list[dict[str, Any]]] = {}
        for sample in self.samples:
            by_container.setdefault(sample["container"], []).append(sample)
        summary = {}
        for name, rows in sorted(by_container.items()):
            summary[name] = {
                "samples": len(rows),
                "cpu_mean_percent": round(
                    statistics.fmean(row["cpu_percent"] for row in rows), 3
                ),
                "cpu_peak_percent": round(max(row["cpu_percent"] for row in rows), 3),
                "memory_mean_mib": round(
                    statistics.fmean(row["memory_mib"] for row in rows), 3
                ),
                "memory_peak_mib": round(max(row["memory_mib"] for row in rows), 3),
            }
        by_time: dict[str, list[dict[str, Any]]] = {}
        for sample in self.samples:
            by_time.setdefault(sample["at"], []).append(sample)
        cpu_totals = [sum(row["cpu_percent"] for row in rows) for rows in by_time.values()]
        memory_totals = [sum(row["memory_mib"] for row in rows) for rows in by_time.values()]
        system = {
            "cpu_mean_percent": round(statistics.fmean(cpu_totals), 3) if cpu_totals else None,
            "cpu_peak_percent": round(max(cpu_totals), 3) if cpu_totals else None,
            "memory_mean_mib": round(statistics.fmean(memory_totals), 3)
            if memory_totals
            else None,
            "memory_peak_mib": round(max(memory_totals), 3) if memory_totals else None,
        }
        return {"system": system, "containers": summary, "raw_samples": self.samples}


def pipe_row(value: str, expected: int) -> list[str]:
    fields = value.split("|")
    if len(fields) != expected:
        raise ExperimentError(f"expected {expected} SQL fields, got {value!r}")
    return fields


def safe_ratio(numerator: float, denominator: float) -> float | None:
    return round(numerator / denominator, 6) if denominator else None


def binary_scores(tp: int, fp: int, fn: int, tn: int) -> dict[str, Any]:
    precision = safe_ratio(tp, tp + fp)
    recall = safe_ratio(tp, tp + fn)
    f1 = (
        round(2 * precision * recall / (precision + recall), 6)
        if precision is not None and recall is not None and precision + recall
        else None
    )
    return {
        "true_positive": tp,
        "false_positive": fp,
        "false_negative": fn,
        "true_negative": tn,
        "precision": precision,
        "recall": recall,
        "f1": f1,
        "accuracy": safe_ratio(tp + tn, tp + fp + fn + tn),
        "false_positive_rate": safe_ratio(fp, fp + tn),
    }


def collect_metrics(pipeline: Pipeline, case: ExperimentCase) -> dict[str, Any]:
    experiment_id = case.experiment_id
    bounds = pipe_row(
        pipeline.sql(
            "SELECT COUNT(*), COUNT(DISTINCT node_id), "
            "COALESCE(EXTRACT(EPOCH FROM(MAX(event_time)-MIN(event_time))),0), "
            "COALESCE(AVG(EXTRACT(EPOCH FROM(ingested_at-event_time))*1000),0), "
            "COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY "
            "EXTRACT(EPOCH FROM(ingested_at-event_time))*1000),0) "
            f"FROM telemetry WHERE experiment_id='{experiment_id}';"
        ),
        5,
    )
    telemetry_count, node_count = int(bounds[0]), int(bounds[1])
    span = float(bounds[2])
    edge_confusion = pipe_row(
        pipeline.sql(
            "WITH labelled AS (SELECT d.drift_detected AS predicted, EXISTS ("
            "SELECT 1 FROM experiment_ground_truth g WHERE g.experiment_id=d.experiment_id "
            "AND g.event_time<=d.event_time AND d.node_id=ANY(g.affected_nodes) "
            "AND d.feature=ANY(g.affected_features)) AS expected "
            "FROM edge_detections d "
            f"WHERE d.experiment_id='{experiment_id}') "
            "SELECT COUNT(*) FILTER(WHERE predicted AND expected), "
            "COUNT(*) FILTER(WHERE predicted AND NOT expected), "
            "COUNT(*) FILTER(WHERE NOT predicted AND expected), "
            "COUNT(*) FILTER(WHERE NOT predicted AND NOT expected) FROM labelled;"
        ),
        4,
    )
    central = pipe_row(
        pipeline.sql(
            "WITH labelled AS (SELECT c.classification, CASE g.scope "
            "WHEN 'local' THEN 'local_drift' WHEN 'global' THEN 'global_drift' "
            "WHEN 'mixed' THEN 'mixed_drift' ELSE 'normal' END AS expected "
            "FROM central_detections c LEFT JOIN LATERAL (SELECT scope,event_time "
            "FROM experiment_ground_truth x WHERE x.experiment_id=c.experiment_id "
            "AND x.event_time<=c.window_end ORDER BY x.event_time DESC LIMIT 1) g ON TRUE "
            f"WHERE c.experiment_id='{experiment_id}' AND NOT EXISTS (SELECT 1 "
            "FROM experiment_ground_truth s WHERE s.experiment_id=c.experiment_id "
            "AND s.event_time>c.window_start AND s.event_time<=c.window_end)) "
            "SELECT COUNT(*), COUNT(*) FILTER(WHERE classification=expected), "
            "COUNT(*) FILTER(WHERE classification<>'normal' AND expected<>'normal'), "
            "COUNT(*) FILTER(WHERE classification<>'normal' AND expected='normal'), "
            "COUNT(*) FILTER(WHERE classification='normal' AND expected<>'normal'), "
            "COUNT(*) FILTER(WHERE classification='normal' AND expected='normal') FROM labelled;"
        ),
        6,
    )
    delay = pipeline.sql(
        "SELECT COALESCE(MIN(EXTRACT(EPOCH FROM(c.window_end-g.event_time))*1000),-1) "
        "FROM experiment_ground_truth g JOIN central_detections c "
        "ON c.experiment_id=g.experiment_id AND c.window_end>=g.event_time "
        "AND c.classification=CASE g.scope WHEN 'local' THEN 'local_drift' "
        "WHEN 'global' THEN 'global_drift' WHEN 'mixed' THEN 'mixed_drift' END "
        f"WHERE g.experiment_id='{experiment_id}';"
    )
    central_freshness = pipe_row(
        pipeline.sql(
            "SELECT COALESCE(AVG(EXTRACT(EPOCH FROM(ingested_at-window_end))*1000),0), "
            "COALESCE(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY "
            "EXTRACT(EPOCH FROM(ingested_at-window_end))*1000),0) "
            f"FROM central_detections WHERE experiment_id='{experiment_id}';"
        ),
        2,
    )
    sizes = pipe_row(
        pipeline.sql(
            "SELECT COALESCE(AVG(pg_column_size(t)),0), "
            "COALESCE((SELECT AVG(pg_column_size(e)) FROM edge_detections e "
            f"WHERE e.experiment_id='{experiment_id}'),0), "
            "COALESCE((SELECT AVG(pg_column_size(n)) FROM edge_neural_contexts n "
            f"WHERE n.experiment_id='{experiment_id}'),0), "
            "COALESCE((SELECT AVG(pg_column_size(c)) FROM central_detections c "
            f"WHERE c.experiment_id='{experiment_id}'),0) FROM telemetry t "
            f"WHERE t.experiment_id='{experiment_id}';"
        ),
        4,
    )
    central_count = int(central[0])
    return {
        "telemetry": {
            "events": telemetry_count,
            "observed_nodes": node_count,
            "event_span_seconds": round(span, 3),
            "throughput_events_per_second": safe_ratio(telemetry_count, span),
            "ingest_freshness_mean_ms": round(float(bounds[3]), 3),
            "ingest_freshness_p95_ms": round(float(bounds[4]), 3),
        },
        "edge_detection": binary_scores(*map(int, edge_confusion)),
        "central_detection": {
            "evaluated_windows": central_count,
            "correct_windows": int(central[1]),
            "classification_accuracy": safe_ratio(int(central[1]), central_count),
            "drift_binary": binary_scores(*map(int, central[2:6])),
            "correct_detection_delay_ms": None if float(delay) < 0 else round(float(delay), 3),
            "ingest_freshness_mean_ms": round(float(central_freshness[0]), 3),
            "ingest_freshness_p95_ms": round(float(central_freshness[1]), 3),
        },
        "persisted_row_size_proxy_bytes": {
            "telemetry_mean": round(float(sizes[0]), 3),
            "edge_decision_mean": round(float(sizes[1]), 3),
            "edge_neural_context_mean": round(float(sizes[2]), 3),
            "estimated_edge_batch_total": round(
                3 * float(sizes[1]) + float(sizes[2]), 3
            ),
            "central_decision_mean": round(float(sizes[3]), 3),
            "note": "Database row size is a reproducible payload proxy, not Kafka wire size.",
        },
    }


def json_query(pipeline: Pipeline, query: str) -> list[dict[str, Any]]:
    value = pipeline.sql(
        "SELECT COALESCE(json_agg(row_to_json(result)), '[]'::json) FROM ("
        + query
        + ") AS result;"
    )
    parsed = json.loads(value)
    if not isinstance(parsed, list):
        raise ExperimentError("timeline query did not return a JSON array")
    return parsed


def collect_timeline(pipeline: Pipeline, case: ExperimentCase) -> dict[str, Any]:
    experiment_id = case.experiment_id
    telemetry = json_query(
        pipeline,
        "SELECT time_bucket(INTERVAL '1 second', event_time) AS time, node_id, "
        "ROUND(AVG(temperature_c)::numeric,6) AS temperature_c, "
        "ROUND(AVG(vibration_rms)::numeric,6) AS vibration_rms, "
        "ROUND(AVG(humidity_pct)::numeric,6) AS humidity_pct "
        f"FROM telemetry WHERE experiment_id='{experiment_id}' "
        "GROUP BY time,node_id ORDER BY time,node_id",
    )
    neural = json_query(
        pipeline,
        "SELECT time_bucket(INTERVAL '1 second', event_time) AS time, node_id, "
        "ROUND(AVG(reconstruction_error)::numeric,8) AS reconstruction_error, "
        "ROUND(AVG(threshold)::numeric,8) AS threshold "
        f"FROM edge_neural_contexts WHERE experiment_id='{experiment_id}' AND ready "
        "GROUP BY time,node_id ORDER BY time,node_id",
    )
    edge_alerts = json_query(
        pipeline,
        "SELECT time_bucket(INTERVAL '1 second', event_time) AS time, node_id, feature, "
        "COUNT(*) FILTER (WHERE drift_detected) AS alert_count "
        f"FROM edge_detections WHERE experiment_id='{experiment_id}' "
        "GROUP BY time,node_id,feature ORDER BY time,node_id,feature",
    )
    central = json_query(
        pipeline,
        "SELECT window_start,window_end,classification,confidence, "
        "model->>'name' AS model_name, "
        "model->'parameters'->>'global_score' AS global_score, "
        "model->'parameters'->>'threshold' AS threshold, "
        "model->'parameters'->'attention_weights' AS attention_weights "
        f"FROM central_detections WHERE experiment_id='{experiment_id}' "
        "ORDER BY window_end",
    )
    truth = json_query(
        pipeline,
        "SELECT event_time,scope,shape,drift_kind,affected_nodes,affected_features,"
        "direction,magnitude "
        f"FROM experiment_ground_truth WHERE experiment_id='{experiment_id}' "
        "ORDER BY event_time",
    )
    return {
        "resolution_seconds": 1,
        "telemetry": telemetry,
        "edge_neural": neural,
        "edge_alerts": edge_alerts,
        "central": central,
        "ground_truth": truth,
    }


def consumer_lag(pipeline: Pipeline) -> dict[str, Any]:
    output = pipeline.compose(
        "exec",
        "--no-TTY",
        "kafka",
        "/opt/kafka/bin/kafka-consumer-groups.sh",
        "--bootstrap-server",
        "kafka:19092",
        "--describe",
        "--group",
        os.getenv("STORAGE_CONSUMER_GROUP", "iot-storage-writer-v1"),
        check=False,
    )
    rows = []
    for line in output.splitlines():
        fields = line.split()
        if len(fields) >= 6 and fields[1].startswith(
            ("sensor.", "drift.", "experiment.", "pipeline.")
        ):
            try:
                rows.append(
                    {"topic": fields[1], "partition": int(fields[2]), "lag": int(fields[5])}
                )
            except ValueError:
                pass
    return {"total_lag": sum(row["lag"] for row in rows), "partitions": rows}


def git_revision(pipeline: Pipeline) -> str:
    return pipeline.command(["git", "rev-parse", "HEAD"])


def write_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_suffix(path.suffix + ".tmp")
    temporary.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")
    temporary.replace(path)


def completed_result_for(runs_dir: Path, config_hash: str) -> tuple[Path, dict[str, Any]] | None:
    if not runs_dir.exists():
        return None
    for path in sorted(runs_dir.glob("*.json")):
        try:
            result = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            continue
        if (
            result.get("status") == "completed"
            and result.get("provenance", {}).get("configuration_sha256") == config_hash
        ):
            return path, result
    return None


def retry_case(case: ExperimentCase, runs_dir: Path) -> ExperimentCase:
    attempt = 2
    while True:
        experiment_id = f"{case.experiment_id}-r{attempt}"
        if not EXPERIMENT_PATTERN.fullmatch(experiment_id):
            raise ExperimentError("retry experiment ID exceeds the contract limit")
        path = runs_dir / f"{experiment_id}.json"
        if not path.exists():
            return replace(case, experiment_id=experiment_id)
        attempt += 1


def run_case(
    pipeline: Pipeline,
    case: ExperimentCase,
    output: Path,
    revision: str,
    matrix_path: Path,
) -> dict[str, Any]:
    print(f"\n[{case.experiment_id}] starting", flush=True)
    result: dict[str, Any] = {
        "schema_version": "1.0.0",
        "experiment_id": case.experiment_id,
        "status": "failed",
        "configuration": case.configuration,
        "metrics": {},
        "resources": {},
        "provenance": {
            "git_revision": revision,
            "matrix": str(matrix_path.relative_to(ROOT)),
            "configuration_sha256": case.config_hash,
            "started_at": utc_now(),
        },
        "error": None,
    }
    sampler = ResourceSampler(pipeline)
    try:
        pipeline.stop_edges()
        existing = pipeline.stored_event_count(case.experiment_id)
        if existing:
            raise ExperimentError(
                f"experiment ID already has {existing} stored rows; use --resume for "
                "completed runs or change the case name/seed instead of mixing attempts"
            )
        result["provenance"]["central_environment"] = pipeline.start_central(case)
        result["provenance"]["edge_environment"] = pipeline.start_edges(case)
        sampler.start()
        measurement = float(case.configuration["measurement_seconds"])
        pipeline.wait_for(
            f"{measurement:.0f}s persisted event span",
            lambda: pipeline.event_span(case.experiment_id) >= measurement,
            measurement + 90,
        )
        if case.configuration["scenario"] != "none":
            drain = float(case.configuration["drain_seconds"])
            pipeline.wait_for(
                "ground truth persisted",
                lambda: pipeline.truth_count(case.experiment_id) >= 1,
                drain,
            )
        pipeline.wait_for(
            "central window covering measurement boundary",
            lambda: pipeline.central_covers_measurement(case.experiment_id, measurement),
            float(case.configuration["drain_seconds"]),
        )
        pipeline.stop_edges()
        result["metrics"] = collect_metrics(pipeline, case)
        result["metrics"]["kafka_consumer_lag"] = consumer_lag(pipeline)
        result["timeline"] = collect_timeline(pipeline, case)
        result["status"] = "completed"
    except KeyboardInterrupt:
        result["status"] = "interrupted"
        result["error"] = "interrupted by user"
    except Exception as exc:  # capture a durable per-run failure report
        result["error"] = str(exc)
    finally:
        pipeline.stop_edges()
        result["resources"] = sampler.finish()
        result["provenance"]["finished_at"] = utc_now()
        write_json(output, result)
    return result


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--matrix", type=Path, default=DEFAULT_MATRIX)
    result.add_argument("--output-dir", type=Path, default=DEFAULT_RESULTS)
    result.add_argument("--dry-run", action="store_true")
    result.add_argument("--build", action="store_true")
    result.add_argument("--resume", action="store_true")
    result.add_argument("--only", action="append", default=[])
    result.add_argument("--max-runs", type=int)
    result.add_argument("--keep-running", action="store_true")
    result.add_argument("--quiet-commands", action="store_true")
    return result


def main() -> int:
    args = parser().parse_args()
    matrix_path = args.matrix.resolve()
    matrix, all_cases = load_matrix(matrix_path)
    cases = select_cases(all_cases, args.only, args.max_runs)
    if not cases:
        raise SystemExit("no experiment cases matched")
    print(f"Matrix {matrix['name']}: {len(cases)} of {len(all_cases)} runs")
    for case in cases:
        print(f"  {case.experiment_id}")
    if args.dry_run:
        return 0

    pipeline = Pipeline(verbose=not args.quiet_commands)
    matrix_dir = args.output_dir.resolve() / matrix["name"]
    manifest_path = matrix_dir / "manifest.json"
    manifest: dict[str, Any] = {
        "schema_version": "1.0.0",
        "matrix": matrix["name"],
        "matrix_sha256": canonical_hash(matrix),
        "updated_at": utc_now(),
        "runs": {},
    }
    if args.resume and manifest_path.exists():
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
    manifest["matrix"] = matrix["name"]
    manifest["matrix_sha256"] = canonical_hash(matrix)

    failed = False
    interrupted = False
    try:
        manifest["preflight"] = pipeline.preflight()
        if args.build:
            pipeline.build()
        pipeline.start_infrastructure()
        revision = git_revision(pipeline)
        for case in cases:
            runs_dir = matrix_dir / "runs"
            run_path = runs_dir / f"{case.experiment_id}.json"
            existing_result = None
            if run_path.exists():
                existing_result = json.loads(run_path.read_text(encoding="utf-8"))
            completed = completed_result_for(runs_dir, case.config_hash) if args.resume else None
            if completed is not None:
                completed_path, completed_result = completed
                completed_id = completed_result["experiment_id"]
                print(f"\n[{completed_id}] already completed; skipping")
                manifest.setdefault("runs", {})[completed_id] = {
                    "status": "completed",
                    "configuration_sha256": case.config_hash,
                    "result": str(completed_path.relative_to(matrix_dir)),
                }
                continue
            active_case = case
            if run_path.exists():
                if args.resume and existing_result.get("status") in {"failed", "interrupted"}:
                    active_case = retry_case(case, runs_dir)
                    run_path = runs_dir / f"{active_case.experiment_id}.json"
                    print(
                        f"\n[{case.experiment_id}] preserving failed attempt; retrying as "
                        f"{active_case.experiment_id}"
                    )
                else:
                    print(
                        f"\n[{case.experiment_id}] result already exists and will not be "
                        "overwritten; use --resume",
                        file=sys.stderr,
                    )
                    failed = True
                    break
            result = run_case(pipeline, active_case, run_path, revision, matrix_path)
            manifest.setdefault("runs", {})[active_case.experiment_id] = {
                "status": result["status"],
                "configuration_sha256": case.config_hash,
                "result": str(run_path.relative_to(matrix_dir)),
            }
            manifest["updated_at"] = utc_now()
            write_json(manifest_path, manifest)
            failed = failed or result["status"] != "completed"
            if result["status"] == "interrupted":
                interrupted = True
                break
    except KeyboardInterrupt:
        interrupted = True
        failed = True
    except ExperimentError as exc:
        print(f"Experiment runner failed: {exc}", file=sys.stderr)
        manifest["runner_error"] = str(exc)
        failed = True
    finally:
        pipeline.stop_edges()
        if not args.keep_running:
            pipeline.stop_all()
        manifest["updated_at"] = utc_now()
        manifest["interrupted"] = interrupted
        write_json(manifest_path, manifest)
        print(f"\nManifest: {manifest_path}")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
