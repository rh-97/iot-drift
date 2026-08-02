#!/usr/bin/env python3
"""Run repeatable end-to-end checks against the local Compose pipeline.

The runner changes only containers and generated data. It never deletes named volumes,
so Kafka history, Spark checkpoints, TimescaleDB rows, and Grafana state survive a run.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable
from uuid import uuid4


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / "config/reliability_scenarios.json"
EDGE_SERVICES = ("edge-1", "edge-2", "edge-3", "edge-4")
CORE_SERVICES = (
    "kafka",
    "kafka-init",
    "central-processor",
    "timescaledb",
    "storage-writer",
    "grafana",
)
EXPERIMENT_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


class ValidationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Settings:
    sample_rate_hz: float
    drift_start_seconds: float
    scenario_timeout_seconds: float
    classification_scenarios: tuple[dict[str, str], ...]
    fault_scenarios: tuple[str, ...]

    @classmethod
    def load(cls, path: Path) -> "Settings":
        data = json.loads(path.read_text(encoding="utf-8"))
        return cls(
            sample_rate_hz=float(data["sample_rate_hz"]),
            drift_start_seconds=float(data["drift_start_seconds"]),
            scenario_timeout_seconds=float(data["scenario_timeout_seconds"]),
            classification_scenarios=tuple(data["classification_scenarios"]),
            fault_scenarios=tuple(data["fault_scenarios"]),
        )


class Pipeline:
    def __init__(self, *, verbose: bool = True) -> None:
        self.verbose = verbose
        self.runtime_overrides: dict[str, str] = {}

    def command(
        self,
        args: list[str],
        *,
        environment: dict[str, str] | None = None,
        input_text: str | None = None,
        check: bool = True,
    ) -> str:
        if self.verbose:
            print(f"  $ {' '.join(args)}", flush=True)
        completed = subprocess.run(
            args,
            cwd=ROOT,
            env=environment,
            input=input_text,
            text=True,
            capture_output=True,
        )
        if check and completed.returncode:
            detail = completed.stderr.strip() or completed.stdout.strip()
            raise ValidationError(f"command failed ({completed.returncode}): {detail}")
        return completed.stdout.strip()

    def compose(
        self,
        *args: str,
        overrides: dict[str, str] | None = None,
        check: bool = True,
    ) -> str:
        environment = os.environ.copy()
        environment.update(self.runtime_overrides)
        environment.update(overrides or {})
        return self.command(
            ["docker", "compose", *args],
            environment=environment,
            check=check,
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

    def wait_for(
        self,
        description: str,
        predicate: Callable[[], Any],
        timeout: float,
        interval: float = 2.0,
    ) -> Any:
        deadline = time.monotonic() + timeout
        last_value: Any = None
        while time.monotonic() < deadline:
            try:
                last_value = predicate()
                if last_value:
                    return last_value
            except (ValidationError, ValueError):
                pass
            time.sleep(interval)
        raise ValidationError(
            f"timed out after {timeout:.0f}s waiting for {description}; "
            f"last value={last_value!r}"
        )

    def healthy(self, service: str) -> bool:
        output = self.command(
            [
                "docker",
                "inspect",
                "--format",
                "{{if .State.Health}}{{.State.Health.Status}}{{else}}{{.State.Status}}{{end}}",
                service,
            ],
            check=False,
        )
        return output in ("healthy", "running", "exited")

    def start_core(self, *, build: bool, run_id: str) -> None:
        self.runtime_overrides["CENTRAL_CHECKPOINT_ROOT"] = (
            f"/opt/iot-drift/checkpoints/validation-{run_id}"
        )
        if build:
            self.compose("build", "edge-1", "central-processor", "storage-writer")
        self.compose("up", "--detach", "--no-build", "kafka", "timescaledb")
        for container in ("iot-kafka-broker", "iot-timescaledb"):
            self.wait_for(
                f"{container} to become healthy",
                lambda name=container: self.healthy(name),
                120,
            )
        self.compose(
            "up",
            "--detach",
            "--no-build",
            "kafka-init",
            "central-processor",
            "storage-writer",
            "grafana",
        )
        for container in (
            "iot-central-processor",
            "iot-storage-writer",
            "iot-grafana-dashboard",
        ):
            self.wait_for(
                f"{container} to become healthy",
                lambda name=container: self.healthy(name),
                120,
            )

    def start_edges(
        self,
        *,
        experiment_id: str,
        scenario: str,
        sample_rate_hz: float,
        drift_start_seconds: float,
    ) -> None:
        if not EXPERIMENT_PATTERN.fullmatch(experiment_id):
            raise ValidationError(f"unsafe experiment id: {experiment_id!r}")
        self.wait_for(
            "Kafka health before starting edge traffic",
            lambda: self.healthy("iot-kafka-broker"),
            90,
        )
        overrides = {
            "EXPERIMENT_ID": experiment_id,
            "SCENARIO": scenario,
            "EDGE_SAMPLE_RATE_HZ": str(sample_rate_hz),
            "EDGE_DURATION_SECONDS": "0",
            "DRIFT_START_SECONDS": str(drift_start_seconds),
            "DRIFT_SHAPE": "step",
            "DRIFT_FEATURES": "temperature_c,vibration_rms,humidity_pct",
        }
        self.compose(
            "up",
            "--detach",
            "--force-recreate",
            "--no-build",
            *EDGE_SERVICES,
            overrides=overrides,
        )
        for number in range(1, 5):
            container = f"iot-edge-node-{number}"
            self.wait_for(
                f"{container} to become healthy",
                lambda name=container: self.healthy(name),
                45,
            )

    def stop_edges(self) -> None:
        self.compose("stop", "--timeout", "20", *EDGE_SERVICES, check=False)

    def classification(self, experiment_id: str, expected: str) -> str | None:
        values = self.classifications(experiment_id)
        return expected if expected in values else None

    def classifications(self, experiment_id: str) -> list[str]:
        output = self.sql(
            "SELECT classification FROM central_detections "
            f"WHERE experiment_id = '{experiment_id}' "
            "ORDER BY window_end DESC LIMIT 20;"
        )
        return [line for line in output.splitlines() if line]

    def truth_exists(self, experiment_id: str) -> bool:
        return self.sql(
            "SELECT COUNT(*) FROM experiment_ground_truth "
            f"WHERE experiment_id = '{experiment_id}';"
        ) == "1"

    def experiment_metrics(self, experiment_id: str, elapsed: float) -> dict[str, Any]:
        row = self.sql(
            "SELECT COUNT(*), COUNT(DISTINCT node_id), "
            "COALESCE(EXTRACT(EPOCH FROM (MAX(event_time)-MIN(event_time))),0) "
            "FROM telemetry "
            f"WHERE experiment_id = '{experiment_id}';"
        )
        telemetry_count, nodes, span = row.split("|")
        edge_row = self.sql(
            "SELECT COUNT(*), COUNT(*) FILTER (WHERE drift_detected), "
            "COALESCE(MIN(detection_delay_ms) FILTER "
            "(WHERE detection_delay_ms IS NOT NULL), -1) "
            "FROM edge_detections "
            f"WHERE experiment_id = '{experiment_id}';"
        )
        edge_count, alerts, edge_delay = edge_row.split("|")
        central_delay = self.sql(
            "SELECT COALESCE(MIN(EXTRACT(EPOCH FROM "
            "(c.window_end-g.event_time)))*1000, -1) "
            "FROM central_detections c CROSS JOIN experiment_ground_truth g "
            f"WHERE c.experiment_id = '{experiment_id}' "
            f"AND g.experiment_id = '{experiment_id}' "
            "AND c.classification <> 'normal' AND c.window_end >= g.event_time;"
        )
        duration = max(float(span), 0.001)
        return {
            "telemetry_events": int(telemetry_count),
            "observed_nodes": int(nodes),
            "edge_detection_events": int(edge_count),
            "edge_drift_alerts": int(alerts),
            "edge_detection_delay_ms": float(edge_delay),
            "central_detection_delay_ms": float(central_delay),
            "measured_duration_seconds": round(duration, 3),
            "telemetry_throughput_events_per_second": round(
                int(telemetry_count) / duration, 3
            ),
        }

    def kafka_lag(self) -> dict[str, Any]:
        output = self.compose(
            "exec",
            "--no-TTY",
            "kafka",
            "/opt/kafka/bin/kafka-consumer-groups.sh",
            "--bootstrap-server",
            "kafka:19092",
            "--describe",
            "--group",
            os.getenv("STORAGE_CONSUMER_GROUP", "iot-storage-writer-v1"),
        )
        return parse_consumer_group_lag(output)

    def resource_snapshot(self) -> list[dict[str, str]]:
        output = self.command(
            [
                "docker",
                "stats",
                "--no-stream",
                "--format",
                "{{.Name}}|{{.CPUPerc}}|{{.MemUsage}}",
            ]
        )
        wanted = re.compile(r"^iot-(?:edge|central|kafka|storage|timescale|grafana)")
        rows = []
        for line in output.splitlines():
            name, cpu, memory = line.split("|", 2)
            if wanted.match(name):
                rows.append({"container": name, "cpu": cpu, "memory": memory})
        return sorted(rows, key=lambda row: row["container"])

    def publish(self, topic: str, records: list[tuple[str, dict[str, Any] | str]]) -> None:
        lines = []
        for key, value in records:
            payload = value if isinstance(value, str) else json.dumps(value, separators=(",", ":"))
            lines.append(f"{key}|{payload}")
        command = [
            "docker",
            "compose",
            "exec",
            "--no-TTY",
            "kafka",
            "/opt/kafka/bin/kafka-console-producer.sh",
            "--bootstrap-server",
            "kafka:19092",
            "--topic",
            topic,
            "--property",
            "parse.key=true",
            "--property",
            "key.separator=|",
        ]
        self.command(command, input_text="\n".join(lines) + "\n")


def parse_consumer_group_lag(output: str) -> dict[str, Any]:
    partitions = []
    for line in output.splitlines():
        fields = line.split()
        if len(fields) < 6 or not fields[1].startswith(("sensor.", "drift.", "experiment.", "pipeline.")):
            continue
        try:
            partitions.append(
                {
                    "topic": fields[1],
                    "partition": int(fields[2]),
                    "lag": int(fields[5]),
                }
            )
        except ValueError:
            continue
    return {
        "total_lag": sum(row["lag"] for row in partitions),
        "partitions": partitions,
    }


def run_classification_scenario(
    pipeline: Pipeline,
    settings: Settings,
    definition: dict[str, str],
    run_id: str,
) -> dict[str, Any]:
    name = definition["name"]
    scenario = definition["scenario"]
    expected = definition["expected"]
    experiment_id = f"validation-{run_id}-{name}"
    print(f"\n[{name}] expecting {expected}", flush=True)
    started = time.monotonic()
    pipeline.start_edges(
        experiment_id=experiment_id,
        scenario=scenario,
        sample_rate_hz=settings.sample_rate_hz,
        drift_start_seconds=settings.drift_start_seconds,
    )
    try:
        if scenario != "none":
            pipeline.wait_for(
                "ground-truth persistence",
                lambda: pipeline.truth_exists(experiment_id),
                settings.drift_start_seconds + 40,
            )
        pipeline.wait_for(
            f"central classification {expected}",
            lambda: pipeline.classification(experiment_id, expected),
            settings.scenario_timeout_seconds,
        )
        if scenario == "none":
            unexpected = sorted(
                set(pipeline.classifications(experiment_id)) - {"normal"}
            )
            if unexpected:
                raise ValidationError(
                    f"no-drift scenario produced false classifications: {unexpected}"
                )
        passed = True
        error = None
    except ValidationError as exc:
        passed = False
        error = str(exc)
    elapsed = time.monotonic() - started
    pipeline.stop_edges()
    metrics = pipeline.experiment_metrics(experiment_id, elapsed)
    return {
        "name": name,
        "experiment_id": experiment_id,
        "expected_classification": expected,
        "passed": passed,
        "accuracy": 1.0 if passed else 0.0,
        "error": error,
        "metrics": metrics,
    }


def run_dropout(pipeline: Pipeline, settings: Settings, run_id: str) -> dict[str, Any]:
    experiment_id = f"validation-{run_id}-dropout"
    print("\n[dropout] removing half of the edge nodes", flush=True)
    started = time.monotonic()
    pipeline.start_edges(
        experiment_id=experiment_id,
        scenario="none",
        sample_rate_hz=settings.sample_rate_hz,
        drift_start_seconds=settings.drift_start_seconds,
    )
    try:
        pipeline.wait_for(
            "normal baseline before dropout",
            lambda: pipeline.classification(experiment_id, "normal"),
            60,
        )
        pipeline.compose("stop", "--timeout", "10", "edge-3", "edge-4")
        dropout_started = time.monotonic()
        pipeline.wait_for(
            "insufficient_data after node dropout",
            lambda: pipeline.classification(experiment_id, "insufficient_data"),
            150,
        )
        recovery_ms = (time.monotonic() - dropout_started) * 1000
        passed, error = True, None
    except ValidationError as exc:
        recovery_ms, passed, error = -1.0, False, str(exc)
    elapsed = time.monotonic() - started
    pipeline.stop_edges()
    return {
        "name": "dropout",
        "experiment_id": experiment_id,
        "expected_classification": "insufficient_data",
        "passed": passed,
        "error": error,
        "recovery_ms": round(recovery_ms, 3),
        "metrics": pipeline.experiment_metrics(experiment_id, elapsed),
    }


def run_malformed(pipeline: Pipeline, run_id: str) -> dict[str, Any]:
    print("\n[malformed] sending invalid telemetry", flush=True)
    before = int(pipeline.sql("SELECT COUNT(*) FROM dead_letters;"))
    pipeline.publish("sensor.telemetry", [(f"validation-{run_id}", "{not-json")])
    try:
        after = pipeline.wait_for(
            "malformed event in dead-letter table",
            lambda: (
                value
                if (value := int(pipeline.sql("SELECT COUNT(*) FROM dead_letters;"))) > before
                else None
            ),
            45,
        )
        return {"name": "malformed", "passed": True, "dead_letters_added": after - before}
    except ValidationError as exc:
        return {"name": "malformed", "passed": False, "error": str(exc)}


def event_pair(experiment_id: str, timestamp: datetime) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    source_id = str(uuid4())
    event_time = timestamp.isoformat(timespec="milliseconds").replace("+00:00", "Z")
    features = {"temperature_c": 20.0, "vibration_rms": 0.4, "humidity_pct": 45.0}
    telemetry = {
        "schema_version": "1.0.0",
        "event_type": "telemetry",
        "event_id": source_id,
        "event_time": event_time,
        "experiment_id": experiment_id,
        "node_id": "node_1",
        "sequence": 0,
        "features": features,
    }
    edges = []
    for feature, value in features.items():
        edges.append(
            {
                "schema_version": "1.0.0",
                "event_type": "edge_detection",
                "event_id": str(uuid4()),
                "event_time": event_time,
                "experiment_id": experiment_id,
                "node_id": "node_1",
                "source_event_id": source_id,
                "sequence": 0,
                "feature": feature,
                "observed_value": value,
                "detector": {"name": "adwin", "version": "validation", "parameters": {}},
                "drift_detected": False,
                "score": 0.0,
                "baseline_estimate": value,
                "detection_delay_ms": None,
            }
        )
    return telemetry, edges


def run_late_data(pipeline: Pipeline, run_id: str) -> dict[str, Any]:
    print("\n[late_data] sending an event behind the active watermark", flush=True)
    experiment_id = f"validation-{run_id}-late"
    old_time = datetime.now(timezone.utc) - timedelta(minutes=5)
    telemetry, edges = event_pair(experiment_id, old_time)
    pipeline.publish("sensor.telemetry", [("node_1", telemetry)])
    pipeline.publish("drift.edge", [("node_1", edge) for edge in edges])
    try:
        pipeline.wait_for(
            "late telemetry persistence",
            lambda: pipeline.sql(
                "SELECT COUNT(*) FROM telemetry "
                f"WHERE event_id = '{telemetry['event_id']}';"
            )
            == "1",
            30,
        )
        time.sleep(15)
        central_rows = int(
            pipeline.sql(
                "SELECT COUNT(*) FROM central_detections "
                f"WHERE experiment_id = '{experiment_id}';"
            )
        )
        return {
            "name": "late_data",
            "passed": central_rows == 0,
            "stored_for_replay": True,
            "central_windows_created": central_rows,
        }
    except ValidationError as exc:
        return {"name": "late_data", "passed": False, "error": str(exc)}


def run_kafka_restart(pipeline: Pipeline, settings: Settings, run_id: str) -> dict[str, Any]:
    experiment_id = f"validation-{run_id}-restart"
    print("\n[kafka_restart] restarting the broker under live load", flush=True)
    pipeline.start_edges(
        experiment_id=experiment_id,
        scenario="none",
        sample_rate_hz=settings.sample_rate_hz,
        drift_start_seconds=settings.drift_start_seconds,
    )
    try:
        pipeline.wait_for(
            "pre-restart telemetry",
            lambda: int(
                pipeline.sql(
                    "SELECT COUNT(*) FROM telemetry "
                    f"WHERE experiment_id = '{experiment_id}';"
                )
            )
            >= 100,
            45,
        )
        before = int(
            pipeline.sql(
                "SELECT COUNT(*) FROM telemetry "
                f"WHERE experiment_id = '{experiment_id}';"
            )
        )
        restarted = time.monotonic()
        pipeline.compose("restart", "kafka")
        pipeline.wait_for(
            "Kafka health after restart",
            lambda: pipeline.healthy("iot-kafka-broker"),
            90,
        )
        pipeline.wait_for(
            "new persisted telemetry after broker recovery",
            lambda: int(
                pipeline.sql(
                    "SELECT COUNT(*) FROM telemetry "
                    f"WHERE experiment_id = '{experiment_id}';"
                )
            )
            > before + 20,
            120,
        )
        recovery_ms = (time.monotonic() - restarted) * 1000
        passed, error = True, None
    except ValidationError as exc:
        recovery_ms, passed, error = -1.0, False, str(exc)
    pipeline.stop_edges()
    return {
        "name": "kafka_restart",
        "experiment_id": experiment_id,
        "passed": passed,
        "error": error,
        "recovery_ms": round(recovery_ms, 3),
    }


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    result.add_argument("--build", action="store_true", help="Build images before running.")
    result.add_argument(
        "--classification-only",
        action="store_true",
        help="Skip dropout, malformed, late-data, and broker-restart checks.",
    )
    result.add_argument(
        "--faults-only",
        action="store_true",
        help="Skip classifier cases and run only resilience checks.",
    )
    result.add_argument(
        "--fault",
        action="append",
        choices=("dropout", "malformed", "late_data", "kafka_restart"),
        help="Run only this resilience check; repeat to select more than one.",
    )
    result.add_argument(
        "--output",
        type=Path,
        help="Generated JSON report path (default: results/reliability/<run>.json).",
    )
    result.add_argument("--quiet-commands", action="store_true")
    return result


def main() -> int:
    args = parser().parse_args()
    if args.classification_only and args.faults_only:
        raise SystemExit("choose at most one of --classification-only and --faults-only")
    settings = Settings.load(args.config)
    pipeline = Pipeline(verbose=not args.quiet_commands)
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
    output = args.output or ROOT / "results/reliability" / f"{run_id}.json"
    report: dict[str, Any] = {
        "run_id": run_id,
        "started_at": datetime.now(timezone.utc).isoformat(),
        "config": str(args.config.relative_to(ROOT)),
        "classification_scenarios": [],
        "fault_scenarios": [],
    }
    try:
        pipeline.start_core(build=args.build, run_id=run_id)
        if not args.faults_only:
            for definition in settings.classification_scenarios:
                report["classification_scenarios"].append(
                    run_classification_scenario(pipeline, settings, definition, run_id)
                )
        if not args.classification_only:
            fault_runners = {
                "dropout": lambda: run_dropout(pipeline, settings, run_id),
                "malformed": lambda: run_malformed(pipeline, run_id),
                "late_data": lambda: run_late_data(pipeline, run_id),
                "kafka_restart": lambda: run_kafka_restart(pipeline, settings, run_id),
            }
            for name in (args.fault or settings.fault_scenarios):
                try:
                    result = fault_runners[name]()
                except ValidationError as exc:
                    result = {"name": name, "passed": False, "error": str(exc)}
                report["fault_scenarios"].append(result)
        report["kafka_consumer_lag"] = pipeline.kafka_lag()
        report["resource_snapshot"] = pipeline.resource_snapshot()
    except (ValidationError, KeyboardInterrupt) as exc:
        report["runner_error"] = str(exc)
    finally:
        pipeline.stop_edges()
        report["finished_at"] = datetime.now(timezone.utc).isoformat()
        all_results = (
            report["classification_scenarios"] + report["fault_scenarios"]
        )
        report["passed"] = bool(all_results) and all(
            item.get("passed", False) for item in all_results
        ) and "runner_error" not in report
        output.parent.mkdir(parents=True, exist_ok=True)
        output.write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
        print(f"\nReport: {output}")
        print(f"Overall: {'PASS' if report['passed'] else 'FAIL'}")
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
