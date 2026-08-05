#!/usr/bin/env python3
"""Create report-ready CSV summaries from experiment result JSON files."""

from __future__ import annotations

import argparse
import csv
import json
import statistics
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "results/experiments"
METRICS = {
    "edge_f1": ("edge_detection", "f1"),
    "edge_false_positive_rate": ("edge_detection", "false_positive_rate"),
    "central_accuracy": ("central_detection", "classification_accuracy"),
    "central_drift_f1": ("central_detection", "drift_binary", "f1"),
    "central_delay_ms": ("central_detection", "correct_detection_delay_ms"),
    "telemetry_throughput": ("telemetry", "throughput_events_per_second"),
    "freshness_p95_ms": ("telemetry", "ingest_freshness_p95_ms"),
    "central_freshness_p95_ms": ("central_detection", "ingest_freshness_p95_ms"),
    "edge_batch_size_proxy_bytes": (
        "persisted_row_size_proxy_bytes",
        "estimated_edge_batch_total",
    ),
}


def nested(value: dict[str, Any], path: tuple[str, ...]) -> Any:
    current: Any = value
    for key in path:
        if not isinstance(current, dict):
            return None
        current = current.get(key)
    return current


def load_results(path: Path) -> list[dict[str, Any]]:
    results = []
    for candidate in sorted(path.glob("**/runs/*.json")):
        data = json.loads(candidate.read_text(encoding="utf-8"))
        if data.get("schema_version") == "1.0.0" and data.get("status") == "completed":
            results.append(data)
    return results


def result_row(result: dict[str, Any]) -> dict[str, Any]:
    config = result["configuration"]
    row = {
        "experiment_id": result["experiment_id"],
        "matrix": config.get("matrix", "unknown"),
        "case_name": config.get("case_name", "unknown"),
        "seed": config["seed"],
        "scenario": config["scenario"],
        "drift_kind": config.get("drift_kind", "mean"),
        "drift_shape": config.get("drift_shape", "step"),
        "edge_model": config["edge_model"],
        "central_model": config["central_model"],
        "vae_online_learning": config.get("vae_online_learning", True),
        "attention_online_learning": config.get("attention_online_learning", True),
    }
    row.update({name: nested(result["metrics"], path) for name, path in METRICS.items()})
    system = result.get("resources", {}).get("system", {})
    row.update(
        {
            "system_cpu_mean_percent": system.get("cpu_mean_percent"),
            "system_cpu_peak_percent": system.get("cpu_peak_percent"),
            "system_memory_mean_mib": system.get("memory_mean_mib"),
            "system_memory_peak_mib": system.get("memory_peak_mib"),
        }
    )
    return row


def model_key(row: dict[str, Any]) -> str:
    return f"{row['edge_model']}+{row['central_model']}"


def grouped_summary(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, str, str], list[dict[str, Any]]] = {}
    for row in rows:
        groups.setdefault(
            (row["matrix"], row["case_name"], row["scenario"], model_key(row)), []
        ).append(row)
    output = []
    for (matrix, case_name, scenario, model), group in sorted(groups.items()):
        summary: dict[str, Any] = {
            "matrix": matrix,
            "case_name": case_name,
            "scenario": scenario,
            "model": model,
            "runs": len(group),
        }
        for metric in (*METRICS, "system_cpu_mean_percent", "system_cpu_peak_percent", "system_memory_mean_mib", "system_memory_peak_mib"):
            values = [float(row[metric]) for row in group if row.get(metric) is not None]
            summary[f"{metric}_mean"] = (
                round(statistics.fmean(values), 6) if values else None
            )
            summary[f"{metric}_stddev"] = (
                round(statistics.stdev(values), 6) if len(values) > 1 else None
            )
        output.append(summary)
    return output


def paired_deltas(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    index = {
        (
            int(row["seed"]),
            row["scenario"],
            row["drift_kind"],
            row["drift_shape"],
            model_key(row),
        ): row
        for row in rows
        if row["matrix"] == "core"
    }
    output = []
    for (seed, scenario, drift_kind, drift_shape, model), baseline in sorted(index.items()):
        if model != "adwin+rules":
            continue
        proposed = index.get(
            (seed, scenario, drift_kind, drift_shape, "vae+attention")
        )
        if proposed is None:
            continue
        delta: dict[str, Any] = {
            "seed": seed,
            "scenario": scenario,
            "drift_kind": drift_kind,
            "drift_shape": drift_shape,
        }
        for metric in METRICS:
            left, right = baseline.get(metric), proposed.get(metric)
            delta[f"baseline_{metric}"] = left
            delta[f"proposed_{metric}"] = right
            delta[f"delta_{metric}"] = (
                round(float(right) - float(left), 6)
                if left is not None and right is not None
                else None
            )
        output.append(delta)
    return output


def confusion_rows(results: list[dict[str, Any]]) -> list[dict[str, Any]]:
    output = []
    for result in results:
        config = result["configuration"]
        for level, path in (
            ("edge", ("edge_detection",)),
            ("central", ("central_detection", "drift_binary")),
        ):
            scores = nested(result["metrics"], path) or {}
            output.append(
                {
                    "experiment_id": result["experiment_id"],
                    "matrix": config.get("matrix", "unknown"),
                    "case_name": config.get("case_name", "unknown"),
                    "seed": config["seed"],
                    "scenario": config["scenario"],
                    "model": f"{config['edge_model']}+{config['central_model']}",
                    "level": level,
                    "true_positive": scores.get("true_positive"),
                    "false_positive": scores.get("false_positive"),
                    "false_negative": scores.get("false_negative"),
                    "true_negative": scores.get("true_negative"),
                }
            )
    return output


def write_csv(path: Path, rows: list[dict[str, Any]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if not rows:
        path.write_text("", encoding="utf-8")
        return
    with path.open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--input-dir", type=Path, default=DEFAULT_INPUT)
    result.add_argument("--output-dir", type=Path)
    return result


def main() -> int:
    args = parser().parse_args()
    source = args.input_dir.resolve()
    output = args.output_dir.resolve() if args.output_dir else source / "summary"
    results = load_results(source)
    if not results:
        raise SystemExit(f"no completed experiment results found under {source}")
    rows = [result_row(result) for result in results]
    files = {
        "runs.csv": rows,
        "summary.csv": grouped_summary(rows),
        "paired_deltas.csv": paired_deltas(rows),
        "confusion_matrices.csv": confusion_rows(results),
    }
    for name, data in files.items():
        write_csv(output / name, data)
        print(output / name)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
