#!/usr/bin/env python3
"""Generate report-ready tables and figures from portable experiment JSON results."""

from __future__ import annotations

import argparse
import json
import math
import statistics
from datetime import datetime
from pathlib import Path
from typing import Any

try:
    from scripts.summarize_experiments import (
        METRICS,
        confusion_rows,
        grouped_summary,
        load_results,
        paired_deltas,
        result_row,
        write_csv,
    )
except ImportError:
    from summarize_experiments import (
        METRICS,
        confusion_rows,
        grouped_summary,
        load_results,
        paired_deltas,
        result_row,
        write_csv,
    )


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_INPUT = ROOT / "results/experiments"
MODEL_ORDER = ("adwin+rules", "vae+attention")
MODEL_LABELS = {"adwin+rules": "Baseline", "vae+attention": "Proposed"}
MODEL_COLORS = {"adwin+rules": "#4C78A8", "vae+attention": "#E45756"}


def pyplot() -> Any:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt

    return plt


def condition_label(row: dict[str, Any]) -> str:
    if row["scenario"] == "none":
        return "none"
    return f"{row['drift_kind']}-{row['scenario']}-{row['drift_shape']}"


def mean(values: list[Any]) -> float | None:
    numeric = [float(value) for value in values if value is not None]
    return statistics.fmean(numeric) if numeric else None


def core_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return [row for row in rows if row["matrix"] == "core"]


def grouped_metric(
    rows: list[dict[str, Any]], metric: str
) -> tuple[list[str], dict[str, list[float | None]]]:
    conditions = sorted({condition_label(row) for row in rows})
    values: dict[str, list[float | None]] = {model: [] for model in MODEL_ORDER}
    for model in MODEL_ORDER:
        for condition in conditions:
            selected = [
                row[metric]
                for row in rows
                if f"{row['edge_model']}+{row['central_model']}" == model
                and condition_label(row) == condition
            ]
            values[model].append(mean(selected))
    return conditions, values


def save_figure(figure: Any, output_base: Path) -> list[str]:
    output_base.parent.mkdir(parents=True, exist_ok=True)
    paths = []
    for suffix in (".png", ".pdf"):
        path = output_base.with_suffix(suffix)
        figure.savefig(path, dpi=200, bbox_inches="tight")
        paths.append(str(path))
    return paths


def performance_figure(rows: list[dict[str, Any]], output: Path) -> list[str]:
    plt = pyplot()

    definitions = (
        ("central_drift_f1", "Central drift F1", (0, 1.05)),
        ("edge_false_positive_rate", "Edge false-positive rate", (0, None)),
        ("central_delay_ms", "Correct detection delay (ms)", (0, None)),
    )
    figure, axes = plt.subplots(3, 1, figsize=(13, 12), constrained_layout=True)
    for axis, (metric, title, limits) in zip(axes, definitions):
        conditions, values = grouped_metric(rows, metric)
        positions = list(range(len(conditions)))
        width = 0.38
        for offset, model in ((-width / 2, MODEL_ORDER[0]), (width / 2, MODEL_ORDER[1])):
            heights = [math.nan if value is None else value for value in values[model]]
            axis.bar(
                [position + offset for position in positions],
                heights,
                width,
                label=MODEL_LABELS[model],
                color=MODEL_COLORS[model],
            )
        axis.set_title(title)
        axis.set_xticks(positions, conditions, rotation=28, ha="right")
        axis.set_ylim(*limits)
        axis.grid(axis="y", alpha=0.25)
    axes[0].legend()
    figure.suptitle("Baseline versus proposed drift performance", fontsize=15)
    paths = save_figure(figure, output / "model_performance")
    plt.close(figure)
    return paths


def system_figure(rows: list[dict[str, Any]], output: Path) -> list[str]:
    plt = pyplot()

    definitions = (
        ("telemetry_throughput", "Telemetry throughput (events/s)"),
        ("freshness_p95_ms", "Telemetry p95 freshness (ms)"),
        ("system_cpu_mean_percent", "Mean total container CPU (%)"),
        ("system_memory_peak_mib", "Peak total container memory (MiB)"),
    )
    figure, axes = plt.subplots(2, 2, figsize=(11, 8), constrained_layout=True)
    for axis, (metric, title) in zip(axes.flat, definitions):
        values = []
        for model in MODEL_ORDER:
            values.append(
                mean(
                    [
                        row.get(metric)
                        for row in rows
                        if f"{row['edge_model']}+{row['central_model']}" == model
                    ]
                )
            )
        axis.bar(
            [MODEL_LABELS[model] for model in MODEL_ORDER],
            [math.nan if value is None else value for value in values],
            color=[MODEL_COLORS[model] for model in MODEL_ORDER],
        )
        axis.set_title(title)
        axis.grid(axis="y", alpha=0.25)
    figure.suptitle("System performance across core experiments", fontsize=15)
    paths = save_figure(figure, output / "system_performance")
    plt.close(figure)
    return paths


def confusion_figure(results: list[dict[str, Any]], output: Path) -> list[str]:
    plt = pyplot()

    rows = [row for row in confusion_rows(results) if row["matrix"] == "core"]
    figure, axes = plt.subplots(2, 2, figsize=(9, 8), constrained_layout=True)
    for row_index, level in enumerate(("edge", "central")):
        for column_index, model in enumerate(MODEL_ORDER):
            selected = [row for row in rows if row["level"] == level and row["model"] == model]
            tp = sum(int(row["true_positive"] or 0) for row in selected)
            fp = sum(int(row["false_positive"] or 0) for row in selected)
            fn = sum(int(row["false_negative"] or 0) for row in selected)
            tn = sum(int(row["true_negative"] or 0) for row in selected)
            matrix = [[tn, fp], [fn, tp]]
            axis = axes[row_index][column_index]
            image = axis.imshow(matrix, cmap="Blues")
            for y in range(2):
                for x in range(2):
                    axis.text(x, y, f"{matrix[y][x]:,}", ha="center", va="center")
            axis.set_xticks((0, 1), ("Predicted normal", "Predicted drift"))
            axis.set_yticks((0, 1), ("Actual normal", "Actual drift"))
            axis.set_title(f"{level.title()} — {MODEL_LABELS[model]}")
            figure.colorbar(image, ax=axis, fraction=0.046)
    figure.suptitle("Aggregated core confusion matrices", fontsize=15)
    paths = save_figure(figure, output / "confusion_matrices")
    plt.close(figure)
    return paths


def paired_delta_figure(rows: list[dict[str, Any]], output: Path) -> list[str]:
    plt = pyplot()

    deltas = paired_deltas(rows)
    definitions = (
        ("delta_central_drift_f1", "Δ central drift F1"),
        ("delta_central_accuracy", "Δ central accuracy"),
        ("delta_central_delay_ms", "Δ detection delay (ms)"),
    )
    figure, axes = plt.subplots(1, 3, figsize=(13, 4), constrained_layout=True)
    for axis, (field, title) in zip(axes, definitions):
        grouped: dict[str, list[float]] = {}
        for row in deltas:
            value = row.get(field)
            if value is not None:
                label = (
                    "none"
                    if row["scenario"] == "none"
                    else f"{row['drift_kind']}-{row['scenario']}-{row['drift_shape']}"
                )
                grouped.setdefault(label, []).append(float(value))
        labels = sorted(grouped)
        for position, label in enumerate(labels):
            axis.scatter([position] * len(grouped[label]), grouped[label], alpha=0.75)
            axis.plot(position, statistics.fmean(grouped[label]), "k_", markersize=14)
        axis.axhline(0, color="black", linewidth=0.8)
        axis.set_xticks(range(len(labels)), labels, rotation=35, ha="right")
        axis.set_title(title)
        axis.grid(axis="y", alpha=0.25)
    figure.suptitle("Seed-paired proposed minus baseline differences", fontsize=15)
    paths = save_figure(figure, output / "paired_deltas")
    plt.close(figure)
    return paths


def parse_time(value: str) -> datetime:
    return datetime.fromisoformat(value.replace("Z", "+00:00"))


def timeline_figure(result: dict[str, Any], output: Path) -> list[str]:
    plt = pyplot()

    timeline = result.get("timeline", {})
    telemetry = [row for row in timeline.get("telemetry", []) if row["node_id"] == "node_1"]
    if not telemetry:
        return []
    start = min(parse_time(row["time"]) for row in telemetry)
    truth_rows = timeline.get("ground_truth", [])
    truth_second = (
        (parse_time(truth_rows[0]["event_time"]) - start).total_seconds()
        if truth_rows
        else None
    )
    figure, axes = plt.subplots(5, 1, figsize=(12, 13), sharex=True, constrained_layout=True)
    feature_names = ("temperature_c", "vibration_rms", "humidity_pct")
    for feature in feature_names:
        raw = [float(row[feature]) for row in telemetry]
        before = [
            value
            for row, value in zip(telemetry, raw)
            if truth_second is None
            or (parse_time(row["time"]) - start).total_seconds() < truth_second
        ]
        center = statistics.fmean(before or raw)
        spread = statistics.pstdev(before or raw) or 1.0
        axes[0].plot(
            [(parse_time(row["time"]) - start).total_seconds() for row in telemetry],
            [(value - center) / spread for value in raw],
            label=feature,
        )
    axes[0].set_ylabel("Pre-drift z-score")
    axes[0].set_title("Node 1 sensor signals")
    axes[0].legend(ncol=3, fontsize=8)

    neural = [row for row in timeline.get("edge_neural", []) if row["node_id"] == "node_1"]
    if neural:
        times = [(parse_time(row["time"]) - start).total_seconds() for row in neural]
        axes[1].plot(times, [float(row["reconstruction_error"]) for row in neural], label="Error")
        threshold_rows = [(time, row) for time, row in zip(times, neural) if row.get("threshold") is not None]
        if threshold_rows:
            axes[1].plot(
                [item[0] for item in threshold_rows],
                [float(item[1]["threshold"]) for item in threshold_rows],
                "--",
                label="Threshold",
            )
        axes[1].legend()
    axes[1].set_title("VAE reconstruction error")

    alerts: dict[float, int] = {}
    for row in timeline.get("edge_alerts", []):
        if row["node_id"] == "node_1":
            second = (parse_time(row["time"]) - start).total_seconds()
            alerts[second] = alerts.get(second, 0) + int(row["alert_count"])
    axes[2].step(sorted(alerts), [alerts[key] for key in sorted(alerts)], where="post")
    axes[2].set_title("Node 1 edge drift alerts per second")

    central = timeline.get("central", [])
    central_times = [(parse_time(row["window_end"]) - start).total_seconds() for row in central]
    score_rows = [(time, row) for time, row in zip(central_times, central) if row.get("global_score") is not None]
    if score_rows:
        axes[3].plot([item[0] for item in score_rows], [float(item[1]["global_score"]) for item in score_rows], label="Score")
        threshold_rows = [item for item in score_rows if item[1].get("threshold") is not None]
        axes[3].plot([item[0] for item in threshold_rows], [float(item[1]["threshold"]) for item in threshold_rows], "--", label="Threshold")
        axes[3].legend()
    axes[3].set_title("Central attention score")

    categories = {"normal": 0, "insufficient_data": 1, "local_drift": 2, "mixed_drift": 3, "global_drift": 4}
    axes[4].step(central_times, [categories.get(row["classification"], -1) for row in central], where="post")
    axes[4].set_yticks(list(categories.values()), list(categories.keys()))
    axes[4].set_title("Central classification")
    axes[4].set_xlabel("Seconds since first stored telemetry")

    if truth_second is not None:
        for axis in axes:
            axis.axvline(truth_second, color="#E45756", linestyle=":", label="Ground truth")
            axis.grid(alpha=0.2)
    config = result["configuration"]
    figure.suptitle(
        f"Representative {config.get('drift_kind', 'mean')} drift — seed {config['seed']}",
        fontsize=15,
    )
    name = f"timeline_{config.get('drift_kind', 'mean')}"
    paths = save_figure(figure, output / name)
    plt.close(figure)
    return paths


def markdown_table(rows: list[dict[str, Any]], columns: list[str]) -> str:
    headers = [column.replace("_", " ").title() for column in columns]
    lines = ["| " + " | ".join(headers) + " |", "|" + "|".join(["---"] * len(columns)) + "|"]
    for row in rows:
        values = []
        for column in columns:
            value = row.get(column)
            values.append("—" if value is None else str(value))
        lines.append("| " + " | ".join(values) + " |")
    return "\n".join(lines) + "\n"


def write_report_summary(
    output: Path, results: list[dict[str, Any]], summaries: list[dict[str, Any]], warnings: list[str]
) -> None:
    selected_columns = [
        "case_name",
        "model",
        "runs",
        "central_drift_f1_mean",
        "central_accuracy_mean",
        "central_delay_ms_mean",
        "telemetry_throughput_mean",
        "freshness_p95_ms_mean",
        "system_memory_peak_mib_mean",
    ]
    text = "# Generated experiment report\n\n"
    text += f"Completed runs included: {len(results)}.\n\n"
    text += "Values are descriptive measurements; interpretation must follow the frozen methodology and should not claim that the proposed model is better unless the paired results support it.\n\n"
    if warnings:
        text += "## Warnings\n\n" + "\n".join(f"- {warning}" for warning in warnings) + "\n\n"
    text += "## Performance and system summary\n\n"
    text += markdown_table(summaries, selected_columns)
    output.write_text(text, encoding="utf-8")


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument("--input-dir", type=Path, default=DEFAULT_INPUT)
    result.add_argument("--output-dir", type=Path)
    result.add_argument("--timeline-seed", type=int, default=33003)
    return result


def main() -> int:
    args = parser().parse_args()
    source = args.input_dir.resolve()
    output = args.output_dir.resolve() if args.output_dir else source / "report"
    tables = output / "tables"
    figures = output / "figures"
    results = load_results(source)
    if not results:
        raise SystemExit(f"no completed experiment results found under {source}")
    rows = [result_row(result) for result in results]
    summaries = grouped_summary(rows)
    table_data = {
        "runs.csv": rows,
        "performance_and_system_summary.csv": summaries,
        "paired_deltas.csv": paired_deltas(rows),
        "confusion_matrices.csv": confusion_rows(results),
    }
    for name, values in table_data.items():
        write_csv(tables / name, values)
    (tables / "performance_and_system_summary.md").write_text(
        markdown_table(summaries, list(summaries[0])) if summaries else "",
        encoding="utf-8",
    )

    core = core_rows(rows)
    generated: list[str] = []
    warnings: list[str] = []
    if core:
        generated.extend(performance_figure(core, figures))
        generated.extend(system_figure(core, figures))
        generated.extend(confusion_figure(results, figures))
        generated.extend(paired_delta_figure(rows, figures))
    else:
        warnings.append("No completed core runs were available for aggregate figures.")

    for drift_kind in ("mean", "variance", "correlation"):
        timeline_shape = "gradual" if drift_kind == "correlation" else "step"
        candidates = [
            result
            for result in results
            if result["configuration"].get("matrix") == "core"
            and result["configuration"].get("seed") == args.timeline_seed
            and result["configuration"].get("edge_model") == "vae"
            and result["configuration"].get("central_model") == "attention"
            and result["configuration"].get("scenario") == "global"
            and result["configuration"].get("drift_kind", "mean") == drift_kind
            and result["configuration"].get("drift_shape", "step") == timeline_shape
        ]
        if candidates:
            paths = timeline_figure(candidates[0], figures)
            generated.extend(paths)
            if not paths:
                warnings.append(f"The {drift_kind} representative run has no timeline data.")
        else:
            warnings.append(
                f"No completed proposed global {drift_kind} run exists for seed {args.timeline_seed}."
            )

    output.mkdir(parents=True, exist_ok=True)
    write_report_summary(output / "report_summary.md", results, summaries, warnings)
    manifest = {
        "schema_version": "1.0.0",
        "completed_runs": len(results),
        "timeline_seed": args.timeline_seed,
        "tables": [str((tables / name).relative_to(output)) for name in table_data]
        + [str((tables / "performance_and_system_summary.md").relative_to(output))],
        "figures": [str(Path(path).relative_to(output)) for path in generated],
        "warnings": warnings,
    }
    (output / "report_manifest.json").write_text(
        json.dumps(manifest, indent=2) + "\n", encoding="utf-8"
    )
    print(f"Report: {output}")
    print(f"Completed runs: {len(results)}")
    print(f"Tables: {len(manifest['tables'])}")
    print(f"Figures: {len(manifest['figures'])}")
    for warning in warnings:
        print(f"Warning: {warning}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
