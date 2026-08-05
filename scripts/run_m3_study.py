#!/usr/bin/env python3
"""Orchestrate the verified M3 experiment study and its report artifacts."""

from __future__ import annotations

import argparse
import importlib
import json
import shutil
import subprocess
import sys
import tarfile
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
RESULTS = ROOT / "results/experiments"
ARCHIVE = ROOT / "results/iot-drift-final-results.tar.gz"
EXPECTED_RUNS = {"smoke": 8, "core": 90, "ablations": 15}
REQUIRED_MODULES = (
    "jsonschema",
    "numpy",
    "river",
    "yaml",
    "confluent_kafka",
    "matplotlib",
)


class StudyError(RuntimeError):
    pass


def utc_now() -> str:
    return datetime.now(timezone.utc).isoformat()


def command(args: list[str]) -> None:
    print(f"\n$ {' '.join(args)}", flush=True)
    completed = subprocess.run(args, cwd=ROOT)
    if completed.returncode:
        raise StudyError(f"command failed with exit code {completed.returncode}")


def output(args: list[str]) -> str:
    completed = subprocess.run(
        args, cwd=ROOT, text=True, capture_output=True, check=False
    )
    if completed.returncode:
        detail = completed.stderr.strip() or completed.stdout.strip()
        raise StudyError(detail)
    return completed.stdout.strip()


def verify_environment() -> dict[str, Any]:
    if sys.version_info[:2] != (3, 11):
        raise StudyError(
            f"Python 3.11 is required; current interpreter is {sys.version.split()[0]} "
            f"at {sys.executable}"
        )
    missing = []
    for module in REQUIRED_MODULES:
        try:
            importlib.import_module(module)
        except ImportError:
            missing.append(module)
    if missing:
        raise StudyError(
            "missing Python modules: "
            + ", ".join(missing)
            + "; run 'conda env update --file environment.yml'"
        )
    memory_bytes = int(output(["docker", "info", "--format", "{{.MemTotal}}"]))
    memory_gib = memory_bytes / 1024**3
    if memory_gib < 7.5:
        raise StudyError(
            f"Docker has only {memory_gib:.2f} GiB; allocate at least 8 GiB"
        )
    free_gib = shutil.disk_usage(ROOT).free / 1024**3
    if free_gib < 20:
        raise StudyError(
            f"only {free_gib:.1f} GiB is free; keep at least 20 GiB before the study"
        )
    worktree = output(["git", "status", "--porcelain"])
    if worktree:
        raise StudyError("Git worktree is not clean; commit or remove local code changes")
    return {
        "python": sys.version.split()[0],
        "python_executable": sys.executable,
        "docker_memory_gib": round(memory_gib, 2),
        "free_disk_gib": round(free_gib, 2),
        "git_revision": output(["git", "rev-parse", "HEAD"]),
    }


def manifest_counts(matrix: str) -> tuple[int, dict[str, int]]:
    path = RESULTS / matrix / "manifest.json"
    if not path.exists():
        return 0, {}
    manifest = json.loads(path.read_text(encoding="utf-8"))
    statuses: dict[str, int] = {}
    for run in manifest.get("runs", {}).values():
        status = str(run.get("status", "unknown"))
        statuses[status] = statuses.get(status, 0) + 1
    return statuses.get("completed", 0), statuses


def require_completed(matrix: str) -> None:
    completed, statuses = manifest_counts(matrix)
    expected = EXPECTED_RUNS[matrix]
    if completed != expected:
        raise StudyError(
            f"{matrix} has {completed}/{expected} completed runs; statuses={statuses}"
        )


def run_matrix(matrix: str, *, build: bool = False) -> None:
    args = [
        sys.executable,
        "scripts/run_experiments.py",
        "--matrix",
        f"config/experiments/{matrix}.json",
        "--resume",
    ]
    if build:
        args.append("--build")
    command(args)
    require_completed(matrix)


def verify_stage() -> None:
    details = verify_environment()
    print(json.dumps(details, indent=2))
    command([sys.executable, "-m", "unittest", "discover", "-s", "tests", "-v"])
    command(["docker", "compose", "config", "--quiet"])
    for matrix in EXPECTED_RUNS:
        command(
            [
                sys.executable,
                "scripts/run_experiments.py",
                "--matrix",
                f"config/experiments/{matrix}.json",
                "--dry-run",
            ]
        )


def report_stage() -> None:
    require_completed("smoke")
    require_completed("core")
    require_completed("ablations")
    command([sys.executable, "scripts/summarize_experiments.py"])
    command([sys.executable, "scripts/generate_experiment_report.py"])


def create_archive() -> None:
    ARCHIVE.parent.mkdir(parents=True, exist_ok=True)
    temporary = ARCHIVE.with_suffix(".tmp")
    with tarfile.open(temporary, "w:gz") as archive:
        archive.add(RESULTS, arcname="experiments")
    temporary.replace(ARCHIVE)
    print(f"\nArchive: {ARCHIVE}")


def record_execution(stage: str, status: str, error: str | None = None) -> None:
    path = RESULTS / "m3_execution.json"
    value = {
        "schema_version": "1.0.0",
        "stage": stage,
        "status": status,
        "recorded_at": utc_now(),
        "python_executable": sys.executable,
        "error": error,
    }
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value, indent=2) + "\n", encoding="utf-8")


def parser() -> argparse.ArgumentParser:
    result = argparse.ArgumentParser(description=__doc__)
    result.add_argument(
        "stage", choices=("verify", "smoke", "final", "report", "all")
    )
    return result


def main() -> int:
    stage = parser().parse_args().stage
    try:
        if stage in {"verify", "all"}:
            verify_stage()
        if stage in {"smoke", "all"}:
            verify_environment()
            run_matrix("smoke", build=True)
        if stage in {"final", "all"}:
            verify_environment()
            require_completed("smoke")
            run_matrix("core")
            run_matrix("ablations")
            report_stage()
        if stage == "report":
            report_stage()
        record_execution(stage, "completed")
        if stage in {"final", "report", "all"}:
            create_archive()
            # Include the successful execution record in the archive and leave the
            # same final status alongside the extracted results.
            record_execution(stage, "completed")
        print(f"\nM3 study stage '{stage}' completed successfully.")
        return 0
    except (StudyError, KeyboardInterrupt) as exc:
        message = str(exc) or "interrupted by user"
        record_execution(stage, "failed", message)
        print(f"\nM3 study stage '{stage}' failed: {message}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
