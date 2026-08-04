from __future__ import annotations

import json
import math
import os
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Any, Iterable

import numpy as np

from .classifier import ConsensusClassifier
from .config import CentralConfig


MODEL_VERSION = "1.0.0"


@dataclass
class ExperimentState:
    reference: np.ndarray | None = None
    warmup_scores: list[float] = field(default_factory=list)
    warmup_count: int = 0
    threshold: float | None = None
    consecutive_alerts: int = 0


class AttentionDriftClassifier:
    """Temporal reference detector using scaled dot-product attention across nodes."""

    def __init__(self, config: CentralConfig) -> None:
        config.validate()
        self.config = config
        self.states: dict[str, ExperimentState] = {}
        self.metric_builder = ConsensusClassifier(config)
        self.state_path = (
            Path(config.attention_state_path) if config.attention_state_path else None
        )
        self._load_states()

    def classify(
        self,
        experiment_id: str,
        window_start: datetime,
        window_end: datetime,
        records: Iterable[dict[str, Any]],
    ) -> dict[str, Any]:
        prepared = list(records)
        baseline = self.metric_builder.classify(
            experiment_id, window_start, window_end, prepared
        )
        tokens, node_ids, local_drift_nodes = self._latest_node_tokens(prepared)
        baseline["observed_nodes"] = len(node_ids)
        availability = min(len(node_ids) / self.config.expected_nodes, 1.0)
        state = self.states.setdefault(experiment_id, ExperimentState())

        if availability < self.config.minimum_node_ratio or tokens.size == 0:
            return self._event(
                baseline, "insufficient_data", availability, [], [], state, 0.0, {}
            )

        attended, weights = self._attention(tokens)
        centroid = attended.mean(axis=0)
        if state.reference is None:
            state.reference = centroid.copy()
        global_shift = float(np.mean((centroid - state.reference) ** 2))
        relational_shift = float(np.mean((tokens - attended) ** 2))
        reconstruction_signal = float(np.mean(np.maximum(tokens[:, -1], 0.0)))
        score = global_shift + 0.25 * relational_shift + 0.1 * reconstruction_signal

        if state.warmup_count < self.config.attention_warmup_windows:
            state.warmup_count += 1
            state.warmup_scores.append(score)
            rate = 1.0 / state.warmup_count
            state.reference = (1.0 - rate) * state.reference + rate * centroid
            if state.warmup_count == self.config.attention_warmup_windows:
                state.threshold = max(
                    float(
                        np.quantile(
                            state.warmup_scores,
                            self.config.attention_threshold_quantile,
                        )
                    )
                    * 1.5,
                    1e-6,
                )
            self._save_states()
            return self._event(
                baseline,
                "normal",
                availability,
                [],
                [],
                state,
                score,
                self._weight_mapping(node_ids, weights),
            )

        assert state.threshold is not None
        candidate = score > state.threshold
        state.consecutive_alerts = state.consecutive_alerts + 1 if candidate else 0
        detected = state.consecutive_alerts >= self.config.attention_persistence
        affected_nodes = sorted(local_drift_nodes) if detected else []
        affected_features = (
            sorted(
                {
                    record["feature"]
                    for record in prepared
                    if record.get("drift_detected")
                }
            )
            if detected
            else []
        )
        if detected and not affected_nodes:
            affected_nodes = list(node_ids)
        if not detected:
            classification = "normal"
        elif len(affected_nodes) == 1:
            classification = "local_drift"
        elif len(affected_nodes) / self.config.expected_nodes >= self.config.global_node_ratio:
            classification = "global_drift"
        else:
            classification = "mixed_drift"

        if self.config.attention_online_learning and not candidate:
            state.reference = 0.99 * state.reference + 0.01 * centroid
        self._save_states()
        ratio = score / max(state.threshold, 1e-9)
        confidence = min(1.0, ratio) if detected else availability * max(0.0, 1.0 - ratio)
        return self._event(
            baseline,
            classification,
            confidence,
            affected_nodes,
            affected_features,
            state,
            score,
            self._weight_mapping(node_ids, weights),
        )

    def _latest_node_tokens(
        self, records: list[dict[str, Any]]
    ) -> tuple[np.ndarray, list[str], set[str]]:
        newest: dict[str, dict[str, Any]] = {}
        local_drift_nodes: set[str] = set()
        for record in records:
            if record.get("drift_detected"):
                local_drift_nodes.add(record["node_id"])
            latent = record.get("latent_mean")
            error = record.get("reconstruction_error")
            if not record.get("neural_ready") or latent is None or error is None:
                continue
            existing = newest.get(record["node_id"])
            if existing is None or int(record["sequence"]) > int(existing["sequence"]):
                newest[record["node_id"]] = record
        node_ids = sorted(newest)
        if not node_ids:
            return np.empty((0, 0)), [], local_drift_nodes
        latent_sizes = {len(newest[node]["latent_mean"]) for node in node_ids}
        if len(latent_sizes) != 1:
            return np.empty((0, 0)), [], local_drift_nodes
        tokens = np.asarray(
            [
                [
                    *newest[node]["latent_mean"],
                    math.log1p(
                        max(float(newest[node]["reconstruction_error"]), 0.0)
                    ),
                ]
                for node in node_ids
            ],
            dtype=np.float64,
        )
        return tokens, node_ids, local_drift_nodes

    @staticmethod
    def _attention(tokens: np.ndarray) -> tuple[np.ndarray, np.ndarray]:
        scale = math.sqrt(tokens.shape[1])
        logits = tokens @ tokens.T / scale
        logits -= logits.max(axis=1, keepdims=True)
        weights = np.exp(np.clip(logits, -50.0, 50.0))
        weights /= weights.sum(axis=1, keepdims=True)
        return weights @ tokens, weights

    @staticmethod
    def _weight_mapping(node_ids: list[str], weights: np.ndarray) -> dict[str, float]:
        received = weights.mean(axis=0)
        return {
            node: round(float(received[index]), 6)
            for index, node in enumerate(node_ids)
        }

    def _event(
        self,
        baseline: dict[str, Any],
        classification: str,
        confidence: float,
        affected_nodes: list[str],
        affected_features: list[str],
        state: ExperimentState,
        score: float,
        attention_weights: dict[str, float],
    ) -> dict[str, Any]:
        baseline.update(
            {
                "classification": classification,
                "confidence": round(max(0.0, min(float(confidence), 1.0)), 6),
                "affected_nodes": affected_nodes,
                "affected_features": affected_features,
                "model": {
                    "name": "temporal_node_attention",
                    "version": MODEL_VERSION,
                    "parameters": {
                        "global_node_ratio": self.config.global_node_ratio,
                        "warmup_windows": self.config.attention_warmup_windows,
                        "persistence": self.config.attention_persistence,
                        "online_learning": self.config.attention_online_learning,
                        "training_state": (
                            "warming_up"
                            if state.warmup_count < self.config.attention_warmup_windows
                            else "adaptive"
                            if self.config.attention_online_learning
                            else "frozen"
                        ),
                        "global_score": round(float(score), 8),
                        "threshold": (
                            None if state.threshold is None else round(state.threshold, 8)
                        ),
                        "attention_weights": attention_weights,
                    },
                },
            }
        )
        return baseline

    def _save_states(self) -> None:
        if self.state_path is None:
            return
        self.state_path.parent.mkdir(parents=True, exist_ok=True)
        payload = {
            experiment_id: {
                "reference": None if state.reference is None else state.reference.tolist(),
                "warmup_scores": state.warmup_scores,
                "warmup_count": state.warmup_count,
                "threshold": state.threshold,
                "consecutive_alerts": state.consecutive_alerts,
            }
            for experiment_id, state in self.states.items()
        }
        temporary = self.state_path.with_suffix(".tmp")
        temporary.write_text(json.dumps(payload, separators=(",", ":")), encoding="utf-8")
        os.replace(temporary, self.state_path)

    def _load_states(self) -> None:
        if self.state_path is None or not self.state_path.exists():
            return
        payload = json.loads(self.state_path.read_text(encoding="utf-8"))
        for experiment_id, value in payload.items():
            reference = value.get("reference")
            self.states[experiment_id] = ExperimentState(
                reference=None if reference is None else np.asarray(reference, dtype=np.float64),
                warmup_scores=[float(score) for score in value.get("warmup_scores", [])],
                warmup_count=int(value.get("warmup_count", 0)),
                threshold=(
                    None if value.get("threshold") is None else float(value["threshold"])
                ),
                consecutive_alerts=int(value.get("consecutive_alerts", 0)),
            )
