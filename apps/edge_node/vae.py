from __future__ import annotations

import os
from collections import deque
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np

from .config import EdgeConfig, FEATURE_NAMES


MODEL_VERSION = "1.0.0"


@dataclass(frozen=True)
class VaeResult:
    ready: bool
    training_state: str
    drift_detected: dict[str, bool]
    total_reconstruction_error: float | None
    feature_reconstruction_errors: dict[str, float | None]
    latent_mean: list[float] | None
    threshold: float | None
    feature_thresholds: dict[str, float | None]
    reconstructed_values: dict[str, float]


class OnlineVaeDetector:
    """Small NumPy VAE with warm-up calibration and drift-gated updates."""

    def __init__(self, config: EdgeConfig) -> None:
        self.config = config
        self.rng = np.random.default_rng(config.random_seed)
        self.window: deque[np.ndarray] = deque(maxlen=config.vae_window_size)
        self.count = 0
        self.mean = np.zeros(len(FEATURE_NAMES), dtype=np.float64)
        self.m2 = np.zeros(len(FEATURE_NAMES), dtype=np.float64)
        self.training_windows = 0
        self.seen_ready_windows = 0
        self.total_scores: list[float] = []
        self.feature_scores: dict[str, list[float]] = {name: [] for name in FEATURE_NAMES}
        self.threshold: float | None = None
        self.feature_thresholds: dict[str, float | None] = {
            name: None for name in FEATURE_NAMES
        }
        self.persistence = {name: 0 for name in FEATURE_NAMES}
        self.params = self._initial_parameters()
        self.adam_m = {name: np.zeros_like(value) for name, value in self.params.items()}
        self.adam_v = {name: np.zeros_like(value) for name, value in self.params.items()}
        self.optimizer_step = 0
        self.checkpoint_path = (
            Path(config.vae_model_dir) / f"{config.experiment_id}-{config.node_id}.npz"
            if config.vae_model_dir
            else None
        )
        if self.checkpoint_path and self.checkpoint_path.exists():
            self._load_checkpoint()

    def _initial_parameters(self) -> dict[str, np.ndarray]:
        input_dim = self.config.vae_window_size * len(FEATURE_NAMES)
        hidden = self.config.vae_hidden_dim
        latent = self.config.vae_latent_dim

        def weight(left: int, right: int) -> np.ndarray:
            scale = np.sqrt(2.0 / (left + right))
            return self.rng.normal(0.0, scale, size=(left, right))

        return {
            "encoder_weight": weight(input_dim, hidden),
            "encoder_bias": np.zeros(hidden),
            "mean_weight": weight(hidden, latent),
            "mean_bias": np.zeros(latent),
            "logvar_weight": weight(hidden, latent),
            "logvar_bias": np.zeros(latent),
            "decoder_weight": weight(latent, hidden),
            "decoder_bias": np.zeros(hidden),
            "output_weight": weight(hidden, input_dim),
            "output_bias": np.zeros(input_dim),
        }

    @property
    def standard_deviation(self) -> np.ndarray:
        if self.count < 2:
            return np.ones(len(FEATURE_NAMES))
        return np.maximum(np.sqrt(self.m2 / (self.count - 1)), 1e-3)

    def update(self, features: dict[str, float]) -> VaeResult:
        raw = np.asarray([features[name] for name in FEATURE_NAMES], dtype=np.float64)
        if not np.all(np.isfinite(raw)):
            raise ValueError("VAE features must be finite")

        if self.training_windows < self.config.vae_warmup_samples:
            self._update_normalizer(raw)
        self.window.append(raw)
        if len(self.window) < self.config.vae_window_size:
            return self._not_ready_result(raw)

        values = np.stack(self.window)
        normalized = ((values - self.mean) / self.standard_deviation).reshape(-1)
        if self.training_windows < self.config.vae_warmup_samples:
            self._train_step(normalized)
            score = self._score(normalized)
            self._record_calibration(score)
            self.training_windows += 1
            if self.training_windows == self.config.vae_warmup_samples:
                self._finish_calibration()
                self._save_checkpoint()
            return self._result_from_score(raw, score, allow_drift=False)

        score = self._score(normalized)
        self.seen_ready_windows += 1
        candidate = {
            name: score["feature_errors"][index] > float(self.feature_thresholds[name])
            for index, name in enumerate(FEATURE_NAMES)
        }
        for name, detected in candidate.items():
            self.persistence[name] = self.persistence[name] + 1 if detected else 0

        if (
            self.config.vae_online_learning
            and not any(candidate.values())
            and self.seen_ready_windows % self.config.vae_update_interval == 0
        ):
            self._train_step(normalized)
            if self.optimizer_step % 100 == 0:
                self._save_checkpoint()
        return self._result_from_score(raw, score, allow_drift=True)

    def _update_normalizer(self, raw: np.ndarray) -> None:
        self.count += 1
        delta = raw - self.mean
        self.mean += delta / self.count
        self.m2 += delta * (raw - self.mean)

    def _forward(self, x: np.ndarray, stochastic: bool) -> dict[str, np.ndarray]:
        p = self.params
        hidden = np.tanh(x @ p["encoder_weight"] + p["encoder_bias"])
        latent_mean = hidden @ p["mean_weight"] + p["mean_bias"]
        log_variance = np.clip(
            hidden @ p["logvar_weight"] + p["logvar_bias"], -8.0, 8.0
        )
        epsilon = (
            self.rng.normal(size=latent_mean.shape)
            if stochastic
            else np.zeros_like(latent_mean)
        )
        latent_scale = np.exp(0.5 * log_variance)
        latent = latent_mean + latent_scale * epsilon
        decoded_hidden = np.tanh(latent @ p["decoder_weight"] + p["decoder_bias"])
        reconstruction = decoded_hidden @ p["output_weight"] + p["output_bias"]
        return {
            "x": x,
            "hidden": hidden,
            "latent_mean": latent_mean,
            "log_variance": log_variance,
            "epsilon": epsilon,
            "latent_scale": latent_scale,
            "latent": latent,
            "decoded_hidden": decoded_hidden,
            "reconstruction": reconstruction,
        }

    def _train_step(self, x: np.ndarray) -> None:
        cache = self._forward(x, stochastic=True)
        p = self.params
        dimension = x.size
        latent_dim = self.config.vae_latent_dim
        output_gradient = 2.0 * (cache["reconstruction"] - x) / dimension
        gradients: dict[str, np.ndarray] = {}
        gradients["output_weight"] = np.outer(cache["decoded_hidden"], output_gradient)
        gradients["output_bias"] = output_gradient
        decoded_gradient = (output_gradient @ p["output_weight"].T) * (
            1.0 - cache["decoded_hidden"] ** 2
        )
        gradients["decoder_weight"] = np.outer(cache["latent"], decoded_gradient)
        gradients["decoder_bias"] = decoded_gradient
        latent_gradient = decoded_gradient @ p["decoder_weight"].T
        mean_gradient = latent_gradient + (
            self.config.vae_beta * cache["latent_mean"] / latent_dim
        )
        logvar_gradient = (
            latent_gradient * cache["epsilon"] * 0.5 * cache["latent_scale"]
            + self.config.vae_beta
            * 0.5
            * (np.exp(cache["log_variance"]) - 1.0)
            / latent_dim
        )
        gradients["mean_weight"] = np.outer(cache["hidden"], mean_gradient)
        gradients["mean_bias"] = mean_gradient
        gradients["logvar_weight"] = np.outer(cache["hidden"], logvar_gradient)
        gradients["logvar_bias"] = logvar_gradient
        hidden_gradient = (
            mean_gradient @ p["mean_weight"].T
            + logvar_gradient @ p["logvar_weight"].T
        ) * (1.0 - cache["hidden"] ** 2)
        gradients["encoder_weight"] = np.outer(x, hidden_gradient)
        gradients["encoder_bias"] = hidden_gradient
        self._adam_update(gradients)

    def _adam_update(self, gradients: dict[str, np.ndarray]) -> None:
        self.optimizer_step += 1
        beta1, beta2 = 0.9, 0.999
        for name, gradient in gradients.items():
            gradient = np.clip(gradient, -5.0, 5.0)
            self.adam_m[name] = beta1 * self.adam_m[name] + (1.0 - beta1) * gradient
            self.adam_v[name] = beta2 * self.adam_v[name] + (1.0 - beta2) * gradient**2
            corrected_m = self.adam_m[name] / (1.0 - beta1**self.optimizer_step)
            corrected_v = self.adam_v[name] / (1.0 - beta2**self.optimizer_step)
            self.params[name] -= self.config.vae_learning_rate * corrected_m / (
                np.sqrt(corrected_v) + 1e-8
            )

    def _score(self, x: np.ndarray) -> dict[str, Any]:
        output = self._forward(x, stochastic=False)
        squared = (x - output["reconstruction"]) ** 2
        feature_errors = squared.reshape(self.config.vae_window_size, -1).mean(axis=0)
        reconstructed_window = output["reconstruction"].reshape(
            self.config.vae_window_size, -1
        )
        reconstructed_raw = (
            reconstructed_window[-1] * self.standard_deviation + self.mean
        )
        return {
            "total_error": float(squared.mean()),
            "feature_errors": feature_errors,
            "latent_mean": output["latent_mean"],
            "reconstructed_raw": reconstructed_raw,
        }

    def _record_calibration(self, score: dict[str, Any]) -> None:
        self.total_scores.append(score["total_error"])
        for index, name in enumerate(FEATURE_NAMES):
            self.feature_scores[name].append(float(score["feature_errors"][index]))

    def _finish_calibration(self) -> None:
        quantile = self.config.vae_threshold_quantile
        self.threshold = max(float(np.quantile(self.total_scores, quantile)), 1e-9)
        self.feature_thresholds = {
            name: max(float(np.quantile(scores, quantile)), 1e-9)
            for name, scores in self.feature_scores.items()
        }

    def _not_ready_result(self, raw: np.ndarray) -> VaeResult:
        return VaeResult(
            ready=False,
            training_state="warming_up",
            drift_detected={name: False for name in FEATURE_NAMES},
            total_reconstruction_error=None,
            feature_reconstruction_errors={name: None for name in FEATURE_NAMES},
            latent_mean=None,
            threshold=None,
            feature_thresholds={name: None for name in FEATURE_NAMES},
            reconstructed_values={
                name: float(raw[index]) for index, name in enumerate(FEATURE_NAMES)
            },
        )

    def _result_from_score(
        self, raw: np.ndarray, score: dict[str, Any], allow_drift: bool
    ) -> VaeResult:
        drift = {
            name: allow_drift and self.persistence[name] >= self.config.vae_persistence
            for name in FEATURE_NAMES
        }
        if self.training_windows < self.config.vae_warmup_samples:
            state = "warming_up"
        elif any(self.persistence.values()):
            state = "paused"
        else:
            state = "adaptive" if self.config.vae_online_learning else "frozen"
        return VaeResult(
            ready=True,
            training_state=state,
            drift_detected=drift,
            total_reconstruction_error=round(score["total_error"], 8),
            feature_reconstruction_errors={
                name: round(float(score["feature_errors"][index]), 8)
                for index, name in enumerate(FEATURE_NAMES)
            },
            latent_mean=[round(float(value), 8) for value in score["latent_mean"]],
            threshold=None if self.threshold is None else round(self.threshold, 8),
            feature_thresholds={
                name: None if value is None else round(float(value), 8)
                for name, value in self.feature_thresholds.items()
            },
            reconstructed_values={
                name: round(float(score["reconstructed_raw"][index]), 6)
                for index, name in enumerate(FEATURE_NAMES)
            },
        )

    def context(self, result: VaeResult) -> dict[str, Any]:
        return {
            "ready": result.ready,
            "training_state": result.training_state,
            "window_size": self.config.vae_window_size,
            "latent_mean": result.latent_mean,
            "reconstruction_error": result.total_reconstruction_error,
            "feature_reconstruction_errors": result.feature_reconstruction_errors,
            "threshold": result.threshold,
            "feature_thresholds": result.feature_thresholds,
            "model": {
                "name": "tiny_vae",
                "version": MODEL_VERSION,
                "parameters": {
                    "hidden_dim": self.config.vae_hidden_dim,
                    "latent_dim": self.config.vae_latent_dim,
                    "beta": self.config.vae_beta,
                    "online_learning": self.config.vae_online_learning,
                },
            },
        }

    def _save_checkpoint(self) -> None:
        if self.checkpoint_path is None:
            return
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        payload: dict[str, Any] = {
            **self.params,
            "normalizer_count": np.asarray(self.count),
            "normalizer_mean": self.mean,
            "normalizer_m2": self.m2,
            "training_windows": np.asarray(self.training_windows),
            "threshold": np.asarray(self.threshold if self.threshold is not None else np.nan),
            "feature_thresholds": np.asarray(
                [self.feature_thresholds[name] for name in FEATURE_NAMES], dtype=np.float64
            ),
        }
        temporary = self.checkpoint_path.with_suffix(".tmp.npz")
        np.savez(temporary, **payload)
        os.replace(temporary, self.checkpoint_path)

    def _load_checkpoint(self) -> None:
        assert self.checkpoint_path is not None
        with np.load(self.checkpoint_path, allow_pickle=False) as data:
            for name in self.params:
                if data[name].shape != self.params[name].shape:
                    raise ValueError(f"VAE checkpoint shape mismatch for {name}")
                self.params[name] = data[name].copy()
            self.count = int(data["normalizer_count"])
            self.mean = data["normalizer_mean"].copy()
            self.m2 = data["normalizer_m2"].copy()
            self.training_windows = int(data["training_windows"])
            threshold = float(data["threshold"])
            self.threshold = None if np.isnan(threshold) else threshold
            thresholds = data["feature_thresholds"]
            self.feature_thresholds = {
                name: None if np.isnan(thresholds[index]) else float(thresholds[index])
                for index, name in enumerate(FEATURE_NAMES)
            }
