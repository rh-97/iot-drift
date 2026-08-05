from __future__ import annotations

import re
from dataclasses import dataclass
from pathlib import Path


FEATURE_NAMES = ("temperature_c", "vibration_rms", "humidity_pct")
DETECTOR_NAMES = ("adwin", "page_hinkley", "kswin", "vae")
SCENARIOS = ("none", "local", "global", "mixed")
DRIFT_SHAPES = ("step", "gradual", "exponential")
DRIFT_DIRECTIONS = ("increase", "decrease")
DRIFT_KINDS = ("mean", "variance", "correlation")
SIGNAL_VARIABILITY_MODES = ("simple", "realistic")
NODE_ID_PATTERN = re.compile(r"^node_[1-9][0-9]*$")
EXPERIMENT_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,99}$")


@dataclass(frozen=True)
class EdgeConfig:
    """Configuration for exactly one independently deployed edge node."""

    node_id: str = "node_1"
    experiment_id: str = "demo-001"
    expected_nodes: int = 4
    sample_rate_hz: float = 10.0
    duration_seconds: float = 0.0
    detector_name: str = "adwin"
    random_seed: int = 42
    shared_random_seed: int = 42
    signal_variability: str = "realistic"
    transient_rate_multiplier: float = 1.0
    shared_environment_strength: float = 1.0
    scenario: str = "none"
    local_drift_node: str = "node_1"
    drift_start_seconds: float = 60.0
    drift_shape: str = "step"
    drift_direction: str = "increase"
    drift_kind: str = "mean"
    drift_variance_multiplier: float = 2.0
    drift_correlation_strength: float = 0.85
    drift_features: tuple[str, ...] = FEATURE_NAMES
    health_file: str | None = None
    vae_window_size: int = 16
    vae_warmup_samples: int = 128
    vae_hidden_dim: int = 12
    vae_latent_dim: int = 6
    vae_learning_rate: float = 0.002
    vae_beta: float = 0.001
    vae_threshold_quantile: float = 0.99
    vae_persistence: int = 3
    vae_online_learning: bool = True
    vae_update_interval: int = 10
    vae_model_dir: str | None = None

    def __post_init__(self) -> None:
        if not NODE_ID_PATTERN.fullmatch(self.node_id):
            raise ValueError("node_id must look like 'node_1'")
        if not NODE_ID_PATTERN.fullmatch(self.local_drift_node):
            raise ValueError("local_drift_node must look like 'node_1'")
        if not EXPERIMENT_ID_PATTERN.fullmatch(self.experiment_id):
            raise ValueError(
                "experiment_id must use letters, numbers, dots, dashes, or underscores"
            )
        if self.expected_nodes < 1:
            raise ValueError("expected_nodes must be at least 1")
        if self.node_number > self.expected_nodes:
            raise ValueError("node_id cannot exceed expected_nodes")
        local_node_number = int(self.local_drift_node.removeprefix("node_"))
        if local_node_number > self.expected_nodes:
            raise ValueError("local_drift_node cannot exceed expected_nodes")
        if self.sample_rate_hz <= 0:
            raise ValueError("sample_rate_hz must be positive")
        if self.duration_seconds < 0:
            raise ValueError("duration_seconds cannot be negative")
        if self.detector_name not in DETECTOR_NAMES:
            raise ValueError(f"detector_name must be one of {DETECTOR_NAMES}")
        if self.signal_variability not in SIGNAL_VARIABILITY_MODES:
            raise ValueError(
                f"signal_variability must be one of {SIGNAL_VARIABILITY_MODES}"
            )
        if self.transient_rate_multiplier < 0:
            raise ValueError("transient_rate_multiplier cannot be negative")
        if self.shared_environment_strength < 0:
            raise ValueError("shared_environment_strength cannot be negative")
        if self.scenario not in SCENARIOS:
            raise ValueError(f"scenario must be one of {SCENARIOS}")
        if self.scenario == "mixed" and self.expected_nodes < 2:
            raise ValueError("mixed scenario requires at least two nodes")
        if self.drift_start_seconds < 0:
            raise ValueError("drift_start_seconds cannot be negative")
        if self.drift_shape not in DRIFT_SHAPES:
            raise ValueError(f"drift_shape must be one of {DRIFT_SHAPES}")
        if self.drift_direction not in DRIFT_DIRECTIONS:
            raise ValueError(f"drift_direction must be one of {DRIFT_DIRECTIONS}")
        if self.drift_kind not in DRIFT_KINDS:
            raise ValueError(f"drift_kind must be one of {DRIFT_KINDS}")
        if self.drift_variance_multiplier <= 1:
            raise ValueError("drift_variance_multiplier must be greater than 1")
        if not 0 < self.drift_correlation_strength < 1:
            raise ValueError("drift_correlation_strength must be between 0 and 1")
        if not self.drift_features:
            raise ValueError("drift_features cannot be empty")
        if len(set(self.drift_features)) != len(self.drift_features):
            raise ValueError("drift_features cannot contain duplicates")
        unknown_features = set(self.drift_features) - set(FEATURE_NAMES)
        if unknown_features:
            raise ValueError(f"unknown drift features: {sorted(unknown_features)}")
        if self.health_file is not None and not Path(self.health_file).is_absolute():
            raise ValueError("health_file must be an absolute path")
        if self.vae_window_size < 2:
            raise ValueError("vae_window_size must be at least 2")
        if self.vae_warmup_samples < 10:
            raise ValueError("vae_warmup_samples must be at least 10")
        if self.vae_hidden_dim < 2 or not 1 <= self.vae_latent_dim <= 32:
            raise ValueError("VAE hidden dimension must be positive and latent dimension 1-32")
        if self.vae_learning_rate <= 0 or self.vae_beta < 0:
            raise ValueError("VAE learning rate must be positive and beta nonnegative")
        if not 0.5 < self.vae_threshold_quantile < 1:
            raise ValueError("vae_threshold_quantile must be between 0.5 and 1")
        if self.vae_persistence < 1 or self.vae_update_interval < 1:
            raise ValueError("VAE persistence and update interval must be positive")
        if self.vae_model_dir is not None and not Path(self.vae_model_dir).is_absolute():
            raise ValueError("vae_model_dir must be an absolute path")

    @property
    def node_number(self) -> int:
        return int(self.node_id.removeprefix("node_"))

    @property
    def drift_applies_to_node(self) -> bool:
        if self.scenario == "global":
            return True
        if self.scenario == "mixed":
            return self.node_number <= self.mixed_drift_node_count
        if self.scenario == "local":
            return self.node_id == self.local_drift_node
        return False

    @property
    def mixed_drift_node_count(self) -> int:
        """A minority cohort that cannot be mistaken for network-wide drift."""
        return max(2, (self.expected_nodes - 1) // 2)

    @property
    def affected_node_ids(self) -> tuple[str, ...]:
        if self.scenario == "global":
            count = self.expected_nodes
        elif self.scenario == "mixed":
            count = self.mixed_drift_node_count
        elif self.scenario == "local":
            return (self.local_drift_node,)
        else:
            return ()
        return tuple(f"node_{number}" for number in range(1, count + 1))
