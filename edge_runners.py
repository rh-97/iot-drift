"""
edge_runners.py
───────────────
Edge-to-Cloud Anomaly Detection Pipeline — Experimental Automation
-------------------------------------------------------------------
Simulates 4 concurrent IoT edge nodes using multiprocessing.

Signal model (additive):
    value = BASE + trend(t) + seasonality(t) + noise + drift_delta

    BASE        = 20.0                              (fixed baseline)
    trend       = TREND_RATE * elapsed              (sensor wear / cal drift)
    seasonality = SEASON_AMP * sin(2π t / T)        (periodic pattern)
    noise       = Gauss(0, NOISE_SIGMA)             (stochastic noise)
    drift_delta = dynamic based on scenario and drift_type
"""

import argparse
import json
import math
import multiprocessing
import os
import random
import time
import uuid
import signal
import sys
from datetime import datetime, timezone

from river.drift import ADWIN, PageHinkley, KSWIN


# ═══════════════════════════════════════════════════════════════════
# TUNABLE PARAMETERS
# ═══════════════════════════════════════════════════════════════════

# Additive signal model components
BASE_VALUE    = 20.0   # sensor baseline
TREND_RATE    = 0.01   # units / second  (simulates slow sensor wear)
SEASON_AMP    = 2.0    # amplitude of sinusoidal seasonality (units)
SEASON_PERIOD = 20.0   # period of seasonal cycle (seconds)
NOISE_SIGMA   = 3.0    # std-dev of Gaussian noise (wider = harder for ADWIN)


# ═══════════════════════════════════════════════════════════════════
# BROKER INTERFACE
# ═══════════════════════════════════════════════════════════════════

def publish_event(payload: dict, destination: str) -> None:
    """Write a single JSON event to the broker destination."""
    safe_ts = payload["timestamp"].replace(":", "-").replace(".", "-")
    filename = f"{payload['node_id']}_{safe_ts}_{uuid.uuid4().hex[:8]}.json"
    filepath = os.path.join(destination, filename)
    with open(filepath, "w") as fh:
        json.dump(payload, fh)


def read_from_broker(source: str) -> list[str]:
    """Return sorted paths of all unprocessed JSON events."""
    return sorted(
        os.path.join(source, f)
        for f in os.listdir(source)
        if f.endswith(".json")
    )


# ═══════════════════════════════════════════════════════════════════
# SIGNAL MODEL
# ═══════════════════════════════════════════════════════════════════

def generate_reading(elapsed: float, drift_delta: float) -> float:
    """Compute one sensor reading from the additive signal model."""
    trend       = TREND_RATE * elapsed
    seasonality = SEASON_AMP * math.sin(2 * math.pi * elapsed / SEASON_PERIOD)
    noise       = random.gauss(0, NOISE_SIGMA)
    return BASE_VALUE + trend + seasonality + noise + drift_delta


def calculate_drift(
    node_id: int,
    scenario: str,
    elapsed: float,
    drift_type: str,
    applied_shifts: set,
) -> float:
    """Calculate scenario-specific drift shifts."""
    if elapsed <= 60:
        return 0.0

    time_since_drift = elapsed - 60

    if drift_type == "exponential":
        magnitude = 0.5 * math.exp(0.1 * time_since_drift)
    else:
        magnitude = 5.0

    drift_delta = 0.0
    if scenario == "1":
        # Global: ALL nodes experience the exact same drift
        drift_delta = magnitude
        key = (node_id, "scenario_1")
        if key not in applied_shifts:
            applied_shifts.add(key)
            print(f"[Node {node_id}] Scenario 1 ({drift_type}) drift started", flush=True)

    elif scenario == "2":
        # Local: Node 1 positive, Node 2 negative inverse, 3 and 4 clean
        if node_id == 1:
            drift_delta = magnitude
            key = (node_id, "scenario_2_pos")
            if key not in applied_shifts:
                applied_shifts.add(key)
                print(f"[Node {node_id}] Scenario 2 ({drift_type}) positive drift started", flush=True)
        elif node_id == 2:
            drift_delta = -magnitude
            key = (node_id, "scenario_2_neg")
            if key not in applied_shifts:
                applied_shifts.add(key)
                print(f"[Node {node_id}] Scenario 2 ({drift_type}) negative drift started", flush=True)

    return drift_delta


# ═══════════════════════════════════════════════════════════════════
# EDGE NODE WORKER
# ═══════════════════════════════════════════════════════════════════

def run_node(node_id: int, scenario: str, destination: str, detector_name: str, drift_type: str) -> None:
    """Simulate a single IoT edge node at ~10 Hz."""
    if detector_name == "adwin":
        detector = ADWIN(delta=0.05)
    elif detector_name == "ph":
        detector = PageHinkley(min_instances=30, delta=0.005, threshold=50, alpha=1 - 0.0001)
    elif detector_name == "kswin":
        detector = KSWIN(alpha=0.005, window_size=100, stat_size=30)
    else:
        raise ValueError(f"Unknown detector {detector_name}")

    drift_delta: float = 0.0         

    start_time     = time.time()
    last_heartbeat = start_time
    applied_shifts: set = set()

    print(
        f"[Node {node_id}] ▶  Started | scenario='{scenario}' | "
        f"detector={detector_name} | drift_type={drift_type}",
        flush=True,
    )

    while True:
        now     = time.time()
        elapsed = now - start_time

        drift_delta = calculate_drift(
            node_id, scenario, elapsed, drift_type, applied_shifts
        )

        value = generate_reading(elapsed, drift_delta)
        detector.update(value)

        # Some detectors don't have .estimation, fallback to raw value
        drift_score = getattr(detector, "estimation", value)

        if detector.drift_detected:
            payload = {
                "timestamp":   datetime.now(timezone.utc).isoformat(),
                "node_id":     f"node_{node_id}",
                "status":      "anomaly",
                "drift_score": drift_score,
                "raw_value":   round(value, 4),
                "drift_delta": round(drift_delta, 4),
                "elapsed_s":   round(elapsed, 2),
                "scenario":    scenario,
                "detector":    detector_name,
                "drift_type":  drift_type,
            }
            publish_event(payload, destination)
            print(
                f"[Node {node_id}] ⚠  ANOMALY at t={elapsed:.1f}s | "
                f"score={drift_score:.4f} | raw={value:.4f}",
                flush=True,
            )

        if now - last_heartbeat >= 10.0:
            payload = {
                "timestamp":   datetime.now(timezone.utc).isoformat(),
                "node_id":     f"node_{node_id}",
                "status":      "normal",
                "drift_score": drift_score,
                "raw_value":   round(value, 4),
                "drift_delta": round(drift_delta, 4),
                "elapsed_s":   round(elapsed, 2),
                "scenario":    scenario,
                "detector":    detector_name,
                "drift_type":  drift_type,
            }
            publish_event(payload, destination)
            print(
                f"[Node {node_id}] ♡  Heartbeat at t={elapsed:.1f}s | "
                f"score={drift_score:.4f} | raw={value:.4f}",
                flush=True,
            )
            last_heartbeat = now

        time.sleep(0.1)  # ~10 Hz


# ═══════════════════════════════════════════════════════════════════
# ENTRY POINT
# ═══════════════════════════════════════════════════════════════════

def main() -> None:
    parser = argparse.ArgumentParser(
        description="IoT Edge Node Drift Simulator — Experimental Automation"
    )
    parser.add_argument(
        "--scenario",
        choices=["1", "2"],
        required=True,
        help="Drift scenario to simulate (1: Global, 2: Local).",
    )
    parser.add_argument(
        "--detector",
        choices=["adwin", "ph", "kswin"],
        required=True,
        help="Drift detection algorithm.",
    )
    parser.add_argument(
        "--drift_type",
        choices=["linear", "exponential"],
        required=True,
        help="Mathematical shape of the injected drift.",
    )
    parser.add_argument(
        "--destination",
        default="./stream_data",
        help="Local broker directory (default: ./stream_data).",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=90,
        help="Simulation duration in seconds (default: 90).",
    )
    args = parser.parse_args()

    os.makedirs(args.destination, exist_ok=True)

    print(
        f"\n🚀 Simulation starting\n"
        f"   Scenario    : {args.scenario}\n"
        f"   Detector    : {args.detector}\n"
        f"   Drift Type  : {args.drift_type}\n"
        f"   Duration    : {args.duration}s\n"
        f"   Broker path : {args.destination}\n",
        flush=True,
    )

    processes = []
    
    def signal_handler(sig, frame):
        print("\n🛑 SIGTERM received — terminating all node processes...", flush=True)
        for p in processes:
            p.terminate()
        for p in processes:
            p.join()
        print("✅  All nodes stopped.\n", flush=True)
        sys.exit(0)
        
    signal.signal(signal.SIGTERM, signal_handler)
    signal.signal(signal.SIGINT, signal_handler)

    for node_id in [1, 2, 3, 4]:
        p = multiprocessing.Process(
            target=run_node,
            args=(node_id, args.scenario, args.destination, args.detector, args.drift_type),
            daemon=True,
            name=f"EdgeNode-{node_id}",
        )
        p.start()
        processes.append(p)

    try:
        time.sleep(args.duration)
    except KeyboardInterrupt:
        print("\n⛔  Interrupted by user.", flush=True)
    finally:
        print("\n⏹   Simulation complete — terminating all node processes...", flush=True)
        for p in processes:
            p.terminate()
        for p in processes:
            p.join()
        print("✅  All nodes stopped.\n", flush=True)


if __name__ == "__main__":
    main()
