"""
edge_runners.py
───────────────
Edge-to-Cloud Anomaly Detection Pipeline — MVD Phase 2b
--------------------------------------------------------
Simulates 4 concurrent IoT edge nodes using multiprocessing.

Signal model (additive):
    value = BASE + trend(t) + seasonality(t) + noise + drift_delta

    BASE        = 20.0                              (fixed baseline)
    trend       = TREND_RATE * elapsed              (sensor wear / cal drift)
    seasonality = SEASON_AMP * sin(2π t / T)        (periodic pattern)
    noise       = Gauss(0, NOISE_SIGMA)             (stochastic noise)
    drift_delta = 0 initially; modified by scenario triggers

This produces a vibrating, tilted sine wave rather than a flat normal
distribution, making ADWIN's ability to separate signal from noise far
more convincing.

Publish strategy:
  • Heartbeat (normal)  — every 10 seconds
  • Alert    (anomaly)  — immediately when ADWIN signals drift

Modularity note:
  All broker I/O is isolated in `publish_event()` and `read_from_broker()`.
  To migrate to Kafka, change only those two functions.
"""

import argparse
import json
import math
import multiprocessing
import os
import random
import time
import uuid
from datetime import datetime, timezone

from river.drift import ADWIN


# ═══════════════════════════════════════════════════════════════════
# TUNABLE PARAMETERS
# ═══════════════════════════════════════════════════════════════════

# ADWIN sensitivity: lower delta = more sensitive (detects smaller shifts faster)
# Increase to reduce false positives on noisy signals; decrease to catch subtle drift.
ADWIN_DELTA = 0.05

# Additive signal model components
BASE_VALUE    = 20.0   # sensor baseline
TREND_RATE    = 0.01   # units / second  (simulates slow sensor wear)
SEASON_AMP    = 2.0    # amplitude of sinusoidal seasonality (units)
SEASON_PERIOD = 20.0   # period of seasonal cycle (seconds)
NOISE_SIGMA   = 3.0    # std-dev of Gaussian noise (wider = harder for ADWIN)


# ═══════════════════════════════════════════════════════════════════
# BROKER INTERFACE  (modular — swap for Kafka later)
# ═══════════════════════════════════════════════════════════════════

def publish_event(payload: dict, destination: str) -> None:
    """Write a single JSON event to the broker destination.

    This is the *sole* publish interface for the pipeline.
    To migrate to Kafka, replace the body with:
        producer.send(topic, value=payload)

    Args:
        payload:     The event dictionary to serialize as JSON.
        destination: The directory acting as the local message broker.
    """
    safe_ts = payload["timestamp"].replace(":", "-").replace(".", "-")
    filename = f"{payload['node_id']}_{safe_ts}_{uuid.uuid4().hex[:8]}.json"
    filepath = os.path.join(destination, filename)
    with open(filepath, "w") as fh:
        json.dump(payload, fh)


def read_from_broker(source: str) -> list[str]:
    """Return sorted paths of all unprocessed JSON events in the broker directory.

    To migrate to Kafka, replace with consumer.poll(...).

    Args:
        source: The directory acting as the local message broker.

    Returns:
        Sorted list of absolute JSON file paths.
    """
    return sorted(
        os.path.join(source, f)
        for f in os.listdir(source)
        if f.endswith(".json")
    )


# ═══════════════════════════════════════════════════════════════════
# SIGNAL MODEL
# ═══════════════════════════════════════════════════════════════════

def generate_reading(elapsed: float, drift_delta: float) -> float:
    """Compute one sensor reading from the additive signal model.

    reading = BASE + trend + seasonality + noise + drift_delta

    Args:
        elapsed:     Seconds since the simulation started for this node.
        drift_delta: Accumulated drift shift applied by the active scenario.

    Returns:
        Scalar sensor reading.
    """
    trend       = TREND_RATE * elapsed
    seasonality = SEASON_AMP * math.sin(2 * math.pi * elapsed / SEASON_PERIOD)
    noise       = random.gauss(0, NOISE_SIGMA)
    return BASE_VALUE + trend + seasonality + noise + drift_delta


# ═══════════════════════════════════════════════════════════════════
# SCENARIO LOGIC
# ═══════════════════════════════════════════════════════════════════

def _apply_scenario_shift(
    node_id: int,
    scenario: str,
    elapsed: float,
    drift_delta: float,
    applied_shifts: set,
) -> float:
    """Accumulate scenario-specific drift shifts onto drift_delta.

    Each shift fires exactly once per trigger threshold, keyed by
    (node_id, label) in applied_shifts.

    Args:
        node_id:        Current node identifier (1–4).
        scenario:       Drift scenario string ('1', '2a', '2b', '2c').
        elapsed:        Seconds elapsed since the simulation started.
        drift_delta:    Current accumulated drift offset.
        applied_shifts: Mutable set tracking which shifts have fired.

    Returns:
        Updated drift_delta (possibly unchanged).
    """
    if scenario == "1":
        # Global: ALL nodes add +5.0 after 60 s
        key = (node_id, "global_60s")
        if elapsed > 60 and key not in applied_shifts:
            drift_delta += 5.0
            applied_shifts.add(key)
            print(
                f"[Node {node_id}] Scenario 1 — drift_delta → {drift_delta:+.1f}",
                flush=True,
            )

    elif scenario == "2a":
        # Staggered local shifts, different magnitude and direction per node
        triggers = {1: (60, +5.0), 2: (65, -5.0), 3: (70, +8.0), 4: (75, -8.0)}
        if node_id in triggers:
            t_trigger, delta = triggers[node_id]
            key = (node_id, f"2a_{t_trigger}s")
            if elapsed > t_trigger and key not in applied_shifts:
                drift_delta += delta
                applied_shifts.add(key)
                print(
                    f"[Node {node_id}] Scenario 2a — drift_delta → {drift_delta:+.1f}",
                    flush=True,
                )

    elif scenario == "2b":
        # Local (same direction): nodes 1 & 2 only, nodes 3 & 4 stay clean
        if node_id in (1, 2):
            key = (node_id, "2b_60s")
            if elapsed > 60 and key not in applied_shifts:
                drift_delta += 5.0
                applied_shifts.add(key)
                print(
                    f"[Node {node_id}] Scenario 2b — drift_delta → {drift_delta:+.1f}",
                    flush=True,
                )

    elif scenario == "2c":
        # Node 1 shifts up at 60 s; Node 2 shifts down at 75 s
        if node_id == 1:
            key = (node_id, "2c_60s")
            if elapsed > 60 and key not in applied_shifts:
                drift_delta += 5.0
                applied_shifts.add(key)
                print(
                    f"[Node {node_id}] Scenario 2c — drift_delta → {drift_delta:+.1f}",
                    flush=True,
                )
        elif node_id == 2:
            key = (node_id, "2c_75s")
            if elapsed > 75 and key not in applied_shifts:
                drift_delta -= 5.0
                applied_shifts.add(key)
                print(
                    f"[Node {node_id}] Scenario 2c — drift_delta → {drift_delta:+.1f}",
                    flush=True,
                )

    return drift_delta


# ═══════════════════════════════════════════════════════════════════
# EDGE NODE WORKER
# ═══════════════════════════════════════════════════════════════════

def run_node(node_id: int, scenario: str, destination: str) -> None:
    """Simulate a single IoT edge node at ~10 Hz.

    Each tick generates a complex sensor reading via generate_reading(),
    feeds it into ADWIN(delta=ADWIN_DELTA), and publishes:

      • Every 10 s  → heartbeat JSON (status: "normal")
      • On drift    → immediate JSON (status: "anomaly")

    Args:
        node_id:     Integer ID for this node (1–4).
        scenario:    Drift scenario to simulate.
        destination: Local broker directory path.
    """
    adwin = ADWIN(delta=ADWIN_DELTA)
    drift_delta: float = 0.0         # accumulated scenario-driven offset

    start_time     = time.time()
    last_heartbeat = start_time
    applied_shifts: set = set()

    print(
        f"[Node {node_id}] ▶  Started | scenario='{scenario}' | "
        f"ADWIN delta={ADWIN_DELTA}",
        flush=True,
    )

    while True:
        now     = time.time()
        elapsed = now - start_time

        # 1. Update drift_delta from scenario triggers
        drift_delta = _apply_scenario_shift(
            node_id, scenario, elapsed, drift_delta, applied_shifts
        )

        # 2. Generate complex additive signal reading
        value = generate_reading(elapsed, drift_delta)
        adwin.update(value)

        # 3. Anomaly path — immediate publish on drift detection
        if adwin.drift_detected:
            payload = {
                "timestamp":   datetime.now(timezone.utc).isoformat(),
                "node_id":     f"node_{node_id}",
                "status":      "anomaly",
                "drift_score": adwin.estimation,
                "raw_value":   round(value, 4),
                "drift_delta": round(drift_delta, 4),
                "elapsed_s":   round(elapsed, 2),
                "scenario":    scenario,
            }
            publish_event(payload, destination)
            print(
                f"[Node {node_id}] ⚠  ANOMALY at t={elapsed:.1f}s | "
                f"ADWIN={adwin.estimation:.4f} | raw={value:.4f}",
                flush=True,
            )

        # 4. Heartbeat path — publish every 10 s
        if now - last_heartbeat >= 10.0:
            payload = {
                "timestamp":   datetime.now(timezone.utc).isoformat(),
                "node_id":     f"node_{node_id}",
                "status":      "normal",
                "drift_score": adwin.estimation,
                "raw_value":   round(value, 4),
                "drift_delta": round(drift_delta, 4),
                "elapsed_s":   round(elapsed, 2),
                "scenario":    scenario,
            }
            publish_event(payload, destination)
            print(
                f"[Node {node_id}] ♡  Heartbeat at t={elapsed:.1f}s | "
                f"ADWIN={adwin.estimation:.4f} | raw={value:.4f}",
                flush=True,
            )
            last_heartbeat = now

        time.sleep(0.1)  # ~10 Hz


# ═══════════════════════════════════════════════════════════════════
# ENTRY POINT
# ═══════════════════════════════════════════════════════════════════

def main() -> None:
    parser = argparse.ArgumentParser(
        description="IoT Edge Node Drift Simulator — Complex Signal Model",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Signal model (per reading):
  value = BASE(20) + TREND(0.01*t) + SEASON(2*sin(2πt/20)) + NOISE(σ=1.5) + drift_delta

Scenarios:
  1   Global drift: all 4 nodes add +5.0 after 60 s
  2a  Local (diff): staggered shifts on each node from 60–75 s
  2b  Local (same): nodes 1 & 2 add +5.0 after 60 s
  2c  Local (diff2): node 1 +5 at 60 s, node 2 -5 at 75 s
        """,
    )
    parser.add_argument(
        "--scenario",
        choices=["1", "2a", "2b", "2c"],
        required=True,
        help="Drift scenario to simulate.",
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
        f"   Duration    : {args.duration}s\n"
        f"   Broker path : {args.destination}\n"
        f"   Nodes       : 4\n"
        f"   Signal      : BASE={BASE_VALUE} + TREND({TREND_RATE}/s) + "
        f"SEASON(A={SEASON_AMP},T={SEASON_PERIOD}s) + NOISE(σ={NOISE_SIGMA})\n"
        f"   ADWIN delta : {ADWIN_DELTA}\n",
        flush=True,
    )

    processes = []
    for node_id in [1, 2, 3, 4]:
        p = multiprocessing.Process(
            target=run_node,
            args=(node_id, args.scenario, args.destination),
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
