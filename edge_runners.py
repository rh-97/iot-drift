"""
edge_runners.py
───────────────
Edge-to-Cloud Anomaly Detection Pipeline — MVD Phase 2
-------------------------------------------------------
Simulates 4 concurrent IoT edge nodes using multiprocessing.
Each node generates sensor readings at ~10 Hz and feeds them
into an ADWIN drift detector.

Publish strategy:
  • Heartbeat (normal)  — every 10 seconds
  • Alert    (anomaly)  — immediately when ADWIN signals drift

Modularity note:
  All broker I/O is isolated in `publish_event()` and `read_from_broker()`.
  To migrate to Kafka, only those two functions need to change.
"""

import argparse
import json
import multiprocessing
import os
import random
import time
import uuid
from datetime import datetime, timezone

from river.drift import ADWIN


# ═══════════════════════════════════════════════════════════════════
# BROKER INTERFACE  (modular — swap for Kafka producer later)
# ═══════════════════════════════════════════════════════════════════

def publish_event(payload: dict, destination: str) -> None:
    """Write a single JSON event to the broker destination.

    This is the *sole* publish interface for the pipeline.
    To migrate to Kafka, replace the file-write logic with:
        producer.send(topic, value=payload)

    Args:
        payload:     The event dictionary to serialize as JSON.
        destination: The directory acting as the local message broker.
    """
    # Build a collision-safe filename: <node>_<iso_ts>_<uuid>.json
    safe_ts = payload["timestamp"].replace(":", "-").replace(".", "-")
    filename = f"{payload['node_id']}_{safe_ts}_{uuid.uuid4().hex[:8]}.json"
    filepath = os.path.join(destination, filename)
    with open(filepath, "w") as fh:
        json.dump(payload, fh)


def read_from_broker(source: str) -> list[str]:
    """Return a list of all JSON file paths currently in the broker directory.

    This is the *sole* consume interface for the pipeline.
    To migrate to Kafka, replace the directory scan with:
        consumer.poll(...)

    Args:
        source: The directory acting as the local message broker.

    Returns:
        Sorted list of absolute paths to unprocessed JSON event files.
    """
    return sorted(
        os.path.join(source, f)
        for f in os.listdir(source)
        if f.endswith(".json")
    )


# ═══════════════════════════════════════════════════════════════════
# SCENARIO LOGIC
# ═══════════════════════════════════════════════════════════════════

def _apply_scenario_shift(
    node_id: int,
    scenario: str,
    elapsed: float,
    mu: float,
    applied_shifts: set,
) -> float:
    """Apply scenario-specific mu shifts exactly once per trigger threshold.

    Each shift is keyed by (node_id, label) so it fires only once even
    though this function is called in a tight loop.

    Args:
        node_id:        Current node identifier (1–4).
        scenario:       Drift scenario string ('1', '2a', '2b', '2c').
        elapsed:        Seconds elapsed since the simulation started.
        mu:             Current baseline mean for this node.
        applied_shifts: Mutable set tracking which shifts have fired.

    Returns:
        Updated mu value (possibly unchanged).
    """
    if scenario == "1":
        # Global: ALL nodes shift mu += 5.0 after 60 s
        key = (node_id, "global_60s")
        if elapsed > 60 and key not in applied_shifts:
            mu += 5.0
            applied_shifts.add(key)
            print(f"[Node {node_id}] Scenario 1 — mu shifted to {mu:.1f}", flush=True)

    elif scenario == "2a":
        # Local (different directions), staggered by 5 s each
        triggers = {1: (60, +5.0), 2: (65, -5.0), 3: (70, +8.0), 4: (75, -8.0)}
        if node_id in triggers:
            t_trigger, delta = triggers[node_id]
            key = (node_id, f"2a_{t_trigger}s")
            if elapsed > t_trigger and key not in applied_shifts:
                mu += delta
                applied_shifts.add(key)
                print(
                    f"[Node {node_id}] Scenario 2a — mu shifted by {delta:+.1f} → {mu:.1f}",
                    flush=True,
                )

    elif scenario == "2b":
        # Local (same direction): nodes 1 & 2 only
        if node_id in (1, 2):
            key = (node_id, "2b_60s")
            if elapsed > 60 and key not in applied_shifts:
                mu += 5.0
                applied_shifts.add(key)
                print(f"[Node {node_id}] Scenario 2b — mu shifted to {mu:.1f}", flush=True)

    elif scenario == "2c":
        # Node 1 shifts up at 60 s; Node 2 shifts down at 75 s
        if node_id == 1:
            key = (node_id, "2c_60s")
            if elapsed > 60 and key not in applied_shifts:
                mu += 5.0
                applied_shifts.add(key)
                print(f"[Node {node_id}] Scenario 2c — mu shifted to {mu:.1f}", flush=True)
        elif node_id == 2:
            key = (node_id, "2c_75s")
            if elapsed > 75 and key not in applied_shifts:
                mu -= 5.0
                applied_shifts.add(key)
                print(f"[Node {node_id}] Scenario 2c — mu shifted to {mu:.1f}", flush=True)

    return mu


# ═══════════════════════════════════════════════════════════════════
# EDGE NODE WORKER
# ═══════════════════════════════════════════════════════════════════

def run_node(node_id: int, scenario: str, destination: str) -> None:
    """Simulate a single IoT edge node.

    Generates sensor readings at ~10 Hz, feeds them into ADWIN,
    and publishes events according to the dual-frequency strategy:

    • Every 10 s  → heartbeat JSON  (status: "normal")
    • On drift    → immediate JSON  (status: "anomaly")

    Args:
        node_id:     Integer ID for this node (1–4).
        scenario:    Drift scenario to apply.
        destination: Broker directory path.
    """
    mu = 20.0        # baseline mean
    sigma = 1.0      # standard deviation (fixed)
    adwin = ADWIN()

    start_time = time.time()
    last_heartbeat = start_time
    applied_shifts: set = set()

    print(f"[Node {node_id}] ▶  Started | scenario='{scenario}'", flush=True)

    while True:
        now = time.time()
        elapsed = now - start_time

        # 1. Possibly update mu based on the active scenario
        mu = _apply_scenario_shift(node_id, scenario, elapsed, mu, applied_shifts)

        # 2. Generate a sensor reading and feed it to ADWIN
        value = random.gauss(mu, sigma)
        adwin.update(value)

        # 3. Anomaly path — publish immediately if drift detected
        if adwin.drift_detected:
            payload = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "node_id": f"node_{node_id}",
                "status": "anomaly",
                "drift_score": adwin.estimation,
                "elapsed_s": round(elapsed, 2),
                "scenario": scenario,
            }
            publish_event(payload, destination)
            print(
                f"[Node {node_id}] ⚠  ANOMALY at t={elapsed:.1f}s | "
                f"drift_score={adwin.estimation:.4f}",
                flush=True,
            )

        # 4. Heartbeat path — publish every 10 s
        if now - last_heartbeat >= 10.0:
            payload = {
                "timestamp": datetime.now(timezone.utc).isoformat(),
                "node_id": f"node_{node_id}",
                "status": "normal",
                "drift_score": adwin.estimation,
                "elapsed_s": round(elapsed, 2),
                "scenario": scenario,
            }
            publish_event(payload, destination)
            print(
                f"[Node {node_id}] ♡  Heartbeat at t={elapsed:.1f}s | "
                f"drift_score={adwin.estimation:.4f}",
                flush=True,
            )
            last_heartbeat = now

        time.sleep(0.1)  # ~10 Hz


# ═══════════════════════════════════════════════════════════════════
# ENTRY POINT
# ═══════════════════════════════════════════════════════════════════

def main() -> None:
    parser = argparse.ArgumentParser(
        description="IoT Edge Node Drift Simulator — MVD Phase 2",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
Scenarios:
  1   Global drift: all 4 nodes shift mu += 5.0 after 60 s
  2a  Local (diff): staggered shifts on each node from 60–75 s
  2b  Local (same): nodes 1 & 2 shift mu += 5.0 after 60 s
  2c  Local (diff2): node 1 shifts up at 60 s, node 2 shifts down at 75 s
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
        f"   Nodes       : 4\n",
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
