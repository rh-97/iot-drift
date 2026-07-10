# Context & Role
Act as an Expert Senior Data Engineer. I am an MSc student in Big Data Analytics building a Minimum Viable Demo (MVD) for an edge-to-cloud anomaly detection pipeline overnight. We have a progress presentation in a few hours. I have created an empty project root directory and opened this workspace inside it.

# Strict Constraints (CRITICAL)
1. **The MVD Phase (Current):** We are simulating a message broker using a local file directory (`./stream_data/`) and running PySpark locally. 
2. **The Future Phase (Modular Design):** If time permits tonight, we will upgrade this architecture to use **Kafka, Docker, and Grafana**. Therefore, you MUST structure your code modularly. Isolate the "publish to broker" and "read from broker" logic into separate, easily replaceable functions. Do not hardcode file paths deep inside the simulation or analytics logic.
3. **Execution Protocol & Version Control:** You will execute this project strictly Phase by Phase. 
   - At the start of Phase 1, run `git init`.
   - At the end of EVERY phase, you MUST run `git add .` and `git commit -m "Completed Phase X"`.
   - You MUST stop computing, present the results, and explicitly ask for my permission before beginning the next phase.

---

### PHASE 1: Environment & Workspace Setup
**Your Task:**
1. Initialize a local git repository (`git init`).
2. Open the terminal and create a Conda environment named `stream_mvd` using Python 3.10 (`conda create -n stream_mvd python=3.10 -y`).
3. Install the required packages within this environment: `pyspark pandas matplotlib seaborn river`.
4. Create an empty directory named `stream_data/` in the project root to act as our local message broker.
**Action:** Commit the initial setup (`git add .`, `git commit -m "Phase 1: Init"`). Confirm the environment is built, the packages are installed, and the directory exists. Stop and ask for permission to proceed to Phase 2.

### PHASE 2: The Edge Simulators (`edge_runners.py`)
**Your Task:**
Write and execute a Python script using `multiprocessing` to run 4 independent edge node simulators concurrently. 
**Logic Requirements:**
1. **Modularity:** Create a dedicated function `publish_event(payload, destination)` that writes a JSON file to `./stream_data/`. 
2. **Dual-Frequency Publish Strategy:** Data is generated at ~10Hz using a random normal distribution (baseline `mu=20.0`) and fed into `river.drift.ADWIN()`.
   - *Normal Status:* Every 10 seconds, publish a heartbeat JSON containing `timestamp`, `node_id`, `status: "normal"`, and the ADWIN `drift_score` (estimation).
   - *Anomaly Status:* If `adwin.drift_detected` triggers, IMMEDIATELY publish a high-priority JSON with `status: "anomaly"`.
3. **The Scenarios (Argparse):** Import `argparse` to accept a `--scenario` flag (values: '1', '2a', '2b', '2c') to trigger specific drift injections based on elapsed time:
   - **'1' (Global):** >60s: All nodes shift `mu += 5.0`.
   - **'2a' (Local Diff):** >60s: Node 1 `mu += 5.0`. >65s: Node 2 `mu -= 5.0`. >70s: Node 3 `mu += 8.0`. >75s: Node 4 `mu -= 8.0`.
   - **'2b' (Local Same):** >60s: Node 1 & 2 `mu += 5.0`. Nodes 3 & 4 remain normal.
   - **'2c' (Local Diff 2):** >60s: Node 1 `mu += 5.0`. >75s: Node 2 `mu -= 5.0`. Nodes 3 & 4 remain normal.
**Action:** Run the script using `python edge_runners.py --scenario 1` for 90 seconds to populate `stream_data/`. Commit the code (`git commit -m "Phase 2: Edge Simulators"`). Stop and ask for permission to proceed to Phase 3.

### PHASE 3: The PySpark Analytics Engine (`spark_correlation.py`)
**Your Task:**
Write and execute a PySpark Structured Streaming script.
**Logic Requirements:**
1. **Modularity:** Isolate the ingestion configuration so we can easily swap `.json()` for `.format("kafka")` later.
2. **Crucial:** You MUST include `.option("cleanSource", "delete")` on the readStream to prevent disk freezing.
3. Apply a 30-second tumbling window based on the event timestamp.
4. Group by the time window and pivot the data by `node_id` to extract the `drift_score` for each node. 
5. **The Math:** Use PySpark's built-in SQL functions (`import pyspark.sql.functions as F`). Compute the cross-sectional standard deviation across all nodes in the window using `F.stddev()`, AND compute the pairwise Pearson correlation between nodes using `F.corr()`. Do not write raw mathematical formulas from scratch.
6. Use `writeStream` to output the aggregated windowed results to a local CSV file (`./results/`).
**Action:** Let Spark process the generated data from Phase 2, then stop the stream. Commit the code (`git commit -m "Phase 3: PySpark Engine"`). Stop and ask for permission to proceed to Phase 4.

### PHASE 4: The Presentation Visuals (`visualize.py`)
**Your Task:**
Write a standard Python script to read the PySpark CSV output and generate static images for my presentation slides.
**Logic Requirements:**
1. **The Heatmap:** Use `seaborn` to generate a correlation heatmap of the nodes during the anomaly window. Save as `heatmap.png`.
2. **The Time-Series:** Use `matplotlib` to plot the `drift_score` of all 4 nodes over time to show exactly when the drifts occurred. Save as `timeseries.png`.
**Action:** Generate the PNG files, commit the final code (`git commit -m "Phase 4: Visuals"`), and declare the MVD complete.

---
**Agent, acknowledge these instructions. Do not write any code yet. Simply confirm you understand the constraints, the modularity requirement, the Git protocol, and ask for my permission to begin Phase 1.**