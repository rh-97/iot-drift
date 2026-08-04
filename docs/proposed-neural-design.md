# Proposed neural drift design

The proposed mode keeps the reliable baseline transport and replaces its model path.
Set `EDGE_MODEL=vae` and `CENTRAL_MODEL=attention`; the default `adwin` and `rules`
values continue to run the baseline unchanged.

## Edge model

Each node owns a small multivariate variational autoencoder implemented with NumPy.
Its default input is the latest 16 samples of temperature, vibration and humidity.
The encoder maps the flattened window through 12 hidden units to a six-dimensional
latent mean and log variance. The decoder reconstructs the window. Training minimizes
mean-squared reconstruction loss plus a small KL-divergence term.

The first 128 complete windows are presumed normal and used for training and quantile
calibration. A feature is reported as drifted only after three consecutive threshold
exceedances. After warm-up, optional updates occur every ten confidently normal
windows. Updates pause as soon as any feature exceeds its threshold, preventing
obvious drift from immediately becoming the new normal.

Every sample still produces one `drift.edge.v2` Kafka message. Neural messages use the
strict `3.0.0` contract and add total/per-feature reconstruction error, the deterministic
latent mean, thresholds, training state and model metadata. Models and normalization
state are checkpointed by experiment and node in the `iot-edge-models` volume.

## Central model

Spark continues to consume edge batches directly; it does not restore the old telemetry
join. In attention mode, the latest ready latent context for every node becomes a token.
Scaled dot-product attention compares nodes, and the attended network centroid is
compared with a temporal reference learned during the first three central windows.
The global score combines temporal centroid displacement, cross-node disagreement and
edge reconstruction error. Two consecutive threshold exceedances are required.

The first prototype trains the edge VAE online but only calibrates and slowly adapts the
central temporal reference. Attention projection weight training is deferred because
unsupervised continuous updates need a replay or shadow-model policy to avoid absorbing
drift. Central model metadata contains the global score, threshold, training state and
per-node attention weights.
The temporal reference is stored beside the Spark checkpoints so a normal container
restart does not force central warm-up to begin again.

## Run and evaluate

Baseline:

```bash
EDGE_MODEL=adwin CENTRAL_MODEL=rules docker compose up --detach --build
```

Proposed mode, with a fresh experiment ID so an older checkpoint is not reused:

```bash
EXPERIMENT_ID=neural-001 EDGE_MODEL=vae CENTRAL_MODEL=attention \
  docker compose up --detach --build
```

Inspect the run with `docker compose logs --follow edge-1 central-processor`,
`docker stats --no-stream`, and `docker compose ps`.

Use 8 GB Docker memory on the 16 GB M3 Pro initially. The 4 GB M1 allocation is suitable
for unit tests and reduced smoke runs, but a full four-node neural experiment may need
more memory. Increase resources only when measurements show container memory pressure.

Compare modes with identical seeds. Record precision, recall, false alarms, detection
delay, throughput, freshness, payload size, CPU and memory. Mean shifts are sanity
checks; correlation drift, variance drift and coordinated multi-node changes are the
main cases where the neural design is expected to add value. Ground truth remains
evaluation-only and is never consumed by either model.

The controlled protocol, label rules, matrices, runner commands and reporting rules are
defined in [experimental-methodology.md](experimental-methodology.md).
