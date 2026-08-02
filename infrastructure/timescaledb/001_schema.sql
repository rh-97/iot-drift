CREATE EXTENSION IF NOT EXISTS timescaledb;

CREATE TABLE IF NOT EXISTS telemetry (
    event_time TIMESTAMPTZ NOT NULL,
    event_id UUID NOT NULL,
    experiment_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    sequence BIGINT NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    vibration_rms DOUBLE PRECISION NOT NULL,
    humidity_pct DOUBLE PRECISION NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_time, event_id)
);
SELECT create_hypertable('telemetry', 'event_time', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS telemetry_experiment_node_time_idx
    ON telemetry (experiment_id, node_id, event_time DESC);

CREATE TABLE IF NOT EXISTS edge_detections (
    event_time TIMESTAMPTZ NOT NULL,
    event_id UUID NOT NULL,
    experiment_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    source_event_id UUID NOT NULL,
    sequence BIGINT NOT NULL,
    feature TEXT NOT NULL,
    observed_value DOUBLE PRECISION NOT NULL,
    detector JSONB NOT NULL,
    drift_detected BOOLEAN NOT NULL,
    score DOUBLE PRECISION,
    baseline_estimate DOUBLE PRECISION,
    detection_delay_ms DOUBLE PRECISION,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_time, event_id)
);
SELECT create_hypertable('edge_detections', 'event_time', if_not_exists => TRUE);
CREATE INDEX IF NOT EXISTS edge_detection_lookup_idx
    ON edge_detections (experiment_id, node_id, feature, event_time DESC);
CREATE INDEX IF NOT EXISTS edge_detection_alert_idx
    ON edge_detections (experiment_id, event_time DESC) WHERE drift_detected;

CREATE TABLE IF NOT EXISTS central_detections (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    experiment_id TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    classification TEXT NOT NULL,
    confidence DOUBLE PRECISION NOT NULL,
    expected_nodes INTEGER NOT NULL,
    observed_nodes INTEGER NOT NULL,
    input_event_count INTEGER NOT NULL,
    affected_nodes TEXT[] NOT NULL,
    affected_features TEXT[] NOT NULL,
    model JSONB NOT NULL,
    feature_metrics JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS central_detection_time_idx
    ON central_detections (experiment_id, window_end DESC);

CREATE TABLE IF NOT EXISTS experiment_ground_truth (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    experiment_id TEXT NOT NULL,
    scope TEXT NOT NULL,
    shape TEXT NOT NULL,
    affected_nodes TEXT[] NOT NULL,
    affected_features TEXT[] NOT NULL,
    direction TEXT NOT NULL,
    magnitude JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS dead_letters (
    event_id UUID PRIMARY KEY,
    event_time TIMESTAMPTZ NOT NULL,
    original_topic TEXT NOT NULL,
    original_partition INTEGER,
    original_offset BIGINT,
    failure_stage TEXT NOT NULL,
    error_type TEXT NOT NULL,
    error_message TEXT NOT NULL,
    original_payload JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE OR REPLACE VIEW telemetry_10s AS
SELECT
    time_bucket(INTERVAL '10 seconds', event_time) AS bucket,
    experiment_id,
    node_id,
    AVG(temperature_c) AS temperature_c,
    AVG(vibration_rms) AS vibration_rms,
    AVG(humidity_pct) AS humidity_pct,
    COUNT(*) AS sample_count
FROM telemetry
GROUP BY bucket, experiment_id, node_id;

CREATE OR REPLACE VIEW telemetry_1s AS
SELECT
    time_bucket(INTERVAL '1 second', event_time) AS bucket,
    experiment_id,
    node_id,
    AVG(temperature_c) AS temperature_c,
    AVG(vibration_rms) AS vibration_rms,
    AVG(humidity_pct) AS humidity_pct,
    COUNT(*) AS sample_count
FROM telemetry
GROUP BY bucket, experiment_id, node_id;

CREATE OR REPLACE VIEW latest_pipeline_status AS
SELECT
    (SELECT MAX(event_time) FROM telemetry) AS latest_telemetry,
    (SELECT MAX(event_time) FROM edge_detections) AS latest_edge_detection,
    (SELECT MAX(window_end) FROM central_detections) AS latest_central_detection,
    (SELECT COUNT(*) FROM dead_letters) AS dead_letter_count;

SELECT add_retention_policy('telemetry', INTERVAL '30 days', if_not_exists => TRUE);
SELECT add_retention_policy('edge_detections', INTERVAL '30 days', if_not_exists => TRUE);
