CREATE TABLE IF NOT EXISTS edge_neural_contexts (
    event_time TIMESTAMPTZ NOT NULL,
    event_id UUID NOT NULL,
    experiment_id TEXT NOT NULL,
    node_id TEXT NOT NULL,
    source_event_id UUID NOT NULL,
    sequence BIGINT NOT NULL,
    ready BOOLEAN NOT NULL,
    training_state TEXT NOT NULL,
    window_size INTEGER NOT NULL,
    latent_mean DOUBLE PRECISION[],
    reconstruction_error DOUBLE PRECISION,
    feature_reconstruction_errors JSONB NOT NULL,
    threshold DOUBLE PRECISION,
    feature_thresholds JSONB NOT NULL,
    model JSONB NOT NULL,
    ingested_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (event_time, event_id)
);

SELECT create_hypertable(
    'edge_neural_contexts', 'event_time', if_not_exists => TRUE
);

CREATE INDEX IF NOT EXISTS edge_neural_context_lookup_idx
    ON edge_neural_contexts (experiment_id, node_id, event_time DESC);

CREATE OR REPLACE VIEW edge_neural_scores AS
SELECT
    time_bucket(INTERVAL '1 second', event_time) AS bucket,
    experiment_id,
    node_id,
    AVG(reconstruction_error) AS reconstruction_error,
    AVG(threshold) AS threshold,
    MAX(training_state) AS training_state,
    COUNT(*) AS sample_count
FROM edge_neural_contexts
WHERE ready
GROUP BY bucket, experiment_id, node_id;

SELECT add_retention_policy(
    'edge_neural_contexts', INTERVAL '30 days', if_not_exists => TRUE
);
