-- Evaluation views keep model scoring independent from Grafana presentation queries.
-- Local change detectors are evaluated as event detectors with a 60-second tolerance.

CREATE INDEX IF NOT EXISTS telemetry_experiment_time_idx
    ON telemetry (experiment_id, event_time DESC);
CREATE INDEX IF NOT EXISTS ground_truth_experiment_time_idx
    ON experiment_ground_truth (experiment_id, event_time DESC);

CREATE OR REPLACE VIEW experiment_bounds AS
SELECT
    experiment_id,
    MIN(event_time) AS experiment_start,
    MAX(event_time) AS experiment_end,
    COUNT(DISTINCT node_id) AS observed_nodes
FROM telemetry
GROUP BY experiment_id;

CREATE OR REPLACE VIEW ground_truth_intervals AS
SELECT
    truth.event_id,
    truth.experiment_id,
    truth.event_time AS truth_start,
    GREATEST(bounds.experiment_end, truth.event_time) AS truth_end,
    truth.scope,
    truth.shape,
    truth.affected_nodes,
    truth.affected_features,
    truth.direction,
    truth.magnitude
FROM experiment_ground_truth AS truth
JOIN LATERAL (
    SELECT MAX(sample.event_time) AS experiment_end
    FROM telemetry AS sample
    WHERE sample.experiment_id = truth.experiment_id
) AS bounds ON bounds.experiment_end IS NOT NULL;

CREATE OR REPLACE VIEW local_ground_truth_targets AS
SELECT
    truth.event_id AS truth_event_id,
    truth.experiment_id,
    truth.event_time AS truth_time,
    truth.event_time + INTERVAL '60 seconds' AS evaluation_deadline,
    node_id,
    feature,
    truth.scope,
    truth.shape,
    truth.direction,
    (truth.magnitude ->> feature)::DOUBLE PRECISION AS magnitude
FROM experiment_ground_truth AS truth
CROSS JOIN LATERAL unnest(truth.affected_nodes) AS node_id
CROSS JOIN LATERAL unnest(truth.affected_features) AS feature;

CREATE OR REPLACE VIEW local_truth_event_evaluation AS
SELECT
    target.truth_event_id,
    target.experiment_id,
    target.truth_time,
    target.evaluation_deadline,
    target.node_id,
    target.feature,
    target.scope,
    target.shape,
    target.direction,
    target.magnitude,
    matched.event_id AS matched_alert_id,
    matched.event_time AS matched_alert_time,
    CASE
        WHEN matched.event_time IS NOT NULL
            THEN EXTRACT(EPOCH FROM (matched.event_time - target.truth_time)) * 1000.0
        ELSE NULL
    END AS detection_delay_ms,
    CASE
        WHEN matched.event_id IS NOT NULL THEN 'detected'
        WHEN bounds.experiment_end >= target.evaluation_deadline THEN 'missed'
        ELSE 'pending'
    END AS evaluation
FROM local_ground_truth_targets AS target
JOIN LATERAL (
    SELECT MAX(sample.event_time) AS experiment_end
    FROM telemetry AS sample
    WHERE sample.experiment_id = target.experiment_id
) AS bounds ON bounds.experiment_end IS NOT NULL
LEFT JOIN LATERAL (
    SELECT alert.event_id, alert.event_time
    FROM edge_detections AS alert
    WHERE alert.experiment_id = target.experiment_id
      AND alert.node_id = target.node_id
      AND alert.feature = target.feature
      AND alert.drift_detected
      AND alert.event_time >= target.truth_time
      AND alert.event_time <= target.evaluation_deadline
    ORDER BY alert.event_time
    LIMIT 1
) AS matched ON TRUE;

CREATE OR REPLACE VIEW local_alert_evaluation AS
SELECT
    alert.event_id,
    alert.event_time,
    alert.experiment_id,
    alert.node_id,
    alert.feature,
    alert.observed_value,
    alert.baseline_estimate,
    alert.score,
    alert.detector,
    CASE
        WHEN target.matched_alert_id IS NOT NULL THEN 'true_positive'
        ELSE 'false_positive'
    END AS evaluation,
    target.truth_event_id,
    target.truth_time
FROM edge_detections AS alert
LEFT JOIN local_truth_event_evaluation AS target
    ON target.matched_alert_id = alert.event_id
WHERE alert.drift_detected;

CREATE OR REPLACE VIEW central_window_evaluation AS
SELECT
    decision.event_id,
    decision.experiment_id,
    decision.window_start,
    decision.window_end,
    decision.classification,
    decision.confidence,
    decision.expected_nodes,
    decision.observed_nodes,
    decision.affected_nodes,
    decision.affected_features,
    decision.model,
    CASE truth.scope
        WHEN 'local' THEN 'local_drift'
        WHEN 'mixed' THEN 'mixed_drift'
        WHEN 'global' THEN 'global_drift'
        ELSE 'normal'
    END AS expected_classification,
    CASE
        WHEN decision.classification = 'insufficient_data' THEN 'insufficient_data'
        WHEN decision.classification = CASE truth.scope
            WHEN 'local' THEN 'local_drift'
            WHEN 'mixed' THEN 'mixed_drift'
            WHEN 'global' THEN 'global_drift'
            ELSE 'normal'
        END THEN 'correct'
        WHEN truth.scope IS NULL AND decision.classification <> 'normal'
            THEN 'false_positive'
        WHEN truth.scope IS NOT NULL AND decision.classification = 'normal'
            THEN 'false_negative'
        ELSE 'wrong_class'
    END AS evaluation,
    truth.event_id AS truth_event_id,
    truth.event_time AS truth_time,
    truth.scope AS truth_scope
FROM central_detections AS decision
LEFT JOIN LATERAL (
    SELECT candidate.event_id, candidate.event_time, candidate.scope
    FROM experiment_ground_truth AS candidate
    WHERE candidate.experiment_id = decision.experiment_id
      AND candidate.event_time <= decision.window_end
    ORDER BY candidate.event_time DESC
    LIMIT 1
) AS truth ON TRUE;
