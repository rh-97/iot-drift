ALTER TABLE experiment_ground_truth
    ADD COLUMN IF NOT EXISTS drift_kind TEXT NOT NULL DEFAULT 'mean';

DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_constraint
        WHERE conname = 'experiment_ground_truth_drift_kind_check'
    ) THEN
        ALTER TABLE experiment_ground_truth
            ADD CONSTRAINT experiment_ground_truth_drift_kind_check
            CHECK (drift_kind IN ('mean', 'variance', 'correlation'));
    END IF;
END $$;

CREATE INDEX IF NOT EXISTS ground_truth_kind_lookup_idx
    ON experiment_ground_truth (experiment_id, drift_kind, event_time DESC);
