-- Collection progress and waiting reasons for the job list (ADR 0016).
-- progress_at is the hash of the cursor the progress describes, and wait_until
-- the claim time the reason belongs to. Both let readers ignore values left
-- behind by a collector that does not maintain these columns.
ALTER TABLE jobs
    ADD COLUMN progress_stage TEXT NOT NULL DEFAULT '',
    ADD COLUMN progress_completed INTEGER CHECK (progress_completed >= 0),
    ADD COLUMN progress_total INTEGER CHECK (progress_total >= progress_completed),
    ADD COLUMN progress_at TEXT NOT NULL DEFAULT '',
    ADD COLUMN wait_reason TEXT NOT NULL DEFAULT '' CHECK (wait_reason IN ('', 'retry', 'rate_limit')),
    ADD COLUMN wait_until TIMESTAMPTZ;

-- Finds the latest job of each person, forge and source without reading the
-- older ones.
CREATE INDEX jobs_latest_idx ON jobs (person_id, forge_instance_id, source_key, created_at DESC, id DESC);
