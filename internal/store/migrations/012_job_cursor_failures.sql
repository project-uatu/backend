-- Consecutive commit-listing server failures at one cursor (ADR 0015).
-- cursor_failures_at is the hash of the cursor the count belongs to, so the
-- count lapses whenever the cursor changes, also when a collector that
-- predates these columns advances it.
ALTER TABLE jobs
    ADD COLUMN cursor_failures INTEGER NOT NULL DEFAULT 0 CHECK (cursor_failures >= 0),
    ADD COLUMN cursor_failures_at TEXT NOT NULL DEFAULT '';
