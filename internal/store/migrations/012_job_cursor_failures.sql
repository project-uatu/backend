-- Failed fetches at one cursor (ADR 0015). cursor_failures counts consecutive
-- commit-listing server failures; cursor_failed_fetches counts every failed
-- fetch. cursor_failures_at is the hash of the cursor both counts belong to,
-- so they lapse whenever the cursor changes, also when a collector that
-- predates these columns advances it.
ALTER TABLE jobs
    ADD COLUMN cursor_failures INTEGER NOT NULL DEFAULT 0 CHECK (cursor_failures >= 0),
    ADD COLUMN cursor_failed_fetches INTEGER NOT NULL DEFAULT 0 CHECK (cursor_failed_fetches >= 0),
    ADD COLUMN cursor_failures_at TEXT NOT NULL DEFAULT '';
