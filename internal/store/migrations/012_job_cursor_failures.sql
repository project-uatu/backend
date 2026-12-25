-- Consecutive failed fetches at the job's current cursor (ADR 0015). Connectors
-- use it to tell a brief outage from a repository that keeps failing.
ALTER TABLE jobs ADD COLUMN cursor_failures INTEGER NOT NULL DEFAULT 0
    CHECK (cursor_failures >= 0);
