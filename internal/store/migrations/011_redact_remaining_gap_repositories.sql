-- Migration 010 missed two commit-scan gap reasons that also ended with a
-- repository name. Remove the name from those as well.
UPDATE sync_coverage
SET gap_reason = regexp_replace(gap_reason,
    '^(commit page limit reached|no verified author filter is available) for .*$', '\1 for a repository')
WHERE status = 'gap'
  AND gap_reason ~ '^(commit page limit reached|no verified author filter is available) for '
  AND gap_reason !~ ' for a repository$';

-- The reason is part of this table's key, so drop rows that would collide once
-- the name is gone, then rewrite the rest.
DELETE FROM collection_scan_gaps g
USING collection_scan_gaps kept
WHERE g.gap_reason ~ '^(commit page limit reached|no verified author filter is available) for '
  AND g.gap_reason !~ ' for a repository$'
  AND kept.job_id = g.job_id
  AND kept.range_start = g.range_start
  AND kept.range_end = g.range_end
  AND kept.ctid <> g.ctid
  AND regexp_replace(kept.gap_reason,
          '^(commit page limit reached|no verified author filter is available) for .*$', '\1 for a repository')
      = regexp_replace(g.gap_reason,
          '^(commit page limit reached|no verified author filter is available) for .*$', '\1 for a repository')
  AND (kept.gap_reason ~ ' for a repository$' OR kept.ctid < g.ctid);

UPDATE collection_scan_gaps
SET gap_reason = regexp_replace(gap_reason,
    '^(commit page limit reached|no verified author filter is available) for .*$', '\1 for a repository')
WHERE gap_reason ~ '^(commit page limit reached|no verified author filter is available) for '
  AND gap_reason !~ ' for a repository$';

UPDATE sync_runs
SET fetch_report = jsonb_set(fetch_report, '{gaps}', (
    SELECT jsonb_agg(
        CASE WHEN gap->>'reason' ~ '^(commit page limit reached|no verified author filter is available) for '
             THEN jsonb_set(gap, '{reason}', to_jsonb(regexp_replace(gap->>'reason',
                  '^(commit page limit reached|no verified author filter is available) for .*$',
                  '\1 for a repository')))
             ELSE gap END
        ORDER BY position)
    FROM jsonb_array_elements(fetch_report->'gaps') WITH ORDINALITY AS gaps(gap, position)))
WHERE jsonb_typeof(fetch_report->'gaps') = 'array'
  AND EXISTS (
      SELECT 1 FROM jsonb_array_elements(fetch_report->'gaps') AS gap
      WHERE gap->>'reason' ~ '^(commit page limit reached|no verified author filter is available) for '
        AND gap->>'reason' !~ ' for a repository$');
