-- Commit scans used to end a repository gap reason with the repository name,
-- which the API returns as gap_reason. A repository that later became private
-- stayed named there, so remove the name from every stored reason.
UPDATE sync_coverage
SET gap_reason = regexp_replace(gap_reason, '^(repository is [^:]*): .*$', '\1')
WHERE status = 'gap' AND gap_reason ~ '^repository is [^:]*: ';

-- The reason is part of this table's key, so drop rows that would collide once
-- the name is gone, then rewrite the rest.
DELETE FROM collection_scan_gaps g
USING collection_scan_gaps kept
WHERE g.gap_reason ~ '^repository is [^:]*: '
  AND kept.job_id = g.job_id
  AND kept.range_start = g.range_start
  AND kept.range_end = g.range_end
  AND regexp_replace(kept.gap_reason, '^(repository is [^:]*): .*$', '\1')
      = regexp_replace(g.gap_reason, '^(repository is [^:]*): .*$', '\1')
  AND kept.ctid <> g.ctid
  AND (kept.gap_reason !~ '^repository is [^:]*: ' OR kept.ctid < g.ctid);

UPDATE collection_scan_gaps
SET gap_reason = regexp_replace(gap_reason, '^(repository is [^:]*): .*$', '\1')
WHERE gap_reason ~ '^repository is [^:]*: ';

UPDATE sync_runs
SET fetch_report = jsonb_set(fetch_report, '{gaps}', (
    SELECT jsonb_agg(
        CASE WHEN gap->>'reason' ~ '^repository is [^:]*: '
             THEN jsonb_set(gap, '{reason}',
                  to_jsonb(regexp_replace(gap->>'reason', '^(repository is [^:]*): .*$', '\1')))
             ELSE gap END
        ORDER BY position)
    FROM jsonb_array_elements(fetch_report->'gaps') WITH ORDINALITY AS gaps(gap, position)))
WHERE jsonb_typeof(fetch_report->'gaps') = 'array'
  AND EXISTS (
      SELECT 1 FROM jsonb_array_elements(fetch_report->'gaps') AS gap
      WHERE gap->>'reason' ~ '^repository is [^:]*: ');
