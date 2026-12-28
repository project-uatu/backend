-- Keep observations distinct from destructive operations, including on replay.
ALTER TABLE identity_operations DROP CONSTRAINT identity_operations_kind_check;
ALTER TABLE identity_operations ADD CONSTRAINT identity_operations_kind_check
    CHECK (kind IN ('merge', 'split', 'rename', 'claim', 'takedown', 'export', 'download',
                    'redact', 'delete', 'retention', 'deletion_check'));

-- Recompute from the latest policy rather than enqueueing work that could
-- outlive a hold or policy replacement. statement_timestamp() gives one
-- observation time per query, after any wait for the identity lock.
CREATE VIEW privacy_deletion_schedule AS
WITH schedules AS (
    SELECT ps.person_id, l.policy_version, l.derived_due,
           greatest(ps.legal_hold_until, l.legal_hold_until) AS hold_until,
           statement_timestamp() AS checked_at,
           CASE
               WHEN greatest(ps.legal_hold_until, l.legal_hold_until) > statement_timestamp() THEN 'held'
               WHEN l.revision IS NULL
                 OR l.deletion_state <> 'takedown_pending'
                 OR ps.deletion_state <> l.deletion_state
                 OR ps.takedown_at <> l.takedown_at
                 OR ps.legal_hold_until IS DISTINCT FROM l.legal_hold_until
                 OR ps.retention_policy <> jsonb_build_object(
                     'derived_days', l.derived_days, 'raw_days', l.raw_days,
                     'audit_days', l.audit_days, 'backup_days', l.backup_days)
                 OR l.derived_due > l.raw_due OR l.raw_due > l.audit_due
                   THEN 'review_required'
               WHEN l.derived_due > statement_timestamp() THEN 'early'
               ELSE 'due'
           END AS outcome
    FROM privacy_states ps
    LEFT JOIN LATERAL (
        SELECT * FROM privacy_ledger
        WHERE person_id = ps.person_id ORDER BY policy_version DESC LIMIT 1
    ) l ON true
    WHERE ps.takedown_at IS NOT NULL
)
SELECT person_id, policy_version, checked_at, outcome, derived_due,
       CASE outcome
           WHEN 'held' THEN greatest(hold_until, derived_due)
           WHEN 'early' THEN derived_due
       END AS next_check_at
FROM schedules;
