-- Included only inside reconcile.sql's fenced transaction. A move must
-- explain the whole assignment delta for its receipt. A retry has no delta.
\set ON_ERROR_STOP on
SELECT 1 AS ready FROM pg_temp.recovery_input \gset move_check_
CREATE TEMP TABLE recovery_moves ON COMMIT DROP AS
SELECT c.identity_key_id, c.person_id AS source_id, a.person_id AS target_id,
       c.claim_id AS old_claim, a.claim_id AS new_claim, op.id AS operation_id,
       op.kind, op.normalizer_version, l.revision
FROM public.identity_assignments c
JOIN uatu_authority.identity_assignments a USING (identity_key_id)
JOIN public.identity_claims prior ON prior.id = c.claim_id
JOIN uatu_authority.identity_claims retired ON retired.id = c.claim_id
JOIN uatu_authority.identity_claims accepted ON accepted.id = a.claim_id
JOIN uatu_authority.identity_operations op ON op.person_id = c.person_id AND op.target_person_id = a.person_id
JOIN uatu_authority.privacy_ledger l ON l.person_id = a.person_id AND l.policy_version = 1
JOIN uatu_authority.privacy_ledger_claims old_ref ON old_ref.revision = l.revision
    AND old_ref.claim_id = c.claim_id AND old_ref.person_id = c.person_id AND old_ref.identity_key_id = c.identity_key_id
JOIN uatu_authority.privacy_ledger_claims new_ref ON new_ref.revision = l.revision
    AND new_ref.claim_id = a.claim_id AND new_ref.person_id = a.person_id AND new_ref.identity_key_id = a.identity_key_id
JOIN public.persons src ON src.id = c.person_id AND src.merged_into IS NULL
JOIN uatu_authority.persons final_src ON final_src.id = src.id
JOIN uatu_authority.persons dest ON dest.id = a.person_id AND dest.merged_into IS NULL
WHERE (SELECT max(version) FROM public.schema_migrations) IN (26,27,28)
  AND c.person_id <> a.person_id AND op.kind IN ('merge','split')
  AND final_src.merged_into IS NOT DISTINCT FROM CASE WHEN op.kind = 'merge' THEN dest.id END
  AND ((op.kind = 'split' AND dest.created_at = op.created_at)
       OR EXISTS (SELECT 1 FROM public.persons WHERE id = dest.id AND merged_into IS NULL))
  AND NOT EXISTS (SELECT 1 FROM public.identity_operations WHERE id = op.id)
  AND NOT EXISTS (SELECT 1 FROM public.identity_claims WHERE id = a.claim_id)
  AND retired.disposition = 'superseded'
  AND (to_jsonb(prior) - 'disposition') = (to_jsonb(retired) - 'disposition')
  AND accepted.method = 'api_' || op.kind AND accepted.disposition = 'accepted'
  AND accepted.asserted_at = op.created_at AND a.assigned_at = op.created_at
  AND op.created_at <= l.takedown_at
  AND op.result->>'operation_id' = op.id::text
  AND op.result->>'source_person_id' = c.person_id::text
  AND op.result->>'target_person_id' = a.person_id::text
  AND op.result->>'normalizer_version' = op.normalizer_version::text
  AND (op.result->'claim_ids') @> jsonb_build_array(a.claim_id)
  AND NOT EXISTS (SELECT 1 FROM uatu_authority.identity_claims other
                  WHERE other.identity_key_id = c.identity_key_id AND other.id <> a.claim_id
                    AND other.disposition IN ('accepted','superseded')
                    AND NOT EXISTS (SELECT 1 FROM public.identity_claims previous WHERE previous.id = other.id));
ALTER TABLE recovery_moves ADD PRIMARY KEY (identity_key_id);

-- Cover both previously linked actions and events awaiting normalization.
CREATE TEMP TABLE moved_events ON COMMIT DROP AS
SELECT m.operation_id, m.normalizer_version, m.revision, actor.raw_event_id
FROM recovery_moves m JOIN public.identity_keys k ON k.id = m.identity_key_id
JOIN public.raw_event_actor_keys actor ON actor.kind = k.kind AND actor.normalized_value = k.normalized_value
    AND actor.forge_instance_id = coalesce(k.forge_instance_id,'00000000-0000-0000-0000-000000000000'::uuid)
UNION
SELECT m.operation_id, m.normalizer_version, m.revision, n.raw_event_id
FROM recovery_moves m JOIN public.event_people ep ON ep.identity_claim_id = m.old_claim
JOIN public.normalized_events n ON n.id = ep.normalized_event_id;
ALTER TABLE moved_events ADD PRIMARY KEY (raw_event_id);

DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.identity_assignments c
               JOIN uatu_authority.identity_assignments a USING (identity_key_id)
               LEFT JOIN recovery_moves m USING (identity_key_id)
               WHERE c.person_id <> a.person_id AND m.operation_id IS NULL)
       OR EXISTS (SELECT 1 FROM recovery_moves m JOIN uatu_authority.identity_operations o ON o.id = m.operation_id
                  WHERE jsonb_array_length(o.result->'claim_ids') <>
                        (SELECT count(*) FROM recovery_moves WHERE operation_id = m.operation_id))
       OR EXISTS (SELECT 1 FROM recovery_moves m JOIN recovery_moves other
                  ON m.operation_id <> other.operation_id AND
                     (m.source_id IN (other.source_id,other.target_id) OR m.target_id IN (other.source_id,other.target_id)))
       OR EXISTS (SELECT 1 FROM recovery_moves m JOIN public.identity_keys k ON k.id = m.identity_key_id
                  JOIN public.source_accounts s ON s.forge_instance_id = k.forge_instance_id
                  WHERE m.kind = 'split' AND s.person_id = m.source_id
                    AND ((k.kind = 'account_id' AND k.normalized_value = s.account_id)
                         OR (k.kind = 'login' AND k.normalized_value = lower(s.login))))
       OR EXISTS (SELECT 1 FROM recovery_moves m JOIN public.identity_keys k ON k.id = m.identity_key_id
                  WHERE m.kind = 'split' AND k.forge_instance_id IS NOT NULL AND (
                      EXISTS (SELECT 1 FROM public.contribution_counts c
                              WHERE c.person_id = m.source_id AND c.forge_instance_id = k.forge_instance_id)
                      OR EXISTS (SELECT 1 FROM public.known_repositories r
                                 WHERE r.person_id = m.source_id AND r.forge_instance_id = k.forge_instance_id)))
       OR EXISTS (SELECT 1 FROM moved_events e JOIN public.raw_events r ON r.id = e.raw_event_id
                  LEFT JOIN uatu_authority.raw_events a ON a.id = r.id
                  WHERE r IS DISTINCT FROM a OR r.kind = 'minimal_commit' OR NOT EXISTS (
                      SELECT 1 FROM uatu_authority.privacy_ledger_events l
                      WHERE l.revision = e.revision AND l.raw_event_id = e.raw_event_id))
       OR EXISTS (SELECT 1 FROM moved_events e JOIN public.normalization_jobs j USING (raw_event_id)
                  WHERE j.status = 'failed' OR j.normalizer_version >= e.normalizer_version)
       OR EXISTS (SELECT 1 FROM moved_events e JOIN public.raw_event_normalization_state s USING (raw_event_id)
                  WHERE s.pending_version IS NOT NULL OR s.active_version >= e.normalizer_version) THEN
        RAISE EXCEPTION 'identity mapping requires manual review';
    END IF;
END $$;

-- A split may have created its target after capture. Never import a name
-- for that suppressed person. Keep existing claim IDs for historical links.
INSERT INTO public.persons (id,created_at,updated_at)
SELECT id,created_at,updated_at FROM uatu_authority.persons
WHERE id IN (SELECT target_id FROM recovery_moves WHERE kind = 'split')
ON CONFLICT (id) DO NOTHING;
INSERT INTO public.identity_operations
SELECT * FROM uatu_authority.identity_operations WHERE id IN (SELECT operation_id FROM recovery_moves);
INSERT INTO public.identity_claims
SELECT * FROM uatu_authority.identity_claims WHERE id IN (SELECT new_claim FROM recovery_moves);
UPDATE public.identity_assignments c SET person_id = a.person_id, claim_id = a.claim_id, assigned_at = a.assigned_at
FROM uatu_authority.identity_assignments a JOIN recovery_moves m USING (identity_key_id)
WHERE c.identity_key_id = m.identity_key_id;
UPDATE public.identity_claims SET disposition = 'superseded' WHERE id IN (SELECT old_claim FROM recovery_moves);

-- Conflicting account, repository or aggregate ownership aborts the restore.
CREATE TEMP TABLE recovered_merges ON COMMIT DROP AS
SELECT DISTINCT source_id,target_id FROM recovery_moves WHERE kind = 'merge';
UPDATE public.persons SET merged_into = m.target_id FROM recovered_merges m WHERE id = m.source_id;
UPDATE public.source_accounts SET person_id = m.target_id FROM recovered_merges m WHERE person_id = m.source_id;
UPDATE public.known_repositories SET person_id = m.target_id FROM recovered_merges m WHERE person_id = m.source_id;
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM recovered_merges m JOIN public.contribution_counts c ON c.person_id = m.source_id
               JOIN public.contribution_counts other ON other.person_id = m.target_id
                 AND (other.forge_instance_id,other.activity_date,other.metric,other.kind) =
                     (c.forge_instance_id,c.activity_date,c.metric,c.kind)) THEN
        RAISE EXCEPTION 'ambiguous contribution aggregate';
    END IF;
END $$;
UPDATE public.contribution_counts SET person_id = m.target_id FROM recovered_merges m WHERE person_id = m.source_id;

-- Fence pre-move leases. As in online identity operations, only a fresh
-- generation may resolve the original actors against the new assignments.
UPDATE public.normalization_jobs SET status = 'canceled', lease_owner = '', lease_expires_at = NULL,
    fencing_token = NULL, last_error = 'identity recovery'
WHERE raw_event_id IN (SELECT raw_event_id FROM moved_events) AND status IN ('queued','running');
INSERT INTO public.raw_event_normalization_state (raw_event_id,active_version,pending_version,identity_operation_id)
SELECT raw_event_id,1,normalizer_version,operation_id FROM moved_events
ON CONFLICT (raw_event_id) DO UPDATE SET pending_version = excluded.pending_version,
    identity_operation_id = excluded.identity_operation_id;
INSERT INTO public.normalization_jobs (raw_event_id,normalizer_version,identity_operation_id)
SELECT raw_event_id,normalizer_version,operation_id FROM moved_events;
