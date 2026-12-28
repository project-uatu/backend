-- Run only on a fenced, isolated restore. See docs/restore.md.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp, public;
SET LOCAL lock_timeout = '10s';
SET LOCAL statement_timeout = '15min';
SELECT pg_advisory_xact_lock(x'554154554C494E4B'::bigint);
LOCK TABLE public.privacy_installation, uatu_authority.privacy_installation IN ACCESS EXCLUSIVE MODE;

CREATE TEMP TABLE recovery_input ON COMMIT DROP AS
SELECT :'backup_id'::uuid AS backup_id, :'sha256'::text AS sha256,
       :'installation_id'::uuid AS installation_id, :'revision'::bigint AS revision;

DO $$
DECLARE
    expected recovery_input%ROWTYPE;
    current_head public.privacy_installation%ROWTYPE;
    candidate public.privacy_installation%ROWTYPE;
    backup uatu_authority.privacy_backup_inventory%ROWTYPE;
BEGIN
    SELECT * INTO STRICT expected FROM recovery_input;
    SELECT * INTO STRICT current_head FROM uatu_authority.privacy_installation;
    SELECT * INTO STRICT candidate FROM public.privacy_installation;
    SELECT * INTO STRICT backup FROM uatu_authority.privacy_backup_inventory
    WHERE backup_id = expected.backup_id;
    IF current_head.installation_id <> expected.installation_id
       OR current_head.revision <> expected.revision
       OR candidate.installation_id <> expected.installation_id
       OR backup.installation_id <> expected.installation_id
       OR backup.status <> 'available' OR backup.sha256 <> expected.sha256
       OR backup.captured_at > clock_timestamp()
       OR backup.revision > current_head.revision
       OR candidate.revision NOT IN (backup.revision, current_head.revision) THEN
        RAISE EXCEPTION 'recovery point, checksum or authority mismatch';
    END IF;
    IF (SELECT count(*) FROM public.schema_migrations) NOT IN (22, 23, 24, 25, 26, 27)
       OR (SELECT max(version) <> count(*) FROM public.schema_migrations)
       OR EXISTS (SELECT 1 FROM public.schema_migrations c FULL JOIN uatu_authority.schema_migrations a USING (version)
                  WHERE c.checksum IS DISTINCT FROM a.checksum OR c.name IS DISTINCT FROM a.name) THEN
        RAISE EXCEPTION 'incompatible recovery schema';
    END IF;
    -- Both histories must be contiguous. An interrupted retry may already
    -- have committed the final revision, but may never rewrite its prefix.
    IF (SELECT count(*) <> expected.revision OR count(DISTINCT revision) <> expected.revision
               OR coalesce(max(revision), 0) <> expected.revision FROM uatu_authority.privacy_revisions)
       OR (SELECT count(*) <> candidate.revision OR count(DISTINCT revision) <> candidate.revision
               OR coalesce(max(revision), 0) <> candidate.revision FROM public.privacy_revisions)
       OR EXISTS (SELECT * FROM public.privacy_ledger EXCEPT SELECT * FROM uatu_authority.privacy_ledger)
       OR EXISTS (SELECT * FROM public.privacy_redactions EXCEPT SELECT * FROM uatu_authority.privacy_redactions)
       OR EXISTS (SELECT * FROM public.privacy_ledger_claims EXCEPT SELECT * FROM uatu_authority.privacy_ledger_claims)
       OR EXISTS (SELECT * FROM public.privacy_ledger_events EXCEPT SELECT * FROM uatu_authority.privacy_ledger_events)
       OR EXISTS (SELECT * FROM public.privacy_backups EXCEPT SELECT * FROM uatu_authority.privacy_backups)
       OR EXISTS (SELECT * FROM public.privacy_backup_destructions EXCEPT SELECT * FROM uatu_authority.privacy_backup_destructions)
       OR EXISTS (SELECT * FROM public.privacy_held_names EXCEPT SELECT * FROM uatu_authority.privacy_held_names) THEN
        RAISE EXCEPTION 'missing or divergent privacy history';
    END IF;
    IF EXISTS (SELECT 1 FROM uatu_authority.privacy_ledger GROUP BY person_id HAVING count(*) <> max(policy_version))
       OR EXISTS (SELECT 1 FROM uatu_authority.privacy_revisions r
               LEFT JOIN uatu_authority.identity_operations o ON o.id = r.operation_id
               WHERE o.person_id IS DISTINCT FROM r.person_id OR o.kind IS DISTINCT FROM r.kind)
       OR EXISTS (SELECT 1 FROM uatu_authority.privacy_states ps
                  FULL JOIN (SELECT DISTINCT ON (person_id) * FROM uatu_authority.privacy_ledger
                             ORDER BY person_id, policy_version DESC) l USING (person_id)
                  WHERE ps.takedown_at IS DISTINCT FROM l.takedown_at
                     OR ps.legal_hold_until IS DISTINCT FROM l.legal_hold_until
                     OR (l.revision IS NOT NULL AND (ps.deletion_state <> l.deletion_state
                         OR ps.retention_policy <> jsonb_build_object('derived_days', l.derived_days,
                            'raw_days', l.raw_days, 'backup_days', l.backup_days, 'audit_days', l.audit_days))))
       OR EXISTS (SELECT 1 FROM public.privacy_states c LEFT JOIN uatu_authority.privacy_states a USING (person_id)
                  WHERE c.takedown_at IS NOT NULL AND a.takedown_at IS NULL) THEN
        RAISE EXCEPTION 'privacy decision lacks matching state or audit';
    END IF;
END $$;

\ir identity_moves.sql

DO $$
BEGIN
    -- Reject every remaining difference, including a changed claim under
    -- the same owner. Direct moves have already been proved and applied.
    IF EXISTS (SELECT 1 FROM uatu_authority.privacy_revisions r
               LEFT JOIN public.persons p ON p.id = r.person_id WHERE p.id IS NULL)
       OR EXISTS (SELECT 1 FROM public.persons c LEFT JOIN uatu_authority.persons a USING (id)
                  WHERE a.id IS NULL OR c.merged_into IS DISTINCT FROM a.merged_into)
       OR EXISTS (SELECT * FROM public.identity_assignments EXCEPT SELECT * FROM uatu_authority.identity_assignments)
       OR EXISTS (SELECT * FROM uatu_authority.identity_assignments EXCEPT SELECT * FROM public.identity_assignments)
       OR EXISTS (SELECT * FROM public.identity_operations WHERE kind IN ('merge','split')
                  EXCEPT SELECT * FROM uatu_authority.identity_operations)
       OR EXISTS (SELECT * FROM uatu_authority.identity_operations WHERE kind IN ('merge','split')
                  EXCEPT SELECT * FROM public.identity_operations)
       OR EXISTS (SELECT 1 FROM public.identity_assignments ia
                  JOIN public.identity_keys k ON k.id = ia.identity_key_id
                  JOIN uatu_authority.identity_keys a ON a.id = k.id WHERE k IS DISTINCT FROM a)
       OR EXISTS (SELECT forge_instance_id,account_id,person_id FROM public.source_accounts
                  EXCEPT SELECT forge_instance_id,account_id,person_id FROM uatu_authority.source_accounts)
       OR EXISTS (SELECT forge_instance_id,account_id,person_id FROM uatu_authority.source_accounts
                  EXCEPT SELECT forge_instance_id,account_id,person_id FROM public.source_accounts) THEN
        RAISE EXCEPTION 'identity mapping requires manual review';
    END IF;
    -- Do not replay destructive batches against a different recovery point.
    -- Require identical dispositions and verify pre-backup cleanup directly.
    IF (SELECT max(version) FROM public.schema_migrations) >= 23 THEN
        IF EXISTS (SELECT * FROM uatu_authority.privacy_derived_batches EXCEPT SELECT * FROM public.privacy_derived_batches)
           OR EXISTS (SELECT * FROM public.privacy_derived_batches EXCEPT SELECT * FROM uatu_authority.privacy_derived_batches)
           OR EXISTS (SELECT * FROM uatu_authority.privacy_derived_events EXCEPT SELECT * FROM public.privacy_derived_events)
           OR EXISTS (SELECT * FROM public.privacy_derived_events EXCEPT SELECT * FROM uatu_authority.privacy_derived_events)
           OR EXISTS (SELECT 1 FROM public.privacy_derived_events d
                      JOIN public.normalized_events n USING (raw_event_id)
                      LEFT JOIN public.event_people ep ON ep.normalized_event_id = n.id
                      WHERE d.exclusive_owner OR ep.person_id = d.person_id)
           OR EXISTS (SELECT 1 FROM public.privacy_derived_batches b WHERE b.complete AND (
               EXISTS (SELECT 1 FROM public.event_people WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.contribution_counts WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.jobs WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.sync_runs WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.sync_coverage WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.checkpoints WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.known_repositories WHERE person_id = b.person_id))) THEN
            RAISE EXCEPTION 'derived cleanup differs or erased records remain';
        END IF;
    END IF;
    IF (SELECT max(version) FROM public.schema_migrations) >= 24 THEN
        IF EXISTS (SELECT * FROM uatu_authority.privacy_raw_batches EXCEPT SELECT * FROM public.privacy_raw_batches)
           OR EXISTS (SELECT * FROM public.privacy_raw_batches EXCEPT SELECT * FROM uatu_authority.privacy_raw_batches)
           OR EXISTS (SELECT * FROM uatu_authority.privacy_raw_removals EXCEPT SELECT * FROM public.privacy_raw_removals)
           OR EXISTS (SELECT * FROM public.privacy_raw_removals EXCEPT SELECT * FROM uatu_authority.privacy_raw_removals)
           OR EXISTS (SELECT 1 FROM public.raw_events e JOIN public.privacy_raw_removals r
                      ON r.category = 'event' AND (e.id = r.record_id OR
                         public.privacy_fingerprint(e.forge_instance_id,'event',e.external_id) = r.fingerprint))
           OR EXISTS (SELECT 1 FROM public.identity_keys k JOIN public.privacy_raw_removals r
                      ON r.category = 'identity' AND (k.id = r.record_id OR
                         public.privacy_fingerprint(k.forge_instance_id,k.kind,k.normalized_value) = r.fingerprint))
           OR EXISTS (SELECT 1 FROM public.raw_event_actor_keys a JOIN public.privacy_raw_removals r
                      ON r.category = 'identity' AND
                         public.privacy_fingerprint(a.forge_instance_id,a.kind,a.normalized_value) = r.fingerprint)
           OR EXISTS (SELECT 1 FROM public.source_accounts s JOIN public.privacy_raw_removals r
                      ON r.category = 'account' AND
                         public.privacy_fingerprint(s.forge_instance_id,'account_id',s.account_id) = r.fingerprint)
           OR EXISTS (SELECT 1 FROM public.privacy_raw_batches b WHERE b.complete AND (
               EXISTS (SELECT 1 FROM public.identity_claims WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.source_accounts WHERE person_id = b.person_id)
               OR EXISTS (SELECT 1 FROM public.privacy_ledger_claims c JOIN public.privacy_ledger l USING (revision)
                          WHERE l.person_id = b.person_id AND c.person_id = b.person_id
                          AND NOT EXISTS (SELECT 1 FROM public.privacy_raw_removals r
                                          WHERE r.category = 'identity' AND r.record_id = c.identity_key_id))
               OR EXISTS (SELECT 1 FROM public.privacy_derived_events d WHERE d.person_id = b.person_id
                          AND NOT EXISTS (SELECT 1 FROM public.privacy_raw_removals r
                                          WHERE r.category = 'event' AND r.record_id = d.raw_event_id)))) THEN
            RAISE EXCEPTION 'raw erasure differs or erased records remain';
        END IF;
    END IF;
    IF (SELECT max(version) FROM public.schema_migrations) >= 25 THEN
        -- Compare every retained replay binding, including non-privacy
        -- identity operations which are never imported by this script.
        IF EXISTS (SELECT * FROM public.privacy_audit_batches EXCEPT SELECT * FROM uatu_authority.privacy_audit_batches)
           OR EXISTS (SELECT * FROM uatu_authority.privacy_audit_batches EXCEPT SELECT * FROM public.privacy_audit_batches)
           OR EXISTS (SELECT * FROM public.privacy_audit_dispositions EXCEPT SELECT * FROM uatu_authority.privacy_audit_dispositions)
           OR EXISTS (SELECT * FROM uatu_authority.privacy_audit_dispositions EXCEPT SELECT * FROM public.privacy_audit_dispositions)
           OR EXISTS (SELECT * FROM public.identity_operations WHERE key_fingerprint IS NOT NULL
                         OR person_id IN (SELECT person_id FROM public.privacy_audit_batches)
                      EXCEPT SELECT * FROM uatu_authority.identity_operations)
           OR EXISTS (SELECT * FROM uatu_authority.identity_operations WHERE key_fingerprint IS NOT NULL
                      EXCEPT SELECT * FROM public.identity_operations)
           OR EXISTS (SELECT 1 FROM public.privacy_audit_batches b
                      WHERE NOT EXISTS (SELECT 1 FROM public.privacy_audit_dispositions d
                                        WHERE d.operation_id = b.operation_id AND d.audit_id = b.operation_id))
           OR EXISTS (SELECT 1 FROM public.privacy_audit_dispositions d
                      JOIN public.privacy_audit_batches b USING (operation_id)
                      JOIN public.identity_operations o ON o.id = d.audit_id
                      WHERE o.person_id <> b.person_id OR o.key_fingerprint IS NULL
                         OR (d.stage = 'expire' AND o.created_at IS NOT NULL)
                         OR EXISTS (SELECT 1 FROM uatu_authority.privacy_held_names h WHERE h.operation_id = o.id))
           OR EXISTS (SELECT 1 FROM public.identity_operations o WHERE o.key_fingerprint IS NOT NULL
                      AND NOT EXISTS (SELECT 1 FROM public.privacy_audit_dispositions d
                                      WHERE d.audit_id = o.id AND d.stage =
                                          CASE WHEN o.created_at IS NULL THEN 'expire' ELSE 'minimize' END)) THEN
            RAISE EXCEPTION 'audit retention differs or erased evidence remains';
        END IF;
    END IF;
    IF (SELECT max(version) FROM public.schema_migrations) >= 26 THEN
        -- A replacement may itself have passed derived or raw retention.
        -- Compare its remaining evidence and reject any reintroduced fields.
        IF EXISTS (SELECT * FROM public.privacy_commit_versions EXCEPT SELECT * FROM uatu_authority.privacy_commit_versions)
           OR EXISTS (SELECT * FROM uatu_authority.privacy_commit_versions EXCEPT SELECT * FROM public.privacy_commit_versions)
           OR EXISTS (
               SELECT 1 FROM public.privacy_commit_versions v
               LEFT JOIN public.raw_events r ON r.id = v.raw_event_id
               LEFT JOIN uatu_authority.raw_events a ON a.id = v.raw_event_id
               LEFT JOIN public.privacy_raw_removals x ON x.category = 'event' AND x.record_id = v.raw_event_id
               LEFT JOIN public.privacy_derived_events d USING (raw_event_id,person_id)
               WHERE r IS DISTINCT FROM a OR (r.id IS NULL) <> (x.record_id IS NOT NULL)
                  OR r.kind <> 'minimal_commit' OR r.payload <> '{}' OR r.actor_keys <> '[]'
                  OR r.external_id <> 'minimal:' || v.raw_event_id::text OR r.payload_schema_version <> 1
                  OR r.source_key NOT IN ('github_commits','gitlab_commits','forgejo_commits')
                  OR EXISTS (SELECT 1 FROM public.raw_event_actor_keys WHERE raw_event_id = v.raw_event_id)
                  OR EXISTS (SELECT 1 FROM public.normalization_jobs WHERE raw_event_id = v.raw_event_id)
                  OR (SELECT count(*) FROM public.normalized_events WHERE raw_event_id = v.raw_event_id)
                     <> CASE WHEN d.exclusive_owner THEN 0 ELSE 1 END)
           OR EXISTS (
               SELECT 1 FROM public.privacy_commit_versions v
               JOIN public.normalized_events n USING (raw_event_id)
               LEFT JOIN uatu_authority.normalized_events a ON a.id = n.id
               LEFT JOIN uatu_authority.privacy_states ps ON ps.person_id = v.person_id
               WHERE (to_jsonb(n) - 'is_current') IS DISTINCT FROM (to_jsonb(a) - 'is_current')
                  OR (n.is_current <> a.is_current AND (ps.takedown_at IS NULL OR a.is_current))
                  OR n.kind <> 'commit_authored' OR n.action_key <> 'authored'
                  OR n.title <> '' OR n.project <> '' OR n.url <> ''
                  OR (SELECT count(*) FROM public.event_people WHERE normalized_event_id = n.id) <> 1
                  OR NOT EXISTS (
                      SELECT 1 FROM public.event_people ep JOIN uatu_authority.event_people original
                          ON original.normalized_event_id = ep.normalized_event_id AND original = ep
                      JOIN public.identity_assignments ia ON ia.claim_id = ep.identity_claim_id AND ia.person_id = ep.person_id
                      WHERE ep.normalized_event_id = n.id AND ep.person_id = v.person_id
                        AND ep.occurred_at = n.occurred_at AND ep.role IN ('author','co_author'))) THEN
            RAISE EXCEPTION 'shared commit differs or contains restricted evidence';
        END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM uatu_authority.privacy_states a LEFT JOIN public.privacy_states c USING (person_id)
               WHERE a.deletion_state IN ('deleted','takedown_complete')
                 AND c.deletion_state IS DISTINCT FROM a.deletion_state)
       OR EXISTS (SELECT 1 FROM public.privacy_states ps
                  WHERE ps.deletion_state = 'deleted' AND (
                      EXISTS (SELECT 1 FROM public.identity_assignments ia WHERE ia.person_id = ps.person_id)
                      OR EXISTS (SELECT 1 FROM public.event_people ep WHERE ep.person_id = ps.person_id)
                      OR EXISTS (SELECT 1 FROM public.privacy_ledger l JOIN public.privacy_ledger_events e USING (revision)
                                 JOIN public.raw_events r ON r.id = e.raw_event_id WHERE l.person_id = ps.person_id))) THEN
        RAISE EXCEPTION 'unsupported post-backup erasure';
    END IF;
END $$;

-- Copy the original audit records, including their idempotency bindings.
-- A conflicting key aborts the transaction. No artifact bytes are imported.
INSERT INTO public.identity_operations
SELECT * FROM uatu_authority.identity_operations
WHERE kind IN ('takedown','retention','redact','delete','deletion_check','export','download')
ON CONFLICT (id) DO NOTHING;
DO $$
DECLARE
    next_version bigint;
BEGIN
    SELECT greatest((SELECT last_value FROM uatu_authority.identity_normalizer_version_seq),
                    max(normalizer_version)) + 1 INTO next_version FROM public.identity_operations;
    IF (SELECT last_value FROM public.identity_normalizer_version_seq) < next_version THEN
        EXECUTE format('ALTER SEQUENCE public.identity_normalizer_version_seq RESTART WITH %s', next_version);
    END IF;
END $$;
INSERT INTO public.privacy_ledger SELECT * FROM uatu_authority.privacy_ledger ORDER BY revision
ON CONFLICT (revision) DO NOTHING;
INSERT INTO public.privacy_redactions SELECT * FROM uatu_authority.privacy_redactions ORDER BY revision
ON CONFLICT (revision) DO NOTHING;
INSERT INTO public.privacy_ledger_claims SELECT * FROM uatu_authority.privacy_ledger_claims ON CONFLICT DO NOTHING;
INSERT INTO public.privacy_ledger_events SELECT * FROM uatu_authority.privacy_ledger_events ON CONFLICT DO NOTHING;
INSERT INTO public.privacy_held_names SELECT * FROM uatu_authority.privacy_held_names ON CONFLICT DO NOTHING;

-- The immutable history has already been replayed. Project its current
-- state without generating duplicate initial decisions or new revisions.
ALTER TABLE public.privacy_states DISABLE TRIGGER capture_privacy_takedown;
INSERT INTO public.privacy_states SELECT * FROM uatu_authority.privacy_states
ON CONFLICT (person_id) DO UPDATE SET takedown_at = excluded.takedown_at,
    retention_policy = excluded.retention_policy, legal_hold_until = excluded.legal_hold_until,
    deletion_state = excluded.deletion_state, updated_at = excluded.updated_at;
ALTER TABLE public.privacy_states ENABLE TRIGGER capture_privacy_takedown;
UPDATE public.privacy_installation SET revision = (SELECT revision FROM recovery_input);

ALTER TABLE public.privacy_backups DISABLE TRIGGER validate_backup;
INSERT INTO public.privacy_backups SELECT * FROM uatu_authority.privacy_backups ON CONFLICT DO NOTHING;
ALTER TABLE public.privacy_backups ENABLE TRIGGER validate_backup;
INSERT INTO public.privacy_backup_destructions SELECT * FROM uatu_authority.privacy_backup_destructions ON CONFLICT DO NOTHING;

DELETE FROM public.privacy_exports;
UPDATE public.persons SET display_name = NULL
WHERE id IN (SELECT person_id FROM public.privacy_redactions) AND display_name IS NOT NULL;
CREATE TEMP TABLE suppressed ON COMMIT DROP AS
SELECT person_id FROM public.privacy_states WHERE takedown_at IS NOT NULL;
CREATE TEMP TABLE fenced_jobs ON COMMIT DROP AS
SELECT person_id FROM suppressed
UNION SELECT o.person_id FROM public.identity_operations o JOIN suppressed s ON o.target_person_id = s.person_id
      WHERE o.kind IN ('merge','split');
UPDATE public.sync_runs SET status = 'canceled', finished_at = now()
WHERE person_id IN (SELECT person_id FROM fenced_jobs) AND status IN ('queued','running');
UPDATE public.jobs SET status = 'canceled', lease_owner = '', lease_expires_at = NULL,
    fencing_token = NULL, last_error = 'privacy recovery', updated_at = now()
WHERE person_id IN (SELECT person_id FROM fenced_jobs) AND status IN ('queued','running');
-- Match takedown without deleting retained links. Shared records require
-- separate review before publication; never erase the other owner's data.
UPDATE public.normalized_events SET is_current = false
WHERE is_current AND raw_event_id IN (
    SELECT n.raw_event_id FROM public.normalized_events n
    JOIN public.event_people ep ON ep.normalized_event_id = n.id
    JOIN suppressed s ON s.person_id = ep.person_id
    UNION SELECT raw_event_id FROM moved_events);

DO $$
BEGIN
    IF EXISTS (SELECT * FROM uatu_authority.privacy_revisions EXCEPT SELECT * FROM public.privacy_revisions)
       OR EXISTS (SELECT * FROM uatu_authority.identity_operations
                  WHERE kind IN ('takedown','retention','redact','delete','deletion_check','export','download')
                  EXCEPT SELECT * FROM public.identity_operations)
       OR EXISTS (SELECT * FROM uatu_authority.privacy_states EXCEPT SELECT * FROM public.privacy_states)
       OR EXISTS (SELECT * FROM uatu_authority.privacy_held_names EXCEPT SELECT * FROM public.privacy_held_names)
       OR EXISTS (SELECT * FROM uatu_authority.privacy_backups EXCEPT SELECT * FROM public.privacy_backups)
       OR EXISTS (SELECT * FROM uatu_authority.privacy_backup_destructions EXCEPT SELECT * FROM public.privacy_backup_destructions)
       OR EXISTS (SELECT 1 FROM public.privacy_exports)
       OR EXISTS (SELECT 1 FROM public.event_people ep JOIN suppressed USING (person_id)
                  JOIN public.normalized_events n ON n.id = ep.normalized_event_id WHERE n.is_current)
       OR EXISTS (SELECT 1 FROM public.jobs JOIN fenced_jobs USING (person_id) WHERE status IN ('queued','running'))
       OR EXISTS (SELECT 1 FROM public.sync_runs JOIN fenced_jobs USING (person_id) WHERE status IN ('queued','running'))
       OR EXISTS (SELECT 1 FROM public.normalized_events n JOIN moved_events e USING (raw_event_id)
                  WHERE n.is_current)
       OR EXISTS (SELECT 1 FROM public.normalized_events n JOIN public.event_people ep ON ep.normalized_event_id = n.id
                  JOIN public.privacy_ledger_claims c ON c.claim_id = ep.identity_claim_id
                  JOIN public.identity_assignments ia ON ia.identity_key_id = c.identity_key_id
                  JOIN suppressed s ON s.person_id = ia.person_id WHERE n.is_current)
       OR EXISTS (SELECT 1 FROM public.persons p JOIN public.privacy_redactions r ON p.id = r.person_id
                  WHERE p.display_name IS NOT NULL)
       OR EXISTS (SELECT 1 FROM uatu_authority.privacy_backup_inventory b JOIN recovery_input USING (backup_id)
                  WHERE b.expires_at <= clock_timestamp()) THEN
        RAISE EXCEPTION 'recovery verification failed';
    END IF;
END $$;
-- A new verification ID invalidates earlier approvals for this staging run.
-- A second pass must have the same staging instance, inputs and result.
CREATE TEMP TABLE recovery_result ON COMMIT DROP AS
SELECT installation_id, revision, backup_id, sha256, (SELECT count(*) FROM suppressed) AS suppressed_people,
       clock_timestamp() AS verified_at, NULL::uuid AS verification_id, false AS repeated FROM recovery_input;
DO $$
BEGIN
    IF (SELECT max(version) FROM public.schema_migrations) = 27 THEN
        IF EXISTS (SELECT 1 FROM uatu_authority.privacy_recovery_check)
           OR EXISTS (SELECT * FROM public.privacy_recovery_approvals
                      EXCEPT SELECT * FROM uatu_authority.privacy_recovery_approvals) THEN
            RAISE EXCEPTION 'inconsistent recovery approval history';
        END IF;
        INSERT INTO public.privacy_recovery_approvals SELECT * FROM uatu_authority.privacy_recovery_approvals
        ON CONFLICT (verification_id) DO NOTHING;
        INSERT INTO public.privacy_recovery_check AS prior
            (staging_id,verification_id,installation_id,revision,backup_id,sha256,suppressed_people,repeated,verified_at)
        SELECT instance_id,gen_random_uuid(),installation_id,revision,backup_id,sha256,suppressed_people,false,verified_at
        FROM recovery_result CROSS JOIN public.privacy_database_instance
        ON CONFLICT (singleton) DO UPDATE SET
            repeated = (prior.staging_id,prior.installation_id,prior.revision,prior.backup_id,prior.sha256,prior.suppressed_people)
                     = (excluded.staging_id,excluded.installation_id,excluded.revision,excluded.backup_id,excluded.sha256,excluded.suppressed_people),
            staging_id = excluded.staging_id, verification_id = excluded.verification_id,
            installation_id = excluded.installation_id, revision = excluded.revision, backup_id = excluded.backup_id,
            sha256 = excluded.sha256, suppressed_people = excluded.suppressed_people, verified_at = excluded.verified_at;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'missing staging instance';
        END IF;
        UPDATE recovery_result SET verification_id = c.verification_id, repeated = c.repeated
        FROM public.privacy_recovery_check c;
    END IF;
END $$;
SELECT installation_id, revision, backup_id, suppressed_people, verified_at, verification_id, repeated FROM recovery_result;
COMMIT;
