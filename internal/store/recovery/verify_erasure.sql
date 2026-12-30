-- Local invariants must hold both after replay and on the isolated
-- final copy. Only reconciliation has access to the independent authority.
DO $$
BEGIN
    IF EXISTS (SELECT 1 FROM public.privacy_exports)
       OR EXISTS (SELECT 1 FROM public.event_people ep JOIN suppressed USING (person_id)
                  JOIN public.normalized_events n ON n.id = ep.normalized_event_id WHERE n.is_current)
       OR EXISTS (SELECT 1 FROM public.jobs JOIN fenced_jobs USING (person_id) WHERE status IN ('queued','running'))
       OR EXISTS (SELECT 1 FROM public.sync_runs JOIN fenced_jobs USING (person_id) WHERE status IN ('queued','running'))
       OR EXISTS (SELECT 1 FROM public.normalized_events n JOIN public.event_people ep ON ep.normalized_event_id = n.id
                  JOIN public.privacy_ledger_claims c ON c.claim_id = ep.identity_claim_id
                  JOIN public.identity_assignments ia ON ia.identity_key_id = c.identity_key_id
                  JOIN suppressed s ON s.person_id = ia.person_id WHERE n.is_current)
       OR EXISTS (SELECT 1 FROM public.persons p JOIN public.privacy_redactions r ON p.id = r.person_id
                  WHERE p.display_name IS NOT NULL) THEN
        RAISE EXCEPTION 'recovery verification failed';
    END IF;
    IF EXISTS (SELECT 1 FROM public.privacy_ledger GROUP BY person_id HAVING count(*) <> max(policy_version))
       OR EXISTS (SELECT 1 FROM public.privacy_revisions r
               LEFT JOIN public.identity_operations o ON o.id = r.operation_id
               WHERE o.person_id IS DISTINCT FROM r.person_id OR o.kind IS DISTINCT FROM r.kind)
       OR EXISTS (SELECT 1 FROM public.privacy_states ps
                  FULL JOIN (SELECT DISTINCT ON (person_id) * FROM public.privacy_ledger
                             ORDER BY person_id, policy_version DESC) l USING (person_id)
                  WHERE ps.takedown_at IS DISTINCT FROM l.takedown_at
                     OR ps.legal_hold_until IS DISTINCT FROM l.legal_hold_until
                     OR (l.revision IS NOT NULL AND (ps.deletion_state <> l.deletion_state
                         OR ps.retention_policy <> jsonb_build_object('derived_days', l.derived_days,
                            'raw_days', l.raw_days, 'backup_days', l.backup_days, 'audit_days', l.audit_days)))) THEN
        RAISE EXCEPTION 'privacy decision lacks matching state or audit';
    END IF;
    IF (SELECT max(version) FROM public.schema_migrations) >= 23 THEN
        IF EXISTS (SELECT 1 FROM public.privacy_derived_events d
                      JOIN public.normalized_events n USING (raw_event_id)
                      LEFT JOIN public.event_people ep ON ep.normalized_event_id = n.id
                      WHERE d.exclusive_owner OR ep.person_id = d.person_id)
           OR EXISTS (SELECT 1 FROM public.privacy_derived_batches b WHERE b.complete AND (
               EXISTS (SELECT 1 FROM public.persons WHERE id = b.person_id AND display_name IS NOT NULL)
               OR EXISTS (SELECT 1 FROM public.event_people WHERE person_id = b.person_id)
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
        -- Compare ledger revisions, not timestamps or policy versions: a hold
        -- and release can advance the policy between two valid stages.
        IF EXISTS (SELECT 1 FROM public.privacy_raw_batches r
                   WHERE NOT EXISTS (SELECT 1 FROM public.privacy_derived_batches d
                                     WHERE d.person_id = r.person_id AND d.complete AND d.revision < r.revision)) THEN
            RAISE EXCEPTION 'invalid deletion stage order';
        END IF;
        IF EXISTS (SELECT 1 FROM public.raw_events e JOIN public.privacy_raw_removals r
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
        -- Minimization may precede raw completion. Expiration may not.
        IF EXISTS (SELECT 1 FROM public.privacy_audit_batches a
                   WHERE NOT EXISTS (SELECT 1 FROM public.privacy_derived_batches d
                                     WHERE d.person_id = a.person_id AND d.complete AND d.revision < a.revision)
                      OR (a.stage = 'expire' AND NOT EXISTS (
                          SELECT 1 FROM public.privacy_raw_batches r
                          WHERE r.person_id = a.person_id AND r.complete AND r.revision < a.revision))) THEN
            RAISE EXCEPTION 'invalid deletion stage order';
        END IF;
        IF EXISTS (SELECT 1 FROM public.privacy_audit_batches b
                      WHERE NOT EXISTS (SELECT 1 FROM public.privacy_audit_dispositions d
                                        WHERE d.operation_id = b.operation_id AND d.audit_id = b.operation_id))
           OR EXISTS (SELECT 1 FROM public.privacy_audit_dispositions d
                      JOIN public.privacy_audit_batches b USING (operation_id)
                      JOIN public.identity_operations o ON o.id = d.audit_id
                      WHERE o.person_id <> b.person_id OR o.key_fingerprint IS NULL
                         OR (d.stage = 'expire' AND o.created_at IS NOT NULL)
                         OR EXISTS (SELECT 1 FROM public.privacy_held_names h WHERE h.operation_id = o.id))
           OR EXISTS (SELECT 1 FROM public.identity_operations o WHERE o.key_fingerprint IS NOT NULL
                      AND NOT EXISTS (SELECT 1 FROM public.privacy_audit_dispositions d
                                      WHERE d.audit_id = o.id AND d.stage =
                                          CASE WHEN o.created_at IS NULL THEN 'expire' ELSE 'minimize' END)) THEN
            RAISE EXCEPTION 'audit retention differs or erased evidence remains';
        END IF;
    END IF;
    IF (SELECT max(version) FROM public.schema_migrations) >= 26 THEN
        IF EXISTS (
               SELECT 1 FROM public.privacy_commit_versions v
               LEFT JOIN public.raw_events r ON r.id = v.raw_event_id
               LEFT JOIN public.privacy_raw_removals x ON x.category = 'event' AND x.record_id = v.raw_event_id
               LEFT JOIN public.privacy_derived_events d USING (raw_event_id,person_id)
               WHERE (r.id IS NULL) <> (x.record_id IS NOT NULL)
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
                WHERE n.kind <> 'commit_authored' OR n.action_key <> 'authored'
                  OR n.title <> '' OR n.project <> '' OR n.url <> ''
                  OR (SELECT count(*) FROM public.event_people WHERE normalized_event_id = n.id) <> 1
                  OR NOT EXISTS (
                       SELECT 1 FROM public.event_people ep
                      JOIN public.identity_assignments ia ON ia.claim_id = ep.identity_claim_id AND ia.person_id = ep.person_id
                      WHERE ep.normalized_event_id = n.id AND ep.person_id = v.person_id
                        AND ep.occurred_at = n.occurred_at AND ep.role IN ('author','co_author'))) THEN
            RAISE EXCEPTION 'shared commit differs or contains restricted evidence';
        END IF;
    END IF;
    IF EXISTS (SELECT 1 FROM public.privacy_states ps
                  WHERE ps.deletion_state = 'deleted' AND (
                      EXISTS (SELECT 1 FROM public.identity_assignments ia WHERE ia.person_id = ps.person_id)
                       OR EXISTS (SELECT 1 FROM public.event_people ep WHERE ep.person_id = ps.person_id)
                      OR EXISTS (SELECT 1 FROM public.privacy_ledger l JOIN public.privacy_ledger_events e USING (revision)
                                 JOIN public.raw_events r ON r.id = e.raw_event_id WHERE l.person_id = ps.person_id))) THEN
        RAISE EXCEPTION 'unsupported post-backup erasure';
    END IF;
END $$;
