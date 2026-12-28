-- Run as the recovery operator on the final isolated copy, never staging.
-- The ticket and final authority values must come from outside this database.
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL search_path = pg_catalog, pg_temp, public;
SET LOCAL lock_timeout = '10s';
SET LOCAL statement_timeout = '15min';
SELECT pg_advisory_xact_lock(x'554154554C494E4B'::bigint);
LOCK TABLE public.privacy_installation, public.privacy_runtime, public.privacy_recovery_check,
           public.privacy_backups, public.privacy_backup_destructions IN ACCESS EXCLUSIVE MODE;
CREATE TEMP TABLE approval_input ON COMMIT DROP AS
SELECT :'verification_id'::uuid AS verification_id, :'ticket_id'::uuid AS ticket_id, :'instance_id'::uuid AS instance_id,
       :'installation_id'::uuid AS installation_id, :'revision'::bigint AS revision,
       :'backup_id'::uuid AS backup_id, :'sha256'::text AS sha256;
DO $$
BEGIN
    IF to_regnamespace('uatu_authority') IS NOT NULL
       OR (SELECT max(version) <> 27 OR count(*) <> 27 FROM public.schema_migrations)
       OR EXISTS (SELECT 1 FROM public.privacy_exports)
       OR EXISTS (SELECT 1 FROM public.jobs j JOIN public.privacy_states p USING (person_id)
                  WHERE p.takedown_at IS NOT NULL AND j.status IN ('queued','running'))
       OR EXISTS (SELECT 1 FROM public.sync_runs s JOIN public.privacy_states p USING (person_id)
                  WHERE p.takedown_at IS NOT NULL AND s.status IN ('queued','running'))
       OR EXISTS (SELECT 1 FROM public.event_people ep JOIN public.privacy_states p USING (person_id)
                  JOIN public.normalized_events n ON n.id = ep.normalized_event_id
                  WHERE p.takedown_at IS NOT NULL AND n.is_current) THEN
        RAISE EXCEPTION 'database is not eligible for approval';
    END IF;
    INSERT INTO public.privacy_recovery_approvals
        (verification_id,installation_id,revision,backup_id,instance_id,ticket_id)
    SELECT c.verification_id,c.installation_id,c.revision,c.backup_id,d.instance_id,i.ticket_id
    FROM approval_input i JOIN public.privacy_recovery_check c
        USING (verification_id,installation_id,revision,backup_id,sha256)
    JOIN public.privacy_installation h USING (installation_id,revision)
    JOIN public.privacy_backup_inventory b USING (backup_id,installation_id,sha256)
    CROSS JOIN public.privacy_database_instance d
    WHERE c.repeated AND c.staging_id <> d.instance_id AND d.instance_id = i.instance_id AND b.status = 'available'
      AND b.expires_at > clock_timestamp() AND c.verified_at <= clock_timestamp()
      AND c.suppressed_people = (SELECT count(*) FROM public.privacy_states WHERE takedown_at IS NOT NULL)
      AND c.revision = (SELECT count(*) FROM public.privacy_revisions)
      AND c.revision = (SELECT count(DISTINCT revision) FROM public.privacy_revisions)
      AND c.revision = (SELECT coalesce(max(revision),0) FROM public.privacy_revisions);
    IF NOT FOUND THEN
        RAISE EXCEPTION 'recovery verification or authority mismatch';
    END IF;
    UPDATE public.privacy_runtime SET instance_id = (SELECT instance_id FROM public.privacy_database_instance);
    DELETE FROM public.privacy_recovery_check;
    IF NOT (SELECT admitted FROM public.privacy_runtime_status) THEN
        RAISE EXCEPTION 'runtime remains fenced';
    END IF;
END $$;
SELECT verification_id, ticket_id, instance_id, approved_by, approved_at
FROM public.privacy_recovery_approvals WHERE ticket_id = :'ticket_id'::uuid;
COMMIT;
