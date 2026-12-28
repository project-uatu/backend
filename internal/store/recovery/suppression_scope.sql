-- Recompute from the local copy inside each fenced transaction.
CREATE TEMP TABLE suppressed ON COMMIT DROP AS
SELECT person_id FROM public.privacy_states WHERE takedown_at IS NOT NULL;
CREATE TEMP TABLE fenced_jobs ON COMMIT DROP AS
SELECT person_id FROM suppressed
UNION SELECT o.person_id FROM public.identity_operations o JOIN suppressed s ON o.target_person_id = s.person_id
      WHERE o.kind IN ('merge','split');
