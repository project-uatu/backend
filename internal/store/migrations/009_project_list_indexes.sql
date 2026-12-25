-- Lets the organization project list read every event link in event order from
-- indexes alone. The event_people key keeps its columns and gains the claim.
ALTER TABLE event_people
    DROP CONSTRAINT event_people_pkey,
    ADD CONSTRAINT event_people_pkey PRIMARY KEY (normalized_event_id, person_id, role)
        INCLUDE (identity_claim_id);

CREATE INDEX normalized_events_current_project_idx
    ON normalized_events (id) INCLUDE (raw_event_id, project) WHERE is_current;

CREATE INDEX raw_events_forge_idx ON raw_events (id) INCLUDE (forge_instance_id);
