-- Soft-retirement for audited person merges (ADR 0017).
ALTER TABLE persons
    ADD COLUMN merged_into UUID REFERENCES persons(id) ON DELETE RESTRICT,
    ADD CONSTRAINT persons_not_merged_into_self CHECK (merged_into IS NULL OR merged_into <> id);

CREATE INDEX persons_merged_into_idx ON persons (merged_into) WHERE merged_into IS NOT NULL;
