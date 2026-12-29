// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/commit"
	"github.com/project-uatu/backend/internal/event"
)

type minimalCommit struct {
	original uuid.UUID
	forge    uuid.UUID
	source   event.Source
	at       time.Time
	link     personLink
}

// Require agreement between stored actors, the actor index, assignments
// and the active normalization generation. Takedown can hide that generation
// without changing its version. Never publish a link from an older version.
func sharedCommitVersions(ctx context.Context, tx pgx.Tx, id, subject uuid.UUID) ([]minimalCommit, error) {
	var raw event.RawEvent
	if err := loadRawEvent(ctx, tx, id, &raw); err != nil {
		if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, ErrLegacyActorQuarantine) {
			return nil, nil
		}
		return nil, err
	}
	if raw.Kind != commit.Kind || raw.OccurredAt == nil || raw.PayloadSchemaVersion != 1 || len(raw.Actors) < 2 {
		return nil, nil
	}
	profile, found := ProfileForCommitSource(string(raw.Source))
	if !found {
		return nil, nil
	}
	var action uuid.UUID
	err := tx.QueryRow(ctx, `
		SELECT n.id FROM normalized_events n JOIN raw_event_normalization_state s USING (raw_event_id)
		WHERE n.raw_event_id = $1 AND n.normalizer_version = s.active_version AND s.pending_version IS NULL
		  AND n.action_key = 'authored' AND n.kind = 'commit_authored' AND n.occurred_at = $2
		  AND NOT EXISTS (SELECT 1 FROM normalization_jobs WHERE raw_event_id = $1 AND status NOT IN ('succeeded','canceled'))
		  AND NOT EXISTS (SELECT 1 FROM normalized_events other WHERE other.raw_event_id = $1
		                  AND (other.normalizer_version = s.active_version OR other.is_current) AND other.id <> n.id)
		  AND (SELECT count(*) FROM raw_event_actor_keys WHERE raw_event_id = $1) = $3
		  AND EXISTS (SELECT 1 FROM privacy_derived_events WHERE raw_event_id = $1 AND person_id = $4 AND NOT exclusive_owner)
		  AND NOT EXISTS (SELECT 1 FROM privacy_ledger_events e JOIN privacy_ledger l USING (revision)
		                  WHERE e.raw_event_id = $1 AND l.person_id <> $4)
		  AND NOT EXISTS (SELECT 1 FROM privacy_derived_events WHERE raw_event_id = $1 AND person_id <> $4)`,
		id, *raw.OccurredAt, len(raw.Actors), subject).Scan(&action)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("verify shared generation: %w", err)
	}
	var provider string
	if err := tx.QueryRow(ctx, `SELECT provider FROM forge_instances WHERE id = $1`, raw.ForgeInstanceID).Scan(&provider); err != nil {
		return nil, fmt.Errorf("load shared forge: %w", err)
	}
	if provider != profile.Provider {
		return nil, nil
	}
	values, err := normalizeRawEventActors(provider, raw.Actors)
	if err != nil {
		return nil, err
	}
	seen := make(map[uuid.UUID]bool)
	var versions []minimalCommit
	for i, actor := range raw.Actors {
		if actor.Role != "author" && actor.Role != "co_author" {
			return nil, nil
		}
		link := personLink{role: actor.Role}
		err := tx.QueryRow(ctx, `
			SELECT ia.person_id,ia.claim_id FROM raw_event_actor_keys a
			JOIN identity_keys k ON k.kind = a.kind AND k.normalized_value = a.normalized_value
			    AND k.forge_instance_id IS NOT DISTINCT FROM $3::uuid
			JOIN identity_assignments ia ON ia.identity_key_id = k.id
			JOIN persons p ON p.id = ia.person_id AND p.merged_into IS NULL
			WHERE a.raw_event_id = $1 AND a.kind = $2 AND a.forge_instance_id = coalesce($3,$5)
			  AND a.normalized_value = $4
			  AND NOT EXISTS (SELECT 1 FROM identity_claims c WHERE c.identity_key_id = k.id AND c.person_id <> ia.person_id)
			  AND (ia.person_id = $6 OR (
			      NOT EXISTS (SELECT 1 FROM privacy_states ps WHERE ps.person_id = ia.person_id
			                  AND (ps.takedown_at IS NOT NULL OR ps.legal_hold_until > statement_timestamp() OR ps.deletion_state <> 'active'))
			      AND EXISTS (SELECT 1 FROM event_people ep WHERE ep.normalized_event_id = $7
			                  AND ep.person_id = ia.person_id AND ep.identity_claim_id = ia.claim_id
			                  AND ep.role = $8 AND ep.occurred_at = $9)))`,
			id, actor.Key.IdentityKey.Kind, actor.Key.ForgeInstanceID, values[i], uuid.Nil,
			subject, action, actor.Role, *raw.OccurredAt).Scan(&link.personID, &link.claimID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, nil
		}
		if err != nil {
			return nil, fmt.Errorf("verify shared actor: %w", err)
		}
		if seen[link.personID] {
			return nil, nil
		}
		seen[link.personID] = true
		if link.personID != subject {
			versions = append(versions, minimalCommit{id, raw.ForgeInstanceID, raw.Source, *raw.OccurredAt, link})
		}
	}
	// A contributor present only in a historical generation needs review.
	var consistent bool
	err = tx.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM event_people WHERE normalized_event_id = $1) = $2
		  AND NOT EXISTS (SELECT 1 FROM normalized_events n JOIN event_people ep ON ep.normalized_event_id = n.id
		                  WHERE n.raw_event_id = $3 AND NOT EXISTS (
		                      SELECT 1 FROM event_people current_link WHERE current_link.normalized_event_id = $1
		                      AND current_link.person_id = ep.person_id AND current_link.identity_claim_id = ep.identity_claim_id
		                      AND current_link.role = ep.role))`, action, len(versions), id).Scan(&consistent)
	if err != nil {
		return nil, fmt.Errorf("check shared claim history: %w", err)
	}
	if !seen[subject] || !consistent {
		return nil, nil
	}
	return versions, nil
}

func (v minimalCommit) save(ctx context.Context, tx pgx.Tx) error {
	raw, action := uuid.New(), uuid.New()
	_, err := tx.Exec(ctx, `
		INSERT INTO raw_events (id,forge_instance_id,external_id,source_key,kind,occurred_at,payload,payload_schema_version)
		VALUES ($1,$2,'minimal:' || $1::uuid::text,$3,'minimal_commit',$4,'{}',1)`, raw, v.forge, v.source, v.at)
	if err != nil {
		return fmt.Errorf("create minimal commit: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO normalized_events (id,raw_event_id,normalizer_version,action_key,kind,occurred_at)
		VALUES ($1,$2,1,'authored','commit_authored',$3)`, action, raw, v.at); err != nil {
		return fmt.Errorf("retain commit action: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO event_people (normalized_event_id,person_id,role,occurred_at,identity_claim_id)
		VALUES ($1,$2,$3,$4,$5)`, action, v.link.personID, v.link.role, v.at, v.link.claimID); err != nil {
		return fmt.Errorf("retain commit contributor: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO privacy_commit_versions (raw_event_id,original_id,person_id) VALUES ($1,$2,$3)`,
		raw, v.original, v.link.personID); err != nil {
		return fmt.Errorf("record commit replacement: %w", err)
	}
	return nil
}
