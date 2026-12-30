// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Each statement removes at most one page. Process children before parents
// so a single job cannot cascade through an unbounded number of scan gaps.
var derivedCleanupSteps = []string{
	`DELETE FROM collection_scan_gaps WHERE ctid IN (
	    SELECT g.ctid FROM collection_scan_gaps g JOIN jobs j ON j.id = g.job_id WHERE j.person_id = $1 LIMIT $2)`,
	`DELETE FROM job_idempotency_keys WHERE ctid IN (
	    SELECT ctid FROM job_idempotency_keys WHERE person_id = $1 LIMIT $2)`,
	`DELETE FROM rate_limit_reservations WHERE ctid IN (
	    SELECT r.ctid FROM rate_limit_reservations r JOIN jobs j ON j.id = r.job_id WHERE j.person_id = $1 LIMIT $2)`,
	`DELETE FROM jobs WHERE id IN (SELECT id FROM jobs WHERE person_id = $1 LIMIT $2)`,
	`DELETE FROM sync_coverage WHERE id IN (SELECT id FROM sync_coverage WHERE person_id = $1 LIMIT $2)`,
	`DELETE FROM sync_runs WHERE id IN (SELECT id FROM sync_runs WHERE person_id = $1 LIMIT $2)`,
	`DELETE FROM checkpoints WHERE ctid IN (SELECT ctid FROM checkpoints WHERE person_id = $1 LIMIT $2)`,
	`DELETE FROM known_repositories WHERE ctid IN (SELECT ctid FROM known_repositories WHERE person_id = $1 LIMIT $2)`,
	`DELETE FROM contribution_counts WHERE id IN (SELECT id FROM contribution_counts WHERE person_id = $1 LIMIT $2)`,
	// Keep the opaque person ID for suppression and replay. A prior redaction
	// may already have removed the profile name.
	`UPDATE persons SET display_name = NULL, updated_at = clock_timestamp()
	 WHERE id IN (SELECT id FROM persons WHERE id = $1 AND display_name IS NOT NULL LIMIT $2)`,
}

type cleanupEvent struct {
	id        uuid.UUID
	exclusive bool
}

// Use the original takedown scope even if re-normalization has already
// removed links. An unassigned actor cannot prove exclusive ownership.
func derivedPage(ctx context.Context, tx pgx.Tx, person uuid.UUID, limit int) ([]cleanupEvent, bool, error) {
	rows, err := tx.Query(ctx, `
		WITH scope AS (
		    SELECT e.raw_event_id FROM privacy_ledger l JOIN privacy_ledger_events e USING (revision)
		    WHERE l.person_id = $1 AND l.policy_version = 1
		    UNION
		    SELECT n.raw_event_id FROM event_people ep JOIN normalized_events n ON n.id = ep.normalized_event_id
		    WHERE ep.person_id = $1
		    UNION
		    SELECT raw_event_id FROM privacy_commit_versions WHERE person_id = $1
		), page AS (
		    SELECT raw_event_id FROM scope s
		    WHERE NOT EXISTS (SELECT 1 FROM privacy_derived_events d
		                      WHERE d.person_id = $1 AND d.raw_event_id = s.raw_event_id)
		    ORDER BY raw_event_id LIMIT $2
		)
		SELECT p.raw_event_id,
		       EXISTS (SELECT 1 FROM normalized_events n JOIN event_people ep ON ep.normalized_event_id = n.id
		               WHERE n.raw_event_id = p.raw_event_id AND ep.person_id <> $1)
		       OR EXISTS (SELECT 1 FROM privacy_ledger_events e JOIN privacy_ledger l USING (revision)
		                  WHERE e.raw_event_id = p.raw_event_id AND l.person_id <> $1) AS shared,
		       count(a.raw_event_id), count(ia.person_id), count(*) FILTER (WHERE ia.person_id = $1),
		       (SELECT CASE WHEN jsonb_typeof(r.actor_keys) = 'array' THEN jsonb_array_length(r.actor_keys) END
		        FROM raw_events r WHERE r.id = p.raw_event_id),
		       (SELECT person_id FROM privacy_commit_versions WHERE raw_event_id = p.raw_event_id)
		FROM page p
		LEFT JOIN raw_event_actor_keys a ON a.raw_event_id = p.raw_event_id
		LEFT JOIN identity_keys k ON k.kind = a.kind AND k.normalized_value = a.normalized_value
		    AND coalesce(k.forge_instance_id, '00000000-0000-0000-0000-000000000000'::uuid) = a.forge_instance_id
		LEFT JOIN identity_assignments ia ON ia.identity_key_id = k.id
		GROUP BY p.raw_event_id`, person, limit)
	if err != nil {
		return nil, false, fmt.Errorf("select derived scope: %w", err)
	}
	defer rows.Close()
	var page []cleanupEvent
	for rows.Next() {
		var item cleanupEvent
		var shared bool
		var actors, assigned, owned int64
		var recorded *int64
		var owner *uuid.UUID
		if err := rows.Scan(&item.id, &shared, &actors, &assigned, &owned, &recorded, &owner); err != nil {
			return nil, false, fmt.Errorf("read derived scope: %w", err)
		}
		if owner != nil {
			if *owner != person || shared || actors != 0 || recorded == nil || *recorded != 0 {
				return nil, true, nil
			}
			page = append(page, cleanupEvent{id: item.id, exclusive: true})
			continue
		}
		if !shared && (actors == 0 || recorded == nil || *recorded != actors || assigned != actors || owned == 0) {
			return nil, true, nil
		}
		item.exclusive = !shared && owned == actors
		page = append(page, item)
	}
	if err := rows.Err(); err != nil {
		return nil, false, fmt.Errorf("iterate derived scope: %w", err)
	}
	return page, false, nil
}

// The caller must hold the identity and person locks through ExecuteIdentityOperation.
func cleanupDerivedTx(ctx context.Context, tx pgx.Tx, op *IdentityOperation, version int64, limit int) (string, error) {
	if op.Kind != IdentityOperationDelete || limit < 1 || limit > 100 {
		return "", errors.New("invalid derived cleanup operation")
	}
	var outcome string
	var current *int64
	var complete bool
	err := tx.QueryRow(ctx, `
		SELECT outcome, policy_version, EXISTS (
		    SELECT 1 FROM privacy_derived_batches WHERE person_id = $1 AND complete)
		FROM privacy_deletion_schedule WHERE person_id = $1`, op.PersonID).Scan(&outcome, &current, &complete)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("check derived deadline: %w", err)
	}
	if current == nil || *current != version {
		return "", ErrIdentityConflict
	}
	if complete {
		return "derived_complete", nil
	}
	if outcome != "due" {
		return outcome, nil
	}
	page, review, err := derivedPage(ctx, tx, op.PersonID, limit)
	if err != nil {
		return "", err
	}
	if review {
		return "review_required", nil
	}
	remaining := limit - len(page)
	for _, stmt := range derivedCleanupSteps {
		if remaining == 0 {
			break
		}
		tag, err := tx.Exec(ctx, stmt, op.PersonID, remaining)
		if err != nil {
			return "", fmt.Errorf("remove derived collection state: %w", err)
		}
		remaining -= int(tag.RowsAffected())
	}
	// A full page requires another attempt to prove exhaustion.
	complete = remaining > 0
	tag, err := tx.Exec(ctx, `
		WITH head AS (
		    UPDATE privacy_installation SET revision = revision + 1 RETURNING installation_id, revision
		)
		INSERT INTO privacy_derived_batches (installation_id, revision, person_id, policy_version, operation_id, complete)
		SELECT installation_id, revision, $1, $2, $3, $4 FROM head`, op.PersonID, version, op.ID, complete)
	if err != nil {
		return "", fmt.Errorf("record derived batch: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return "", errors.New("missing privacy installation")
	}
	for _, item := range page {
		if _, err := tx.Exec(ctx, `
			INSERT INTO privacy_derived_events (person_id, raw_event_id, operation_id, exclusive_owner)
			VALUES ($1, $2, $3, $4)`, op.PersonID, item.id, op.ID, item.exclusive); err != nil {
			return "", fmt.Errorf("record derived event disposition: %w", err)
		}
		if item.exclusive {
			// Cascades only to this event's associations. Retain the raw
			// evidence and actor index for the separate raw stage.
			_, err = tx.Exec(ctx, `DELETE FROM normalized_events WHERE raw_event_id = $1`, item.id)
		} else {
			_, err = tx.Exec(ctx, `
				DELETE FROM event_people ep USING normalized_events n
				WHERE ep.normalized_event_id = n.id AND n.raw_event_id = $1 AND ep.person_id = $2`, item.id, op.PersonID)
		}
		if err != nil {
			return "", fmt.Errorf("remove derived associations: %w", err)
		}
	}
	if complete {
		return "derived_complete", nil
	}
	return "more", nil
}
