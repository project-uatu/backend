// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/project-uatu/backend/internal/event"
)

// Keep destructive execution confined to disposable databases. The identity
// operation serializes policy changes; the table locks also fence collectors
// which can update an original without changing any identity assignment.
func eraseRawTx(ctx context.Context, tx pgx.Tx, op *IdentityOperation, version int64, limit int) (string, error) {
	if op.Kind != IdentityOperationDelete || limit < 1 || limit > 100 {
		return "", errors.New("invalid raw erasure operation")
	}
	if _, err := tx.Exec(ctx, `LOCK TABLE raw_events, raw_event_actor_keys, identity_keys,
		identity_claims, source_accounts IN SHARE ROW EXCLUSIVE MODE`); err != nil {
		return "", fmt.Errorf("fence raw writes: %w", err)
	}
	var outcome string
	var current *int64
	var complete bool
	err := tx.QueryRow(ctx, `
		SELECT outcome, policy_version, EXISTS (
		    SELECT 1 FROM privacy_raw_batches WHERE person_id = $1 AND complete)
		FROM privacy_raw_deadlines WHERE person_id = $1`, op.PersonID).Scan(&outcome, &current, &complete)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", fmt.Errorf("check raw deadline: %w", err)
	}
	if current == nil || *current != version {
		return "", ErrIdentityConflict
	}
	if complete {
		return "raw_complete", nil
	}
	if outcome != "due" {
		return outcome, nil
	}
	// Never cascade into another person's claims or infer ownership of a
	// proposed identifier. Late discoveries need a new scope review.
	var review bool
	err = tx.QueryRow(ctx, `
		WITH keys AS (
		    SELECT DISTINCT k.* FROM identity_keys k JOIN identity_claims c ON c.identity_key_id = k.id
		    WHERE c.person_id = $1
		)
		SELECT EXISTS (SELECT 1 FROM keys k WHERE
		    EXISTS (SELECT 1 FROM identity_claims c WHERE c.identity_key_id = k.id AND c.person_id <> $1)
		    OR NOT EXISTS (SELECT 1 FROM privacy_ledger_claims c JOIN privacy_ledger l USING (revision)
		                   WHERE l.person_id = $1 AND c.person_id = $1 AND c.identity_key_id = k.id))
		OR EXISTS (SELECT 1 FROM keys k JOIN raw_event_actor_keys a
		           ON a.kind = k.kind AND a.normalized_value = k.normalized_value
		           AND a.forge_instance_id = coalesce(k.forge_instance_id, $2)
		           WHERE NOT EXISTS (SELECT 1 FROM privacy_derived_events d
		                             WHERE d.person_id = $1 AND d.raw_event_id = a.raw_event_id))
		OR EXISTS (SELECT 1 FROM privacy_ledger_claims c JOIN privacy_ledger l USING (revision)
		           WHERE l.person_id = $1 AND c.person_id = $1
		             AND NOT EXISTS (SELECT 1 FROM keys k WHERE k.id = c.identity_key_id)
		             AND NOT EXISTS (SELECT 1 FROM privacy_raw_removals r
		                             WHERE r.category = 'identity' AND r.record_id = c.identity_key_id))
		OR EXISTS (SELECT 1 FROM source_accounts s WHERE s.person_id = $1 AND
		           (NOT EXISTS (SELECT 1 FROM keys k WHERE k.forge_instance_id = s.forge_instance_id
		                        AND k.kind = 'account_id' AND k.normalized_value = s.account_id)
		            OR NOT EXISTS (SELECT 1 FROM keys k WHERE k.forge_instance_id = s.forge_instance_id
		                           AND k.kind = 'login' AND k.normalized_value = lower(s.login))))
		OR EXISTS (SELECT 1 FROM event_people WHERE person_id = $1)`, op.PersonID, uuid.Nil).Scan(&review)
	if err != nil {
		return "", fmt.Errorf("verify raw scope: %w", err)
	}
	if review {
		return "review_required", nil
	}
	// Prefer exclusive records so a held shared original cannot occupy
	// the first slot forever. Every record still needs fresh owner checks.
	rows, err := tx.Query(ctx, `
		SELECT raw_event_id FROM privacy_derived_events d WHERE person_id = $1
		AND NOT EXISTS (SELECT 1 FROM privacy_raw_removals r
		                WHERE r.category = 'event' AND r.record_id = d.raw_event_id)
		ORDER BY d.exclusive_owner DESC, d.raw_event_id LIMIT $2`, op.PersonID, limit)
	if err != nil {
		return "", fmt.Errorf("select raw page: %w", err)
	}
	page, err := pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
	if err != nil {
		return "", fmt.Errorf("read raw page: %w", err)
	}
	ids := make([]uuid.UUID, 0, len(page))
	var versions []minimalCommit
	for _, id := range page {
		ok, err := rawOwnersDue(ctx, tx, id)
		if err != nil {
			return "", err
		}
		if ok {
			ids = append(ids, id)
			continue
		}
		keep, err := sharedCommitVersions(ctx, tx, id, op.PersonID)
		if err != nil {
			return "", err
		}
		if len(keep) == 0 {
			continue
		}
		ids = append(ids, id)
		versions = append(versions, keep...)
	}
	// Blocked originals stay in the next page. Only an empty candidate
	// query permits removing accounts or keys, or recording completion.
	if len(page) != 0 && len(ids) == 0 {
		return "review_required", nil
	}
	// Record removals and their parent batch atomically. A separate empty
	// pass proves exhaustion, including after an interrupted full page.
	var accounts, keys []uuid.UUID
	if len(page) == 0 {
		err = tx.QueryRow(ctx, `
			SELECT ARRAY(SELECT forge_instance_id FROM source_accounts WHERE person_id = $1 ORDER BY 1 LIMIT $2),
			       ARRAY(SELECT DISTINCT identity_key_id FROM identity_claims WHERE person_id = $1 ORDER BY 1 LIMIT $2)`,
			op.PersonID, limit).Scan(&accounts, &keys)
		if err != nil {
			return "", fmt.Errorf("select identity page: %w", err)
		}
		if len(accounts) > 0 {
			keys = nil
		}
	}
	complete = len(ids)+len(accounts)+len(keys) == 0
	tag, err := tx.Exec(ctx, `
		WITH head AS (
		    UPDATE privacy_installation SET revision = revision + 1 RETURNING installation_id, revision
		)
		INSERT INTO privacy_raw_batches (installation_id,revision,person_id,policy_version,operation_id,complete)
		SELECT installation_id,revision,$1,$2,$3,$4 FROM head`, op.PersonID, version, op.ID, complete)
	if err != nil {
		return "", fmt.Errorf("record raw batch: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return "", errors.New("missing privacy installation")
	}
	if complete {
		return "raw_complete", nil
	}
	if len(accounts) > 0 {
		_, err = tx.Exec(ctx, `
			WITH removed AS (DELETE FROM source_accounts WHERE person_id = $1 AND forge_instance_id = ANY($2) RETURNING *)
			INSERT INTO privacy_raw_removals
			SELECT $3,'account',k.id,privacy_fingerprint(s.forge_instance_id,'account_id',s.account_id)
			FROM removed s JOIN identity_keys k ON k.forge_instance_id = s.forge_instance_id
			    AND k.kind = 'account_id' AND k.normalized_value = s.account_id`, op.PersonID, accounts, op.ID)
	} else if len(ids) > 0 {
		for _, version := range versions {
			if err := version.save(ctx, tx); err != nil {
				return "", err
			}
		}
		_, err = tx.Exec(ctx, `
			WITH removed AS (DELETE FROM raw_events WHERE id = ANY($1) RETURNING *)
			INSERT INTO privacy_raw_removals
			SELECT $2,'event',id,privacy_fingerprint(forge_instance_id,'event',external_id) FROM removed`, ids, op.ID)
	} else {
		_, err = tx.Exec(ctx, `
			WITH removed AS (DELETE FROM identity_keys WHERE id = ANY($1) RETURNING *)
			INSERT INTO privacy_raw_removals
			SELECT $2,'identity',id,privacy_fingerprint(forge_instance_id,kind,normalized_value) FROM removed`, keys, op.ID)
	}
	if err != nil {
		return "", fmt.Errorf("erase raw page: %w", err)
	}
	return "more", nil
}

// A shared original can be removed only once every recorded subject has
// finished derived cleanup and passed the raw deadline without a hold.
func rawOwnersDue(ctx context.Context, tx pgx.Tx, id uuid.UUID) (bool, error) {
	var raw event.RawEvent
	if err := loadRawEvent(ctx, tx, id, &raw); err != nil {
		if errors.Is(err, pgx.ErrNoRows) || errors.Is(err, ErrLegacyActorQuarantine) {
			return false, nil
		}
		return false, err
	}
	if len(raw.Actors) == 0 {
		var due bool
		err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM privacy_commit_versions v
			    JOIN privacy_derived_events d USING (raw_event_id,person_id)
			    JOIN privacy_raw_deadlines p USING (person_id)
			    WHERE v.raw_event_id = $1 AND d.exclusive_owner AND p.outcome = 'due'
			      AND NOT EXISTS (SELECT 1 FROM normalized_events WHERE raw_event_id = $1))`, id).Scan(&due)
		if err != nil {
			return false, fmt.Errorf("verify minimal commit deadline: %w", err)
		}
		return due, nil
	}
	var provider string
	if err := tx.QueryRow(ctx, `SELECT provider FROM forge_instances WHERE id = $1`, raw.ForgeInstanceID).Scan(&provider); err != nil {
		return false, fmt.Errorf("load raw provider: %w", err)
	}
	values, err := normalizeRawEventActors(provider, raw.Actors)
	if err != nil {
		return false, err
	}
	type actorKey struct {
		scope       uuid.UUID
		kind, value string
	}
	seen := make(map[actorKey]bool)
	for i, actor := range raw.Actors {
		key := actorKey{kind: string(actor.Key.IdentityKey.Kind), value: values[i]}
		if actor.Key.ForgeInstanceID != nil {
			key.scope = *actor.Key.ForgeInstanceID
		}
		seen[key] = true
		var assigned bool
		err := tx.QueryRow(ctx, `
			SELECT EXISTS (SELECT 1 FROM raw_event_actor_keys a
			    JOIN identity_keys k ON k.kind = a.kind AND k.normalized_value = a.normalized_value
			        AND k.forge_instance_id IS NOT DISTINCT FROM $3::uuid
			    JOIN identity_assignments ia ON ia.identity_key_id = k.id
			    JOIN privacy_derived_events d ON d.person_id = ia.person_id AND d.raw_event_id = a.raw_event_id
			    WHERE a.raw_event_id = $1 AND a.kind = $2 AND a.forge_instance_id = coalesce($3,$5)
			      AND a.normalized_value = $4
			      AND NOT EXISTS (SELECT 1 FROM identity_claims c WHERE c.identity_key_id = k.id AND c.person_id <> ia.person_id))`,
			id, actor.Key.IdentityKey.Kind, actor.Key.ForgeInstanceID, values[i], uuid.Nil).Scan(&assigned)
		if err != nil {
			return false, fmt.Errorf("verify raw actor: %w", err)
		}
		if !assigned {
			return false, nil
		}
	}
	var ok bool
	err = tx.QueryRow(ctx, `
		WITH owners AS (
		    SELECT person_id FROM privacy_derived_events WHERE raw_event_id = $1
		    UNION SELECT l.person_id FROM privacy_ledger_events e JOIN privacy_ledger l USING (revision)
		          WHERE e.raw_event_id = $1
		)
		SELECT (SELECT count(*) FROM raw_event_actor_keys WHERE raw_event_id = $1) = $2
		AND ((SELECT count(*) FROM owners) > 1 OR EXISTS (
		    SELECT 1 FROM privacy_derived_events WHERE raw_event_id = $1 AND exclusive_owner))
		AND NOT EXISTS (SELECT 1 FROM normalized_events n JOIN event_people ep ON ep.normalized_event_id = n.id
		                WHERE n.raw_event_id = $1)
		AND NOT EXISTS (SELECT 1 FROM owners o LEFT JOIN privacy_raw_deadlines d USING (person_id)
		                WHERE d.outcome IS DISTINCT FROM 'due' OR NOT EXISTS (
		                    SELECT 1 FROM privacy_derived_events e WHERE e.person_id = o.person_id AND e.raw_event_id = $1))`,
		id, len(seen)).Scan(&ok)
	if err != nil {
		return false, fmt.Errorf("verify shared deadlines: %w", err)
	}
	return ok, nil
}
