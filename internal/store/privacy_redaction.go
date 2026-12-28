// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// ErrInvalidRedaction identifies an invalid redaction request.
var ErrInvalidRedaction = errors.New("invalid privacy redaction")

// RedactionResult omits the name and the identities of revoked exports.
type RedactionResult struct {
	OperationID    uuid.UUID `json:"operation_id"`
	RevokedExports int64     `json:"revoked_exports"`
}

// RedactPrivacyCopies clears the shared profile name and revokes existing
// downloads under the same locks used by export creation and hold changes.
func (s *Store) RedactPrivacyCopies(ctx context.Context, op IdentityOperationInput, reason string) (RedactionResult, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	reason = strings.TrimSpace(reason)
	if reason == "" || len(reason) > 500 || strings.ContainsRune(reason, 0) ||
		op.PersonID == uuid.Nil || op.TargetPersonID != uuid.Nil || (op.Kind != "" && op.Kind != IdentityOperationRedact) {
		return RedactionResult{}, false, ErrInvalidRedaction
	}
	request, err := json.Marshal(map[string]string{"reason": reason})
	if err != nil {
		return RedactionResult{}, false, fmt.Errorf("encode redaction reason: %w", err)
	}
	op.Kind, op.Request, op.Evidence = IdentityOperationRedact, request, request
	result, err := s.ExecuteIdentityOperation(ctx, op, redactPrivacyCopiesTx)
	if err != nil {
		return RedactionResult{}, false, err
	}
	var receipt RedactionResult
	if err := json.Unmarshal(result.Operation.Result, &receipt); err != nil {
		return RedactionResult{}, false, fmt.Errorf("decode redaction result: %w", err)
	}
	return receipt, result.Replayed, nil
}

func redactPrivacyCopiesTx(ctx context.Context, tx pgx.Tx, op *IdentityOperation) (json.RawMessage, error) {
	tag, err := tx.Exec(ctx, `
		WITH head AS (
		    UPDATE privacy_installation SET revision = revision + 1 RETURNING installation_id, revision
		)
		INSERT INTO privacy_redactions (installation_id, revision, person_id, operation_id)
		SELECT installation_id, revision, $1, $2 FROM head`, op.PersonID, op.ID)
	if err != nil {
		return nil, fmt.Errorf("record privacy redaction: %w", err)
	}
	if tag.RowsAffected() != 1 {
		return nil, errors.New("missing privacy installation")
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO privacy_held_names (operation_id, display_name)
		SELECT $2, p.display_name FROM persons p JOIN privacy_states ps ON ps.person_id = p.id
		WHERE p.id = $1 AND p.display_name IS NOT NULL AND ps.legal_hold_until > clock_timestamp()`,
		op.PersonID, op.ID); err != nil {
		return nil, fmt.Errorf("preserve held display name: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		UPDATE persons SET display_name = NULL, updated_at = clock_timestamp()
		WHERE id = $1 AND display_name IS NOT NULL`, op.PersonID); err != nil {
		return nil, fmt.Errorf("redact profile name: %w", err)
	}
	revoked, err := tx.Exec(ctx, `DELETE FROM privacy_exports WHERE person_id = $1`, op.PersonID)
	if err != nil {
		return nil, fmt.Errorf("revoke private exports: %w", err)
	}
	return json.Marshal(RedactionResult{OperationID: op.ID, RevokedExports: revoked.RowsAffected()})
}
