// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

const (
	exportRowLimit  = 10000
	exportByteLimit = 1 << 20
)

var (
	// ErrInvalidExport indicates invalid operator metadata, format or time range.
	ErrInvalidExport = errors.New("invalid privacy export")
	// ErrExportTooLarge indicates that a narrower interval is required.
	ErrExportTooLarge = errors.New("privacy export exceeds limits")
	exportRecipient   = regexp.MustCompile(`^[A-Za-z0-9_-]{1,100}$`)
)

// ExportRequest contains audit references and the half-open activity interval.
type ExportRequest struct {
	Purpose   string    `json:"purpose"`
	Recipient string    `json:"recipient"`
	Format    string    `json:"format"`
	From      time.Time `json:"from"`
	To        time.Time `json:"to"`
}

// ExportReceipt is safe to replay even after the artifact has expired.
type ExportReceipt struct {
	OperationID uuid.UUID `json:"operation_id"`
	ExportID    uuid.UUID `json:"export_id"`
	Format      string    `json:"format"`
	SHA256      string    `json:"sha256"`
	ExpiresAt   time.Time `json:"expires_at"`
}

type exportTotal struct {
	Date   string `json:"date"`
	Source string `json:"source"`
	Kind   string `json:"kind"`
	Count  int64  `json:"count"`
}

func encodeExport(totals []exportTotal, format string) ([]byte, error) {
	if len(totals) > exportRowLimit {
		return nil, ErrExportTooLarge
	}
	var data []byte
	switch format {
	case "json":
		var err error
		data, err = json.Marshal(totals)
		if err != nil {
			return nil, fmt.Errorf("encode export totals: %w", err)
		}
	case "csv":
		var buf bytes.Buffer
		w := csv.NewWriter(&buf)
		if err := w.Write([]string{"date", "source", "kind", "count"}); err != nil {
			return nil, fmt.Errorf("write export header: %w", err)
		}
		for _, row := range totals {
			if err := w.Write([]string{row.Date, row.Source, row.Kind, strconv.FormatInt(row.Count, 10)}); err != nil {
				return nil, fmt.Errorf("write export total: %w", err)
			}
		}
		w.Flush()
		if err := w.Error(); err != nil {
			return nil, fmt.Errorf("flush export totals: %w", err)
		}
		data = buf.Bytes()
	default:
		return nil, ErrInvalidExport
	}
	if len(data) > exportByteLimit {
		return nil, ErrExportTooLarge
	}
	return data, nil
}

func exportActivity(ctx context.Context, tx pgx.Tx, personID uuid.UUID, req ExportRequest) ([]byte, error) {
	// Restrict both labels to connector constants. Unknown database values
	// must never become personal data or spreadsheet formulas in a download.
	rows, err := tx.Query(ctx, `
		SELECT to_char(ne.occurred_at AT TIME ZONE 'UTC', 'YYYY-MM-DD'),
		       CASE WHEN fi.provider IN ('github','gitlab','forgejo','codeberg') THEN fi.provider ELSE 'other' END,
		       CASE WHEN ne.kind IN ('issue_opened','issue_closed','pull_request_opened','pull_request_closed',
		            'pull_request_merged','pull_request_reviewed','release_published','commit_authored')
		            THEN ne.kind ELSE 'other' END,
		       count(DISTINCT ne.id)
		FROM event_people ep
		JOIN identity_assignments ia ON ia.person_id = ep.person_id AND ia.claim_id = ep.identity_claim_id
		JOIN normalized_events ne ON ne.id = ep.normalized_event_id
		JOIN raw_events re ON re.id = ne.raw_event_id
		JOIN forge_instances fi ON fi.id = re.forge_instance_id
		WHERE ep.person_id = $1 AND ne.is_current AND ep.occurred_at >= $2 AND ep.occurred_at < $3
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3 LIMIT $4`, personID, req.From, req.To, exportRowLimit+1)
	if err != nil {
		return nil, fmt.Errorf("query export totals: %w", err)
	}
	totals, err := pgx.CollectRows(rows, pgx.RowToStructByPos[exportTotal])
	if err != nil {
		return nil, fmt.Errorf("read export totals: %w", err)
	}
	if totals == nil {
		totals = []exportTotal{}
	}
	return encodeExport(totals, req.Format)
}

// CreatePrivacyExport stores a bounded snapshot and its audit in one transaction.
func (s *Store) CreatePrivacyExport(ctx context.Context, op IdentityOperationInput, req ExportRequest) (ExportReceipt, bool, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	req.Purpose = strings.TrimSpace(req.Purpose)
	req.From, req.To = req.From.UTC(), req.To.UTC()
	if op.TargetPersonID != uuid.Nil || req.Purpose == "" || len(req.Purpose) > 500 || strings.ContainsRune(req.Purpose, 0) ||
		!exportRecipient.MatchString(req.Recipient) || (req.Format != "csv" && req.Format != "json") ||
		req.From.IsZero() || req.To.IsZero() || !req.From.Before(req.To) || req.To.Sub(req.From) > 366*24*time.Hour {
		return ExportReceipt{}, false, ErrInvalidExport
	}
	request, err := json.Marshal(req)
	if err != nil {
		return ExportReceipt{}, false, ErrInvalidExport
	}
	op.Kind, op.Request, op.Evidence = IdentityOperationExport, request, request
	result, err := s.ExecuteIdentityOperation(ctx, op, func(ctx context.Context, tx pgx.Tx, operation *IdentityOperation) (json.RawMessage, error) {
		if err := checkPersonAvailable(ctx, tx, op.PersonID); err != nil {
			return nil, err
		}
		content, err := exportActivity(ctx, tx, op.PersonID, req)
		if err != nil {
			return nil, err
		}
		if _, err := tx.Exec(ctx, `
			DELETE FROM privacy_exports WHERE id IN (
			    SELECT id FROM privacy_exports WHERE expires_at <= now() ORDER BY expires_at LIMIT 100
			)`); err != nil {
			return nil, fmt.Errorf("expire export artifacts: %w", err)
		}
		receipt := ExportReceipt{
			OperationID: operation.ID, ExportID: uuid.New(), Format: req.Format,
			SHA256: fmt.Sprintf("%x", sha256.Sum256(content)),
		}
		if err := tx.QueryRow(ctx, `
			INSERT INTO privacy_exports (id, operation_id, person_id, format, content)
			VALUES ($1, $2, $3, $4, $5) RETURNING expires_at`,
			receipt.ExportID, operation.ID, op.PersonID, req.Format, content).Scan(&receipt.ExpiresAt); err != nil {
			return nil, fmt.Errorf("store export artifact: %w", err)
		}
		receipt.ExpiresAt = receipt.ExpiresAt.UTC()
		return json.Marshal(receipt)
	})
	if err != nil {
		return ExportReceipt{}, false, err
	}
	var receipt ExportReceipt
	if err := json.Unmarshal(result.Operation.Result, &receipt); err != nil {
		return ExportReceipt{}, false, fmt.Errorf("decode export receipt: %w", err)
	}
	return receipt, result.Replayed, nil
}

const availableExport = `
	FROM privacy_exports e JOIN identity_operations o ON o.id = e.operation_id AND o.person_id = e.person_id
	WHERE e.id = $1 AND e.person_id = $2 AND e.expires_at > clock_timestamp()
	  AND NOT EXISTS (SELECT 1 FROM privacy_states ps WHERE ps.person_id = e.person_id AND ps.takedown_at IS NOT NULL)`

// DownloadPrivacyExport authorizes a download and commits its audit before
// returning bytes. Replays also require a currently available artifact.
func (s *Store) DownloadPrivacyExport(ctx context.Context, op IdentityOperationInput, id uuid.UUID) ([]byte, string, error) {
	ctx, cancel := context.WithTimeout(ctx, operationTimeout)
	defer cancel()
	if id == uuid.Nil || op.TargetPersonID != uuid.Nil {
		return nil, "", ErrInvalidExport
	}
	request, err := json.Marshal(map[string]uuid.UUID{"export_id": id})
	if err != nil {
		return nil, "", fmt.Errorf("encode download request: %w", err)
	}
	op.Kind, op.Request, op.Evidence = IdentityOperationDownload, request, request
	_, err = s.ExecuteIdentityOperation(ctx, op, func(ctx context.Context, tx pgx.Tx, _ *IdentityOperation) (json.RawMessage, error) {
		var receipt json.RawMessage
		err := tx.QueryRow(ctx, `SELECT o.result`+availableExport, id, op.PersonID).Scan(&receipt)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil, ErrNotFound
		}
		if err != nil {
			return nil, fmt.Errorf("authorize export download: %w", err)
		}
		return receipt, nil
	})
	if err != nil {
		return nil, "", err
	}
	var content []byte
	var format, digest string
	err = s.db.QueryRow(ctx, `SELECT e.content, e.format, o.result->>'sha256'`+availableExport, id, op.PersonID).
		Scan(&content, &format, &digest)
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, "", ErrNotFound
	}
	if err != nil {
		return nil, "", fmt.Errorf("read export download: %w", err)
	}
	if fmt.Sprintf("%x", sha256.Sum256(content)) != digest {
		return nil, "", errors.New("export artifact checksum mismatch")
	}
	return content, format, nil
}
