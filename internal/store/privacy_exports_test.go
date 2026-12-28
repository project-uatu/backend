// SPDX-License-Identifier: Apache-2.0

package store

import (
	"crypto/sha256"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
)

func TestExportLimits(t *testing.T) {
	if _, err := encodeExport(make([]exportTotal, exportRowLimit+1), "csv"); !errors.Is(err, ErrExportTooLarge) {
		t.Fatalf("row limit: %v", err)
	}
	for _, format := range []string{"json", "csv"} {
		if _, err := encodeExport([]exportTotal{{Kind: strings.Repeat("a", exportByteLimit)}}, format); !errors.Is(err, ErrExportTooLarge) {
			t.Fatalf("%s byte limit: %v", format, err)
		}
	}
}

func TestPrivacyExportSnapshot(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	id := f.person.ID
	// A second role does not double-count an event. Free text and actor
	// identifiers must never appear in the output.
	if _, err := f.s.db.Exec(ctx, `
		INSERT INTO event_people (normalized_event_id, person_id, role, occurred_at, identity_claim_id)
		SELECT normalized_event_id, person_id, 'reviewer', occurred_at, identity_claim_id
		FROM event_people WHERE person_id = $1`, id); err != nil {
		t.Fatal(err)
	}
	if _, err := f.s.db.Exec(ctx, `UPDATE normalized_events SET title = 'private@example.org', url = 'https://example.org/private'`); err != nil {
		t.Fatal(err)
	}
	create := IdentityOperationInput{PersonID: id, Actor: "api", RequestID: "request-1", IdempotencyKey: "create"}
	req := ExportRequest{Purpose: "case-1", Recipient: "operator-2", Format: "json", From: f.occurredAt, To: f.occurredAt.Add(time.Hour)}
	receipt, replay, err := f.s.CreatePrivacyExport(ctx, create, req)
	if err != nil || replay || receipt.ExportID == uuid.Nil || !receipt.ExpiresAt.After(time.Now().Add(23*time.Hour)) {
		t.Fatalf("creation: %+v, %t, %v", receipt, replay, err)
	}
	if _, err := f.s.db.Exec(ctx, `UPDATE normalized_events SET kind = '=private@example.org'`); err != nil {
		t.Fatal(err)
	}
	repeated, replay, err := f.s.CreatePrivacyExport(ctx, create, req)
	if err != nil || !replay || repeated != receipt {
		t.Fatalf("creation replay: %+v, %t, %v", repeated, replay, err)
	}
	download := create
	download.IdempotencyKey = "download"
	for range 2 {
		data, format, err := f.s.DownloadPrivacyExport(ctx, download, receipt.ExportID)
		const want = `[{"date":"2025-01-02","source":"github","kind":"issue_opened","count":1}]`
		if err != nil || format != "json" || string(data) != want || fmt.Sprintf("%x", sha256.Sum256(data)) != receipt.SHA256 {
			t.Fatalf("download: %s, %q, %v", data, format, err)
		}
	}
	var audited bool
	if err := f.s.db.QueryRow(ctx, `
		SELECT count(*) = 2 AND count(*) FILTER (WHERE kind = 'export' AND evidence->>'purpose' = 'case-1'
		    AND evidence->>'recipient' = 'operator-2' AND result->>'sha256' = $1) = 1
		    AND count(*) FILTER (WHERE kind = 'download' AND evidence->>'export_id' = $2) = 1
		FROM identity_operations`, receipt.SHA256, receipt.ExportID.String()).Scan(&audited); err != nil || !audited {
		t.Fatalf("audit: %t, %v", audited, err)
	}
	if _, _, err := f.s.DownloadPrivacyExport(ctx, download, uuid.New()); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("different artifact on replay: %v", err)
	}
	other, err := f.s.CreatePerson(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	wrong := download
	wrong.PersonID = other.ID
	if _, _, err := f.s.DownloadPrivacyExport(ctx, wrong, receipt.ExportID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("wrong owner: %v", err)
	}
	req.Format = "csv"
	if _, _, err := f.s.CreatePrivacyExport(ctx, create, req); !errors.Is(err, ErrIdempotencyConflict) {
		t.Fatalf("changed format: %v", err)
	}
	create.IdempotencyKey = "csv"
	csvReceipt, _, err := f.s.CreatePrivacyExport(ctx, create, req)
	if err != nil {
		t.Fatal(err)
	}
	download.IdempotencyKey = "download-csv"
	data, format, err := f.s.DownloadPrivacyExport(ctx, download, csvReceipt.ExportID)
	if err != nil || format != "csv" || string(data) != "date,source,kind,count\n2025-01-02,github,other,1\n" {
		t.Fatalf("CSV: %s, %q, %v", data, format, err)
	}
	if _, _, err := f.s.ExecutePrivacyTakedown(ctx, PrivacyTakedownInput{
		PersonID: id, Reason: "case-1", Operation: IdentityOperationInput{IdempotencyKey: "remove"},
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.s.DownloadPrivacyExport(ctx, download, csvReceipt.ExportID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("download replay after takedown: %v", err)
	}
	if got, replay, err := f.s.CreatePrivacyExport(ctx, create, req); err != nil || !replay || got != csvReceipt {
		t.Fatalf("receipt replay after takedown: %+v, %t, %v", got, replay, err)
	}
	create.IdempotencyKey = "after"
	if _, _, err := f.s.CreatePrivacyExport(ctx, create, req); !errors.Is(err, ErrNotFound) {
		t.Fatalf("new export after takedown: %v", err)
	}
	var count int
	if err := f.s.db.QueryRow(ctx, `SELECT count(*) FROM privacy_exports`).Scan(&count); err != nil || count != 0 {
		t.Fatalf("remaining artifacts: %d, %v", count, err)
	}
}

func TestPrivacyExportExpiry(t *testing.T) {
	ctx := t.Context()
	f := newIdentityNormalizationFixture(t)
	op := IdentityOperationInput{PersonID: f.person.ID, IdempotencyKey: "create"}
	req := ExportRequest{Purpose: "case", Recipient: "team", Format: "json", From: f.occurredAt.AddDate(0, 0, -367), To: f.occurredAt}
	if _, _, err := f.s.CreatePrivacyExport(ctx, op, req); !errors.Is(err, ErrInvalidExport) {
		t.Fatalf("oversized range: %v", err)
	}
	req.From = f.occurredAt.AddDate(0, 0, -366)
	receipt, _, err := f.s.CreatePrivacyExport(ctx, op, req)
	if err != nil {
		t.Fatal(err)
	}
	op.IdempotencyKey = "read"
	data, _, err := f.s.DownloadPrivacyExport(ctx, op, receipt.ExportID)
	if err != nil || string(data) != "[]" {
		t.Fatalf("exclusive upper bound: %s, %v", data, err)
	}
	if _, err := f.s.db.Exec(ctx, `UPDATE privacy_exports SET expires_at = now()`); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"read", "fresh"} {
		op.IdempotencyKey = key
		if _, _, err := f.s.DownloadPrivacyExport(ctx, op, receipt.ExportID); !errors.Is(err, ErrNotFound) {
			t.Fatalf("expired download %q: %v", key, err)
		}
	}
}
