// SPDX-License-Identifier: Apache-2.0

package commit

import (
	"errors"
	"net/http"
	"time"

	"github.com/project-uatu/backend/internal/event"
)

const (
	// FailureRetries is how often a failing commit listing is retried at one
	// cursor before the connector starts narrowing its date range.
	FailureRetries = 2
	// ServerFailureGapReason is recorded for a short range the forge still
	// cannot serve. It never names the repository.
	ServerFailureGapReason = "forge kept returning server errors for a repository's commits in this range"

	pageLimitGapReason = "commit page limit reached for a repository"

	// narrowestRange is the range length at which narrowing stops and a
	// failure becomes a coverage gap.
	narrowestRange = 30 * 24 * time.Hour
)

// Range is one pending date range of a repository whose full window the forge
// could not serve.
type Range struct {
	From time.Time `json:"from"`
	To   time.Time `json:"to"`
}

// ServerFailure reports whether a status is a forge-side failure that may be
// specific to one repository and date range.
func ServerFailure(status int) bool {
	switch status {
	case http.StatusInternalServerError, http.StatusBadGateway,
		http.StatusServiceUnavailable, http.StatusGatewayTimeout:
		return true
	}
	return false
}

// Degraded reports whether the current repository is scanned in narrowed
// date ranges.
func (c Cursor) Degraded() bool { return len(c.Ranges) > 0 }

// Window returns the date range to list next: the first pending range of a
// degraded repository, or the request window.
func (c Cursor) Window(request event.PageRequest) event.Window {
	if !c.Degraded() {
		return request.Window
	}
	return event.Window{From: c.Ranges[0].From, To: c.Ranges[0].To}
}

// Narrow reacts to a server failure on the current range. It halves the range,
// or drops a range that is already short and returns a gap for it. The result
// reports whether ranges remain; if none do, the caller moves to the next
// repository.
func (c *Cursor) Narrow(request event.PageRequest, floor time.Time) (*event.Gap, bool, error) {
	if !c.Degraded() {
		from, to, err := scanWindow(request, floor)
		if err != nil {
			return nil, false, err
		}
		c.Ranges = []Range{{From: from, To: to}}
	}
	active := c.Ranges[0]
	c.Page = 1
	if active.To.Sub(active.From) <= narrowestRange {
		c.Ranges = c.Ranges[1:]
		c.AuthorFilter = 0
		return &event.Gap{
			From: active.From, To: active.To, Reason: ServerFailureGapReason, Boundary: true,
		}, c.Degraded(), nil
	}
	middle := active.From.Add(active.To.Sub(active.From) / 2).Truncate(time.Second)
	halves := []Range{{From: active.From, To: middle}, {From: middle, To: active.To}}
	c.Ranges = append(halves, c.Ranges[1:]...)
	return nil, true, nil
}

// FailureOutcome tells a connector what to do after a server failure on a
// commit listing, or after the repository check that follows one.
type FailureOutcome struct {
	// Retry returns the error so the runner retries with backoff.
	Retry bool
	// Unavailable records the repository as unavailable and moves on.
	Unavailable bool
	// Gaps are recorded as they are.
	Gaps []event.Gap
	// Finished moves on to the next repository.
	Finished bool
	// Action describes the outcome for the operator log; empty logs nothing.
	Action string
}

// ErrRepositoryChanged is returned by a repository check that got an answer
// which no longer describes the public, non-fork repository that was verified.
var ErrRepositoryChanged = errors.New("repository is no longer a public source repository")

// Unavailable reports whether a status means the forge refuses to serve a
// repository, as opposed to failing.
func Unavailable(status int) bool {
	return status == http.StatusNotFound || status == http.StatusConflict ||
		status == http.StatusUnavailableForLegalReasons
}

// ListingFailed reacts to a server failure with the given status on the
// current commit listing. The first failures of a whole window or of a short
// range are retried, unless the job is on its last attempt. After that, and
// at once for a long range of a degraded repository, it schedules a check of
// the repository itself as the next page, so that the check gets its own
// quota reservation. ProbeResult then narrows the range or records a gap.
func (c *Cursor) ListingFailed(request event.PageRequest, report *event.FetchReport, status int) FailureOutcome {
	report.ServerFailure = true
	if report.RateLimitRemaining != nil && *report.RateLimitRemaining == 0 {
		// The forge asked for a pause; let the runner honour it.
		return FailureOutcome{Retry: true}
	}
	short := c.Degraded() && c.Ranges[0].To.Sub(c.Ranges[0].From) <= narrowestRange
	// A retry on the job's last attempt would fail the job and leave the
	// repositories after this one unscanned, so go on to the check instead.
	if (!c.Degraded() || short) && request.CursorFailures < FailureRetries && !request.LastAttempt {
		return FailureOutcome{Retry: true}
	}
	c.Pages += 1 + request.CursorFailedFetches
	c.Probe = status
	return FailureOutcome{}
}

// PageLimitGap is the gap for a repository that ran out of its page budget.
// For a degraded repository it covers only the ranges not read completely.
func (c Cursor) PageLimitGap(request event.PageRequest, floor time.Time) (event.Gap, error) {
	if !c.Degraded() {
		return CoverageGap(request, floor, pageLimitGapReason, true)
	}
	return event.Gap{
		From: c.Ranges[0].From, To: c.Ranges[len(c.Ranges)-1].To, Reason: pageLimitGapReason, Boundary: true,
	}, nil
}

// ProbeResult reacts to the repository check scheduled by ListingFailed, given
// the check's HTTP status, if any, and error. A repository that answers has a
// failure of its own, so its range is narrowed. A check that fails means the
// forge is down: the failure is retried and no gap is written.
func (c *Cursor) ProbeResult(
	request event.PageRequest, floor time.Time, maxPages int, status int, probeErr error,
) (FailureOutcome, error) {
	switch {
	case probeErr == nil:
		c.Probe = 0
		c.Pages++
		return c.narrowAfterFailure(request, floor, maxPages)
	case Unavailable(status), errors.Is(probeErr, ErrRepositoryChanged):
		return FailureOutcome{Unavailable: true}, nil
	default:
		return FailureOutcome{Retry: true}, nil
	}
}

func (c *Cursor) narrowAfterFailure(request event.PageRequest, floor time.Time, maxPages int) (FailureOutcome, error) {
	gap, remaining, err := c.Narrow(request, floor)
	if err != nil {
		return FailureOutcome{}, err
	}
	var outcome FailureOutcome
	if gap != nil {
		outcome.Gaps = append(outcome.Gaps, *gap)
	}
	switch {
	case !remaining:
		outcome.Finished = true
	case c.Pages >= maxPages:
		limit, err := c.PageLimitGap(request, floor)
		if err != nil {
			return FailureOutcome{}, err
		}
		outcome.Gaps = append(outcome.Gaps, limit)
		outcome.Finished = true
	}
	switch {
	case outcome.Finished:
		outcome.Action = "gave up: server errors"
	case gap != nil:
		outcome.Action = "skipped date range: server errors"
	default:
		outcome.Action = "narrowed date range: server errors"
	}
	return outcome, nil
}

// FinishRange moves a degraded repository to its next pending range after the
// current one was read completely. It reports false when no range is left.
func (c *Cursor) FinishRange() bool {
	if len(c.Ranges) < 2 {
		return false
	}
	c.Ranges = c.Ranges[1:]
	c.Page = 1
	c.AuthorFilter = 0
	return true
}

func scanWindow(request event.PageRequest, floor time.Time) (time.Time, time.Time, error) {
	from, to := request.Window.From.UTC(), request.Window.To.UTC()
	if from.IsZero() {
		from = floor.UTC()
	}
	if to.IsZero() {
		to = time.Now().UTC()
	}
	if from.IsZero() || !from.Before(to) {
		return time.Time{}, time.Time{}, errors.New("commit scan requires a valid range")
	}
	return from, to, nil
}
