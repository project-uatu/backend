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

// NarrowAfterFailure applies one server failure to the current repository: it
// counts the request against the page budget and narrows the date range. It
// returns the gaps to record and whether the repository is finished.
func (c *Cursor) NarrowAfterFailure(request event.PageRequest, floor time.Time, maxPages int) ([]event.Gap, bool, error) {
	c.Pages++
	var gaps []event.Gap
	gap, remaining, err := c.Narrow(request, floor)
	if err != nil {
		return nil, false, err
	}
	if gap != nil {
		gaps = append(gaps, *gap)
	}
	if !remaining {
		return gaps, true, nil
	}
	if c.Pages < maxPages {
		return gaps, false, nil
	}
	limit, err := CoverageGap(request, floor, pageLimitGapReason, true)
	if err != nil {
		return nil, false, err
	}
	return append(gaps, limit), true, nil
}

// NextFailureRecordsGap reports whether another server failure would record a
// gap for a degraded repository, either for a short range or for the page
// budget. Connectors confirm the repository still answers before that, so a
// forge outage during narrowing writes no gap.
func (c Cursor) NextFailureRecordsGap(maxPages int) bool {
	if !c.Degraded() {
		return false
	}
	return c.Ranges[0].To.Sub(c.Ranges[0].From) <= narrowestRange || c.Pages+1 >= maxPages
}

// FailureAction names the outcome of NarrowAfterFailure for operator logs.
func FailureAction(gaps []event.Gap, finished bool) string {
	switch {
	case finished:
		return "gave up: server errors"
	case len(gaps) > 0:
		return "skipped date range: server errors"
	default:
		return "narrowed date range: server errors"
	}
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
