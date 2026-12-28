// SPDX-License-Identifier: Apache-2.0

package gitlab

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/project-uatu/backend/internal/commit"
	"github.com/project-uatu/backend/internal/event"
	"github.com/project-uatu/backend/internal/forgehttp"
	"github.com/project-uatu/backend/internal/identity"
)

// CommitSource is the durable source key for GitLab commit events.
const CommitSource event.Source = "gitlab_commits"

// CommitConnector collects bounded commits from known public GitLab.com projects.
type CommitConnector struct {
	client   *forgehttp.Client
	maxRepos int
	maxPages int
}

// NewCommitConnector creates a GitLab commit connector with optional scan limits.
func NewCommitConnector(options Options, maxRepos, maxPages int) (*CommitConnector, error) {
	if options.APIURL == "" {
		options.APIURL = DefaultAPIURL
	}
	if maxRepos == 0 {
		maxRepos = commit.DefaultMaxRepositories
	}
	if maxPages == 0 {
		maxPages = commit.DefaultMaxPages
	}
	if maxRepos < 1 || maxPages < 1 {
		return nil, errors.New("GitLab commit limits must be positive")
	}
	return &CommitConnector{
		client: forgehttp.New(forgehttp.Options{
			BaseURL: options.APIURL, Token: options.Token, HTTPClient: options.HTTPClient,
		}),
		maxRepos: maxRepos, maxPages: maxPages,
	}, nil
}

// Source identifies the connector's durable commit stream.
func (c *CommitConnector) Source() event.Source { return CommitSource }

// NormalizerVersion isolates commit normalization from workers that predate commit handlers.
func (c *CommitConnector) NormalizerVersion() int { return commit.NormalizerVersion }

// QuotaBucket names the GitLab.com API quota.
func (c *CommitConnector) QuotaBucket() string { return quotaBucket }

// FetchPage fetches one bounded page of commits for a known public project.
func (c *CommitConnector) FetchPage(ctx context.Context, request event.PageRequest) (event.Page, event.FetchReport, error) {
	page, report, err := c.fetchPage(ctx, request)
	switch {
	case err != nil:
	case !hasAssignedEmail(request):
		// Nothing was scanned, so there are no repositories to count.
		report.Progress = &event.Progress{Stage: event.StageCommits}
	default:
		report.Progress = commit.ScanProgress(page, request.KnownRepositories, c.maxRepos)
	}
	return page, report, err
}

func (c *CommitConnector) fetchPage(ctx context.Context, request event.PageRequest) (event.Page, event.FetchReport, error) {
	if request.Source != CommitSource {
		return event.Page{}, event.FetchReport{}, errors.New("GitLab commit request has an unexpected source")
	}
	cursor, err := commit.DecodeCursor(request.Cursor)
	if err != nil {
		return event.Page{}, event.FetchReport{}, err
	}
	repositories, capped, err := commit.SelectRepositories(request.KnownRepositories, c.maxRepos)
	if err != nil {
		return event.Page{}, event.FetchReport{}, err
	}
	repositorySet := commit.RepositorySetHash(request.KnownRepositories)
	repositorySetChanged := cursor.RepositorySet != "" && cursor.RepositorySet != repositorySet
	if repositorySetChanged {
		cursor = commit.Cursor{Page: 1, PageSize: cursor.PageSize, RepositorySet: repositorySet}
	} else {
		cursor.RepositorySet = repositorySet
	}
	cursor.PageSize, err = request.BoundedPageSize(cursor.PageSize, commit.PageSize)
	if err != nil {
		return event.Page{}, event.FetchReport{}, err
	}
	report := event.FetchReport{
		RateLimitBucket: quotaBucket, CoverageScope: commit.CoverageScope("gitlab", c.maxRepos, c.maxPages, cursor.PageSize),
		TraversedRepositories: append([]string{}, repositories...),
	}
	if (request.Cursor == "" || repositorySetChanged) && capped {
		gap, err := commit.CoverageGap(request, floorDate,
			fmt.Sprintf("commit repository limit reached; scanning the first %d repositories in stable path order", c.maxRepos), true)
		if err != nil {
			return event.Page{}, report, err
		}
		report.Gaps = append(report.Gaps, gap)
	}
	if !hasAssignedEmail(request) {
		// No repository was traversed, so this must not advance coverage.
		report.TraversedRepositories = []string{}
		gap, err := commit.CoverageGap(request, floorDate,
			"GitLab commit attribution requires an assigned email identity", true)
		if err != nil {
			return event.Page{}, report, err
		}
		report.Gaps = append(report.Gaps, gap)
		return event.Page{Done: true}, report, nil
	}
	if len(repositories) == 0 {
		gap, err := commit.CoverageGap(request, floorDate,
			"no known public repositories are available for commit scanning", true)
		if err != nil {
			return event.Page{}, report, err
		}
		report.Gaps = append(report.Gaps, gap)
		return event.Page{Done: true}, report, nil
	}
	if cursor.Repository >= len(repositories) {
		return event.Page{Done: true}, report, nil
	}
	repository := repositories[cursor.Repository]
	if repository == "" {
		return event.Page{}, report, errors.New("known GitLab project path is empty")
	}
	if !cursor.Verified {
		done, next, err := c.verifyProject(ctx, request, repository, len(repositories), &cursor, &report)
		if err != nil {
			return event.Page{}, report, err
		}
		if done {
			return event.Page{Done: true}, report, nil
		}
		return event.Page{NextCursor: next}, report, nil
	}
	if cursor.Probe != 0 {
		// An earlier listing failed. Check the repository itself, as a page of
		// its own, before that failure may narrow the range or become a gap.
		listingStatus, window := cursor.Probe, cursor.Window(request)
		probeStatus, probeErr := c.probeRepository(ctx, repository, cursor.RepositoryID, &report)
		outcome, err := cursor.ProbeResult(request, floorDate, c.maxPages, probeStatus, probeErr)
		if err != nil {
			return event.Page{}, report, err
		}
		if outcome.Retry {
			return event.Page{}, report, fmt.Errorf("check GitLab repository after server errors: %w", probeErr)
		}
		if outcome.Unavailable {
			listingStatus = probeStatus
		}
		return c.finishFailure(request, repository, &cursor, outcome, listingStatus, window, report, len(repositories))
	}
	query := url.Values{
		"page":     {strconv.Itoa(cursor.Page)},
		"per_page": {strconv.Itoa(cursor.PageSize)},
	}
	window := cursor.Window(request)
	if !window.From.IsZero() {
		query.Set("since", window.From.UTC().Format(time.RFC3339))
	}
	if !window.To.IsZero() {
		query.Set("until", window.To.UTC().Format(time.RFC3339))
	}
	path := fmt.Sprintf("/projects/%s/repository/commits", url.PathEscape(repository))
	response, upstream, err := c.client.Get(ctx, path, query, quotaBucket)
	mergeReport(&report, upstream)
	var statusErr *forgehttp.StatusError
	if errors.As(err, &statusErr) &&
		(statusErr.StatusCode == http.StatusNotFound || statusErr.StatusCode == http.StatusConflict ||
			statusErr.StatusCode == http.StatusUnavailableForLegalReasons) {
		if err := appendProjectGap(request, &report, repository, statusErr.StatusCode); err != nil {
			return event.Page{}, report, err
		}
		advanceCommitRepository(&cursor)
		return finishGitLabCommitPage(nil, cursor, len(repositories), report)
	}
	if errors.As(err, &statusErr) && commit.ServerFailure(statusErr.StatusCode) {
		if outcome := cursor.ListingFailed(request, &report, statusErr.StatusCode); !outcome.Retry {
			return c.finishFailure(request, repository, &cursor, outcome, statusErr.StatusCode, window, report, len(repositories))
		}
	}
	if err != nil {
		return event.Page{}, report, fmt.Errorf("list GitLab commits: %w", err)
	}
	var records []gitLabCommit
	if err := json.Unmarshal(response.Body, &records); err != nil {
		return event.Page{}, report, fmt.Errorf("decode GitLab commits: %w", err)
	}
	events := make([]event.RawEvent, 0, len(records))
	for _, record := range records {
		raw, include, err := buildGitLabCommit(request, repository, cursor.RepositoryID, record)
		if err != nil {
			return event.Page{Events: events}, report, err
		}
		if include {
			events = append(events, raw)
		}
	}
	cursor.Pages += 1 + request.CursorFailedFetches
	nextPage := strings.TrimSpace(response.Header.Get("X-Next-Page"))
	hasNext := nextPage != ""
	if hasNext {
		page, err := strconv.Atoi(nextPage)
		if err != nil || page <= cursor.Page {
			return event.Page{Events: events}, report, errors.New("GitLab returned an invalid next-page header")
		}
	}
	if cursor.Pages >= c.maxPages && (hasNext || len(cursor.Ranges) > 1) {
		gap, err := cursor.PageLimitGap(request, floorDate)
		if err != nil {
			return event.Page{}, report, err
		}
		report.Gaps = append(report.Gaps, gap)
		report.Skips = append(report.Skips, event.RepositorySkip{
			Repository: repository, Action: "gave up: page limit", Window: request.Window,
		})
		advanceCommitRepository(&cursor)
	} else if hasNext {
		cursor.Page, _ = strconv.Atoi(nextPage)
	} else if !cursor.FinishRange() {
		advanceCommitRepository(&cursor)
	}
	return finishGitLabCommitPage(events, cursor, len(repositories), report)
}

type gitLabCommit struct {
	ID           string    `json:"id"`
	WebURL       string    `json:"web_url"`
	AuthorEmail  string    `json:"author_email"`
	AuthoredDate time.Time `json:"authored_date"`
	Message      string    `json:"message"`
	ParentIDs    []string  `json:"parent_ids"`
}

func (c *CommitConnector) verifyProject(
	ctx context.Context, request event.PageRequest, repository string, repositoryCount int,
	cursor *commit.Cursor, report *event.FetchReport,
) (bool, string, error) {
	response, upstream, err := c.client.Get(ctx, "/projects/"+url.PathEscape(repository), nil, quotaBucket)
	mergeReport(report, upstream)
	var statusErr *forgehttp.StatusError
	if errors.As(err, &statusErr) &&
		(statusErr.StatusCode == http.StatusNotFound ||
			statusErr.StatusCode == http.StatusUnavailableForLegalReasons) {
		if err := appendProjectGap(request, report, repository, statusErr.StatusCode); err != nil {
			return false, "", err
		}
		advanceCommitRepository(cursor)
		next, err := cursor.Encode()
		return cursor.Repository >= repositoryCount, next, err
	}
	if err != nil {
		return false, "", fmt.Errorf("verify GitLab project: %w", err)
	}
	var project struct {
		ID         int64     `json:"id"`
		Path       string    `json:"path_with_namespace"`
		WebURL     string    `json:"web_url"`
		Visibility string    `json:"visibility"`
		ForkedFrom *struct{} `json:"forked_from_project"`
	}
	if err := json.Unmarshal(response.Body, &project); err != nil {
		return false, "", fmt.Errorf("decode GitLab project: %w", err)
	}
	if project.ID <= 0 || project.Path != repository || project.Visibility != "public" ||
		project.ForkedFrom != nil {
		if err := appendProjectGap(request, report, repository, 0); err != nil {
			return false, "", err
		}
		advanceCommitRepository(cursor)
		next, err := cursor.Encode()
		return cursor.Repository >= repositoryCount, next, err
	}
	cursor.RepositoryID = project.ID
	cursor.Verified = true
	next, err := cursor.Encode()
	return false, next, err
}

func buildGitLabCommit(request event.PageRequest, repository string, repositoryID int64, record gitLabCommit) (event.RawEvent, bool, error) {
	if len(record.ParentIDs) > 1 {
		return event.RawEvent{}, false, nil
	}
	if record.ID == "" || repositoryID <= 0 || record.AuthoredDate.IsZero() ||
		record.WebURL == "" || record.ParentIDs == nil {
		return event.RawEvent{}, false, errors.New("GitLab returned an incomplete commit record")
	}
	attribution := commit.ResolveAttribution(request, "gitlab", "", record.AuthorEmail, record.Message)
	if len(attribution.Actors) == 0 {
		return event.RawEvent{}, false, nil
	}
	authoredAt := record.AuthoredDate.UTC()
	payload, err := json.Marshal(commit.Payload{
		SHA: record.ID, Repository: repository, URL: record.WebURL, AuthoredAt: authoredAt,
		AttributionBasis: attribution.Basis,
	})
	if err != nil {
		return event.RawEvent{}, false, fmt.Errorf("encode GitLab commit payload: %w", err)
	}
	return event.RawEvent{
		ForgeInstanceID: request.ForgeInstanceID, Source: CommitSource,
		ExternalID: fmt.Sprintf("commit:%d:%s", repositoryID, record.ID),
		Kind:       commit.Kind, OccurredAt: &authoredAt, Payload: payload,
		PayloadSchemaVersion: 1, Actors: attribution.Actors,
	}, true, nil
}

func hasAssignedEmail(request event.PageRequest) bool {
	for _, key := range request.IdentityKeys {
		if key.IdentityKey.Kind == identity.KindEmail {
			return true
		}
	}
	return false
}

func appendProjectGap(request event.PageRequest, report *event.FetchReport, repository string, status int) error {
	gap, err := commit.CoverageGap(request, floorDate,
		"repository is unavailable, not public, or a fork", true)
	if err != nil {
		return err
	}
	report.Gaps = append(report.Gaps, gap)
	report.Skips = append(report.Skips, event.RepositorySkip{
		Repository: repository, Action: "skipped: unavailable, not public, or a fork",
		Status: status, Window: request.Window,
	})
	return nil
}

func advanceCommitRepository(cursor *commit.Cursor) {
	cursor.Repository++
	cursor.Page = 1
	cursor.Pages = 0
	cursor.RepositoryID = 0
	cursor.Verified = false
	cursor.Ranges = nil
	cursor.Probe = 0
}

func finishGitLabCommitPage(
	events []event.RawEvent, cursor commit.Cursor, repositoryCount int, report event.FetchReport,
) (event.Page, event.FetchReport, error) {
	if cursor.Repository >= repositoryCount {
		return event.Page{Events: events, Done: true}, report, nil
	}
	next, err := cursor.Encode()
	if err != nil {
		return event.Page{}, report, err
	}
	return event.Page{Events: events, NextCursor: next}, report, nil
}

// probeRepository requests the repository itself. It tells a failure of one
// repository's commit listing from a forge outage, during which the
// repository fails as well, and confirms that the repository is still the
// public, non-fork repository that was verified.
func (c *CommitConnector) probeRepository(
	ctx context.Context, repository string, repositoryID int64, report *event.FetchReport,
) (int, error) {
	response, upstream, err := c.client.Get(ctx, "/projects/"+url.PathEscape(repository), nil, quotaBucket)
	mergeReport(report, upstream)
	var statusErr *forgehttp.StatusError
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode, err
	}
	if err != nil {
		return 0, err
	}
	var project struct {
		ID         int64     `json:"id"`
		Path       string    `json:"path_with_namespace"`
		Visibility string    `json:"visibility"`
		ForkedFrom *struct{} `json:"forked_from_project"`
	}
	if err := json.Unmarshal(response.Body, &project); err != nil {
		return 0, fmt.Errorf("decode GitLab project: %w", err)
	}
	if project.ID <= 0 || project.Path == "" || project.Visibility == "" {
		return 0, errors.New("decode GitLab project: incomplete metadata")
	}
	if project.ID != repositoryID || project.Path != repository || project.Visibility != "public" ||
		project.ForkedFrom != nil {
		return 0, commit.ErrRepositoryChanged
	}
	return 0, nil
}

// finishFailure applies the outcome of a failed commit listing, or of the
// repository check that followed it, and returns an empty page.
func (c *CommitConnector) finishFailure(
	request event.PageRequest, repository string, cursor *commit.Cursor, outcome commit.FailureOutcome,
	status int, window event.Window, report event.FetchReport, repositoryCount int,
) (event.Page, event.FetchReport, error) {
	if outcome.Unavailable {
		if err := appendProjectGap(request, &report, repository, status); err != nil {
			return event.Page{}, report, err
		}
		advanceCommitRepository(cursor)
		return finishGitLabCommitPage(nil, *cursor, repositoryCount, report)
	}
	report.Gaps = append(report.Gaps, outcome.Gaps...)
	if outcome.Action != "" {
		report.Skips = append(report.Skips, event.RepositorySkip{
			Repository: repository, Action: outcome.Action, Status: status, Window: window,
		})
	}
	if outcome.Finished {
		advanceCommitRepository(cursor)
	}
	return finishGitLabCommitPage(nil, *cursor, repositoryCount, report)
}
