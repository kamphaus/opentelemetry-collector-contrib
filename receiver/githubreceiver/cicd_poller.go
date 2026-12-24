// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

// cicd_poller.go asks GitHub's API about the open runs. The tracker decides what
// the answers lead to.

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strconv"
	"sync"
	"time"

	"github.com/google/go-github/v93/github"
	"go.uber.org/zap"
)

const (
	// maxConcurrentCalls limits how many calls to GitHub's API run at a time.
	maxConcurrentCalls = 5
	// jobsPerPage is the most that GitHub's API allows.
	jobsPerPage = 100
	// defaultRateLimitWait is how long no calls are made after a rate limit
	// that doesn't say when it ends. GitHub asks for at least a minute.
	defaultRateLimitWait = time.Minute

	headerRetryAfter = "Retry-After"
)

// errStopped says that a call wasn't made because the check was stopped.
var errStopped = errors.New("the check was stopped")

// poller regularly checks all unfinished runs of the tracker with GitHub's API.
type poller struct {
	client   *github.Client
	tracker  *tracker
	interval time.Duration
	now      func() time.Time
	logger   *zap.Logger

	// mu protects the fields below.
	mu sync.Mutex
	// stopped says that the current check makes no more calls.
	stopped bool
	// pausedUntil is when the rate limit ends that stopped the last check, or
	// zero if none did.
	pausedUntil time.Time
	// checked holds the runs that the current check is done with. It's kept
	// if a rate limit stops the check, so that it can continue with the others.
	checked map[runKey]struct{}
	// started is when the current check started.
	started time.Time
}

// newPollerClient returns a client for GitHub's API. The endpoint is the root of a
// GitHub Enterprise server, or empty for github.com.
func newPollerClient(httpClient *http.Client, endpoint string) (*github.Client, error) {
	opts := []github.ClientOptionsFunc{
		github.WithHTTPClient(httpClient),
		// The poller pauses by itself.
		github.WithDisableRateLimitCheck(),
	}
	if endpoint != "" {
		opts = append(opts, github.WithEnterpriseURLs(endpoint, endpoint))
	}
	return github.NewClient(opts...)
}

func newPoller(client *github.Client, t *tracker, interval time.Duration, now func() time.Time, logger *zap.Logger) *poller {
	return &poller{
		client:   client,
		tracker:  t,
		interval: interval,
		now:      now,
		logger:   logger,
	}
}

// run checks the runs now and then once per interval, until the context is
// cancelled. A check that a rate limit stopped continues when the limit is reset.
func (p *poller) run(ctx context.Context) {
	ticker := time.NewTicker(p.interval)
	defer ticker.Stop()
	for {
		p.checkAll(ctx)

		var reset <-chan time.Time
		if until, paused := p.paused(); paused {
			reset = time.After(until.Sub(p.now()))
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		case <-reset:
			// Otherwise the next check could follow right after this one.
			ticker.Reset(p.interval)
		}
	}
}

// checkAll asks GitHub about all unfinished runs and sends the events that the
// answers lead to. If a rate limit stopped the last check, checkAll does nothing
// until the limit is reset, and then continues that check. It must not be called
// twice at a time.
func (p *poller) checkAll(ctx context.Context) {
	if !p.begin() {
		return
	}

	var wg sync.WaitGroup
	// The calls for a run are made one after the other, so this limits the calls.
	slots := make(chan struct{}, maxConcurrentCalls)
	for _, c := range p.unchecked() {
		slots <- struct{}{}
		if p.isStopped() || ctx.Err() != nil {
			break
		}
		wg.Go(func() {
			defer func() { <-slots }()
			p.check(ctx, c)
		})
	}
	wg.Wait()
}

// begin starts a new check, or continues the one that a rate limit stopped. It
// returns false if the limit isn't reset yet.
func (p *poller) begin() bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	now := p.now()
	if now.Before(p.pausedUntil) {
		return false
	}
	// After an interval, the runs that were already checked are due again.
	if p.pausedUntil.IsZero() || now.Sub(p.started) >= p.interval {
		p.started = now
		p.checked = map[runKey]struct{}{}
	}
	p.pausedUntil = time.Time{}
	p.stopped = false
	return true
}

// unchecked returns the unfinished runs that the current check isn't done with.
// Their order is random, so if the rate limit never allows a complete check, it
// isn't always the same runs that are left out.
func (p *poller) unchecked() []runCheck {
	checks := p.tracker.unfinished()
	p.mu.Lock()
	defer p.mu.Unlock()
	return slices.DeleteFunc(checks, func(c runCheck) bool {
		_, ok := p.checked[c.Key]
		return ok
	})
}

// check asks GitHub about a run and sends the events that the answer leads to.
// If a call fails, there are none: the next check is the retry.
func (p *poller) check(ctx context.Context, c runCheck) {
	logger := p.logger.With(
		zap.String("repository", c.Owner+"/"+c.Repo),
		zap.Int64("run_id", c.Key.RunID),
		zap.Int("run_attempt", c.Key.Attempt),
	)

	run, jobs, err := p.fetch(ctx, c)
	if ctx.Err() != nil {
		// The receiver is shutting down.
		return
	}
	if until, ok := rateLimitedUntil(err, p.now()); ok {
		p.pause(until, err)
		return
	}

	switch {
	case errors.Is(err, errStopped):
		return
	case hasStatus(err, http.StatusUnauthorized):
		p.stop(err)
		return
	case hasStatus(err, http.StatusNotFound):
		if p.tracker.noteNotFound(c) {
			logger.Warn("GitHub's API doesn't know this workflow run, or the credentials give no access to it; it's no longer asked about the run until another webhook comes", zap.Error(err))
		} else {
			logger.Debug("GitHub's API didn't find a workflow run, trying again at the next check", zap.Error(err))
		}
	case err != nil:
		logger.Warn("failed to ask GitHub's API about a workflow run, trying again at the next check", zap.Error(err))
	default:
		if err := p.tracker.applyCheck(ctx, c, run, jobs); err != nil && ctx.Err() == nil {
			logger.Error("failed to send CI/CD events of a workflow run, trying again at the next check", zap.Error(err))
		}
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	p.checked[c.Key] = struct{}{}
}

// fetch returns a run attempt and all its jobs. The run is asked for first: if
// it's completed, the list of its jobs is final.
func (p *poller) fetch(ctx context.Context, c runCheck) (*github.WorkflowRun, []*github.WorkflowJob, error) {
	run, _, err := p.client.Actions.GetWorkflowRunAttempt(ctx, c.Owner, c.Repo, c.Key.RunID, c.Key.Attempt, nil)
	if err != nil {
		return nil, nil, err
	}
	if got := (runKey{RunID: run.GetID(), Attempt: run.GetRunAttempt()}); got != c.Key {
		return nil, nil, fmt.Errorf("unexpected answer: it's about attempt %d of run %d", got.Attempt, got.RunID)
	}

	var jobs []*github.WorkflowJob
	opts := &github.ListOptions{PerPage: jobsPerPage}
	for {
		if p.isStopped() {
			return nil, nil, errStopped
		}
		page, resp, err := p.client.Actions.ListWorkflowJobsAttempt(ctx, c.Owner, c.Repo, c.Key.RunID, int64(c.Key.Attempt), opts)
		if err != nil {
			return nil, nil, err
		}
		if page == nil {
			return nil, nil, errors.New("unexpected answer: there is no list of jobs")
		}
		jobs = append(jobs, page.Jobs...)
		if resp.NextPage == 0 {
			return run, jobs, nil
		}
		opts.Page = resp.NextPage
	}
}

// paused returns when the rate limit ends that stopped the current check, or
// false if none did.
func (p *poller) paused() (time.Time, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.pausedUntil, !p.pausedUntil.IsZero()
}

func (p *poller) isStopped() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.stopped
}

// stop stops the current check, because GitHub doesn't accept the credentials,
// which are the same for all runs. The next check starts at its usual time.
func (p *poller) stop(err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if !p.stopped {
		p.logger.Warn("GitHub's API doesn't accept the credentials, trying again at the next check", zap.Error(err))
	}
	p.stopped = true
}

// pause stops the current check until the given time. Calls that are already
// running can lead to further pauses, but only the first is logged.
func (p *poller) pause(until time.Time, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.pausedUntil.IsZero() {
		p.logger.Warn("GitHub's rate limit is reached, open workflow runs aren't checked until it's reset",
			zap.Time("until", until), zap.Error(err))
	}
	if until.After(p.pausedUntil) {
		p.pausedUntil = until
	}
	p.stopped = true
}

// rateLimitedUntil returns when calls are allowed again, or false if the error
// isn't about a rate limit. It reads the headers itself, because go-github doesn't
// recognize every limit, and can take the reset of the primary limit for the one of
// a secondary limit.
func rateLimitedUntil(err error, now time.Time) (time.Time, bool) {
	var resp *http.Response
	if primary, ok := errors.AsType[*github.RateLimitError](err); ok {
		resp = primary.Response
	} else if secondary, ok := errors.AsType[*github.AbuseRateLimitError](err); ok {
		resp = secondary.Response
	} else if other, ok := errors.AsType[*github.ErrorResponse](err); ok &&
		(other.Response.StatusCode == http.StatusTooManyRequests ||
			other.Response.StatusCode == http.StatusForbidden && other.Response.Header.Get(headerRetryAfter) != "") {
		resp = other.Response
	} else {
		return time.Time{}, false
	}

	var until time.Time
	if seconds, err := strconv.Atoi(resp.Header.Get(headerRetryAfter)); err == nil {
		until = now.Add(time.Duration(seconds) * time.Second)
	} else if reset, err := strconv.ParseInt(resp.Header.Get(github.HeaderRateReset), 10, 64); err == nil &&
		resp.Header.Get(github.HeaderRateRemaining) == "0" {
		until = time.Unix(reset, 0)
	}
	if !until.After(now) {
		// There is no time, or the clocks differ.
		until = now.Add(defaultRateLimitWait)
	}
	return until, true
}

func hasStatus(err error, status int) bool {
	resp, ok := errors.AsType[*github.ErrorResponse](err)
	return ok && resp.Response.StatusCode == status
}
