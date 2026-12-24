// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

// cicd_tracker.go keeps the list of open runs. It's the only code that decides
// which CI/CD events are sent, and that sends them.

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/google/go-github/v93/github"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

const (
	// finishedRetention is how long a finished run stays on the list, so that
	// late webhooks can't start it again.
	finishedRetention = time.Hour
	// maxRunAge is the age at which GitHub cancels a run.
	maxRunAge = 35 * 24 * time.Hour

	// These are the statuses of GitHub that matter here. All others mean that a
	// run or job waits for something.
	statusInProgress = "in_progress"
	statusCompleted  = "completed"

	// jobStateQueued and jobStateInProgress are the values of spanState.State of a job.
	jobStateQueued     = "queued"
	jobStateInProgress = "in_progress"
)

var errMissingJobID = errors.New("workflow_job.id is missing")

// runKey identifies an attempt of a workflow run.
type runKey struct {
	RunID   int64
	Attempt int
}

// spanState is what the receiver knows about the events of a run or job.
type spanState struct {
	// Started and Ended say whether the logs pipeline accepted these events.
	Started, Ended bool
	// Dropped says that the receiver no longer waits for the end of a job.
	Dropped bool
	// State was last reported: cicd.pipeline.run.state of a run, and queued or
	// in_progress for a job.
	State string
	// SentSinceCheck says whether an event was sent since the last check of
	// GitHub's API.
	SentSinceCheck bool
	// DoneSeen and MissingSeen count the checks in a row that found the run or
	// job completed, or didn't find the job.
	DoneSeen, MissingSeen int
	// Rev changes with every webhook, so that a check can tell that its answer
	// may be older.
	Rev uint64
}

// runEntry is a run attempt on the list, with its known jobs.
type runEntry struct {
	// mu is held from the decision about an event until it was sent and
	// recorded, so events of a run go out one at a time. It protects all fields
	// but Key.
	mu sync.Mutex
	// removed says that the entry is no longer on the list.
	removed bool

	Owner, Repo string
	Key         runKey
	// Resource holds the attributes of the Resource of all events of the run and
	// its jobs.
	Resource map[string]any
	Added    time.Time
	// Finished is since when nothing more is expected for the run and its known
	// jobs, or zero if one of them is still open.
	Finished time.Time
	// NoPolling says that GitHub's API isn't asked about this run.
	NoPolling bool
	Run       spanState
	Jobs      map[int64]*spanState
}

// tracker keeps the list of open runs, and sends their events.
//
// Lock order: an entry's mutex may be held for as long as the logs pipeline
// takes. So never wait for one while holding the tracker's mutex, which would
// hold up all runs: only TryLock is allowed then. Never hold two entries' mutexes.
type tracker struct {
	send    func(context.Context, plog.Logs) error
	version string
	now     func() time.Time
	logger  *zap.Logger

	// mu protects the map, not the entries in it.
	mu      sync.Mutex
	entries map[runKey]*runEntry
}

func newTracker(send func(context.Context, plog.Logs) error, version string, now func() time.Time, logger *zap.Logger) *tracker {
	return &tracker{
		send:    send,
		version: version,
		now:     now,
		logger:  logger,
		entries: map[runKey]*runEntry{},
	}
}

// handleRun sends the event that a run's webhook leads to, if any. The Resource
// is only used if the run isn't on the list yet.
func (t *tracker) handleRun(ctx context.Context, res pcommon.Resource, e *github.WorkflowRunEvent) error {
	run := e.GetWorkflowRun()
	entry := t.lockEntry(runKey{RunID: run.GetID(), Attempt: run.GetRunAttempt()}, e.GetRepo(), res)
	defer entry.mu.Unlock()

	entry.Run.Rev++
	phase, ok := webhookPhase(&entry.Run, run.GetStatus())
	if !ok {
		t.logger.Debug("no CI/CD event for this workflow run webhook",
			zap.Int64("run_id", run.GetID()), zap.String("status", run.GetStatus()))
		return nil
	}

	now := t.now()
	lr, err := newRunEvent(phase, run, e.GetSender().GetLogin(), now)
	if err != nil {
		return err
	}
	return t.sendEvent(ctx, entry, &entry.Run, phase, runState(run), lr)
}

// handleJob sends the event that a job's webhook leads to, if any. It puts the
// job's run on the list, but never sends events of the run. The Resource is only
// used if the run isn't on the list yet.
func (t *tracker) handleJob(ctx context.Context, res pcommon.Resource, e *github.WorkflowJobEvent) error {
	job := e.GetWorkflowJob()
	if job.GetID() == 0 {
		// Such jobs can't be told apart, so none may get on the list.
		return errMissingJobID
	}
	entry := t.lockEntry(runKey{RunID: job.GetRunID(), Attempt: int(job.GetRunAttempt())}, e.GetRepo(), res)
	defer entry.mu.Unlock()

	state, ok := entry.Jobs[job.GetID()]
	if !ok {
		state = &spanState{}
		entry.Jobs[job.GetID()] = state
		entry.updateFinished(t.now())
	}

	state.Rev++
	phase, ok := webhookPhase(state, job.GetStatus())
	if !ok {
		t.logger.Debug("no CI/CD event for this workflow job webhook",
			zap.Int64("job_id", job.GetID()), zap.String("status", job.GetStatus()))
		return nil
	}

	now := t.now()
	lr, err := newJobEvent(phase, job, e.GetRepo().GetFullName(), e.GetSender().GetLogin(), now)
	if err != nil {
		return err
	}
	return t.sendEvent(ctx, entry, state, phase, jobState(job), lr)
}

// webhookPhase returns the event that a webhook with the status leads to, or
// false if there is none.
func webhookPhase(s *spanState, status string) (eventPhase, bool) {
	status = strings.ToLower(status)
	switch {
	case s.Ended:
		return 0, false
	case status == statusCompleted:
		return phaseEnded, true
	case !s.Started:
		return phaseStarted, true
	case status == statusInProgress:
		return phaseProgress, true
	default:
		return 0, false
	}
}

// jobState returns the state of a job that isn't completed.
func jobState(job *github.WorkflowJob) string {
	if strings.EqualFold(job.GetStatus(), statusInProgress) {
		return jobStateInProgress
	}
	return jobStateQueued
}

// sendEvent sends an event of a run or job, and records it in s if the logs
// pipeline accepted it. State is what the event reports, unless it's the ended
// event. The entry must be locked.
func (t *tracker) sendEvent(ctx context.Context, entry *runEntry, s *spanState, phase eventPhase, state string, lr plog.LogRecord) error {
	res := pcommon.NewResource()
	if err := res.Attributes().FromRaw(entry.Resource); err != nil {
		return fmt.Errorf("failed to restore the resource: %w", err)
	}
	if err := t.send(ctx, wrapEvent(res, t.version, lr)); err != nil {
		return err
	}

	s.SentSinceCheck = true
	switch phase {
	case phaseStarted:
		s.Started = true
		s.State = state
	case phaseProgress:
		s.State = state
	case phaseEnded:
		s.Ended = true
		entry.updateFinished(t.now())
	}
	return nil
}

// lockEntry returns the locked entry of a run. If the run isn't on the list, it's
// added.
func (t *tracker) lockEntry(key runKey, repo *github.Repository, res pcommon.Resource) *runEntry {
	for {
		entry := t.getOrAdd(key, repo, res)
		entry.mu.Lock()
		if !entry.removed {
			return entry
		}
		// It was removed before it could be locked.
		entry.mu.Unlock()
	}
}

func (t *tracker) getOrAdd(key runKey, repo *github.Repository, res pcommon.Resource) *runEntry {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.now()
	t.removeOld(now)
	entry, ok := t.entries[key]
	if !ok {
		entry = &runEntry{
			Owner:    repo.GetOwner().GetLogin(),
			Repo:     repo.GetName(),
			Key:      key,
			Resource: res.Attributes().AsRaw(),
			Added:    now,
			Jobs:     map[int64]*spanState{},
		}
		t.entries[key] = entry
	}
	return entry
}

// removeOld removes the entries that are too old. The tracker must be locked.
func (t *tracker) removeOld(now time.Time) {
	for key, entry := range t.entries {
		if !entry.mu.TryLock() {
			// It's in use. The next webhook or check looks at it again.
			continue
		}
		if entry.isOld(now) {
			entry.removed = true
			delete(t.entries, key)
		}
		entry.mu.Unlock()
	}
}

func (e *runEntry) isOld(now time.Time) bool {
	return now.Sub(e.Added) >= maxRunAge ||
		!e.Finished.IsZero() && now.Sub(e.Finished) >= finishedRetention
}

// updateFinished must be called after every change of what isFinished looks at.
func (e *runEntry) updateFinished(now time.Time) {
	switch {
	case !e.isFinished():
		e.Finished = time.Time{}
	case e.Finished.IsZero():
		e.Finished = now
	}
}

// isFinished says whether no more events are expected for the run and its known jobs.
func (e *runEntry) isFinished() bool {
	if !e.Run.Ended {
		return false
	}
	for _, job := range e.Jobs {
		if !job.Ended && !job.Dropped {
			return false
		}
	}
	return true
}
