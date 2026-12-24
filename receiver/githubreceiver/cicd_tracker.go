// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

// cicd_tracker.go keeps the list of open runs. It's the only code that decides
// which CI/CD events are sent, and that sends them.

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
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
	// storageTimeout limits each write to the storage.
	storageTimeout = 5 * time.Second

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

// spanState is what the receiver knows about the events of a run or job. It's
// also saved like this.
type spanState struct {
	// Started and Ended say whether the logs pipeline accepted these events.
	Started bool `json:"started,omitempty"`
	Ended   bool `json:"ended,omitempty"`
	// Dropped says that the receiver no longer waits for the end of a job.
	Dropped bool `json:"dropped,omitempty"`
	// State was last reported: cicd.pipeline.run.state of a run, and queued or
	// in_progress for a job.
	State string `json:"state,omitempty"`
	// SentSinceCheck says whether an event was sent since the last check of
	// GitHub's API.
	SentSinceCheck bool `json:"sent_since_check,omitempty"`
	// DoneSeen and MissingSeen count the checks in a row that found the run or
	// job completed, or didn't find the job.
	DoneSeen    int `json:"done_seen,omitempty"`
	MissingSeen int `json:"missing_seen,omitempty"`
	// Rev changes with every webhook, so that a check can tell that its answer
	// may be older.
	Rev uint64 `json:"rev,omitempty"`
}

// runEntry is a run attempt on the list, with its known jobs.
type runEntry struct {
	// mu is held from the decision about an event until it was sent and
	// recorded, so events of a run go out one at a time. It protects all fields
	// but Key.
	mu sync.Mutex
	// removed says that the entry is no longer on the list.
	removed bool
	// unsaved says that something other than a Rev changed since the entry was
	// last saved. Whoever changes the entry sets it.
	unsaved bool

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
// Lock order: an entry's mutex, then the tracker's, then the store's. An entry's
// mutex may be held for as long as the logs pipeline and the storage take. So
// never wait for one while holding the tracker's mutex, which would hold up all
// runs, and never use the storage then. Never hold two entries' mutexes.
type tracker struct {
	send    func(context.Context, plog.Logs) error
	version string
	now     func() time.Time
	logger  *zap.Logger
	// store is nil if the list is only kept in memory.
	store *eventStore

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

// useStore puts the saved entries on the list, and saves all changes from now on.
// It must be called before the first webhook or check.
func (t *tracker) useStore(ctx context.Context, store *eventStore) {
	t.store = store
	entries, err := store.load(ctx)
	if err != nil {
		t.logger.Error("failed to load the open workflow runs, starting without them", zap.Error(err))
	}
	for _, entry := range entries {
		t.entries[entry.Key] = entry
	}
	t.removeOld(ctx)
}

// handleRun sends the event that a run's webhook leads to, if any. The Resource
// is only used if the run isn't on the list yet.
func (t *tracker) handleRun(ctx context.Context, res pcommon.Resource, e *github.WorkflowRunEvent) error {
	run := e.GetWorkflowRun()
	entry := t.lockEntry(ctx, runKey{RunID: run.GetID(), Attempt: run.GetRunAttempt()}, e.GetRepo(), res)
	defer t.finishWebhook(ctx, entry)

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
	entry := t.lockEntry(ctx, runKey{RunID: job.GetRunID(), Attempt: int(job.GetRunAttempt())}, e.GetRepo(), res)
	defer t.finishWebhook(ctx, entry)

	state, ok := entry.Jobs[job.GetID()]
	if !ok {
		state = &spanState{}
		entry.Jobs[job.GetID()] = state
		entry.unsaved = true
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

// finishWebhook saves and unlocks the entry of a webhook. Then it removes old
// entries, so that they don't delay the webhook's own event.
func (t *tracker) finishWebhook(ctx context.Context, entry *runEntry) {
	t.saveEntry(ctx, entry)
	entry.mu.Unlock()
	t.removeOld(ctx)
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

	before := *s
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
	if *s != before {
		entry.unsaved = true
	}
	return nil
}

// saveEntry saves an entry if it changed. The entry must be locked. If saving
// fails, the next webhook or check of the run tries again.
func (t *tracker) saveEntry(ctx context.Context, entry *runEntry) {
	if !entry.unsaved {
		return
	}
	ctx, cancel := storageContext(ctx)
	defer cancel()
	if err := t.store.save(ctx, entry); err != nil {
		t.logger.Error("failed to save an open workflow run", zap.Int64("run_id", entry.Key.RunID), zap.Error(err))
		return
	}
	entry.unsaved = false
}

// storageContext returns the context for a write to the storage. It isn't
// cancelled with ctx, because the end of a request must not lose the change.
func storageContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), storageTimeout)
}

// lockEntry returns the locked entry of a run. If the run isn't on the list, or
// its entry is too old, a new one is added.
func (t *tracker) lockEntry(ctx context.Context, key runKey, repo *github.Repository, res pcommon.Resource) *runEntry {
	for {
		entry := t.getOrAdd(key, repo, res)
		entry.mu.Lock()
		if !entry.removed && entry.isOld(t.now()) {
			t.removeEntry(ctx, entry)
		}
		if !entry.removed {
			return entry
		}
		// It's no longer on the list, maybe since before it could be locked.
		entry.mu.Unlock()
	}
}

func (t *tracker) getOrAdd(key runKey, repo *github.Repository, res pcommon.Resource) *runEntry {
	t.mu.Lock()
	defer t.mu.Unlock()

	now := t.now()
	entry, ok := t.entries[key]
	if !ok {
		entry = &runEntry{
			Owner:    repo.GetOwner().GetLogin(),
			Repo:     repo.GetName(),
			Key:      key,
			Resource: res.Attributes().AsRaw(),
			Added:    now,
			Jobs:     map[int64]*spanState{},
			unsaved:  true,
		}
		t.entries[key] = entry
	}
	return entry
}

// removeOld removes the entries that are too old.
func (t *tracker) removeOld(ctx context.Context) {
	t.mu.Lock()
	entries := slices.Collect(maps.Values(t.entries))
	t.mu.Unlock()

	for _, entry := range entries {
		if !entry.mu.TryLock() {
			// It's in use. The next webhook or check looks at it again.
			continue
		}
		if !entry.removed && entry.isOld(t.now()) {
			t.removeEntry(ctx, entry)
		}
		entry.mu.Unlock()
	}
}

// removeEntry removes an entry, which must be locked and on the list. As long as
// it's on the list, there can't be a new entry with the same key. So the storage
// comes first: what it removes is this entry, and not a new one.
func (t *tracker) removeEntry(ctx context.Context, entry *runEntry) {
	ctx, cancel := storageContext(ctx)
	defer cancel()
	if err := t.store.remove(ctx, entry.Key); err != nil {
		// It's removed after the next start, when it's still too old.
		t.logger.Error("failed to remove a workflow run from the storage", zap.Int64("run_id", entry.Key.RunID), zap.Error(err))
	}

	entry.removed = true
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.entries, entry.Key)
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
