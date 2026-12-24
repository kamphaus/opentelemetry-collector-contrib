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

	// checksToConfirm is how many checks in a row must say that a run or job is
	// completed, not list a job, or not find a run, before that counts. Until
	// then, the webhook may still be on its way, or access may come back.
	checksToConfirm = 2
)

var (
	errMissingRunID      = errors.New("workflow_run.id is missing")
	errMissingJobID      = errors.New("workflow_job.id is missing")
	errMissingJobRunID   = errors.New("workflow_job.run_id is missing")
	errMissingRepository = errors.New("repository is missing")
)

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
	// may be older. It's 0 for a job that only a check found.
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
	// last saved. Whoever changes the entry sets it, and releaseEntry saves it.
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
	// NoPolling says that GitHub's API isn't asked about this run, because it
	// didn't find it. A webhook of the run or of one of its jobs ends that.
	NoPolling bool
	// NotFoundSeen counts the checks in a row that didn't find the run.
	NotFoundSeen int
	Run          spanState
	Jobs         map[int64]*spanState
}

// tracker keeps the list of open runs, and sends their events.
//
// Lock order: an entry's mutex may be held for as long as the logs pipeline
// takes. So never wait for one while holding the tracker's mutex, which would
// hold up all runs: only TryLock is allowed then. Never hold two entries' mutexes.
// The store's mutex comes last and is never held for long.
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
	defer store.start()
	entries, err := store.load(ctx)
	if err != nil {
		t.logger.Error("failed to load the open workflow runs, starting without them", zap.Error(err))
	}

	t.mu.Lock()
	defer t.mu.Unlock()
	for _, entry := range entries {
		t.entries[entry.Key] = entry
	}
	t.removeOld(t.now())
}

// handleRun sends the event that a run's webhook leads to, if any. The Resource
// is only used if the run isn't on the list yet.
func (t *tracker) handleRun(ctx context.Context, res pcommon.Resource, e *github.WorkflowRunEvent) error {
	run := e.GetWorkflowRun()
	if run.GetID() == 0 {
		// This also covers a webhook without the run itself.
		return errMissingRunID
	}
	entry := t.lockEntry(runKey{RunID: run.GetID(), Attempt: run.GetRunAttempt()}, e.GetRepo(), res)
	defer t.releaseEntry(entry)

	t.noteWebhook(entry, &entry.Run)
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
	if job.GetRunID() == 0 {
		// It can't be matched to a run.
		return errMissingJobRunID
	}
	entry := t.lockEntry(runKey{RunID: job.GetRunID(), Attempt: int(job.GetRunAttempt())}, e.GetRepo(), res)
	defer t.releaseEntry(entry)

	state, ok := entry.Jobs[job.GetID()]
	if !ok {
		state = &spanState{}
		entry.Jobs[job.GetID()] = state
		entry.unsaved = true
		entry.updateFinished(t.now())
	}

	t.noteWebhook(entry, state)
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

// noteWebhook records that a webhook came for a run or job of the entry, which
// must be locked. What checks counted before no longer matters.
func (t *tracker) noteWebhook(entry *runEntry, s *spanState) {
	s.Rev++
	if !s.Dropped && s.DoneSeen == 0 && s.MissingSeen == 0 && !entry.NoPolling && entry.NotFoundSeen == 0 {
		return
	}
	s.Dropped, s.DoneSeen, s.MissingSeen = false, 0, 0
	entry.NoPolling, entry.NotFoundSeen = false, 0
	entry.unsaved = true
	entry.updateFinished(t.now())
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

// runCheck is an unfinished run that GitHub's API is asked about, as it was
// before the calls.
type runCheck struct {
	Owner, Repo string
	Key         runKey
	// RunRev and JobRevs hold the Rev of the run and of each known job.
	RunRev  uint64
	JobRevs map[int64]uint64
}

// unfinished returns the runs that GitHub's API is to be asked about. A run whose
// event is just being sent is left out.
func (t *tracker) unfinished() []runCheck {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.removeOld(t.now())
	var checks []runCheck
	for key, entry := range t.entries {
		if !entry.mu.TryLock() {
			continue
		}
		if entry.Finished.IsZero() && !entry.NoPolling {
			c := runCheck{
				Owner:   entry.Owner,
				Repo:    entry.Repo,
				Key:     key,
				RunRev:  entry.Run.Rev,
				JobRevs: make(map[int64]uint64, len(entry.Jobs)),
			}
			for id, job := range entry.Jobs {
				c.JobRevs[id] = job.Rev
			}
			checks = append(checks, c)
		}
		entry.mu.Unlock()
	}
	return checks
}

// applyCheck sends the events that an answer of GitHub's API leads to. The jobs
// must be all that GitHub lists for the run attempt. If a webhook came for the run
// or a job since the check was created, the answer may be older, so nothing
// changes for that one. A refused event doesn't stop the others, but the end of the
// context does.
func (t *tracker) applyCheck(ctx context.Context, c runCheck, run *github.WorkflowRun, jobs []*github.WorkflowJob) error {
	entry := t.lockKnownEntry(c.Key)
	if entry == nil {
		return nil
	}
	defer t.releaseEntry(entry)
	if err := ctx.Err(); err != nil {
		return err
	}

	var phase eventPhase
	send := false
	if entry.Run.Rev == c.RunRev {
		phase, send = checkPhase(&entry.Run, run.GetStatus(), runState(run))
	}
	sendRun := func() error {
		lr, err := newRunEvent(phase, run, "", t.now())
		if err != nil {
			return err
		}
		return t.sendEvent(ctx, entry, &entry.Run, phase, runState(run), lr)
	}

	// The run starts before its jobs, and ends after them.
	var errs []error
	if send && phase != phaseEnded {
		errs = append(errs, sendRun())
	}
	listed := make(map[int64]struct{}, len(jobs))
	for _, job := range jobs {
		if ctx.Err() != nil {
			break
		}
		id := job.GetID()
		if id == 0 || int(job.GetRunAttempt()) != c.Key.Attempt {
			continue
		}
		// A job can be on two pages, if the list grew in between.
		if _, ok := listed[id]; ok {
			continue
		}
		listed[id] = struct{}{}
		errs = append(errs, t.applyJob(ctx, entry, c, job))
	}
	if err := ctx.Err(); err != nil {
		// Not all jobs were looked at, so none can be missing.
		errs = append(errs, err)
	} else {
		entry.countMissing(c, listed, isCompleted(run.GetStatus()))
		if send && phase == phaseEnded {
			errs = append(errs, sendRun())
		}
	}

	// The events of this check don't make the next heartbeat unnecessary.
	entry.Run.SentSinceCheck = false
	for _, job := range entry.Jobs {
		job.SentSinceCheck = false
	}
	entry.NotFoundSeen = 0
	entry.updateFinished(t.now())
	// Nearly every check changes a counter or SentSinceCheck.
	entry.unsaved = true
	return errors.Join(errs...)
}

// applyJob does the part of applyCheck for a job that GitHub lists. The entry must
// be locked.
func (t *tracker) applyJob(ctx context.Context, entry *runEntry, c runCheck, job *github.WorkflowJob) error {
	id := job.GetID()
	rev, inCheck := c.JobRevs[id]
	state, known := entry.Jobs[id]
	switch {
	case !known && isCompleted(job.GetStatus()):
		// After a restart, it may have been reported before.
		return nil
	case !known:
		state = &spanState{}
		entry.Jobs[id] = state
	case !inCheck || state.Rev != rev:
		return nil
	}

	state.MissingSeen = 0
	state.Dropped = false
	phase, ok := checkPhase(state, job.GetStatus(), jobState(job))
	if !ok {
		return nil
	}
	lr, err := newJobEvent(phase, job, c.Owner+"/"+c.Repo, "", t.now())
	if err != nil {
		return err
	}
	return t.sendEvent(ctx, entry, state, phase, jobState(job), lr)
}

// checkPhase returns the event that an answer of GitHub's API leads to, or false
// if there is none. State is what the run or job would report if it's open.
func checkPhase(s *spanState, status, state string) (eventPhase, bool) {
	if s.Ended {
		return 0, false
	}
	if isCompleted(status) {
		s.DoneSeen++
		return phaseEnded, s.DoneSeen >= checksToConfirm
	}
	s.DoneSeen = 0
	switch {
	case !s.Started:
		return phaseStarted, true
	case s.State != state:
		return phaseProgress, true
	default:
		return phaseHeartbeat, !s.SentSinceCheck
	}
}

func isCompleted(status string) bool {
	return strings.EqualFold(status, statusCompleted)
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

// lockKnownEntry returns the locked entry of a run, or nil if the run isn't on the
// list.
func (t *tracker) lockKnownEntry(key runKey) *runEntry {
	t.mu.Lock()
	entry, ok := t.entries[key]
	t.mu.Unlock()
	if !ok {
		return nil
	}
	entry.mu.Lock()
	if entry.removed {
		entry.mu.Unlock()
		return nil
	}
	return entry
}

// noteNotFound records that GitHub's API doesn't know a run. After enough such
// answers in a row, the API is no longer asked about it, and noteNotFound returns
// true. An answer that may be older than a webhook doesn't count.
func (t *tracker) noteNotFound(c runCheck) bool {
	entry := t.lockKnownEntry(c.Key)
	if entry == nil {
		return false
	}
	defer t.releaseEntry(entry)
	if entry.changedSince(c) {
		return false
	}
	entry.NotFoundSeen++
	entry.NoPolling = entry.NotFoundSeen >= checksToConfirm
	entry.unsaved = true
	return entry.NoPolling
}

// releaseEntry unlocks an entry, and saves it first if it changed.
func (t *tracker) releaseEntry(entry *runEntry) {
	if entry.unsaved {
		t.store.save(entry)
		entry.unsaved = false
	}
	entry.mu.Unlock()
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
			unsaved:  true,
		}
		t.entries[key] = entry
	}
	return entry
}

// removeOld removes the entries that are too old. The tracker must be locked, so
// that a new entry with the same key can only be saved after this removal.
func (t *tracker) removeOld(now time.Time) {
	for key, entry := range t.entries {
		if !entry.mu.TryLock() {
			// It's in use. The next webhook or check looks at it again.
			continue
		}
		if entry.isOld(now) {
			t.store.remove(key)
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

// changedSince says whether a webhook came for the run or one of its jobs since the
// check was created.
func (e *runEntry) changedSince(c runCheck) bool {
	if e.Run.Rev != c.RunRev {
		return true
	}
	for id, job := range e.Jobs {
		if rev, ok := c.JobRevs[id]; !ok || rev != job.Rev {
			return true
		}
	}
	return false
}

// countMissing counts the known jobs that a check didn't list, and drops those
// that were missing often enough. While the run is open, that says nothing.
func (e *runEntry) countMissing(c runCheck, listed map[int64]struct{}, runCompleted bool) {
	for id, job := range e.Jobs {
		rev, inCheck := c.JobRevs[id]
		_, isListed := listed[id]
		if isListed || !inCheck || job.Rev != rev || job.Ended || job.Dropped {
			continue
		}
		if !runCompleted {
			job.MissingSeen = 0
			continue
		}
		job.MissingSeen++
		job.Dropped = job.MissingSeen >= checksToConfirm
	}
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
