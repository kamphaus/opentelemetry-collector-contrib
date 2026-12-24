// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
)

var errRefused = errors.New("refused")

// logsPipeline records the events it gets, unless it refuses them.
type logsPipeline struct {
	mu     sync.Mutex
	refuse bool
	events []plog.Logs
}

func (p *logsPipeline) send(_ context.Context, ld plog.Logs) error {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.refuse {
		return errRefused
	}
	p.events = append(p.events, ld)
	return nil
}

func (p *logsPipeline) names() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	names := make([]string, 0, len(p.events))
	for _, ld := range p.events {
		names = append(names, eventOf(ld).EventName())
	}
	return names
}

func eventOf(ld plog.Logs) plog.LogRecord {
	return ld.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
}

// testClock is a clock that only moves when it's told to.
type testClock struct{ t time.Time }

func (c *testClock) now() time.Time          { return c.t }
func (c *testClock) advance(d time.Duration) { c.t = c.t.Add(d) }

func newTestTracker() (*tracker, *logsPipeline, *testClock) {
	pipeline := &logsPipeline{}
	clock := &testClock{t: eventTime}
	return newTracker(pipeline.send, "1.2.3", clock.now, zap.NewNop()), pipeline, clock
}

func testRepo() *github.Repository {
	return &github.Repository{
		Name:     new("repo"),
		FullName: new("org/repo"),
		Owner:    &github.User{Login: new("org")},
	}
}

func testRunWebhook(runID int64, attempt int, status string) *github.WorkflowRunEvent {
	return &github.WorkflowRunEvent{
		WorkflowRun: &github.WorkflowRun{
			ID:           &runID,
			RunAttempt:   &attempt,
			Name:         new("CI"),
			Status:       &status,
			RunStartedAt: &github.Timestamp{Time: eventTime.Add(-time.Minute)},
			UpdatedAt:    &github.Timestamp{Time: eventTime},
		},
		Repo: testRepo(),
	}
}

// testJobWebhook returns a webhook of a job of run 1.
func testJobWebhook(jobID int64, status string) *github.WorkflowJobEvent {
	return &github.WorkflowJobEvent{
		WorkflowJob: &github.WorkflowJob{
			ID:          &jobID,
			RunID:       new(int64(1)),
			RunAttempt:  new(int64(1)),
			Name:        new("build"),
			Status:      &status,
			CreatedAt:   &github.Timestamp{Time: eventTime.Add(-time.Minute)},
			CompletedAt: &github.Timestamp{Time: eventTime},
		},
		Repo: testRepo(),
	}
}

func testResource(name string) pcommon.Resource {
	res := pcommon.NewResource()
	res.Attributes().PutStr("service.name", name)
	return res
}

func sendRun(t *testing.T, tr *tracker, runID int64, attempt int, statuses ...string) {
	for _, status := range statuses {
		require.NoError(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(runID, attempt, status)))
	}
}

// sendJob sends webhooks of a job of run 1.
func sendJob(t *testing.T, tr *tracker, jobID int64, statuses ...string) {
	for _, status := range statuses {
		require.NoError(t, tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(jobID, status)))
	}
}

func TestRunWebhooks(t *testing.T) {
	tests := []struct {
		name     string
		statuses []string
		want     []string
	}{
		{name: "in order", statuses: []string{"queued", "in_progress", "completed"}, want: []string{eventRunStarted, eventRunProgress, eventRunEnded}},
		{name: "requested twice", statuses: []string{"queued", "queued"}, want: []string{eventRunStarted}},
		{name: "requested comes late", statuses: []string{"in_progress", "queued"}, want: []string{eventRunStarted}},
		{name: "completed alone", statuses: []string{"completed"}, want: []string{eventRunEnded}},
		{name: "in_progress after completed", statuses: []string{"completed", "in_progress"}, want: []string{eventRunEnded}},
		{name: "everything after completed", statuses: []string{"completed", "queued", "in_progress", "completed"}, want: []string{eventRunEnded}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr, pipeline, _ := newTestTracker()
			sendRun(t, tr, 1, 1, tt.statuses...)

			assert.Equal(t, tt.want, pipeline.names())
			entry := tr.entries[runKey{RunID: 1, Attempt: 1}]
			require.NotNil(t, entry)
			assert.EqualValues(t, len(tt.statuses), entry.Run.Rev, "every webhook raises Rev")
		})
	}
}

func TestJobWebhooks(t *testing.T) {
	tests := []struct {
		name     string
		statuses []string
		want     []string
	}{
		{name: "in order", statuses: []string{"queued", "in_progress", "completed"}, want: []string{eventTaskStarted, eventTaskProgress, eventTaskEnded}},
		{name: "waiting, then queued", statuses: []string{"waiting", "queued"}, want: []string{eventTaskStarted}},
		{name: "queued comes late", statuses: []string{"in_progress", "queued"}, want: []string{eventTaskStarted}},
		{name: "completed alone", statuses: []string{"completed"}, want: []string{eventTaskEnded}},
		{name: "in_progress after completed", statuses: []string{"completed", "in_progress"}, want: []string{eventTaskEnded}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr, pipeline, _ := newTestTracker()
			sendJob(t, tr, 10, tt.statuses...)

			assert.Equal(t, tt.want, pipeline.names())
			entry := tr.entries[runKey{RunID: 1, Attempt: 1}]
			require.NotNil(t, entry)
			assert.EqualValues(t, len(tt.statuses), entry.Jobs[10].Rev, "every webhook raises Rev")
			assert.Zero(t, entry.Run, "a job's webhook says nothing about its run")
		})
	}
}

func TestNewAttempt(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendRun(t, tr, 1, 1, "queued", "completed")
	sendRun(t, tr, 1, 2, "queued")

	assert.Equal(t, []string{eventRunStarted, eventRunEnded, eventRunStarted}, pipeline.names())
	assert.NotEqual(t, eventOf(pipeline.events[0]).TraceID(), eventOf(pipeline.events[2]).TraceID())
}

func TestEntryContent(t *testing.T) {
	tr, pipeline, clock := newTestTracker()
	require.NoError(t, tr.handleJob(t.Context(), testResource("from job"), testJobWebhook(10, "waiting")))
	clock.advance(time.Minute)
	require.NoError(t, tr.handleRun(t.Context(), testResource("from run"), testRunWebhook(1, 1, "in_progress")))

	assert.Equal(t, map[runKey]*runEntry{
		{RunID: 1, Attempt: 1}: {
			Owner:    "org",
			Repo:     "repo",
			Key:      runKey{RunID: 1, Attempt: 1},
			Resource: map[string]any{"service.name": "from job"},
			Added:    eventTime,
			Run:      spanState{Started: true, State: "executing", SentSinceCheck: true, Rev: 1},
			Jobs:     map[int64]*spanState{10: {Started: true, State: "queued", SentSinceCheck: true, Rev: 1}},
		},
	}, tr.entries)

	for _, ld := range pipeline.events {
		assert.Equal(t, map[string]any{"service.name": "from job"}, ld.ResourceLogs().At(0).Resource().Attributes().AsRaw())
		assert.Equal(t, "1.2.3", ld.ResourceLogs().At(0).ScopeLogs().At(0).Scope().Version())
	}
}

func TestReportedState(t *testing.T) {
	tr, _, _ := newTestTracker()
	entry := func() *runEntry { return tr.entries[runKey{RunID: 1, Attempt: 1}] }

	sendRun(t, tr, 1, 1, "queued")
	sendJob(t, tr, 10, "queued")
	assert.Equal(t, "pending", entry().Run.State)
	assert.Equal(t, "queued", entry().Jobs[10].State)

	sendRun(t, tr, 1, 1, "in_progress")
	sendJob(t, tr, 10, "in_progress")
	assert.Equal(t, "executing", entry().Run.State)
	assert.Equal(t, "in_progress", entry().Jobs[10].State)

	sendRun(t, tr, 1, 1, "queued")
	sendJob(t, tr, 10, "queued")
	assert.Equal(t, "executing", entry().Run.State, "a late webhook changes nothing")
	assert.Equal(t, "in_progress", entry().Jobs[10].State, "a late webhook changes nothing")
}

func TestJobWithoutID(t *testing.T) {
	tr, pipeline, _ := newTestTracker()

	require.ErrorContains(t, tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(0, "queued")), "workflow_job.id is missing")

	assert.Empty(t, tr.entries, "nobody could ever finish this entry")
	assert.Empty(t, pipeline.names())
}

func TestRefusedEventIsNotRecorded(t *testing.T) {
	t.Run("started", func(t *testing.T) {
		tr, pipeline, _ := newTestTracker()
		pipeline.refuse = true
		require.ErrorIs(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued")), errRefused)
		require.ErrorIs(t, tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(10, "queued")), errRefused)

		entry := tr.entries[runKey{RunID: 1, Attempt: 1}]
		assert.Equal(t, spanState{Rev: 1}, entry.Run)
		assert.Equal(t, spanState{Rev: 1}, *entry.Jobs[10], "the job is known, though")

		pipeline.refuse = false
		sendRun(t, tr, 1, 1, "in_progress")
		sendJob(t, tr, 10, "in_progress")
		assert.Equal(t, []string{eventRunStarted, eventTaskStarted}, pipeline.names())
	})

	t.Run("progress", func(t *testing.T) {
		tr, pipeline, _ := newTestTracker()
		sendRun(t, tr, 1, 1, "queued")
		pipeline.refuse = true
		require.ErrorIs(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "in_progress")), errRefused)

		assert.Equal(t, "pending", tr.entries[runKey{RunID: 1, Attempt: 1}].Run.State)
	})

	t.Run("ended", func(t *testing.T) {
		tr, pipeline, _ := newTestTracker()
		pipeline.refuse = true
		require.ErrorIs(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "completed")), errRefused)
		assert.Zero(t, tr.entries[runKey{RunID: 1, Attempt: 1}].Finished)

		pipeline.refuse = false
		sendRun(t, tr, 1, 1, "completed")
		assert.Equal(t, []string{eventRunEnded}, pipeline.names())
		assert.NotZero(t, tr.entries[runKey{RunID: 1, Attempt: 1}].Finished)
	})
}

func TestConcurrentWebhooks(t *testing.T) {
	const webhooks, jobs = 50, 5
	tr, pipeline, _ := newTestTracker()

	// send sends 50 webhooks in parallel, in turn for the run and each job. The
	// status depends on how many webhooks the run or job already got.
	send := func(statuses ...string) {
		var wg sync.WaitGroup
		start := make(chan struct{})
		for i := range webhooks {
			target, status := i%(jobs+1), statuses[i/(jobs+1)%len(statuses)]
			wg.Go(func() {
				<-start
				if target == 0 {
					assert.NoError(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, status)))
				} else {
					assert.NoError(t, tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(int64(target), status)))
				}
			})
		}
		close(start)
		wg.Wait()
	}

	// Without a completed webhook at first: an ended event without a started
	// one is allowed.
	send("queued", "in_progress")
	send("queued", "in_progress", "completed")

	bySpan := map[pcommon.SpanID][]string{}
	for _, ld := range pipeline.events {
		lr := eventOf(ld)
		bySpan[lr.SpanID()] = append(bySpan[lr.SpanID()], lr.EventName())
	}
	require.Len(t, bySpan, jobs+1)
	for _, names := range bySpan {
		started, progress, ended := eventTaskStarted, eventTaskProgress, eventTaskEnded
		if names[0] == eventRunStarted {
			started, progress, ended = eventRunStarted, eventRunProgress, eventRunEnded
		}
		// One started comes first, one ended comes last, and only progress is between.
		require.GreaterOrEqual(t, len(names), 2)
		assert.Equal(t, started, names[0])
		assert.Equal(t, ended, names[len(names)-1])
		for _, name := range names[1 : len(names)-1] {
			assert.Equal(t, progress, name)
		}
	}
	assert.NotZero(t, tr.entries[runKey{RunID: 1, Attempt: 1}].Finished)
}

// A pipeline that is slow for one run must not hold up the others.
func TestRunsDoNotWaitForEachOther(t *testing.T) {
	sending, release := make(chan struct{}), make(chan struct{})
	var blocks atomic.Bool
	blocks.Store(true)
	tr := newTracker(func(context.Context, plog.Logs) error {
		// Only the first event blocks.
		if blocks.CompareAndSwap(true, false) {
			close(sending)
			<-release
		}
		return nil
	}, "1.2.3", time.Now, zap.NewNop())

	blocked := make(chan error, 1)
	go func() {
		blocked <- tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued"))
	}()
	<-sending

	other := make(chan error, 1)
	go func() {
		other <- tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(2, 1, "queued"))
	}()
	select {
	case err := <-other:
		assert.NoError(t, err)
	case <-time.After(10 * time.Second):
		assert.Fail(t, "the event of run 2 waits for the one of run 1")
	}

	close(release)
	require.NoError(t, <-blocked)
}

func TestFinishedRunStaysForAnHour(t *testing.T) {
	tr, pipeline, clock := newTestTracker()
	key := runKey{RunID: 1, Attempt: 1}
	sendRun(t, tr, 1, 1, "completed")
	entry := tr.entries[key]
	assert.Equal(t, eventTime, entry.Finished)

	clock.advance(time.Hour - time.Nanosecond)
	sendRun(t, tr, 1, 1, "in_progress")
	assert.Equal(t, []string{eventRunEnded}, pipeline.names())
	assert.Equal(t, eventTime, tr.entries[key].Finished, "a late webhook doesn't extend the hour")

	clock.advance(time.Nanosecond)
	sendRun(t, tr, 2, 1, "in_progress")
	assert.NotContains(t, tr.entries, key)
	assert.Len(t, tr.entries, 1)
	assert.True(t, entry.removed, "whoever waits for the entry must notice")
}

func TestRunIsFinishedWithItsJobs(t *testing.T) {
	tr, _, clock := newTestTracker()
	finished := func() time.Time { return tr.entries[runKey{RunID: 1, Attempt: 1}].Finished }

	sendJob(t, tr, 10, "queued")
	sendRun(t, tr, 1, 1, "completed")
	assert.Zero(t, finished(), "a job is still open")
	sendJob(t, tr, 10, "completed")
	assert.Equal(t, clock.now(), finished())

	// Jobs that show up later reopen the entry, and start the hour again.
	clock.advance(30 * time.Minute)
	sendJob(t, tr, 11, "queued")
	assert.Zero(t, finished())
	clock.advance(2 * time.Hour)
	sendJob(t, tr, 11, "completed")
	assert.Equal(t, clock.now(), finished())
	clock.advance(30 * time.Minute)
	sendJob(t, tr, 12, "completed")
	assert.Equal(t, clock.now(), finished())

	// The receiver no longer waits for a dropped job.
	tr.entries[runKey{RunID: 1, Attempt: 1}].Jobs[13] = &spanState{Started: true, Dropped: true}
	sendJob(t, tr, 14, "completed")
	assert.Equal(t, clock.now(), finished())
}

func TestEntryRemovedAfter35Days(t *testing.T) {
	tr, pipeline, clock := newTestTracker()
	sendRun(t, tr, 1, 1, "queued")

	clock.advance(35*24*time.Hour - time.Nanosecond)
	sendRun(t, tr, 1, 1, "in_progress")
	assert.Equal(t, []string{eventRunStarted, eventRunProgress}, pipeline.names())

	clock.advance(time.Nanosecond)
	sendRun(t, tr, 2, 1, "queued")
	assert.NotContains(t, tr.entries, runKey{RunID: 1, Attempt: 1})
	assert.Len(t, tr.entries, 1)
}

// The webhook that finds its own entry too old gets a new one.
func TestOldEntryIsNotReused(t *testing.T) {
	tests := []struct {
		name   string
		status string
		age    time.Duration
		want   []string
	}{
		{name: "finished", status: "completed", age: time.Hour, want: []string{eventRunEnded, eventRunStarted}},
		{name: "open", status: "queued", age: 35 * 24 * time.Hour, want: []string{eventRunStarted, eventRunStarted}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr, pipeline, clock := newTestTracker()
			key := runKey{RunID: 1, Attempt: 1}
			sendRun(t, tr, 1, 1, tt.status)
			entry := tr.entries[key]
			clock.advance(tt.age)

			sendRun(t, tr, 1, 1, "in_progress")

			assert.Equal(t, tt.want, pipeline.names())
			assert.True(t, entry.removed)
			assert.NotSame(t, entry, tr.entries[key])
			assert.Equal(t, clock.now(), tr.entries[key].Added)
		})
	}
}

func TestOldEntryInUseStays(t *testing.T) {
	tr, _, clock := newTestTracker()
	key := runKey{RunID: 1, Attempt: 1}
	sendRun(t, tr, 1, 1, "queued")
	entry := tr.entries[key]
	clock.advance(35 * 24 * time.Hour)

	entry.mu.Lock()
	sendRun(t, tr, 2, 1, "queued")
	assert.Same(t, entry, tr.entries[key])
	assert.False(t, entry.removed)
	entry.mu.Unlock()

	sendRun(t, tr, 2, 1, "queued")
	assert.NotContains(t, tr.entries, key)
}

// Whoever waits for an entry that is removed meanwhile gets a new one.
func TestRemoveEntryWhileWaiting(t *testing.T) {
	tr, _, clock := newTestTracker()
	key := runKey{RunID: 1, Attempt: 1}
	sendRun(t, tr, 1, 1, "queued")
	entry := tr.entries[key]
	entry.mu.Lock()

	// getOrAdd asks for the time while it holds the tracker's mutex. Once that
	// mutex is free again, the goroutine has the old entry.
	inGetOrAdd := make(chan struct{})
	var once sync.Once
	tr.now = func() time.Time {
		once.Do(func() { close(inGetOrAdd) })
		return clock.now()
	}
	locked := make(chan *runEntry, 1)
	go func() {
		e := tr.lockEntry(t.Context(), key, testRepo(), testResource("repo"))
		e.mu.Unlock()
		locked <- e
	}()
	<-inGetOrAdd
	tr.mu.Lock()
	assert.Same(t, entry, tr.entries[key])
	tr.mu.Unlock()

	// The entry isn't old, so only the mark tells the goroutine that it's gone.
	tr.removeEntry(t.Context(), entry)
	entry.mu.Unlock()

	got := <-locked
	assert.NotSame(t, entry, got)
	assert.Same(t, got, tr.entries[key])
}
