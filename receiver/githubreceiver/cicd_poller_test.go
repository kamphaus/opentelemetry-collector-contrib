// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"context"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configauth"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
)

var (
	run1 = runKey{RunID: 1, Attempt: 1}

	authID = component.MustNewID("testauth")
)

// apiRun returns the API's answer for the first attempt of a run.
func apiRun(runID int64, status string) *github.WorkflowRun {
	return testRunWebhook(runID, 1, status).WorkflowRun
}

// apiJob returns a job of run 1 as the API lists it.
func apiJob(jobID int64, status string) *github.WorkflowJob {
	return testJobWebhook(jobID, status).WorkflowJob
}

// unfinishedRun returns the snapshot of run 1, which must be unfinished.
func unfinishedRun(t *testing.T, tr *tracker) runCheck {
	for _, c := range tr.unfinished() {
		if c.Key == run1 {
			return c
		}
	}
	require.Fail(t, "run 1 isn't polled")
	return runCheck{}
}

// applyAnswer checks run 1 with this answer, and returns the names of the events
// that were sent for it.
func applyAnswer(t *testing.T, tr *tracker, pipeline *logsPipeline, run *github.WorkflowRun, jobs ...*github.WorkflowJob) []string {
	before := len(pipeline.names())
	require.NoError(t, tr.applyCheck(t.Context(), unfinishedRun(t, tr), run, jobs))
	return pipeline.names()[before:]
}

func TestUnfinished(t *testing.T) {
	tr, _, clock := newTestTracker()
	sendRun(t, tr, 9, 1, "queued")
	clock.advance(maxRunAge)
	sendRun(t, tr, 1, 1, "queued", "in_progress")
	sendJob(t, tr, 10, "queued")
	tr.entries[run1].Jobs[11] = &spanState{Started: true}
	sendRun(t, tr, 2, 1, "completed")
	sendRun(t, tr, 3, 1, "queued")
	tr.entries[runKey{RunID: 3, Attempt: 1}].NoPolling = true
	sendRun(t, tr, 4, 1, "queued")
	busy := tr.entries[runKey{RunID: 4, Attempt: 1}]

	want := runCheck{Owner: "org", Repo: "repo", Key: run1, RunRev: 2, JobRevs: map[int64]uint64{10: 1, 11: 0}}
	busy.mu.Lock()
	assert.Equal(t, []runCheck{want}, tr.unfinished())
	busy.mu.Unlock()
	assert.Len(t, tr.unfinished(), 2)

	clock.advance(maxRunAge)
	assert.Empty(t, tr.unfinished())
	assert.Empty(t, tr.entries, "a check removes old entries")
}

func TestCheckSendsHeartbeats(t *testing.T) {
	tr, pipeline, clock := newTestTracker()
	sendRun(t, tr, 1, 1, "in_progress")
	sendJob(t, tr, 10, "queued")
	run, job := apiRun(1, "in_progress"), apiJob(10, "queued")

	assert.Empty(t, applyAnswer(t, tr, pipeline, run, job), "webhooks sent events since the last check")
	for range 3 {
		clock.advance(5 * time.Minute)
		// The heartbeat of a check doesn't replace the one of the next check.
		assert.Equal(t, []string{eventRunProgress, eventTaskProgress}, applyAnswer(t, tr, pipeline, run, job))
		for _, ld := range pipeline.events[len(pipeline.events)-2:] {
			assert.Empty(t, eventOf(ld).Attributes().AsRaw())
			assert.Equal(t, pcommon.NewTimestampFromTime(clock.now()), eventOf(ld).Timestamp())
		}
	}

	sendJob(t, tr, 10, "in_progress")
	job = apiJob(10, "in_progress")
	assert.Equal(t, []string{eventRunProgress}, applyAnswer(t, tr, pipeline, run, job))
	assert.Equal(t, []string{eventRunProgress, eventTaskProgress}, applyAnswer(t, tr, pipeline, run, job))
}

func TestCheckSendsStarted(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	pipeline.refuse = true
	require.ErrorIs(t, tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(10, "queued")), errRefused)
	pipeline.refuse = false

	// Nothing was sent for the run and job 10, and job 11 isn't known.
	run, jobs := apiRun(1, "in_progress"), []*github.WorkflowJob{apiJob(10, "queued"), apiJob(11, "in_progress")}
	assert.Equal(t, []string{eventRunStarted, eventTaskStarted, eventTaskStarted}, applyAnswer(t, tr, pipeline, run, jobs...))
	started := eventOf(pipeline.events[0])
	assert.Equal(t, pcommon.NewTimestampFromTime(eventTime.Add(-time.Minute)), started.Timestamp())
	assert.Equal(t, "executing", started.Attributes().AsRaw()["cicd.pipeline.run.state"])
	assert.NotContains(t, started.Attributes().AsRaw(), AttributeCICDPipelineRunSenderLogin)
	assert.Equal(t, map[string]any{"service.name": "repo"}, pipeline.events[0].ResourceLogs().At(0).Resource().Attributes().AsRaw())

	assert.Equal(t, []string{eventRunProgress, eventTaskProgress, eventTaskProgress}, applyAnswer(t, tr, pipeline, run, jobs...))
}

func TestCheckReportsChanges(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendRun(t, tr, 1, 1, "queued")
	sendJob(t, tr, 10, "queued")
	job := apiJob(10, "in_progress")
	job.RunnerID = new(int64(7))
	job.RunnerName = new("runner-7")

	// The change is reported, although webhooks sent events since the last check.
	require.Equal(t, []string{eventRunProgress, eventTaskProgress}, applyAnswer(t, tr, pipeline, apiRun(1, "in_progress"), job))

	assert.Equal(t, map[string]any{"cicd.pipeline.run.state": "executing"}, eventOf(pipeline.events[2]).Attributes().AsRaw())
	attrs := eventOf(pipeline.events[3]).Attributes().AsRaw()
	assert.Equal(t, "7", attrs["cicd.worker.id"])
	assert.Equal(t, "runner-7", attrs["cicd.worker.name"])
	assert.NotContains(t, attrs, attributeCICDSpanName)
	assert.Equal(t, "executing", tr.entries[run1].Run.State)
	assert.Equal(t, "in_progress", tr.entries[run1].Jobs[10].State)
}

func TestCheckSendsEndedTheSecondTime(t *testing.T) {
	tr, pipeline, clock := newTestTracker()
	sendRun(t, tr, 1, 1, "in_progress")
	sendJob(t, tr, 10, "in_progress")
	run, job := apiRun(1, "completed"), apiJob(10, "completed")
	run.Conclusion, job.Conclusion = new("success"), new("success")

	clock.advance(time.Hour)
	assert.Empty(t, applyAnswer(t, tr, pipeline, run, job))
	assert.Equal(t, []string{eventRunProgress, eventTaskProgress}, applyAnswer(t, tr, pipeline, apiRun(1, "in_progress"), apiJob(10, "in_progress")))
	assert.Empty(t, applyAnswer(t, tr, pipeline, run, job), "an open answer starts the count again")
	assert.Zero(t, tr.entries[run1].Finished)
	assert.Equal(t, []string{eventTaskEnded, eventRunEnded}, applyAnswer(t, tr, pipeline, run, job))

	for _, ld := range pipeline.events[len(pipeline.events)-2:] {
		assert.Equal(t, pcommon.NewTimestampFromTime(eventTime), eventOf(ld).Timestamp(), "GitHub's end time")
		assert.Equal(t, "OK", eventOf(ld).Attributes().AsRaw()["otel.status_code"])
	}
	assert.Equal(t, clock.now(), tr.entries[run1].Finished)
	assert.Empty(t, tr.unfinished())
}

func TestCheckEndsRunKnownFromJob(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendJob(t, tr, 10, "completed")

	run, job := apiRun(1, "completed"), apiJob(10, "completed")
	assert.Empty(t, applyAnswer(t, tr, pipeline, run, job))
	assert.Equal(t, []string{eventRunEnded}, applyAnswer(t, tr, pipeline, run, job))
}

func TestCheckIgnoresJobs(t *testing.T) {
	earlier := apiJob(12, "in_progress")
	earlier.RunAttempt = new(int64(2))
	tests := []struct {
		name string
		job  *github.WorkflowJob
	}{
		{name: "unknown and completed", job: apiJob(11, "completed")},
		{name: "of another attempt", job: earlier},
		{name: "without ID", job: apiJob(0, "in_progress")},
		{name: "null", job: nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tr, pipeline, _ := newTestTracker()
			sendRun(t, tr, 1, 1, "in_progress")
			for range 3 {
				applyAnswer(t, tr, pipeline, apiRun(1, "in_progress"), tt.job)
			}
			assert.Equal(t, []string{eventRunStarted, eventRunProgress, eventRunProgress}, pipeline.names())
			assert.Empty(t, tr.entries[run1].Jobs)
		})
	}
}

// New jobs can move others to the next page while the pages are read.
func TestCheckCountsJobListedTwiceOnce(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendRun(t, tr, 1, 1, "in_progress")
	sendJob(t, tr, 10, "in_progress")

	applyAnswer(t, tr, pipeline, apiRun(1, "in_progress"), apiJob(10, "completed"), apiJob(10, "completed"))

	assert.Equal(t, 1, tr.entries[run1].Jobs[10].DoneSeen)
	assert.NotContains(t, pipeline.names(), eventTaskEnded)
}

func TestCheckDropsMissingJob(t *testing.T) {
	tr, pipeline, clock := newTestTracker()
	sendRun(t, tr, 1, 1, "in_progress")
	sendJob(t, tr, 10, "queued")
	job := func() *spanState { return tr.entries[run1].Jobs[10] }

	// It doesn't count while the run is open.
	for range 3 {
		applyAnswer(t, tr, pipeline, apiRun(1, "in_progress"))
	}
	assert.Zero(t, job().MissingSeen)

	sendRun(t, tr, 1, 1, "completed")
	sent := len(pipeline.names())
	completed := apiRun(1, "completed")
	assert.Empty(t, applyAnswer(t, tr, pipeline, completed))
	assert.Equal(t, 1, job().MissingSeen)
	assert.Equal(t, []string{eventTaskProgress}, applyAnswer(t, tr, pipeline, completed, apiJob(10, "queued")))
	assert.Zero(t, job().MissingSeen, "the count starts again")
	assert.Empty(t, applyAnswer(t, tr, pipeline, completed))
	assert.Empty(t, applyAnswer(t, tr, pipeline, apiRun(1, "in_progress")), "the run has ended, so there is no event")
	assert.Zero(t, job().MissingSeen, "the count starts again")
	assert.Empty(t, applyAnswer(t, tr, pipeline, completed))
	assert.False(t, job().Dropped)
	assert.Empty(t, applyAnswer(t, tr, pipeline, completed))

	assert.True(t, job().Dropped)
	assert.Len(t, pipeline.names(), sent+1)
	assert.Equal(t, clock.now(), tr.entries[run1].Finished)
	assert.Empty(t, tr.unfinished())
}

func TestCheckFindsDroppedJob(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendJob(t, tr, 10, "queued")
	tr.entries[run1].Jobs[10].Dropped = true

	applyAnswer(t, tr, pipeline, apiRun(1, "completed"), apiJob(10, "queued"))

	assert.False(t, tr.entries[run1].Jobs[10].Dropped)
}

func TestWebhookOfDroppedJob(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendJob(t, tr, 10, "queued")
	sendRun(t, tr, 1, 1, "completed")
	applyAnswer(t, tr, pipeline, apiRun(1, "completed"))
	applyAnswer(t, tr, pipeline, apiRun(1, "completed"))
	require.Empty(t, tr.unfinished())

	sendJob(t, tr, 10, "in_progress")

	assert.Equal(t, []string{eventTaskStarted, eventRunEnded, eventTaskProgress}, pipeline.names())
	assert.Zero(t, tr.entries[run1].Finished)
	assert.Zero(t, tr.entries[run1].Jobs[10].MissingSeen)
	unfinishedRun(t, tr)
}

func TestWebhookResetsDoneSeen(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendRun(t, tr, 1, 1, "queued")
	sendJob(t, tr, 10, "queued")
	run, job := apiRun(1, "completed"), apiJob(10, "completed")
	applyAnswer(t, tr, pipeline, run, job)

	sendRun(t, tr, 1, 1, "in_progress")
	sendJob(t, tr, 10, "in_progress")

	assert.Empty(t, applyAnswer(t, tr, pipeline, run, job), "it's the first check again")
	assert.Equal(t, []string{eventTaskEnded, eventRunEnded}, applyAnswer(t, tr, pipeline, run, job))
}

func TestWebhookDuringCheck(t *testing.T) {
	setup := func(t *testing.T) (*tracker, *logsPipeline, runCheck) {
		tr, pipeline, _ := newTestTracker()
		sendRun(t, tr, 1, 1, "queued")
		sendJob(t, tr, 10, "queued")
		sendJob(t, tr, 11, "queued")
		applyAnswer(t, tr, pipeline, apiRun(1, "queued"), apiJob(10, "queued"), apiJob(11, "queued"))
		pipeline.events = nil
		return tr, pipeline, unfinishedRun(t, tr)
	}

	t.Run("run", func(t *testing.T) {
		tr, pipeline, c := setup(t)
		sendRun(t, tr, 1, 1, "in_progress")
		require.NoError(t, tr.applyCheck(t.Context(), c, apiRun(1, "queued"), []*github.WorkflowJob{apiJob(10, "queued"), apiJob(11, "queued")}))
		assert.Equal(t, []string{eventRunProgress, eventTaskProgress, eventTaskProgress}, pipeline.names(), "the jobs still get their events")
		assert.Equal(t, "executing", tr.entries[run1].Run.State)
		assert.False(t, tr.entries[run1].Run.SentSinceCheck)
	})

	t.Run("job", func(t *testing.T) {
		tr, pipeline, c := setup(t)
		sendJob(t, tr, 10, "in_progress")
		before := *tr.entries[run1].Jobs[10]
		require.NoError(t, tr.applyCheck(t.Context(), c, apiRun(1, "queued"), []*github.WorkflowJob{apiJob(10, "completed"), apiJob(11, "queued")}))
		assert.Equal(t, []string{eventTaskProgress, eventRunProgress, eventTaskProgress}, pipeline.names())
		before.SentSinceCheck = false
		assert.Equal(t, before, *tr.entries[run1].Jobs[10], "nothing is counted")
	})

	t.Run("new job", func(t *testing.T) {
		tr, pipeline, c := setup(t)
		sendJob(t, tr, 12, "queued")
		require.NoError(t, tr.applyCheck(t.Context(), c, apiRun(1, "queued"),
			[]*github.WorkflowJob{apiJob(10, "queued"), apiJob(11, "queued"), apiJob(12, "in_progress")}))
		assert.Equal(t, []string{eventTaskStarted, eventRunProgress, eventTaskProgress, eventTaskProgress}, pipeline.names())
		assert.Equal(t, "queued", tr.entries[run1].Jobs[12].State)
	})

	t.Run("missing jobs", func(t *testing.T) {
		tr, _, c := setup(t)
		sendJob(t, tr, 10, "in_progress")
		sendJob(t, tr, 12, "queued")
		require.NoError(t, tr.applyCheck(t.Context(), c, apiRun(1, "completed"), nil))
		assert.Zero(t, tr.entries[run1].Jobs[10].MissingSeen)
		assert.Equal(t, 1, tr.entries[run1].Jobs[11].MissingSeen, "no webhook came for this one")
		assert.Zero(t, tr.entries[run1].Jobs[12].MissingSeen)
	})

	t.Run("job with Rev 0", func(t *testing.T) {
		tr, pipeline, _ := setup(t)
		// Job 12 is only known from a check, so no webhook raised its Rev.
		applyAnswer(t, tr, pipeline, apiRun(1, "queued"), apiJob(12, "queued"))
		pipeline.events = nil
		assert.Contains(t, applyAnswer(t, tr, pipeline, apiRun(1, "queued"), apiJob(12, "in_progress")), eventTaskProgress)
		assert.Equal(t, "in_progress", tr.entries[run1].Jobs[12].State)
	})

	t.Run("removed", func(t *testing.T) {
		tr, pipeline, c := setup(t)
		delete(tr.entries, run1)
		require.NoError(t, tr.applyCheck(t.Context(), c, apiRun(1, "in_progress"), nil))
		assert.False(t, tr.noteNotFound(c))
		assert.Empty(t, pipeline.names())
		assert.Empty(t, tr.entries, "it isn't added again")
	})
}

// Whoever waits for an entry must notice that it was removed meanwhile.
func TestCheckOfRemovedEntry(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendRun(t, tr, 1, 1, "queued")
	c := unfinishedRun(t, tr)
	tr.entries[run1].removed = true

	require.NoError(t, tr.applyCheck(t.Context(), c, apiRun(1, "in_progress"), nil))
	assert.False(t, tr.noteNotFound(c))

	assert.Equal(t, []string{eventRunStarted}, pipeline.names())
	assert.Zero(t, tr.entries[run1].NotFoundSeen)
}

func TestRefusedEventsOfCheck(t *testing.T) {
	var refused string
	pipeline := &logsPipeline{}
	tr := newTracker(func(ctx context.Context, ld plog.Logs) error {
		if name := eventOf(ld).EventName(); name == refused {
			return fmt.Errorf("%w: %s", errRefused, name)
		}
		return pipeline.send(ctx, ld)
	}, "1.2.3", func() time.Time { return eventTime }, zap.NewNop())
	check := func(run *github.WorkflowRun, jobs ...*github.WorkflowJob) error {
		pipeline.events = nil
		return tr.applyCheck(t.Context(), unfinishedRun(t, tr), run, jobs)
	}
	sendJob(t, tr, 10, "queued")

	refused = eventRunStarted
	require.ErrorIs(t, check(apiRun(1, "queued"), apiJob(10, "in_progress"), apiJob(11, "queued")), errRefused)
	assert.Equal(t, []string{eventTaskProgress, eventTaskStarted}, pipeline.names(), "the others don't suffer")

	refused = eventTaskProgress
	err := check(apiRun(1, "queued"), apiJob(10, "queued"), apiJob(11, "in_progress"))
	require.ErrorIs(t, err, errRefused)
	assert.Equal(t, 2, strings.Count(err.Error(), eventTaskProgress), "both errors are reported")
	assert.Equal(t, []string{eventRunStarted}, pipeline.names())
	assert.Equal(t, "queued", tr.entries[run1].Jobs[11].State)

	refused = eventTaskEnded
	completed := []*github.WorkflowJob{apiJob(10, "completed"), apiJob(11, "completed")}
	require.NoError(t, check(apiRun(1, "completed"), completed...))
	require.ErrorIs(t, check(apiRun(1, "completed"), completed...), errRefused)
	assert.Equal(t, []string{eventRunEnded}, pipeline.names())

	refused = ""
	require.NoError(t, check(apiRun(1, "completed"), completed...))
	assert.Equal(t, []string{eventTaskEnded, eventTaskEnded}, pipeline.names(), "they are sent at the next check")
	assert.Empty(t, tr.unfinished())
}

// Jobs that weren't looked at anymore must not count as missing.
func TestCheckStopsWithContext(t *testing.T) {
	tr, pipeline, _ := newTestTracker()
	sendRun(t, tr, 1, 1, "in_progress")
	for _, id := range []int64{10, 11, 12} {
		sendJob(t, tr, id, "queued")
	}
	completed := []*github.WorkflowJob{apiJob(10, "completed"), apiJob(11, "completed"), apiJob(12, "completed")}
	applyAnswer(t, tr, pipeline, apiRun(1, "completed"), completed...)
	tr.entries[run1].Jobs[12].MissingSeen = 1
	pipeline.events = nil
	c := unfinishedRun(t, tr)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	tr.send = func(ctx context.Context, ld plog.Logs) error {
		cancel()
		return pipeline.send(ctx, ld)
	}
	require.ErrorIs(t, tr.applyCheck(ctx, c, apiRun(1, "completed"), completed), context.Canceled)

	assert.Equal(t, []string{eventTaskEnded}, pipeline.names())
	entry := tr.entries[run1]
	assert.True(t, entry.Jobs[10].Ended)
	assert.Equal(t, spanState{Started: true, State: "queued", DoneSeen: 1, Rev: 1}, *entry.Jobs[11])
	assert.Equal(t, spanState{Started: true, State: "queued", DoneSeen: 1, MissingSeen: 1, Rev: 1}, *entry.Jobs[12])
	assert.False(t, entry.Run.Ended)

	// The context can also end while the check waits for the entry.
	before := entry.Run
	require.ErrorIs(t, tr.applyCheck(ctx, unfinishedRun(t, tr), apiRun(1, "completed"), completed), context.Canceled)
	assert.Equal(t, before, entry.Run)
	assert.Len(t, pipeline.names(), 1)
}

// A webhook that comes while a check sends an event waits, and then sees that the
// event was sent.
func TestWebhookWaitsForCheck(t *testing.T) {
	tests := []struct {
		name    string
		run     spanState
		status  string
		webhook string
		want    []string
	}{
		{name: "started", status: "queued", webhook: "in_progress", want: []string{eventRunStarted, eventRunProgress}},
		{name: "ended", run: spanState{Started: true, State: "executing", DoneSeen: 1}, status: "completed", webhook: "completed", want: []string{eventRunEnded}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			pipeline := &logsPipeline{}
			sending, release := make(chan struct{}, 1), make(chan struct{})
			// The webhook asks for the time just before it waits for the entry.
			var webhookCame atomic.Bool
			var once sync.Once
			looking := make(chan struct{})
			tr := newTracker(func(ctx context.Context, ld plog.Logs) error {
				select {
				case sending <- struct{}{}:
				default:
				}
				<-release
				return pipeline.send(ctx, ld)
			}, "1.2.3", func() time.Time {
				if webhookCame.Load() {
					once.Do(func() { close(looking) })
				}
				return eventTime
			}, zap.NewNop())
			tr.entries[run1] = &runEntry{Owner: "org", Repo: "repo", Key: run1, Added: eventTime, Run: tt.run, Jobs: map[int64]*spanState{}}
			c := unfinishedRun(t, tr)

			errs := make(chan error, 2)
			go func() { errs <- tr.applyCheck(t.Context(), c, apiRun(1, tt.status), nil) }()
			<-sending
			webhookCame.Store(true)
			go func() {
				errs <- tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, tt.webhook))
			}()
			<-looking
			close(release)
			require.NoError(t, <-errs)
			require.NoError(t, <-errs)

			assert.Equal(t, tt.want, pipeline.names())
		})
	}
}

func TestCheckIsSaved(t *testing.T) {
	ext := &testStorage{}
	tr, pipeline, _, _ := newStoredTracker(t, ext)
	sendRun(t, tr, 1, 1, "in_progress")

	require.Empty(t, applyAnswer(t, tr, pipeline, apiRun(1, "completed")))
	require.NoError(t, tr.store.writePending())
	assert.Contains(t, ext.get("run/1/1"), `"done_seen":1`, "it's saved without an event, too")

	applyAnswer(t, tr, pipeline, apiRun(1, "in_progress"), apiJob(10, "in_progress"))
	applyAnswer(t, tr, pipeline, apiRun(1, "completed"), apiJob(10, "in_progress"))
	require.NoError(t, tr.store.writePending())
	assert.Contains(t, ext.get("run/1/1"), `"done_seen":1`)
	assert.Contains(t, ext.get("run/1/1"), `"10":{"started":true`)
	assert.NotContains(t, ext.get("run/1/1"), "sent_since_check")

	sendRun(t, tr, 1, 1, "in_progress")
	require.NoError(t, tr.store.writePending())
	assert.NotContains(t, ext.get("run/1/1"), "done_seen", "a webhook's reset is saved, too")

	assert.False(t, tr.noteNotFound(unfinishedRun(t, tr)))
	require.NoError(t, tr.store.writePending())
	assert.Contains(t, ext.get("run/1/1"), `"not_found_seen":1`)
	assert.True(t, tr.noteNotFound(unfinishedRun(t, tr)))
	require.NoError(t, tr.store.writePending())
	assert.Contains(t, ext.get("run/1/1"), `"no_polling":true`)

	// This webhook leads to no event, so only the reset is a reason to save.
	sendRun(t, tr, 1, 1, "queued")
	require.NoError(t, tr.store.close(t.Context()))
	assert.NotContains(t, ext.get("run/1/1"), "no_polling")
	assert.NotContains(t, ext.get("run/1/1"), "not_found_seen")
}

// fakeGitHub is GitHub's API for the runs of org/repo.
type fakeGitHub struct {
	*httptest.Server

	mu sync.Mutex
	// runs and jobs are the answers by run ID. Other runs aren't found.
	runs map[int64]*github.WorkflowRun
	jobs map[int64][]*github.WorkflowJob
	// intercept answers a call itself if it returns true.
	intercept func(w http.ResponseWriter, r *http.Request) bool
	calls     []string
	auth      []string
}

func newFakeGitHub(t *testing.T) *fakeGitHub {
	f := &fakeGitHub{runs: map[int64]*github.WorkflowRun{}, jobs: map[int64][]*github.WorkflowJob{}}
	mux := http.NewServeMux()
	const path = "GET /api/v3/repos/org/repo/actions/runs/{run}/attempts/1"
	mux.HandleFunc(path, func(w http.ResponseWriter, r *http.Request) { f.answer(w, r, false) })
	mux.HandleFunc(path+"/jobs", func(w http.ResponseWriter, r *http.Request) { f.answer(w, r, true) })
	f.Server = httptest.NewServer(mux)
	t.Cleanup(f.Close)
	return f
}

func (f *fakeGitHub) answer(w http.ResponseWriter, r *http.Request, jobs bool) {
	f.mu.Lock()
	id, _ := strconv.ParseInt(r.PathValue("run"), 10, 64)
	call := "run " + r.PathValue("run")
	if jobs {
		call = "jobs " + r.PathValue("run")
	}
	f.calls = append(f.calls, call)
	f.auth = append(f.auth, r.Header.Get("Authorization"))
	intercept, run, list := f.intercept, f.runs[id], f.jobs[id]
	f.mu.Unlock()

	if intercept != nil && intercept(w, r) {
		return
	}
	switch {
	case run == nil:
		http.Error(w, `{"message": "Not Found"}`, http.StatusNotFound)
	case !jobs:
		_ = json.NewEncoder(w).Encode(run)
	default:
		page := max(1, atoi(r.URL.Query().Get("page")))
		perPage := atoi(r.URL.Query().Get("per_page"))
		if perPage == 0 {
			perPage = 30
		}
		start, end := min(len(list), (page-1)*perPage), min(len(list), page*perPage)
		if end < len(list) {
			w.Header().Set("Link", fmt.Sprintf(`<%s%s?per_page=%d&page=%d>; rel="next"`, f.URL, r.URL.Path, perPage, page+1))
		}
		_ = json.NewEncoder(w).Encode(github.Jobs{TotalCount: new(len(list)), Jobs: list[start:end]})
	}
}

func atoi(s string) int {
	i, _ := strconv.Atoi(s)
	return i
}

// set changes the answers.
func (f *fakeGitHub) set(run *github.WorkflowRun, jobs ...*github.WorkflowJob) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.runs[run.GetID()] = run
	f.jobs[run.GetID()] = jobs
}

func (f *fakeGitHub) setIntercept(intercept func(http.ResponseWriter, *http.Request) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.intercept = intercept
}

// takeCalls returns the calls since the last time.
func (f *fakeGitHub) takeCalls() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	calls := f.calls
	f.calls = nil
	return calls
}

// newTestPoller returns a poller of the fake API, and what it logs from warnings on.
func newTestPoller(t *testing.T, api *fakeGitHub, tr *tracker, clock *testClock) (*poller, *observer.ObservedLogs) {
	client, err := newPollerClient(api.Client(), api.URL)
	require.NoError(t, err)
	core, observed := observer.New(zapcore.InfoLevel)
	return newPoller(client, tr, 5*time.Minute, clock.now, zap.New(core)), observed
}

func TestPollMoreThan100Jobs(t *testing.T) {
	api := newFakeGitHub(t)
	tr, pipeline, clock := newTestTracker()
	p, observed := newTestPoller(t, api, tr, clock)
	sendRun(t, tr, 1, 1, "in_progress")
	jobs := make([]*github.WorkflowJob, 0, 101)
	for id := range int64(101) {
		jobs = append(jobs, apiJob(id+1, "queued"))
	}
	api.set(apiRun(1, "in_progress"), jobs...)

	p.checkAll(t.Context())

	assert.Equal(t, []string{"run 1", "jobs 1", "jobs 1"}, api.takeCalls())
	assert.Len(t, tr.entries[run1].Jobs, 101)
	assert.Len(t, pipeline.names(), 102)
	assert.Zero(t, observed.Len())
}

func TestPollUntilFinished(t *testing.T) {
	api := newFakeGitHub(t)
	tr, pipeline, clock := newTestTracker()
	p, _ := newTestPoller(t, api, tr, clock)
	check := func() []string {
		clock.advance(5 * time.Minute)
		p.checkAll(t.Context())
		return api.takeCalls()
	}
	sendRun(t, tr, 1, 1, "in_progress")
	sendJob(t, tr, 10, "in_progress")
	sendJob(t, tr, 11, "in_progress")
	calls := []string{"run 1", "jobs 1"}

	api.set(apiRun(1, "completed"), apiJob(10, "completed"), apiJob(11, "in_progress"))
	assert.Equal(t, calls, check())
	assert.Equal(t, calls, check())
	assert.Equal(t, calls, check(), "a job is still open")
	api.set(apiRun(1, "completed"), apiJob(10, "completed"), apiJob(11, "completed"))
	assert.Equal(t, calls, check())
	assert.Equal(t, calls, check())
	assert.Empty(t, check())

	assert.Equal(t, []string{
		eventRunStarted, eventTaskStarted, eventTaskStarted,
		eventTaskEnded, eventTaskProgress, eventRunEnded,
		eventTaskProgress,
		eventTaskEnded,
	}, pipeline.names())
}

func TestPollNotFound(t *testing.T) {
	for _, part := range []string{"run", "jobs"} {
		t.Run(part, func(t *testing.T) {
			api := newFakeGitHub(t)
			tr, pipeline, clock := newTestTracker()
			p, _ := newTestPoller(t, api, tr, clock)
			core, observed := observer.New(zapcore.DebugLevel)
			p.logger = zap.New(core)
			sendRun(t, tr, 1, 1, "queued")
			sendRun(t, tr, 2, 1, "queued")
			api.set(apiRun(1, "queued"))
			api.set(apiRun(2, "queued"))
			notFound := func(w http.ResponseWriter, r *http.Request) bool {
				if r.PathValue("run") != "1" || part == "jobs" && !strings.HasSuffix(r.URL.Path, "/jobs") {
					return false
				}
				http.Error(w, `{"message": "Not Found"}`, http.StatusNotFound)
				return true
			}
			// check returns the runs that were asked about, and the levels of
			// the logs about run 1.
			check := func() (calls []string, levels []zapcore.Level) {
				p.checkAll(t.Context())
				for _, log := range observed.TakeAll() {
					assert.EqualValues(t, 1, log.ContextMap()["run_id"])
					levels = append(levels, log.Level)
				}
				for _, call := range api.takeCalls() {
					if strings.HasPrefix(call, "run ") {
						calls = append(calls, call)
					}
				}
				return calls, levels
			}
			assertCheck := func(polled bool, want ...zapcore.Level) {
				t.Helper()
				calls, levels := check()
				assert.Contains(t, calls, "run 2")
				assert.Equal(t, polled, slices.Contains(calls, "run 1"))
				assert.Equal(t, want, levels)
			}

			// An answer in between starts the count again.
			api.setIntercept(notFound)
			assertCheck(true, zapcore.DebugLevel)
			api.setIntercept(nil)
			assertCheck(true)
			api.setIntercept(notFound)
			assertCheck(true, zapcore.DebugLevel)
			assertCheck(true, zapcore.WarnLevel)
			assertCheck(false)

			// A webhook does so, too, and the run is polled again.
			sendRun(t, tr, 1, 1, "in_progress")
			assert.Contains(t, pipeline.names(), eventRunProgress, "webhooks still count")
			assertCheck(true, zapcore.DebugLevel)
			sendJob(t, tr, 10, "queued")
			assertCheck(true, zapcore.DebugLevel)
			assertCheck(true, zapcore.WarnLevel)
			sendJob(t, tr, 10, "queued")
			assertCheck(true, zapcore.DebugLevel)
			api.setIntercept(nil)
			assertCheck(true)
		})
	}
}

// The answer may be older than the webhook.
func TestNotFoundDuringWebhook(t *testing.T) {
	for name, webhook := range map[string]func(*testing.T, *tracker){
		"run":     func(t *testing.T, tr *tracker) { sendRun(t, tr, 1, 1, "in_progress") },
		"job":     func(t *testing.T, tr *tracker) { sendJob(t, tr, 10, "in_progress") },
		"new job": func(t *testing.T, tr *tracker) { sendJob(t, tr, 11, "queued") },
	} {
		t.Run(name, func(t *testing.T) {
			tr, _, _ := newTestTracker()
			sendRun(t, tr, 1, 1, "queued")
			sendJob(t, tr, 10, "queued")
			c := unfinishedRun(t, tr)
			assert.False(t, tr.noteNotFound(c))
			assert.Equal(t, 1, tr.entries[run1].NotFoundSeen)

			webhook(t, tr)

			assert.False(t, tr.noteNotFound(c))
			assert.Zero(t, tr.entries[run1].NotFoundSeen)
			unfinishedRun(t, tr)
		})
	}
}

func TestPollFailure(t *testing.T) {
	respond := func(status int, body string) func(http.ResponseWriter, *http.Request) bool {
		return func(w http.ResponseWriter, r *http.Request) bool {
			if !strings.HasSuffix(r.URL.Path, "/jobs") {
				return false
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
			return true
		}
	}
	tests := map[string]func(http.ResponseWriter, *http.Request) bool{
		"401":      respond(http.StatusUnauthorized, `{"message": "Bad credentials"}`),
		"403":      respond(http.StatusForbidden, `{"message": "Resource not accessible by integration"}`),
		"500":      respond(http.StatusInternalServerError, ""),
		"not JSON": respond(http.StatusOK, "<html>"),
		"null":     respond(http.StatusOK, "null"),
		"second page": func(w http.ResponseWriter, r *http.Request) bool {
			if r.URL.Query().Get("page") != "2" {
				return false
			}
			w.WriteHeader(http.StatusBadGateway)
			return true
		},
		"other run": func(w http.ResponseWriter, _ *http.Request) bool {
			_, _ = w.Write([]byte("{}"))
			return true
		},
	}
	for name, intercept := range tests {
		t.Run(name, func(t *testing.T) {
			api := newFakeGitHub(t)
			tr, pipeline, clock := newTestTracker()
			p, observed := newTestPoller(t, api, tr, clock)
			sendJob(t, tr, 1000, "queued")
			jobs := make([]*github.WorkflowJob, 0, 101)
			for id := range int64(101) {
				jobs = append(jobs, apiJob(1000+id, "completed"))
			}
			api.set(apiRun(1, "in_progress"), jobs...)
			api.setIntercept(intercept)

			for range 2 {
				p.checkAll(t.Context())
			}
			assert.Equal(t, []string{eventTaskStarted}, pipeline.names())
			require.Equal(t, 2, observed.Len(), "one warning per check")
			assert.Equal(t, zapcore.WarnLevel, observed.All()[0].Level)

			api.setIntercept(nil)
			p.checkAll(t.Context())
			assert.Equal(t, []string{eventTaskStarted, eventRunStarted}, pipeline.names(), "failed checks don't count as completed")
		})
	}
}

func TestPollRateLimit(t *testing.T) {
	const secondary = `{"message": "You have exceeded a secondary rate limit", "documentation_url": "https://docs.github.com/rest/overview/rate-limits-for-the-rest-api#about-secondary-rate-limits"}`
	limited := func(status int, body string, header ...string) func(http.ResponseWriter) {
		return func(w http.ResponseWriter) {
			for i := 0; i < len(header); i += 2 {
				w.Header().Set(header[i], header[i+1])
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(body))
		}
	}
	unix := func(d time.Duration) string { return strconv.FormatInt(eventTime.Add(d).Unix(), 10) }
	tests := []struct {
		name   string
		answer func(http.ResponseWriter)
		wait   time.Duration
	}{
		{name: "primary", answer: limited(http.StatusForbidden, `{}`, "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", unix(20*time.Minute)), wait: 20 * time.Minute},
		{name: "primary, reset is over", answer: limited(http.StatusTooManyRequests, `{}`, "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", unix(-time.Second)), wait: time.Minute},
		{name: "primary without a time", answer: limited(http.StatusForbidden, `{}`, "X-RateLimit-Remaining", "0"), wait: time.Minute},
		{name: "secondary without a time", answer: limited(http.StatusForbidden, secondary), wait: time.Minute},
		{name: "secondary with the primary limit's window", answer: limited(http.StatusForbidden, secondary, "X-RateLimit-Remaining", "4000", "X-RateLimit-Reset", strconv.FormatInt(time.Now().Add(50*time.Minute).Unix(), 10)), wait: time.Minute},
		{name: "secondary with Retry-After", answer: limited(http.StatusForbidden, secondary, "Retry-After", "90"), wait: 90 * time.Second},
		{name: "unknown 429 with Retry-After", answer: limited(http.StatusTooManyRequests, `{}`, "Retry-After", "120"), wait: 2 * time.Minute},
		{name: "unknown 429", answer: limited(http.StatusTooManyRequests, `{}`), wait: time.Minute},
		{name: "unknown 403 with Retry-After", answer: limited(http.StatusForbidden, `{}`, "Retry-After", "120"), wait: 2 * time.Minute},
		{name: "Retry-After comes before the reset", answer: limited(http.StatusForbidden, `{}`, "Retry-After", "120", "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", unix(20*time.Minute)), wait: 2 * time.Minute},
		{name: "Retry-After is zero", answer: limited(http.StatusTooManyRequests, `{}`, "Retry-After", "0"), wait: time.Minute},
		{name: "Retry-After isn't a number", answer: limited(http.StatusTooManyRequests, `{}`, "Retry-After", "soon", "X-RateLimit-Remaining", "0", "X-RateLimit-Reset", unix(20*time.Minute)), wait: 20 * time.Minute},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := newFakeGitHub(t)
			tr, pipeline, clock := newTestTracker()
			p, observed := newTestPoller(t, api, tr, clock)
			for id := range int64(20) {
				sendRun(t, tr, id+1, 1, "queued")
				api.set(apiRun(id+1, "in_progress"))
			}
			api.setIntercept(func(w http.ResponseWriter, _ *http.Request) bool {
				tt.answer(w)
				return true
			})

			p.checkAll(t.Context())
			assert.LessOrEqual(t, len(api.takeCalls()), maxConcurrentCalls, "no other runs are checked")
			require.Equal(t, 1, observed.Len())
			assert.Equal(t, zapcore.WarnLevel, observed.All()[0].Level)

			api.setIntercept(nil)
			clock.advance(tt.wait - time.Nanosecond)
			p.checkAll(t.Context())
			assert.Empty(t, api.takeCalls())
			clock.advance(time.Nanosecond)
			p.checkAll(t.Context())
			assert.Len(t, api.takeCalls(), 40)
			assert.Len(t, pipeline.names(), 40)
			assert.Equal(t, 1, observed.Len())
		})
	}
}

// Credentials that don't work for one run don't work for the others either.
func TestPollUnauthorized(t *testing.T) {
	unauthorized := func(w http.ResponseWriter) {
		http.Error(w, `{"message": "Bad credentials"}`, http.StatusUnauthorized)
	}

	t.Run("all runs", func(t *testing.T) {
		api := newFakeGitHub(t)
		tr, _, clock := newTestTracker()
		p, observed := newTestPoller(t, api, tr, clock)
		for id := range int64(20) {
			sendRun(t, tr, id+1, 1, "queued")
			api.set(apiRun(id+1, "in_progress"))
		}
		api.setIntercept(func(w http.ResponseWriter, _ *http.Request) bool {
			unauthorized(w)
			return true
		})
		for i := range 2 {
			p.checkAll(t.Context())
			calls := len(api.takeCalls())
			assert.Positive(t, calls, "every check tries again")
			assert.LessOrEqual(t, calls, maxConcurrentCalls)
			require.Equal(t, i+1, observed.Len(), "one warning per check")
			assert.Equal(t, zapcore.WarnLevel, observed.All()[i].Level)
		}

		api.setIntercept(nil)
		p.checkAll(t.Context())
		assert.Len(t, api.takeCalls(), 40)
		assert.Equal(t, 2, observed.Len())
	})

	t.Run("after an answer", func(t *testing.T) {
		api := newFakeGitHub(t)
		tr, pipeline, clock := newTestTracker()
		p, observed := newTestPoller(t, api, tr, clock)
		sendRun(t, tr, 1, 1, "queued")
		sendRun(t, tr, 2, 1, "queued")
		api.set(apiRun(1, "in_progress"))
		api.set(apiRun(2, "in_progress"))
		run1Done := make(chan struct{})
		tr.send = func(ctx context.Context, ld plog.Logs) error {
			defer close(run1Done)
			return pipeline.send(ctx, ld)
		}
		api.setIntercept(func(w http.ResponseWriter, r *http.Request) bool {
			if r.PathValue("run") != "2" {
				return false
			}
			<-run1Done
			unauthorized(w)
			return true
		})

		p.checkAll(t.Context())
		assert.Equal(t, []string{eventRunStarted, eventRunStarted, eventRunProgress}, pipeline.names())
		assert.Equal(t, 1, observed.Len())
		api.takeCalls()

		tr.send = pipeline.send
		api.setIntercept(nil)
		p.checkAll(t.Context())
		assert.ElementsMatch(t, []string{"run 1", "jobs 1", "run 2", "jobs 2"}, api.takeCalls())
	})
}

// The limit can be reached between two calls for the same run.
func TestPollRateLimitStopsNextPage(t *testing.T) {
	api := newFakeGitHub(t)
	tr, pipeline, clock := newTestTracker()
	p, observed := newTestPoller(t, api, tr, clock)
	sendRun(t, tr, 1, 1, "queued")
	api.set(apiRun(1, "in_progress"))
	api.setIntercept(func(http.ResponseWriter, *http.Request) bool {
		// This is what the answer to another run does.
		p.pause(clock.now().Add(time.Minute), errRefused)
		return false
	})

	p.checkAll(t.Context())

	assert.Equal(t, []string{"run 1"}, api.takeCalls())
	assert.Equal(t, []string{eventRunStarted}, pipeline.names())
	assert.Equal(t, 1, observed.Len(), "only the limit is logged")
}

// Runs that were checked before the limit was reached aren't checked again right
// after the reset, but they are if an interval has passed.
func TestPollContinuesAfterRateLimit(t *testing.T) {
	for _, tt := range []struct {
		name string
		wait time.Duration
		want []string
	}{
		{name: "short", wait: time.Minute, want: []string{"run 2", "jobs 2"}},
		{name: "longer than the interval", wait: 20 * time.Minute, want: []string{"run 1", "jobs 1", "run 2", "jobs 2"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			api := newFakeGitHub(t)
			tr, _, clock := newTestTracker()
			p, _ := newTestPoller(t, api, tr, clock)
			// Run 1 is sent alone at first, so that it's certainly done.
			run1Done := make(chan struct{})
			tr.send = func(context.Context, plog.Logs) error {
				close(run1Done)
				return nil
			}
			tr.entries[run1] = &runEntry{Owner: "org", Repo: "repo", Key: run1, Added: eventTime, Jobs: map[int64]*spanState{}}
			run2 := runKey{RunID: 2, Attempt: 1}
			tr.entries[run2] = &runEntry{Owner: "org", Repo: "repo", Key: run2, Added: eventTime, Jobs: map[int64]*spanState{}}
			api.set(apiRun(1, "in_progress"))
			api.set(apiRun(2, "in_progress"))
			api.setIntercept(func(w http.ResponseWriter, r *http.Request) bool {
				if r.PathValue("run") != "2" {
					return false
				}
				<-run1Done
				w.Header().Set("X-RateLimit-Remaining", "0")
				w.Header().Set("X-RateLimit-Reset", strconv.FormatInt(eventTime.Add(tt.wait).Unix(), 10))
				w.WriteHeader(http.StatusForbidden)
				return true
			})
			p.checkAll(t.Context())
			api.takeCalls()

			tr.send = func(context.Context, plog.Logs) error { return nil }
			api.setIntercept(nil)
			clock.advance(tt.wait)
			p.checkAll(t.Context())
			assert.ElementsMatch(t, tt.want, api.takeCalls())

			// The next check is a complete one again.
			clock.advance(5 * time.Minute)
			p.checkAll(t.Context())
			assert.Len(t, api.takeCalls(), 4)
		})
	}
}

func TestPollLimitsConcurrency(t *testing.T) {
	api := newFakeGitHub(t)
	tr, _, clock := newTestTracker()
	p, _ := newTestPoller(t, api, tr, clock)
	for id := range int64(20) {
		sendRun(t, tr, id+1, 1, "queued")
		api.set(apiRun(id+1, "queued"))
	}
	var mu sync.Mutex
	var running, most int
	full := make(chan struct{})
	api.setIntercept(func(http.ResponseWriter, *http.Request) bool {
		mu.Lock()
		running++
		most = max(most, running)
		if running == maxConcurrentCalls && most == running {
			select {
			case <-full:
			default:
				close(full)
			}
		}
		mu.Unlock()
		<-full // Without concurrency, this would never end.
		mu.Lock()
		running--
		mu.Unlock()
		return false
	})

	p.checkAll(t.Context())

	assert.Equal(t, maxConcurrentCalls, most)
	assert.Len(t, api.takeCalls(), 40)
}

func TestPollMakesUpForRefusedEvents(t *testing.T) {
	api := newFakeGitHub(t)
	tr, pipeline, clock := newTestTracker()
	p, observed := newTestPoller(t, api, tr, clock)
	pipeline.refuse = true
	require.ErrorIs(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued")), errRefused)
	require.ErrorIs(t, tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(10, "queued")), errRefused)
	api.set(apiRun(1, "queued"), apiJob(10, "queued"))

	p.checkAll(t.Context())
	p.checkAll(t.Context())
	assert.Equal(t, 2, observed.Len(), "one log line per run and check")
	pipeline.refuse = false
	p.checkAll(t.Context())

	assert.Equal(t, []string{eventRunStarted, eventTaskStarted}, pipeline.names())
	assert.Equal(t, 2, observed.Len())
}

// testAuth is an extension that authenticates HTTP clients.
type testAuth struct {
	component.StartFunc
	component.ShutdownFunc
}

type roundTripperFunc func(*http.Request) (*http.Response, error)

func (f roundTripperFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func (testAuth) RoundTripper(base http.RoundTripper) (http.RoundTripper, error) {
	return roundTripperFunc(func(r *http.Request) (*http.Response, error) {
		r = r.Clone(r.Context())
		r.Header.Set("Authorization", "token from the extension")
		return base.RoundTrip(r)
	}), nil
}

// newPollingConfig returns a config that polls the API with testAuth.
func newPollingConfig(t *testing.T, api *fakeGitHub) *Config {
	cfg := newCICDEventsTestConfig(t)
	cfg.WebHook.CICDEvents.PollInterval = 10 * time.Millisecond
	cfg.WebHook.CICDEvents.ClientConfig.Endpoint = api.URL
	cfg.WebHook.CICDEvents.ClientConfig.Auth = configoptional.Some(configauth.Config{AuthenticatorID: authID})
	return cfg
}

func TestReceiverPolls(t *testing.T) {
	api := newFakeGitHub(t)
	api.set(apiRun(1, "in_progress"))
	host := storagetest.NewStorageHost().WithExtension(authID, testAuth{})
	sink := new(consumertest.LogsSink)
	cfg := newPollingConfig(t, api)
	r := startTestReceiver(t, cfg, host, zap.NewNop(), sink)

	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", testRunWebhook(1, 1, "in_progress")))

	// Start's context has ended by now in a real collector, and checks go on.
	assert.Eventually(t, func() bool { return sink.LogRecordCount() >= 3 }, 10*time.Second, 5*time.Millisecond)
	require.NoError(t, r.Shutdown(t.Context()))
	for i, ld := range sink.AllLogs() {
		want := eventRunProgress
		if i == 0 {
			want = eventRunStarted
		}
		assert.Equal(t, want, eventOf(ld).EventName())
	}
	api.mu.Lock()
	defer api.mu.Unlock()
	for _, auth := range api.auth {
		assert.Equal(t, "token from the extension", auth)
	}
}

// The first check doesn't wait for the interval, so a restart leaves no gap.
func TestReceiverPollsAtStart(t *testing.T) {
	api := newFakeGitHub(t)
	api.set(apiRun(1, "in_progress"))
	tr, pipeline, clock := newTestTracker()
	p, _ := newTestPoller(t, api, tr, clock)
	p.interval = time.Hour
	sendRun(t, tr, 1, 1, "queued")

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(ctx)
	}()
	assert.Eventually(t, func() bool { return len(pipeline.names()) == 2 }, 10*time.Second, 5*time.Millisecond)
	cancel()
	<-done
}

// The check goes on at the reset, not at the next interval.
func TestRunContinuesAtReset(t *testing.T) {
	api := newFakeGitHub(t)
	api.set(apiRun(1, "in_progress"))
	tr, pipeline, _ := newTestTracker()
	p, _ := newTestPoller(t, api, tr, nil)
	p.now = time.Now
	p.interval = time.Hour
	sendRun(t, tr, 1, 1, "queued")
	p.pause(time.Now().Add(10*time.Millisecond), errRefused)

	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(ctx)
	}()
	assert.Eventually(t, func() bool { return len(pipeline.names()) == 2 }, 10*time.Second, 5*time.Millisecond)
	cancel()
	<-done
}

func TestCancelDuringRateLimit(t *testing.T) {
	api := newFakeGitHub(t)
	tr, _, clock := newTestTracker()
	p, observed := newTestPoller(t, api, tr, clock)
	sendRun(t, tr, 1, 1, "queued")
	api.setIntercept(func(w http.ResponseWriter, _ *http.Request) bool {
		w.WriteHeader(http.StatusTooManyRequests)
		return true
	})

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.run(ctx)
	}()
	require.Eventually(t, func() bool { return observed.Len() == 1 }, 10*time.Second, 5*time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		assert.Fail(t, "it waits for the reset")
	}
	assert.Len(t, api.takeCalls(), 1)
}

func TestNoPolling(t *testing.T) {
	tests := []struct {
		name     string
		logs     bool
		auth     bool
		wantInfo int
	}{
		{name: "without auth", logs: true, wantInfo: 1},
		{name: "without logs pipeline", auth: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			api := newFakeGitHub(t)
			core, observed := observer.New(zapcore.InfoLevel)
			gtr := newCICDEventsTestReceiver(t, consumertest.NewNop(), nil)
			gtr.logger = zap.New(core)
			gtr.cfg = newPollingConfig(t, api)
			if tt.logs {
				gtr.logsConsumer = consumertest.NewNop()
			}
			if !tt.auth {
				gtr.cfg.WebHook.CICDEvents.ClientConfig.Auth = configoptional.None[configauth.Config]()
			}
			// Without the extension, creating the client would fail.
			require.NoError(t, gtr.Start(t.Context(), componenttest.NewNopHost()))
			assert.Nil(t, gtr.cancelPolling)
			assert.Equal(t, tt.wantInfo, observed.FilterMessageSnippet("heartbeats").Len())
			require.NoError(t, gtr.Shutdown(t.Context()))
		})
	}
}

func TestUnknownAuthenticator(t *testing.T) {
	ext := &testStorage{}
	gtr := newCICDEventsTestReceiver(t, nil, consumertest.NewNop())
	gtr.cfg = newPollingConfig(t, newFakeGitHub(t))
	gtr.cfg.WebHook.CICDEvents.Storage = &storageID

	err := gtr.Start(t.Context(), storagetest.NewStorageHost().WithExtension(storageID, ext))

	require.ErrorContains(t, err, "webhook.cicd_events")
	require.ErrorContains(t, err, "testauth")
	require.NoError(t, gtr.Shutdown(t.Context()))
	conn, err := (&net.Dialer{}).DialContext(t.Context(), "tcp", gtr.cfg.WebHook.ServerConfig.NetAddr.Endpoint)
	if !assert.Error(t, err, "the server isn't running") {
		_ = conn.Close()
	}
}

func TestPortIsFreeAfterFailedStart(t *testing.T) {
	gtr := newCICDEventsTestReceiver(t, nil, consumertest.NewNop())
	gtr.cfg = newCICDEventsTestConfig(t)
	server := &gtr.cfg.WebHook.ServerConfig
	server.Auth = configoptional.Some(confighttp.AuthConfig{Config: configauth.Config{AuthenticatorID: authID}})

	require.ErrorContains(t, gtr.Start(t.Context(), componenttest.NewNopHost()), "testauth")

	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", server.NetAddr.Endpoint)
	require.NoError(t, err)
	require.NoError(t, ln.Close())
	require.NoError(t, gtr.Shutdown(t.Context()))
}

func TestShutdownDuringCheck(t *testing.T) {
	newReceiver := func(t *testing.T, api *fakeGitHub, logs consumer.Logs) (*githubTracesReceiver, *observer.ObservedLogs) {
		core, observed := observer.New(zapcore.WarnLevel)
		gtr := newCICDEventsTestReceiver(t, nil, logs)
		gtr.logger = zap.New(core)
		gtr.cfg = newPollingConfig(t, api)
		gtr.cfg.WebHook.Secret = "secret" // Without one, there is a warning.
		gtr.tracker.entries[run1] = &runEntry{Owner: "org", Repo: "repo", Key: run1, Added: time.Now(), Jobs: map[int64]*spanState{}}
		require.NoError(t, gtr.Start(t.Context(), storagetest.NewStorageHost().WithExtension(authID, testAuth{})))
		return gtr, observed
	}
	shutdown := func(t *testing.T, gtr *githubTracesReceiver) {
		start := time.Now()
		require.NoError(t, gtr.Shutdown(t.Context()))
		assert.Less(t, time.Since(start), 3*time.Second)
	}

	t.Run("call", func(t *testing.T) {
		api := newFakeGitHub(t)
		calling := make(chan struct{})
		var once sync.Once
		api.setIntercept(func(_ http.ResponseWriter, r *http.Request) bool {
			once.Do(func() { close(calling) })
			<-r.Context().Done()
			return true
		})
		gtr, observed := newReceiver(t, api, consumertest.NewNop())
		<-calling
		shutdown(t, gtr)
		assert.Zero(t, observed.Len(), "that isn't a failure")
	})

	t.Run("slow consumer", func(t *testing.T) {
		api := newFakeGitHub(t)
		api.set(apiRun(1, "in_progress"))
		sending := make(chan struct{})
		var once sync.Once
		logs, err := consumer.NewLogs(func(ctx context.Context, _ plog.Logs) error {
			once.Do(func() { close(sending) })
			<-ctx.Done()
			return ctx.Err()
		})
		require.NoError(t, err)
		gtr, observed := newReceiver(t, api, logs)
		<-sending
		shutdown(t, gtr)
		assert.Zero(t, observed.Len(), "that isn't a failure")
	})

	t.Run("refusing consumer", func(t *testing.T) {
		api := newFakeGitHub(t)
		api.set(apiRun(1, "in_progress"))
		sending := make(chan struct{}, 1)
		logs, err := consumer.NewLogs(func(context.Context, plog.Logs) error {
			select {
			case sending <- struct{}{}:
			default:
			}
			return errRefused
		})
		require.NoError(t, err)
		gtr, _ := newReceiver(t, api, logs)
		<-sending
		shutdown(t, gtr)
	})

	t.Run("stuck consumer", func(t *testing.T) {
		api := newFakeGitHub(t)
		api.set(apiRun(1, "in_progress"))
		sending, release := make(chan struct{}, 1), make(chan struct{})
		logs, err := consumer.NewLogs(func(context.Context, plog.Logs) error {
			sending <- struct{}{}
			<-release
			return nil
		})
		require.NoError(t, err)
		gtr, observed := newReceiver(t, api, logs)
		<-sending
		ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
		defer cancel()
		require.NoError(t, gtr.Shutdown(ctx))
		assert.Equal(t, 1, observed.Len(), "it says that a check is still running")
		close(release)
		gtr.pollingWG.Wait()
	})
}
