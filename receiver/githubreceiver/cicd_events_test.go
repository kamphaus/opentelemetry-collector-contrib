// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/featuregate"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/receiver/receivertest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/golden"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/plogtest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/metadata"
)

// eventTime is the receiver's clock in the tests.
var eventTime = time.Date(2025, 4, 16, 21, 15, 0, 0, time.UTC)

func newEventTestReceiver(t *testing.T) *githubTracesReceiver {
	cfg := createDefaultConfig().(*Config)
	cfg.WebHook.ServerConfig.NetAddr.Endpoint = "localhost:0"
	r, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
	require.NoError(t, err)
	return r
}

func readEvent[T any](t *testing.T, name string) *T {
	data, err := os.ReadFile(filepath.Join("testdata", "cicd", name+".json"))
	require.NoError(t, err)
	event := new(T)
	require.NoError(t, json.Unmarshal(data, event))
	return event
}

func runResourceFields(run *github.WorkflowRun) runFields {
	return runFields{ID: run.GetID(), WorkflowName: run.GetName(), HeadBranch: run.GetHeadBranch(), HeadSHA: run.GetHeadSHA()}
}

func jobResourceFields(job *github.WorkflowJob) runFields {
	return runFields{ID: job.GetRunID(), WorkflowName: job.GetWorkflowName(), HeadBranch: job.GetHeadBranch(), HeadSHA: job.GetHeadSHA()}
}

func compareGoldenEvent(t *testing.T, name string, actual plog.Logs) {
	expectedFile := filepath.Join("testdata", "cicd", name+".yaml")

	// Uncomment the following line to update the golden file
	// require.NoError(t, golden.WriteLogs(t, expectedFile, actual))

	expected, err := golden.ReadLogs(expectedFile)
	require.NoError(t, err)
	require.NoError(t, plogtest.CompareLogs(expected, actual))

	// CompareLogs ignores the event name and the scope's version.
	expectedScope := expected.ResourceLogs().At(0).ScopeLogs().At(0)
	actualScope := actual.ResourceLogs().At(0).ScopeLogs().At(0)
	assert.Equal(t, expectedScope.LogRecords().At(0).EventName(), actualScope.LogRecords().At(0).EventName())
	assert.Equal(t, expectedScope.Scope().Version(), actualScope.Scope().Version())
}

func TestRunEvents(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		phase   eventPhase
	}{
		{name: "run-requested-started", payload: "run-requested", phase: phaseStarted},
		{name: "run-in_progress-progress", payload: "run-in_progress", phase: phaseProgress},
		{name: "run-heartbeat", payload: "run-in_progress", phase: phaseHeartbeat},
		{name: "run-completed-ended", payload: "run-completed", phase: phaseEnded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gtr := newEventTestReceiver(t)
			e := readEvent[github.WorkflowRunEvent](t, tt.payload)

			lr, err := newRunEvent(tt.phase, e.GetWorkflowRun(), e.GetSender().GetLogin(), eventTime)
			require.NoError(t, err)

			res := gtr.runResource(e.GetRepo(), runResourceFields(e.GetWorkflowRun()))
			compareGoldenEvent(t, tt.name, wrapEvent(res, "1.2.3", lr))
		})
	}
}

func TestJobEvents(t *testing.T) {
	tests := []struct {
		name    string
		payload string
		phase   eventPhase
	}{
		{name: "job-queued-started", payload: "job-queued", phase: phaseStarted},
		{name: "job-waiting-started", payload: "job-waiting", phase: phaseStarted},
		{name: "job-in_progress-started", payload: "job-in_progress", phase: phaseStarted},
		{name: "job-in_progress-progress", payload: "job-in_progress", phase: phaseProgress},
		{name: "job-heartbeat", payload: "job-in_progress", phase: phaseHeartbeat},
		{name: "job-completed-ended", payload: "job-completed", phase: phaseEnded},
		{name: "job-skipped-ended", payload: "job-skipped", phase: phaseEnded},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gtr := newEventTestReceiver(t)
			e := readEvent[github.WorkflowJobEvent](t, tt.payload)

			lr, err := newJobEvent(tt.phase, e.GetWorkflowJob(), e.GetRepo().GetFullName(), e.GetSender().GetLogin(), eventTime)
			require.NoError(t, err)

			res := gtr.runResource(e.GetRepo(), jobResourceFields(e.GetWorkflowJob()))
			compareGoldenEvent(t, tt.name, wrapEvent(res, "1.2.3", lr))
		})
	}
}

func TestJobEventMissingID(t *testing.T) {
	_, err := newJobEvent(phaseStarted, &github.WorkflowJob{RunID: new(int64(1))}, "o/r", "", eventTime)
	require.ErrorContains(t, err, `workflow_job.id is missing for: repo="o/r"`)
}

// Events built from the API's objects have no sender.
func TestEventsWithoutSender(t *testing.T) {
	run := readEvent[github.WorkflowRunEvent](t, "run-completed").GetWorkflowRun()
	lr, err := newRunEvent(phaseEnded, run, "", eventTime)
	require.NoError(t, err)
	assert.NotContains(t, lr.Attributes().AsRaw(), AttributeCICDPipelineRunSenderLogin)

	job := readEvent[github.WorkflowJobEvent](t, "job-completed").GetWorkflowJob()
	lr, err = newJobEvent(phaseEnded, job, "o/r", "", eventTime)
	require.NoError(t, err)
	assert.NotContains(t, lr.Attributes().AsRaw(), AttributeCICDPipelineTaskRunSenderLogin)
}

func TestRunEventUnparseableReferencedWorkflow(t *testing.T) {
	run := &github.WorkflowRun{
		ID: new(int64(1)),
		ReferencedWorkflows: []*github.ReferencedWorkflow{
			{Path: new("no-ref.yml")},
			{Path: new("o/r/.github/workflows/ok.yml@main")},
		},
	}

	lr, err := newRunEvent(phaseStarted, run, "", eventTime)
	require.NoError(t, err)

	var keys []string
	for k := range lr.Attributes().All() {
		if strings.HasPrefix(k, AttributeGitHubReferenceWorkflow) {
			keys = append(keys, k)
		}
	}
	assert.ElementsMatch(t, []string{
		"github.reference.workflow.ok.path",
		"github.reference.workflow.ok.revision",
		"github.reference.workflow.ok.version",
	}, keys)
}

// spanFields are what an ended event and the span of the same run or job share.
type spanFields struct {
	traceID, spanID, parentID, name string
	start, end                      int64
	status                          string
}

func fieldsOfSpan(span ptrace.Span) spanFields {
	status := map[ptrace.StatusCode]string{ptrace.StatusCodeOk: "OK", ptrace.StatusCodeError: "ERROR"}
	return spanFields{
		traceID:  span.TraceID().String(),
		spanID:   span.SpanID().String(),
		parentID: span.ParentSpanID().String(),
		name:     span.Name(),
		start:    int64(span.StartTimestamp()),
		end:      int64(span.EndTimestamp()),
		status:   status[span.Status().Code()],
	}
}

func fieldsOfEvent(t *testing.T, lr plog.LogRecord) spanFields {
	str := func(key string) string {
		v, ok := lr.Attributes().Get(key)
		if !ok {
			return ""
		}
		return v.Str()
	}
	start, ok := lr.Attributes().Get("cicd.span.start_time")
	require.True(t, ok)
	return spanFields{
		traceID:  lr.TraceID().String(),
		spanID:   lr.SpanID().String(),
		parentID: str("cicd.span.parent.id"),
		name:     str("cicd.span.name"),
		start:    start.Int(),
		end:      int64(lr.Timestamp()),
		status:   str("otel.status_code"),
	}
}

func TestEventsMatchSpans(t *testing.T) {
	gate := metadata.ReceiverGithubreceiverUseCheckRunIDFeatureGate
	previous := gate.IsEnabled()
	t.Cleanup(func() { require.NoError(t, featuregate.GlobalRegistry().Set(gate.ID(), previous)) })

	for _, enabled := range []bool{true, false} {
		require.NoError(t, featuregate.GlobalRegistry().Set(gate.ID(), enabled))
		suffix := map[bool]string{true: "/check run IDs", false: "/legacy IDs"}[enabled]

		t.Run("run-completed"+suffix, func(t *testing.T) {
			e := readEvent[github.WorkflowRunEvent](t, "run-completed")
			traces, err := newEventTestReceiver(t).handleWorkflowRun(e, nil)
			require.NoError(t, err)
			lr, err := newRunEvent(phaseEnded, e.GetWorkflowRun(), e.GetSender().GetLogin(), eventTime)
			require.NoError(t, err)

			span := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
			assert.Equal(t, fieldsOfSpan(span), fieldsOfEvent(t, lr))
		})

		for _, payload := range []string{"job-completed", "job-skipped"} {
			t.Run(payload+suffix, func(t *testing.T) {
				e := readEvent[github.WorkflowJobEvent](t, payload)
				traces, err := newEventTestReceiver(t).handleWorkflowJob(e, nil)
				require.NoError(t, err)
				lr, err := newJobEvent(phaseEnded, e.GetWorkflowJob(), e.GetRepo().GetFullName(), e.GetSender().GetLogin(), eventTime)
				require.NoError(t, err)

				span := traces.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
				assert.Equal(t, fieldsOfSpan(span), fieldsOfEvent(t, lr))
			})
		}
	}
}

func TestResults(t *testing.T) {
	tests := []struct {
		conclusion, result, errorType, status, description string
	}{
		{conclusion: "success", result: "success", status: "OK"},
		{conclusion: "failure", result: "failure", errorType: "failure", status: "ERROR", description: "failure"},
		{conclusion: "cancelled", result: "cancellation"},
		{conclusion: "skipped", result: "skip"},
		{conclusion: "timed_out", result: "timeout"},
		{conclusion: "startup_failure", result: "error", errorType: "startup_failure"},
		{conclusion: "neutral", result: "neutral"},
	}
	for _, tt := range tests {
		t.Run(tt.conclusion, func(t *testing.T) {
			run := &github.WorkflowRun{ID: new(int64(1)), Conclusion: new(tt.conclusion)}
			runEvent, err := newRunEvent(phaseEnded, run, "", eventTime)
			require.NoError(t, err)

			job := &github.WorkflowJob{ID: new(int64(2)), RunID: new(int64(1)), Conclusion: new(tt.conclusion)}
			jobEvent, err := newJobEvent(phaseEnded, job, "o/r", "", eventTime)
			require.NoError(t, err)

			for resultKey, lr := range map[string]plog.LogRecord{
				"cicd.pipeline.result":          runEvent,
				"cicd.pipeline.task.run.result": jobEvent,
			} {
				attrs := lr.Attributes().AsRaw()
				for key, want := range map[string]string{
					resultKey:                 tt.result,
					"error.type":              tt.errorType,
					"otel.status_code":        tt.status,
					"otel.status_description": tt.description,
				} {
					if want == "" {
						assert.NotContains(t, attrs, key)
					} else {
						assert.Equal(t, want, attrs[key], key)
					}
				}
			}
		})
	}
}

func TestResourceIsShared(t *testing.T) {
	gtr := newEventTestReceiver(t)
	run := readEvent[github.WorkflowRunEvent](t, "run-completed")
	job := readEvent[github.WorkflowJobEvent](t, "job-completed")

	assert.Equal(t,
		gtr.runResource(run.GetRepo(), runResourceFields(run.GetWorkflowRun())).Attributes().AsRaw(),
		gtr.runResource(job.GetRepo(), jobResourceFields(job.GetWorkflowJob())).Attributes().AsRaw())
}
