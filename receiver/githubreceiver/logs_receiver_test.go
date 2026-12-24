// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver

import (
	"bytes"
	"context"
	"encoding/json"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pipeline"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.opentelemetry.io/otel/codes"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/metadata"
)

// newCICDEventsTestConfig returns a config with CI/CD events enabled, listening on a free port.
func newCICDEventsTestConfig(t *testing.T) *Config {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "localhost:0")
	require.NoError(t, err)
	addr := ln.Addr().String()
	require.NoError(t, ln.Close())

	cfg := createDefaultConfig().(*Config)
	cfg.WebHook.ServerConfig.NetAddr.Endpoint = addr
	cfg.WebHook.CICDEvents.Enabled = true
	return cfg
}

func startComponent(t *testing.T, c component.Component) {
	require.NoError(t, c.Start(t.Context(), componenttest.NewNopHost()))
	t.Cleanup(func() {
		assert.NoError(t, c.Shutdown(t.Context()))
	})
}

// postWebhook sends a webhook to url and returns the status code of the response.
func postWebhook(t *testing.T, url, eventType string, event any) int {
	payload, err := json.Marshal(event)
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, url, bytes.NewReader(payload))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", eventType)

	// A connection that is kept alive could still lead to a receiver that was shut
	// down, after another one was started on the same port.
	client := http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}
	resp, err := client.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	return resp.StatusCode
}

func webhookURL(cfg *Config) string {
	return "http://" + cfg.WebHook.ServerConfig.NetAddr.Endpoint + cfg.WebHook.Path
}

func testJobEvent(status string, id int64) *github.WorkflowJobEvent {
	now := github.Timestamp{Time: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	return &github.WorkflowJobEvent{
		WorkflowJob: &github.WorkflowJob{
			ID:          &id,
			RunID:       new(int64(2)),
			RunAttempt:  new(int64(1)),
			Name:        new("build"),
			Status:      &status,
			Conclusion:  new("success"),
			CreatedAt:   &now,
			StartedAt:   &now,
			CompletedAt: &now,
		},
		Repo: &github.Repository{
			Name:     new("repo"),
			FullName: new("org/repo"),
			Owner:    &github.User{Login: new("org")},
		},
	}
}

func TestLogsWithoutFlag(t *testing.T) {
	cfg := createDefaultConfig().(*Config)

	logs, err := NewFactory().CreateLogs(t.Context(), receivertest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())

	assert.ErrorContains(t, err, "webhook.cicd_events.enabled")
	// The receiver_creator goes on without logs only for this error.
	assert.ErrorIs(t, err, pipeline.ErrSignalNotSupported)
	assert.Nil(t, logs)
}

func TestSharedServer(t *testing.T) {
	tests := []struct {
		name                 string
		startLogs            bool
		shutDownInStartOrder bool
	}{
		{name: "traces first, shut down in start order", shutDownInStartOrder: true},
		{name: "traces first, shut down in reverse order"},
		{name: "logs first, shut down in start order", startLogs: true, shutDownInStartOrder: true},
		{name: "logs first, shut down in reverse order", startLogs: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := newCICDEventsTestConfig(t)
			factory := NewFactory()
			set := receivertest.NewNopSettings(metadata.Type)
			sink := new(consumertest.TracesSink)

			traces, err := factory.CreateTraces(t.Context(), set, cfg, sink)
			require.NoError(t, err)
			logs, err := factory.CreateLogs(t.Context(), set, cfg, consumertest.NewNop())
			require.NoError(t, err)

			first, second := component.Component(traces), component.Component(logs)
			if tt.startLogs {
				first, second = second, first
			}
			require.NoError(t, first.Start(t.Context(), componenttest.NewNopHost()))
			// A second server could not listen on the same port.
			require.NoError(t, second.Start(t.Context(), componenttest.NewNopHost()))

			assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_job", testJobEvent("completed", 1)))
			assert.Positive(t, sink.SpanCount())

			if !tt.shutDownInStartOrder {
				first, second = second, first
			}
			assert.NoError(t, first.Shutdown(t.Context()))
			assert.NoError(t, second.Shutdown(t.Context()))
		})
	}
}

func TestCreateReceiverFailureLeavesNoSharedReceiver(t *testing.T) {
	cfg := newCICDEventsTestConfig(t)
	cfg.WebHook.ServerConfig.NetAddr.Endpoint = ""
	factory := NewFactory()
	set := receivertest.NewNopSettings(metadata.Type)

	_, err := factory.CreateTraces(t.Context(), set, cfg, consumertest.NewNop())
	require.ErrorIs(t, err, errMissingEndpoint)

	logs, err := factory.CreateLogs(t.Context(), set, cfg, consumertest.NewNop())
	require.ErrorIs(t, err, errMissingEndpoint)
	assert.Nil(t, logs)
}

func TestLogsOnly(t *testing.T) {
	cfg := newCICDEventsTestConfig(t)
	logs, err := NewFactory().CreateLogs(t.Context(), receivertest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
	require.NoError(t, err)
	startComponent(t, logs)

	status := postWebhook(t, webhookURL(cfg), "workflow_job", testJobEvent("completed", 1))

	assert.Equal(t, http.StatusOK, status)
}

func TestFlagWithoutLogsPipeline(t *testing.T) {
	cfg := newCICDEventsTestConfig(t)
	core, observed := observer.New(zapcore.WarnLevel)
	set := receivertest.NewNopSettings(metadata.Type)
	set.Logger = zap.New(core)

	traces, err := NewFactory().CreateTraces(t.Context(), set, cfg, consumertest.NewNop())
	require.NoError(t, err)
	startComponent(t, traces)

	require.Equal(t, 1, observed.Len())
	assert.Contains(t, observed.All()[0].Message, "no logs pipeline")
	assert.Equal(t, http.StatusNoContent, postWebhook(t, webhookURL(cfg), "workflow_job", testJobEvent("in_progress", 1)))
}

func TestUnconvertibleWebhook(t *testing.T) {
	sink := new(consumertest.TracesSink)
	gtr, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), createDefaultConfig().(*Config), sink)
	require.NoError(t, err)

	var serverLog bytes.Buffer
	server := httptest.NewUnstartedServer(http.HandlerFunc(gtr.handleReq))
	server.Config.ErrorLog = log.New(&serverLog, "", 0)
	server.Start()

	payload, err := json.Marshal(testJobEvent("completed", 0))
	require.NoError(t, err)
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, bytes.NewReader(payload))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", "workflow_job")
	resp, err := server.Client().Do(req)

	// Close waits for the handler, so that the server log is complete.
	server.Close()
	assert.NotContains(t, serverLog.String(), "panic")
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
	assert.Zero(t, sink.SpanCount())
}

// GitHub always sends the repository and the run or job with their IDs, so only
// a hand-made request lacks one of them.
func TestWebhookWithoutRunOrJob(t *testing.T) {
	const repo = `"repository":{"name":"repo","full_name":"org/repo","owner":{"login":"org"}}`
	tests := []struct {
		name      string
		eventType string
		payload   string
		// completed says that the payload is of a completed run or job. Its spans
		// go first, so these cases have no traces pipeline: what is tested here
		// is the event.
		completed bool
	}{
		{name: "run, empty", eventType: "workflow_run", payload: `{}`},
		{name: "run, only repository", eventType: "workflow_run", payload: `{` + repo + `}`},
		{name: "run without repository", eventType: "workflow_run", payload: `{"workflow_run":{"id":1,"status":"in_progress"}}`},
		{name: "run without repository, completed", eventType: "workflow_run", payload: `{"workflow_run":{"id":1,"status":"completed"}}`, completed: true},
		{name: "run without ID", eventType: "workflow_run", payload: `{` + repo + `,"workflow_run":{"status":"in_progress"}}`},
		{name: "run without ID, completed", eventType: "workflow_run", payload: `{` + repo + `,"workflow_run":{"status":"completed"}}`, completed: true},
		{name: "job, empty", eventType: "workflow_job", payload: `{}`},
		{name: "job, only repository", eventType: "workflow_job", payload: `{` + repo + `}`},
		{name: "job without repository", eventType: "workflow_job", payload: `{"workflow_job":{"id":10,"run_id":1,"status":"queued"}}`},
		{name: "job without repository, completed", eventType: "workflow_job", payload: `{"workflow_job":{"id":10,"run_id":1,"status":"completed"}}`, completed: true},
		{name: "job without ID", eventType: "workflow_job", payload: `{` + repo + `,"workflow_job":{"run_id":1,"status":"queued"}}`},
		{name: "job without ID, completed", eventType: "workflow_job", payload: `{` + repo + `,"workflow_job":{"run_id":1,"status":"completed"}}`, completed: true},
		{name: "job without run ID", eventType: "workflow_job", payload: `{` + repo + `,"workflow_job":{"id":10,"status":"queued"}}`},
		{name: "job without run ID, completed", eventType: "workflow_job", payload: `{` + repo + `,"workflow_job":{"id":10,"status":"completed"}}`, completed: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			logs := new(consumertest.LogsSink)
			var traces consumer.Traces
			if !tt.completed {
				traces = consumertest.NewNop()
			}
			gtr := newCICDEventsTestReceiver(t, traces, logs)

			var serverLog bytes.Buffer
			server := httptest.NewUnstartedServer(http.HandlerFunc(gtr.handleReq))
			server.Config.ErrorLog = log.New(&serverLog, "", 0)
			server.Start()

			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, server.URL, strings.NewReader(tt.payload))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			req.Header.Set("X-GitHub-Event", tt.eventType)
			resp, err := server.Client().Do(req)

			// Close waits for the handler, so that the server log is complete.
			server.Close()
			assert.NotContains(t, serverLog.String(), "panic")
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())
			assert.Equal(t, http.StatusInternalServerError, resp.StatusCode)
			assert.Zero(t, logs.LogRecordCount())
			assert.Empty(t, gtr.tracker.entries)
		})
	}
}

// Custom properties can have several values, which GitHub sends as a list.
func TestServiceNameIsNotAString(t *testing.T) {
	run := testRunWebhook(2, 1, "completed")
	job := testJobEvent("completed", 1)
	for eventType, event := range map[string]any{"workflow_run": run, "workflow_job": job} {
		t.Run(eventType, func(t *testing.T) {
			for _, repo := range []*github.Repository{run.Repo, job.Repo} {
				repo.CustomProperties = map[string]any{"service_name": []string{"a", "b"}}
			}
			traces, logs := new(consumertest.TracesSink), new(consumertest.LogsSink)
			gtr := newCICDEventsTestReceiver(t, traces, logs)

			require.Equal(t, http.StatusOK, handleWebhook(t, gtr, eventType, event).Code)

			require.Len(t, logs.AllLogs(), 1)
			assert.Equal(t, "repo", logs.AllLogs()[0].ResourceLogs().At(0).Resource().Attributes().AsRaw()["service.name"])
			require.Len(t, traces.AllTraces(), 1)
			assert.Equal(t, "repo", traces.AllTraces()[0].ResourceSpans().At(0).Resource().Attributes().AsRaw()["service.name"])
		})
	}
}

func TestWarningWithoutSecret(t *testing.T) {
	tests := []struct {
		name   string
		secret configopaque.String
		logs   consumer.Logs
		want   int
	}{
		{name: "no secret", logs: consumertest.NewNop(), want: 1},
		{name: "secret", secret: "secret", logs: consumertest.NewNop()},
		{name: "no events"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			core, observed := observer.New(zapcore.WarnLevel)
			gtr := newCICDEventsTestReceiver(t, consumertest.NewNop(), tt.logs)
			gtr.logger = zap.New(core)
			gtr.cfg = newCICDEventsTestConfig(t)
			gtr.cfg.WebHook.Secret = tt.secret
			startComponent(t, gtr)

			assert.Equal(t, tt.want, observed.FilterMessageSnippet("webhook.secret").Len())
		})
	}
}

func TestSendLogs(t *testing.T) {
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	gtr, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), createDefaultConfig().(*Config), nil)
	require.NoError(t, err)

	sink := new(consumertest.LogsSink)
	gtr.logsConsumer = sink
	require.NoError(t, gtr.sendLogs(t.Context(), ld))
	assert.Equal(t, 1, sink.LogRecordCount())

	gtr.logsConsumer = consumertest.NewErr(errRefused)
	assert.ErrorIs(t, gtr.sendLogs(t.Context(), ld), errRefused)
}

// handleWebhook gives a webhook to the receiver without a server and returns the response.
func handleWebhook(t *testing.T, gtr *githubTracesReceiver, eventType string, event any) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	gtr.handleReq(w, newWebhookRequest(t, eventType, event))
	return w
}

func newWebhookRequest(t *testing.T, eventType string, event any) *http.Request {
	payload, err := json.Marshal(event)
	require.NoError(t, err)
	req := httptest.NewRequestWithContext(t.Context(), http.MethodPost, "/events", bytes.NewReader(payload))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-GitHub-Event", eventType)
	return req
}

// newCICDEventsTestReceiver returns a receiver with CI/CD events enabled.
func newCICDEventsTestReceiver(t *testing.T, traces consumer.Traces, logs consumer.Logs) *githubTracesReceiver {
	cfg := createDefaultConfig().(*Config)
	cfg.WebHook.CICDEvents.Enabled = true
	gtr, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), cfg, traces)
	require.NoError(t, err)
	gtr.logsConsumer = logs
	return gtr
}

func TestEventsThroughFactory(t *testing.T) {
	cfg := newCICDEventsTestConfig(t)
	factory := NewFactory()
	set := receivertest.NewNopSettings(metadata.Type)
	set.BuildInfo.Version = "1.2.3"
	tracesSink, logsSink := new(consumertest.TracesSink), new(consumertest.LogsSink)

	traces, err := factory.CreateTraces(t.Context(), set, cfg, tracesSink)
	require.NoError(t, err)
	logs, err := factory.CreateLogs(t.Context(), set, cfg, logsSink)
	require.NoError(t, err)
	startComponent(t, traces)
	startComponent(t, logs)

	run := readEvent[github.WorkflowRunEvent](t, "run-requested")
	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", run))
	job := readEvent[github.WorkflowJobEvent](t, "job-completed")
	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_job", job))

	assert.Positive(t, tracesSink.SpanCount())
	require.Len(t, logsSink.AllLogs(), 2)
	wantResource := newEventTestReceiver(t).runResource(run.GetRepo(), runResourceFields(run.GetWorkflowRun())).Attributes().AsRaw()
	for i, name := range []string{eventRunStarted, eventTaskEnded} {
		ld := logsSink.AllLogs()[i]
		assert.Equal(t, name, eventOf(ld).EventName())
		assert.Equal(t, wantResource, ld.ResourceLogs().At(0).Resource().Attributes().AsRaw())
		assert.Equal(t, "1.2.3", ld.ResourceLogs().At(0).ScopeLogs().At(0).Scope().Version())
	}
}

// The Resource is the same, whether a run or one of its jobs comes first.
func TestResourceFromWebhook(t *testing.T) {
	run := readEvent[github.WorkflowRunEvent](t, "run-requested")
	want := newEventTestReceiver(t).runResource(run.GetRepo(), runResourceFields(run.GetWorkflowRun())).Attributes().AsRaw()

	for eventType, event := range map[string]any{
		"workflow_run": run,
		"workflow_job": readEvent[github.WorkflowJobEvent](t, "job-queued"),
	} {
		t.Run(eventType, func(t *testing.T) {
			logs := new(consumertest.LogsSink)
			gtr := newCICDEventsTestReceiver(t, nil, logs)

			require.Equal(t, http.StatusOK, handleWebhook(t, gtr, eventType, event).Code)
			require.Len(t, logs.AllLogs(), 1)
			assert.Equal(t, want, logs.AllLogs()[0].ResourceLogs().At(0).Resource().Attributes().AsRaw())
		})
	}
}

func TestSpansFirst(t *testing.T) {
	runWithoutSpans := testRunWebhook(1, 1, "completed")
	runWithoutSpans.WorkflowRun.ReferencedWorkflows = []*github.ReferencedWorkflow{{Path: new("no-ref.yml")}}

	tests := []struct {
		name                     string
		event                    *github.WorkflowRunEvent
		refuseTraces, refuseLogs bool
		wantCalls                []string
		wantStatus               int
	}{
		{name: "both accept", wantCalls: []string{"traces", "logs"}, wantStatus: http.StatusOK},
		{name: "traces refuse", refuseTraces: true, wantCalls: []string{"traces", "logs"}, wantStatus: http.StatusInternalServerError},
		{name: "logs refuse", refuseLogs: true, wantCalls: []string{"traces", "logs"}, wantStatus: http.StatusInternalServerError},
		{name: "both refuse", refuseTraces: true, refuseLogs: true, wantCalls: []string{"traces", "logs"}, wantStatus: http.StatusInternalServerError},
		{name: "converting to spans fails", event: runWithoutSpans, wantCalls: []string{"logs"}, wantStatus: http.StatusInternalServerError},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			var calls []string
			record := func(name string, refuse bool) error {
				calls = append(calls, name)
				if refuse {
					return errRefused
				}
				return nil
			}
			traces, err := consumer.NewTraces(func(context.Context, ptrace.Traces) error { return record("traces", tt.refuseTraces) })
			require.NoError(t, err)
			logs, err := consumer.NewLogs(func(context.Context, plog.Logs) error { return record("logs", tt.refuseLogs) })
			require.NoError(t, err)
			gtr := newCICDEventsTestReceiver(t, traces, logs)

			event := tt.event
			if event == nil {
				event = testRunWebhook(1, 1, "completed")
			}
			assert.Equal(t, tt.wantStatus, handleWebhook(t, gtr, "workflow_run", event).Code)
			assert.Equal(t, tt.wantCalls, calls)
		})
	}
}

func TestResponses(t *testing.T) {
	requireEvents := func(t *testing.T, want int, logs *consumertest.LogsSink) {
		require.Equal(t, want, logs.LogRecordCount())
	}

	t.Run("flag on", func(t *testing.T) {
		logs := new(consumertest.LogsSink)
		gtr := newCICDEventsTestReceiver(t, consumertest.NewNop(), logs)

		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "in_progress")).Code)
		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_job", testJobWebhook(10, "in_progress")).Code)
		requireEvents(t, 2, logs)
		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "queued")).Code)
		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_job", testJobWebhook(10, "queued")).Code)
		requireEvents(t, 2, logs)
		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "completed")).Code)
		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_job", testJobWebhook(10, "completed")).Code)
		requireEvents(t, 4, logs)
	})

	t.Run("flag on, refused event", func(t *testing.T) {
		gtr := newCICDEventsTestReceiver(t, consumertest.NewNop(), consumertest.NewErr(errRefused))

		assert.Equal(t, http.StatusInternalServerError, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "queued")).Code)
		assert.Equal(t, http.StatusInternalServerError, handleWebhook(t, gtr, "workflow_job", testJobWebhook(10, "in_progress")).Code)
	})

	t.Run("flag on, no logs pipeline", func(t *testing.T) {
		gtr := newCICDEventsTestReceiver(t, consumertest.NewNop(), nil)

		assert.Equal(t, http.StatusNoContent, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "in_progress")).Code)
		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "completed")).Code)
	})

	t.Run("flag off", func(t *testing.T) {
		logs := new(consumertest.LogsSink)
		gtr := newCICDEventsTestReceiver(t, consumertest.NewNop(), logs)
		gtr.cfg.WebHook.CICDEvents.Enabled = false

		assert.Equal(t, http.StatusNoContent, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "in_progress")).Code)
		assert.Equal(t, http.StatusNoContent, handleWebhook(t, gtr, "workflow_job", testJobWebhook(10, "queued")).Code)
		assert.Equal(t, http.StatusOK, handleWebhook(t, gtr, "workflow_run", testRunWebhook(1, 1, "completed")).Code)
		requireEvents(t, 0, logs)
	})
}

// Every traces operation of the receiver's own telemetry must end.
func TestTracesOperationEnds(t *testing.T) {
	unconvertible := testRunWebhook(1, 1, "completed")
	unconvertible.WorkflowRun.ReferencedWorkflows = []*github.ReferencedWorkflow{{Path: new("no-ref.yml")}}

	tests := []struct {
		name     string
		event    *github.WorkflowRunEvent
		consumer consumer.Traces
		want     codes.Code
		wantBody string
	}{
		{name: "accepted", event: testRunWebhook(1, 1, "completed"), consumer: consumertest.NewNop(), want: codes.Unset},
		{name: "refused", event: testRunWebhook(1, 1, "completed"), consumer: consumertest.NewErr(errRefused), want: codes.Error, wantBody: "failed to consume traces\n"},
		{name: "unconvertible", event: unconvertible, consumer: consumertest.NewNop(), want: codes.Error, wantBody: "failed to convert event\n"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tel := componenttest.NewTelemetry()
			t.Cleanup(func() { assert.NoError(t, tel.Shutdown(context.WithoutCancel(t.Context()))) })
			set := receivertest.NewNopSettings(metadata.Type)
			set.TelemetrySettings = tel.NewTelemetrySettings()
			gtr, err := newTracesReceiver(set, createDefaultConfig().(*Config), tt.consumer)
			require.NoError(t, err)

			assert.Equal(t, tt.wantBody, handleWebhook(t, gtr, "workflow_run", tt.event).Body.String())

			spans := tel.SpanRecorder.Ended()
			require.Len(t, spans, 1)
			assert.Contains(t, spans[0].Name(), "TraceDataReceived")
			assert.Equal(t, tt.want, spans[0].Status().Code)
		})
	}
}
