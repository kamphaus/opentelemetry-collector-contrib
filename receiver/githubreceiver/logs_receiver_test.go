// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver

import (
	"bytes"
	"encoding/json"
	"errors"
	"log"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"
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

	resp, err := http.DefaultClient.Do(req)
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
	assert.Nil(t, logs)
}

func TestSharedServer(t *testing.T) {
	tests := []struct {
		name          string
		startLogs     bool
		shutdownFirst bool
	}{
		{name: "traces first, shut down in start order", shutdownFirst: true},
		{name: "traces first, shut down in reverse order"},
		{name: "logs first, shut down in start order", startLogs: true, shutdownFirst: true},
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

			if !tt.shutdownFirst {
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

func TestSendLogs(t *testing.T) {
	ld := plog.NewLogs()
	ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
	gtr, err := newTracesReceiver(receivertest.NewNopSettings(metadata.Type), createDefaultConfig().(*Config), nil)
	require.NoError(t, err)

	sink := new(consumertest.LogsSink)
	gtr.logsConsumer = sink
	require.NoError(t, gtr.sendLogs(t.Context(), ld))
	assert.Equal(t, 1, sink.LogRecordCount())

	errRefused := errors.New("refused")
	gtr.logsConsumer = consumertest.NewErr(errRefused)
	assert.ErrorIs(t, gtr.sendLogs(t.Context(), ld), errRefused)
}
