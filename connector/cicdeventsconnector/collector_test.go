// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/confmap/provider/yamlprovider"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/exporter"
	"go.opentelemetry.io/collector/extension"
	"go.opentelemetry.io/collector/otelcol"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/plog/plogotlp"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/ptrace/ptraceotlp"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/otlpreceiver"
	"go.opentelemetry.io/collector/service/telemetry/otelconftelemetry"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/filestorage"
	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/common/testutil"
)

// collectorConfig has the pipelines of the README's example with both inputs,
// with timeouts short enough for a test. Its parameters are the storage
// directory and the OTLP/HTTP endpoint.
const collectorConfig = `
extensions:
  file_storage/cicd:
    directory: %q
receivers:
  otlp:
    protocols:
      http:
        endpoint: %s
connectors:
  cicdevents:
    storage: file_storage/cicd
    ended_grace_period: 0s
    abandoned_timeout: 3s
    startup_grace_period: 1s
exporters:
  sink: {}
service:
  extensions: [file_storage/cicd]
  telemetry:
    metrics: { level: none }
    logs: { level: error }
  pipelines:
    logs/cicd:  { receivers: [otlp], exporters: [cicdevents] }
    traces/in:  { receivers: [otlp], exporters: [cicdevents] }
    traces/out: { receivers: [cicdevents], exporters: [sink] }
`

// runningCollector is a Collector service running in this process.
type runningCollector struct {
	endpoint string
	stop     func()
}

// startCollector starts a Collector that exports to sink. Each of settings,
// such as "abandoned_timeout: 1m", adds to the connector's configuration or
// overrides it.
func startCollector(t *testing.T, storageDir string, sink *consumertest.TracesSink, settings ...string) *runningCollector {
	t.Helper()
	endpoint := testutil.GetAvailableLocalAddress(t)
	uris := []string{"yaml:" + fmt.Sprintf(collectorConfig, storageDir, endpoint)}
	for _, setting := range settings {
		uris = append(uris, "yaml:connectors::cicdevents::"+setting)
	}
	sinkFactory := exporter.NewFactory(component.MustNewType("sink"),
		func() component.Config { return &struct{}{} },
		exporter.WithTraces(func(context.Context, exporter.Settings, component.Config) (exporter.Traces, error) {
			return struct {
				component.Component
				*consumertest.TracesSink
			}{Component: nopComponent{}, TracesSink: sink}, nil
		}, component.StabilityLevelDevelopment))

	col, err := otelcol.NewCollector(otelcol.CollectorSettings{
		BuildInfo: component.NewDefaultBuildInfo(),
		Factories: func() (otelcol.Factories, error) {
			f := otelcol.Factories{Telemetry: otelconftelemetry.NewFactory()}
			var err error
			if f.Receivers, err = otelcol.MakeFactoryMap[receiver.Factory](otlpreceiver.NewFactory()); err != nil {
				return f, err
			}
			if f.Connectors, err = otelcol.MakeFactoryMap[connector.Factory](NewFactory()); err != nil {
				return f, err
			}
			if f.Exporters, err = otelcol.MakeFactoryMap[exporter.Factory](sinkFactory); err != nil {
				return f, err
			}
			f.Extensions, err = otelcol.MakeFactoryMap[extension.Factory](filestorage.NewFactory())
			return f, err
		},
		ConfigProviderSettings: otelcol.ConfigProviderSettings{ResolverSettings: confmap.ResolverSettings{
			URIs:              uris,
			ProviderFactories: []confmap.ProviderFactory{yamlprovider.NewFactory()},
		}},
		LoggingOptions:          []zap.Option{zap.WithCaller(false)},
		DisableGracefulShutdown: true,
	})
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- col.Run(context.WithoutCancel(t.Context())) }()
	rc := &runningCollector{endpoint: "http://" + endpoint}
	stopped := false
	rc.stop = func() {
		if stopped {
			return
		}
		stopped = true
		col.Shutdown()
		select {
		case err := <-done:
			assert.NoError(t, err)
		case <-time.After(20 * time.Second):
			assert.Fail(t, "the Collector didn't stop")
		}
	}
	t.Cleanup(rc.stop)
	require.Eventually(t, func() bool {
		if len(done) > 0 {
			return true
		}
		return col.GetState() == otelcol.StateRunning
	}, 20*time.Second, 10*time.Millisecond)
	require.Equal(t, otelcol.StateRunning, col.GetState(), "the Collector didn't start")
	return rc
}

type nopComponent struct {
	component.StartFunc
	component.ShutdownFunc
}

// post sends an OTLP/HTTP request. The connector handled it when it returns.
func (rc *runningCollector) post(t *testing.T, path string, body []byte) {
	t.Helper()
	req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, rc.endpoint+path, bytes.NewReader(body))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/x-protobuf")
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.NoError(t, resp.Body.Close())
	require.Equal(t, http.StatusOK, resp.StatusCode)
}

func (rc *runningCollector) sendLogs(t *testing.T, ld plog.Logs) {
	t.Helper()
	body, err := plogotlp.NewExportRequestFromLogs(ld).MarshalProto()
	require.NoError(t, err)
	rc.post(t, "/v1/logs", body)
}

func (rc *runningCollector) sendSpans(t *testing.T, spans ...ptrace.Span) {
	t.Helper()
	body, err := ptraceotlp.NewExportRequestFromTraces(tracesOf(spans...)).MarshalProto()
	require.NoError(t, err)
	rc.post(t, "/v1/traces", body)
}

// received returns what was exported for each span ID: the outcomes as told
// by the span's name, status and links.
func received(sink *consumertest.TracesSink) map[byte][]string {
	out := map[byte][]string{}
	for _, td := range sink.AllTraces() {
		for _, rs := range td.ResourceSpans().All() {
			for _, ss := range rs.ScopeSpans().All() {
				for _, sp := range ss.Spans().All() {
					kind := "rebuilt"
					switch {
					case sp.Name() == "GET /":
						kind = "unrelated"
					case sp.Links().Len() == 1 && sp.Events().Len() == 1:
						kind = "exported"
					case sp.Status().Message() == "no ended event within 3s":
						kind = "abandoned"
					}
					id := sp.SpanID()[0]
					out[id] = append(out[id], kind)
				}
			}
		}
	}
	return out
}

// TestCollectorWithLogsAndTraces runs real Collector services, with the OTLP
// receiver and file storage, in which one connector receives the lifecycle
// events from a logs pipeline and the exported spans from a traces pipeline.
func TestCollectorWithLogsAndTraces(t *testing.T) {
	const (
		startedThenExported = iota + 1
		exportedThenEvents
		rebuiltThenExported
		startedOnly
		notCICD
		acrossRestart
	)
	storageDir := t.TempDir()
	sink := new(consumertest.TracesSink)

	first := startCollector(t, storageDir, sink)
	first.sendLogs(t, logsOf(t, started(startedThenExported)))
	first.sendSpans(t, exportedTask(startedThenExported), unrelated(notCICD), exportedTask(exportedThenEvents))
	first.sendLogs(t, logsOf(t, started(exportedThenEvents), ended(exportedThenEvents)))
	first.sendLogs(t, logsOf(t, started(rebuiltThenExported), ended(rebuiltThenExported)))
	require.Eventually(t, func() bool { return len(received(sink)[rebuiltThenExported]) == 1 }, 10*time.Second, 10*time.Millisecond)
	first.sendSpans(t, exportedTask(rebuiltThenExported))
	first.sendLogs(t, logsOf(t, started(startedOnly), started(acrossRestart)))
	first.stop()

	second := startCollector(t, storageDir, sink)
	second.sendSpans(t, exportedTask(acrossRestart), exportedTask(rebuiltThenExported))
	// startedOnly had no exported span. Its events arrived last, so when it is
	// emitted as abandoned, every span that wasn't ended would have been too.
	require.Eventually(t, func() bool { return len(received(sink)[startedOnly]) == 1 }, 20*time.Second, 10*time.Millisecond)
	second.stop()

	assert.Equal(t, map[byte][]string{
		startedThenExported: {"exported"},
		exportedThenEvents:  {"exported"},
		rebuiltThenExported: {"rebuilt"},
		startedOnly:         {"abandoned"},
		notCICD:             {"unrelated"},
		acrossRestart:       {"exported"},
	}, received(sink))
}

// TestCollectorEmitsInProgressSpans checks in a real Collector that each event
// of an open span sends a snapshot, and that the final span comes last.
func TestCollectorEmitsInProgressSpans(t *testing.T) {
	sink := new(consumertest.TracesSink)
	before := time.Now()
	// On a slow machine, the span must not be abandoned between two events.
	col := startCollector(t, t.TempDir(), sink, "emit_in_progress_spans: true", "abandoned_timeout: 1m")
	for i, event := range []lr{started(1), progress(1), ended(1)} {
		col.sendLogs(t, logsOf(t, event))
		require.Eventually(t, func() bool { return sink.SpanCount() == i+1 }, 10*time.Second, 10*time.Millisecond, event.name)
	}
	col.stop()
	after := time.Now()

	var ends []pcommon.Timestamp
	var lastSeen []int64
	for _, td := range sink.AllTraces() {
		require.Equal(t, 1, td.SpanCount())
		sp := td.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
		assert.Equal(t, testTraceID, sp.TraceID())
		assert.Equal(t, pcommon.SpanID{1}, sp.SpanID())
		ends = append(ends, sp.EndTimestamp())
		if v, ok := sp.Attributes().Get(state.AttrLastSeen); ok {
			assert.Zero(t, sp.EndTimestamp(), "only snapshots have a last-seen time")
			lastSeen = append(lastSeen, v.Int())
		}
	}
	assert.Equal(t, []pcommon.Timestamp{0, 0, 200}, ends)
	require.Len(t, lastSeen, 2)
	assert.GreaterOrEqual(t, lastSeen[0], before.UnixNano())
	assert.Greater(t, lastSeen[1], lastSeen[0])
	assert.LessOrEqual(t, lastSeen[1], after.UnixNano())
}
