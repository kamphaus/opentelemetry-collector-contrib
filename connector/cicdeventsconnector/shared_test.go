// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"context"
	"math"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/connector/xconnector"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
)

// countingStorage counts the clients it hands out.
type countingStorage struct {
	*testStorage
	clients int
}

func (s *countingStorage) GetClient(ctx context.Context, kind component.Kind, id component.ID, name string) (storage.Client, error) {
	s.clients++
	return s.testStorage.GetClient(ctx, kind, id, name)
}

// inputs holds both inputs of one configured connector, created like the
// Collector does: one factory call per signal pair, with the same config.
type inputs struct {
	logs       connector.Logs
	traces     connector.Traces
	logsSink   *testSink
	tracesSink *testSink
	clock      *clock
	logsTel    *componenttest.Telemetry
	tracesTel  *componenttest.Telemetry
}

// shared returns the connector behind both inputs.
func (in *inputs) shared(t *testing.T) *cicdConnector {
	t.Helper()
	c := in.logs.(*cicdConnector)
	require.Same(t, c, in.traces.(*tracesInput).cicdConnector)
	return c
}

func createInputs(t *testing.T, f connector.Factory, cfg *Config, tracesFirst bool) *inputs {
	t.Helper()
	in := &inputs{
		logsSink: new(testSink), tracesSink: new(testSink),
		clock:   &clock{t: time.Unix(1_000_000, 0).UTC()},
		logsTel: componenttest.NewTelemetry(), tracesTel: componenttest.NewTelemetry(),
	}
	t.Cleanup(func() {
		assert.NoError(t, in.logsTel.Shutdown(context.WithoutCancel(t.Context())))
		assert.NoError(t, in.tracesTel.Shutdown(context.WithoutCancel(t.Context())))
	})
	createTraces := func() {
		var err error
		in.traces, err = f.CreateTracesToTraces(t.Context(), metadatatest.NewSettings(in.tracesTel), cfg, in.tracesSink)
		require.NoError(t, err)
	}
	if tracesFirst {
		createTraces()
	}
	var err error
	in.logs, err = f.(xconnector.Factory).CreateLogsToTraces(t.Context(), metadatatest.NewSettings(in.logsTel), cfg, in.logsSink)
	require.NoError(t, err)
	if !tracesFirst {
		createTraces()
	}
	c := in.shared(t)
	c.now = in.clock.Now
	c.interval = time.Duration(math.MaxInt64)
	return in
}

func TestInputsShareOneConnector(t *testing.T) {
	for name, tracesFirst := range map[string]bool{"logs created first": false, "traces created first": true} {
		t.Run(name, func(t *testing.T) {
			f := NewFactory()
			cfg := testConfig()
			in := createInputs(t, f, cfg, tracesFirst)
			other := createInputs(t, f, testConfig(), tracesFirst)
			assert.NotSame(t, in.shared(t), other.shared(t), "another config has its own connector")

			st := &countingStorage{testStorage: newTestStorage()}
			host := storagetest.NewStorageHost().WithExtension(cfg.Storage, st)
			require.NoError(t, in.logs.Start(t.Context(), host))
			require.NoError(t, in.traces.Start(t.Context(), host))
			assert.Equal(t, 1, st.clients, "started once")

			// Whatever the creation order, the logs input's output and
			// telemetry are used for the emitted spans, and exported spans go
			// to the traces input's own output.
			require.NoError(t, in.logs.ConsumeLogs(t.Context(), logsOf(t, started(1), started(2))))
			require.NoError(t, in.traces.ConsumeTraces(t.Context(), tracesOf(exportedTask(1))))
			in.clock.Set(in.clock.Now().Add(cfg.AbandonedTimeout))
			in.shared(t).tick(t.Context())
			assert.Equal(t, 1, in.logsSink.SpanCount())
			assert.Equal(t, 1, in.tracesSink.SpanCount())
			metadatatest.AssertEqualConnectorCicdeventsSpansEmitted(t, in.logsTel, []metricdata.DataPoint[int64]{
				dp(1, attribute.String("outcome", "exported")),
				dp(1, attribute.String("outcome", "abandoned")),
			}, metricdatatest.IgnoreTimestamp())

			require.NoError(t, in.logs.Shutdown(t.Context()))
			require.NoError(t, in.traces.Shutdown(t.Context()))
		})
	}
}

func TestShutdownOrders(t *testing.T) {
	for name, logsFirst := range map[string]bool{"logs first": true, "traces first": false} {
		t.Run(name, func(t *testing.T) {
			f := NewFactory()
			cfg := testConfig()
			st := newTestStorage()
			host := storagetest.NewStorageHost().WithExtension(cfg.Storage, st)
			in := createInputs(t, f, cfg, false)
			c := in.shared(t)
			require.NoError(t, in.logs.Start(t.Context(), host))
			require.NoError(t, in.traces.Start(t.Context(), host))
			require.NoError(t, in.logs.ConsumeLogs(t.Context(), logsOf(t, started(1))))

			first, last := component.Component(in.logs), component.Component(in.traces)
			if !logsFirst {
				first, last = last, first
			}
			require.NoError(t, first.Shutdown(t.Context()))
			require.NoError(t, first.Shutdown(t.Context()), "a repeated shutdown of one input doesn't stop the other")
			assert.Equal(t, 0, st.client.closeHits)

			// The other pipeline may still be flushing: nothing is lost.
			if logsFirst {
				require.NoError(t, in.traces.ConsumeTraces(t.Context(), tracesOf(exportedTask(1))))
				require.NotNil(t, c.entries[spanKey(1)].Tombstone)
			} else {
				require.NoError(t, in.logs.ConsumeLogs(t.Context(), logsOf(t, ended(1))))
				in.clock.Set(in.clock.Now().Add(cfg.EndedGracePeriod))
				c.tick(t.Context())
				assert.Equal(t, 1, in.logsSink.SpanCount())
			}

			require.NoError(t, last.Shutdown(t.Context()))
			assert.Equal(t, 1, st.client.closeHits)
			require.NoError(t, last.Shutdown(t.Context()))
			assert.Equal(t, 1, st.client.closeHits)

			require.ErrorIs(t, in.logs.ConsumeLogs(t.Context(), logsOf(t, started(2))), errNotRunning)
			require.ErrorIs(t, in.traces.ConsumeTraces(t.Context(), tracesOf(exportedTask(2))), errNotRunning)

			again := createInputs(t, f, cfg, false)
			assert.NotSame(t, c, again.shared(t), "a full shutdown releases the config")
			require.NoError(t, again.logs.Start(t.Context(), host))
			require.NoError(t, again.traces.Start(t.Context(), host))
			assert.Equal(t, encodedEntries(t, c.entries), encodedEntries(t, again.shared(t).entries))
			require.NoError(t, again.traces.Shutdown(t.Context()))
			require.NoError(t, again.logs.Shutdown(t.Context()))
		})
	}
}

func TestShutdownAfterFailedStart(t *testing.T) {
	f := NewFactory()
	cfg := testConfig()
	in := createInputs(t, f, cfg, false)
	c := in.shared(t)
	require.Error(t, in.logs.Start(t.Context(), storagetest.NewStorageHost()))
	require.NoError(t, in.logs.Shutdown(t.Context()))
	require.NoError(t, in.traces.Shutdown(t.Context()), "never started")
	assert.NotSame(t, c, createInputs(t, f, cfg, false).shared(t))
}

// TestTracesInputAlone checks that the traces input works without a logs input.
func TestTracesInputAlone(t *testing.T) {
	f := NewFactory()
	cfg := testConfig()
	sink := new(testSink)
	tel := componenttest.NewTelemetry()
	t.Cleanup(func() { assert.NoError(t, tel.Shutdown(context.WithoutCancel(t.Context()))) })
	traces, err := f.CreateTracesToTraces(t.Context(), metadatatest.NewSettings(tel), cfg, sink)
	require.NoError(t, err)
	require.ErrorIs(t, traces.ConsumeTraces(t.Context(), tracesOf(exportedTask(1))), errNotRunning, "not started")
	require.NoError(t, traces.Start(t.Context(), storagetest.NewStorageHost().WithExtension(cfg.Storage, newTestStorage())))
	require.NoError(t, traces.ConsumeTraces(t.Context(), tracesOf(exportedTask(1))))
	assert.Equal(t, 1, sink.SpanCount())
	require.NoError(t, traces.Shutdown(t.Context()))
}

// TestConcurrentInputs feeds the events and the exported span of many spans
// from separate goroutines while the emitter runs. Exactly one span must come
// out for each, whichever of them wins.
func TestConcurrentInputs(t *testing.T) {
	const n = 200
	for name, grace := range map[string]time.Duration{"no grace period": 0, "long grace period": time.Hour} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig()
			cfg.EndedGracePeriod = grace
			cfg.AbandonedTimeout = 2 * time.Hour
			c := startTestConnector(t, cfg, newTestStorage(), time.Millisecond)

			startedLogs, endedLogs, spans := make([]plog.Logs, n), make([]plog.Logs, n), make([]ptrace.Traces, n)
			for i := range n {
				id := byte(i + 1)
				startedLogs[i], endedLogs[i], spans[i] = logsOf(t, started(id)), logsOf(t, ended(id)), tracesOf(exportedTask(id))
			}
			errs := make(chan error, 3*n)
			feed := func(consume func(i int) error) {
				for i := range n {
					errs <- consume(i)
				}
			}
			go feed(func(i int) error { return c.ConsumeLogs(t.Context(), startedLogs[i]) })
			go feed(func(i int) error { return c.ConsumeLogs(t.Context(), endedLogs[i]) })
			go feed(func(i int) error { return c.traces().ConsumeTraces(t.Context(), spans[i]) })
			for range 3 * n {
				require.NoError(t, <-errs)
			}
			require.Eventually(t, func() bool {
				c.mu.Lock()
				defer c.mu.Unlock()
				return countRecords(c.entries) == 0
			}, 10*time.Second, time.Millisecond)
			require.NoError(t, c.Shutdown(t.Context()))

			seen := map[byte]int{}
			for _, sp := range c.spans() {
				seen[sp.SpanID()[0]]++
			}
			assert.Len(t, seen, n)
			for id, count := range seen {
				assert.Equal(t, 1, count, "span %d", id)
			}
		})
	}
}
