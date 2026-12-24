// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/ptracetest"
)

func snapshotConfig() *Config {
	cfg := testConfig()
	cfg.EmitInProgressSpans = true
	return cfg
}

// progressWith returns a progress event of span 1 that sets the attribute k to v.
func progressWith(ts pcommon.Timestamp, v string) lr {
	return lr{name: lifecycle.EventTaskProgress, span: 1, ts: ts, attrs: map[string]any{"k": v}}
}

func attrK(t *testing.T, sp ptrace.Span) string {
	t.Helper()
	v, ok := sp.Attributes().Get("k")
	require.True(t, ok)
	return v.Str()
}

// assertSnapshot checks that sp is a snapshot of a span last seen at lastSeen.
func assertSnapshot(t *testing.T, sp ptrace.Span, lastSeen time.Time) {
	t.Helper()
	assert.Equal(t, pcommon.Timestamp(0), sp.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeUnset, sp.Status().Code())
	v, ok := sp.Attributes().Get(state.AttrLastSeen)
	require.True(t, ok)
	assert.Equal(t, lastSeen.UnixNano(), v.Int())
}

// assertEnded checks that sp is the final span of a span that ended.
func assertEnded(t *testing.T, sp ptrace.Span) {
	t.Helper()
	assert.NotEqual(t, pcommon.Timestamp(0), sp.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeOk, sp.Status().Code())
	_, ok := sp.Attributes().Get(state.AttrLastSeen)
	assert.False(t, ok)
}

// assertAbandoned checks that sp is the final span of a span that was last seen
// at lastSeen and declared abandoned at end.
func assertAbandoned(t *testing.T, sp ptrace.Span, lastSeen, end time.Time) {
	t.Helper()
	assert.Equal(t, pcommon.NewTimestampFromTime(end), sp.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeError, sp.Status().Code())
	v, ok := sp.Attributes().Get(state.AttrLastSeen)
	require.True(t, ok)
	assert.Equal(t, pcommon.ValueTypeInt, v.Type())
	assert.Equal(t, lastSeen.UnixNano(), v.Int())
}

func assertSnapshotsEmitted(t *testing.T, c *testConn, want int64) {
	t.Helper()
	metadatatest.AssertEqualConnectorCicdeventsSnapshotsEmitted(t, c.tt, []metricdata.DataPoint[int64]{dp(want)}, metricdatatest.IgnoreTimestamp())
}

// atInBackground is at in a goroutine. It returns once the tick called the
// sink, which the caller must have put on hold. done is closed when the tick
// returns.
func (c *testConn) atInBackground(t *testing.T, start time.Time, d time.Duration) (done <-chan struct{}) {
	t.Helper()
	calls := c.sink.callCount()
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		c.at(t, start, d)
	}()
	require.Eventually(t, func() bool { return c.sink.callCount() == calls+1 }, 10*time.Second, time.Millisecond)
	return tickDone
}

func TestSnapshotsOffByDefault(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1), progress(1))
	c.at(t, t0, time.Second)
	assert.Equal(t, 0, c.sink.callCount())

	// Not even the state that prevents snapshots is kept.
	st.client.setBatchErr(errBatch)
	c.at(t, t0, 30*time.Minute)
	st.client.setBatchErr(nil)
	assert.Equal(t, 1, c.sink.callCount())
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, ptrace.StatusCodeError, spans[0].Status().Code())
	_, ok := spans[0].Attributes().Get(state.AttrLastSeen)
	assert.False(t, ok, "an abandoned span has no last-seen time either")
	assert.Empty(t, c.snapshots)
	assertNoMetric(t, c, "snapshots_emitted")
}

func TestSnapshotPerEvent(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.at(t, t0, time.Second)
	c.at(t, t0, 30*time.Second)
	assert.Equal(t, 1, c.sink.callCount(), "no snapshot without an event")
	c.consume(t, progress(1))
	c.at(t, t0, 31*time.Second)
	c.at(t, t0, 32*time.Second)

	spans := c.spans()
	require.Len(t, spans, 2)
	assert.Equal(t, 2, c.sink.callCount())
	assertSnapshot(t, spans[0], t0)
	assertSnapshot(t, spans[1], t0.Add(30*time.Second))
	for _, sp := range spans {
		assert.Equal(t, testTraceID, sp.TraceID())
		assert.Equal(t, pcommon.SpanID{1}, sp.SpanID())
		assert.Equal(t, "task", sp.Name())
		assert.Equal(t, pcommon.Timestamp(100), sp.StartTimestamp())
		sp.Attributes().Remove(state.AttrLastSeen)
	}
	all := c.sink.AllTraces()
	assert.NoError(t, ptracetest.CompareTraces(all[0], all[1]), "only the last-seen time differs")

	assertSnapshotsEmitted(t, c, 2)
	assertNoMetric(t, c, "spans_emitted")
	assertNoMetric(t, c, "start_time_fallbacks")
	assertOpenSpans(t, c, 1)
}

func TestSnapshotDoesNotCountFallbacks(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	c.consume(t, progress(1))
	c.tick(t.Context())
	require.Len(t, c.spans(), 1)
	assert.Equal(t, "cicd.pipeline.task", c.spans()[0].Name())
	assert.Equal(t, pcommon.Timestamp(150), c.spans()[0].StartTimestamp())
	assertNoMetric(t, c, "start_time_fallbacks")
	assertNoMetric(t, c, "name_fallbacks")
}

func TestSnapshotsCoalesceWithinTick(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.clock.Set(t0.Add(100 * time.Millisecond))
	c.consume(t, progressWith(150, "first"))
	c.clock.Set(t0.Add(200 * time.Millisecond))
	c.consume(t, progressWith(160, "second"))
	c.at(t, t0, time.Second)

	spans := c.spans()
	require.Len(t, spans, 1)
	assertSnapshot(t, spans[0], t0.Add(200*time.Millisecond))
	assert.Equal(t, "task", spans[0].Name())
	assert.Equal(t, "second", attrK(t, spans[0]))
	assertSnapshotsEmitted(t, c, 1)
}

func TestSnapshotsShareOneCall(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	c.consume(t, started(1), started(2))
	other := logsOf(t, started(3))
	other.ResourceLogs().At(0).Resource().Attributes().PutStr("service.name", "other")
	require.NoError(t, c.ConsumeLogs(t.Context(), other))
	c.tick(t.Context())

	assert.Equal(t, 1, c.sink.callCount())
	require.Len(t, c.sink.AllTraces(), 1)
	counts := map[string]int{}
	for _, rs := range c.sink.AllTraces()[0].ResourceSpans().All() {
		name, _ := rs.Resource().Attributes().Get("service.name")
		require.Equal(t, 1, rs.ScopeSpans().Len())
		counts[name.Str()] = rs.ScopeSpans().At(0).Spans().Len()
	}
	assert.Equal(t, map[string]int{"ci": 2, "other": 1}, counts)
	assertSnapshotsEmitted(t, c, 3)
}

func TestNoSnapshotAfterEnded(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	c.at(t, t0, time.Second)
	assert.Equal(t, 0, c.sink.callCount())

	c.at(t, t0, 5*time.Second)
	c.at(t, t0, 6*time.Second)
	assert.Equal(t, 1, c.sink.callCount())
	spans := c.spans()
	require.Len(t, spans, 1)
	assertEnded(t, spans[0])
	assertNoMetric(t, c, "snapshots_emitted")
}

func TestNoSnapshotAfterFinal(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.at(t, t0, time.Second)
	c.consume(t, ended(1))
	c.at(t, t0, 6*time.Second)
	spans := c.spans()
	require.Len(t, spans, 2)
	assertSnapshot(t, spans[0], t0)
	assertEnded(t, spans[1])
	assert.Empty(t, c.snapshots)

	c.at(t, t0, 7*time.Second)
	c.consume(t, progress(1))
	c.at(t, t0, 8*time.Second)
	assert.Equal(t, 2, c.sink.callCount())
	assert.Empty(t, c.snapshots)
}

// TestAbandonedHoldsLastHeartbeat checks that the last-seen time of an abandoned
// span is the one of its last event, also after a restart.
func TestAbandonedHoldsLastHeartbeat(t *testing.T) {
	st := newTestStorage()
	first := newTestConnector(t, snapshotConfig(), st)
	t0 := first.clock.Now()
	first.consume(t, started(1))
	first.at(t, t0, 10*time.Minute)
	first.consume(t, progress(1))
	lastSeen := t0.Add(10 * time.Minute)
	first.at(t, t0, 39*time.Minute)
	assertSnapshot(t, first.spans()[1], lastSeen)
	require.NoError(t, first.Shutdown(t.Context()))

	second := newTestConnector(t, snapshotConfig(), st)
	second.at(t, t0, 40*time.Minute)
	spans := second.spans()
	require.Len(t, spans, 1)
	assertAbandoned(t, spans[0], lastSeen, t0.Add(40*time.Minute))
}

func TestSnapshotThenAbandoned(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.at(t, t0, time.Second)
	c.at(t, t0, 30*time.Minute)
	c.consume(t, progress(1))
	c.at(t, t0, 31*time.Minute)

	assert.Equal(t, 2, c.sink.callCount())
	spans := c.spans()
	require.Len(t, spans, 2)
	assertSnapshot(t, spans[0], t0)
	assertAbandoned(t, spans[1], t0, t0.Add(30*time.Minute))
	assert.Empty(t, c.snapshots)
	assertSnapshotsEmitted(t, c, 1)
	assertSpansEmitted(t, c, map[string]int64{"abandoned": 1})
}

// TestNoSnapshotAfterDeclaredAbandoned checks that a span declared abandoned
// but not accepted downstream gets no snapshot either.
func TestNoSnapshotAfterDeclaredAbandoned(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.at(t, t0, time.Second)
	c.sink.failNext(errDownstream)
	c.at(t, t0, 30*time.Minute)
	c.consume(t, progress(1))
	c.at(t, t0, 30*time.Minute+500*time.Millisecond)
	assert.Equal(t, 2, c.sink.callCount())

	c.at(t, t0, 30*time.Minute+time.Second)
	spans := c.spans()
	require.Len(t, spans, 2)
	assertAbandoned(t, spans[1], t0.Add(30*time.Minute), t0.Add(30*time.Minute))
	assertSnapshotsEmitted(t, c, 1)
}

// TestNoSnapshotAfterUnsavedAbandoned checks that a span whose abandoned span
// was accepted or permanently rejected, but whose tombstone wasn't stored, gets
// no snapshot.
func TestNoSnapshotAfterUnsavedAbandoned(t *testing.T) {
	for name, sinkErr := range map[string]error{
		"accepted": nil,
		"rejected": consumererror.NewPermanent(errDownstream),
	} {
		t.Run(name, func(t *testing.T) {
			st := newTestStorage()
			c := newTestConnector(t, snapshotConfig(), st)
			t0 := c.clock.Now()
			c.consume(t, started(1))
			c.at(t, t0, time.Second)
			st.client.setBatchErr(errBatch)
			c.sink.failNext(sinkErr)
			c.at(t, t0, 30*time.Minute)
			st.client.setBatchErr(nil)
			require.Equal(t, 2, c.sink.callCount())
			require.True(t, c.entries[spanKey(1)].Record.AbandonedAt.IsZero())

			c.consume(t, progress(1))
			c.at(t, t0, 30*time.Minute+500*time.Millisecond)
			c.at(t, t0, 40*time.Minute)
			assert.Equal(t, 2, c.sink.callCount())

			// It ends like any other span.
			c.consume(t, ended(1))
			c.at(t, t0, 41*time.Minute)
			spans := c.spans()
			if sinkErr == nil {
				require.Len(t, spans, 3)
				assertAbandoned(t, spans[1], t0, t0.Add(30*time.Minute))
			} else {
				require.Len(t, spans, 2)
			}
			assertEnded(t, spans[len(spans)-1])
			assert.Empty(t, c.snapshots)
			assertSnapshotsEmitted(t, c, 1)
		})
	}
}

// TestSnapshotAfterUnsentAbandoned checks that a span whose abandoned span was
// neither accepted nor stored is still open, so a new event sends a snapshot.
func TestSnapshotAfterUnsentAbandoned(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, snapshotConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.at(t, t0, time.Second)
	st.client.setBatchErr(errBatch)
	c.sink.failNext(errDownstream)
	c.at(t, t0, 30*time.Minute)
	st.client.setBatchErr(nil)

	c.consume(t, progress(1))
	c.at(t, t0, 31*time.Minute)
	spans := c.spans()
	require.Len(t, spans, 2)
	assertSnapshot(t, spans[1], t0.Add(30*time.Minute))
}

func TestFinalBeforeSnapshotsInTick(t *testing.T) {
	t.Run("order", func(t *testing.T) {
		c := newTestConnector(t, snapshotConfig(), newTestStorage())
		t0 := c.clock.Now()
		// The snapshot's key sorts first.
		c.consume(t, started(1), started(2), ended(2))
		c.at(t, t0, 5*time.Second)
		assert.Equal(t, 2, c.sink.callCount())
		spans := c.spans()
		require.Len(t, spans, 2)
		assert.Equal(t, pcommon.SpanID{2}, spans[0].SpanID())
		assertEnded(t, spans[0])
		assert.Equal(t, pcommon.SpanID{1}, spans[1].SpanID())
		assertSnapshot(t, spans[1], t0)
	})
	t.Run("rejected snapshot", func(t *testing.T) {
		c := newTestConnector(t, snapshotConfig(), newTestStorage())
		t0 := c.clock.Now()
		c.consume(t, started(1), ended(1), started(2))
		c.sink.failNext(nil, consumererror.NewPermanent(errDownstream))
		c.at(t, t0, 5*time.Second)
		assert.Equal(t, 2, c.sink.callCount())
		require.Len(t, c.spans(), 1)
		assertEnded(t, c.spans()[0])
		require.NotNil(t, c.entries[spanKey(1)].Tombstone)
		require.NotNil(t, c.entries[spanKey(2)].Record)
		assertSpansEmitted(t, c, map[string]int64{"ended": 1})
		assertNoMetric(t, c, "snapshots_emitted")
	})
	t.Run("failed final span", func(t *testing.T) {
		c := newTestConnector(t, snapshotConfig(), newTestStorage())
		t0 := c.clock.Now()
		c.consume(t, started(1), ended(1), started(2))
		c.sink.failNext(errDownstream)
		c.at(t, t0, 5*time.Second)
		require.Len(t, c.spans(), 1)
		assertSnapshot(t, c.spans()[0], t0)
		c.at(t, t0, 6*time.Second)
		require.Len(t, c.spans(), 2)
		assertEnded(t, c.spans()[1])
	})
	t.Run("failed commit", func(t *testing.T) {
		st := newTestStorage()
		c := newTestConnector(t, snapshotConfig(), st)
		t0 := c.clock.Now()
		c.consume(t, started(1), ended(1), started(2))
		st.client.setBatchErr(errBatch)
		c.at(t, t0, 5*time.Second)
		st.client.setBatchErr(nil)
		spans := c.spans()
		require.Len(t, spans, 2, "a storage error doesn't hold back snapshots")
		assertEnded(t, spans[0])
		assertSnapshot(t, spans[1], t0)
	})
}

func TestSnapshotRetry(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream, errDownstream)

	c.at(t, t0, 0)
	assert.Equal(t, 1, c.sink.callCount())
	c.clock.Set(t0.Add(500 * time.Millisecond))
	c.consume(t, progressWith(150, "first"))
	c.at(t, t0, 999*time.Millisecond)
	assert.Equal(t, 1, c.sink.callCount(), "an event doesn't shorten the backoff")

	c.at(t, t0, time.Second)
	assert.Equal(t, 2, c.sink.callCount())
	c.clock.Set(t0.Add(2 * time.Second))
	c.consume(t, progressWith(160, "second"))
	c.at(t, t0, 3*time.Second-time.Nanosecond)
	assert.Equal(t, 2, c.sink.callCount(), "the backoff doubles")

	c.at(t, t0, 3*time.Second)
	c.at(t, t0, 4*time.Second)
	assert.Equal(t, 3, c.sink.callCount())
	spans := c.spans()
	require.Len(t, spans, 1)
	assertSnapshot(t, spans[0], t0.Add(2*time.Second))
	assert.Equal(t, "second", attrK(t, spans[0]))
	assertSnapshotsEmitted(t, c, 1)
	assertNoMetric(t, c, "emit_retries")
	assert.Empty(t, c.retries)
	assert.Zero(t, c.snapshots[spanKey(1)].retry, "success resets the backoff")
	assert.Equal(t, 2, c.logs.FilterLevelExact(zapcore.WarnLevel).FilterField(zap.Int("snapshots", 1)).Len())
}

// TestSlowSnapshotFailureBacksOff checks that the backoff counts from the
// failure, so that a call that outlasts it, for example until a timeout, isn't
// repeated on the next tick.
func TestSlowSnapshotFailureBacksOff(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream)
	release := c.sink.hold()
	t.Cleanup(release)
	tickDone := c.atInBackground(t, t0, 0)
	c.clock.Set(t0.Add(10 * time.Second))
	release()
	<-tickDone

	c.at(t, t0, 10*time.Second)
	c.at(t, t0, 11*time.Second-time.Nanosecond)
	assert.Equal(t, 1, c.sink.callCount())
	c.at(t, t0, 11*time.Second)
	assert.Equal(t, 2, c.sink.callCount())
	require.Len(t, c.spans(), 1)
	assertSnapshot(t, c.spans()[0], t0)
}

func TestSnapshotFailureDoesNotDelayFinal(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream, errDownstream, errDownstream, errDownstream)
	for _, d := range []time.Duration{0, 1, 3, 7} {
		c.at(t, t0, d*time.Second)
	}
	require.Equal(t, 4, c.sink.callCount())
	require.Equal(t, t0.Add(15*time.Second), c.snapshots[spanKey(1)].retry.next)

	c.consume(t, ended(1))
	c.at(t, t0, 12*time.Second-time.Nanosecond)
	assert.Equal(t, 4, c.sink.callCount())
	c.at(t, t0, 12*time.Second)
	spans := c.spans()
	require.Len(t, spans, 1)
	assertEnded(t, spans[0])
	c.at(t, t0, time.Minute)
	assert.Equal(t, 5, c.sink.callCount())
	assert.Empty(t, c.snapshots)
}

func TestSnapshotPermanentError(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(consumererror.NewPermanent(errDownstream))
	c.at(t, t0, 0)
	c.at(t, t0, time.Minute)
	assert.Equal(t, 1, c.sink.callCount())
	assert.Equal(t, 1, c.logs.FilterLevelExact(zapcore.ErrorLevel).FilterField(zap.Int("snapshots", 1)).Len())
	assertNoMetric(t, c, "snapshots_emitted")
	assertNoMetric(t, c, "emit_retries")
	assertOpenSpans(t, c, 1)

	c.consume(t, progress(1))
	c.tick(t.Context())
	require.Len(t, c.spans(), 1)
	assertSnapshot(t, c.spans()[0], t0.Add(time.Minute))
	assertSnapshotsEmitted(t, c, 1)
}

func TestSnapshotAfterRestart(t *testing.T) {
	cfg := snapshotConfig()
	st := newTestStorage()
	first := newTestConnector(t, cfg, st)
	first.consume(t, started(1))
	first.tick(t.Context())
	require.Len(t, first.spans(), 1)
	require.NoError(t, first.Shutdown(t.Context()))

	// Without the startup grace period, the span would be abandoned by now.
	restart := testStartTime.Add(testDowntime)
	c := newTestConnectorAt(t, cfg, st, restart)
	c.at(t, restart, time.Second)
	c.at(t, restart, cfg.StartupGracePeriod-time.Nanosecond)
	require.Len(t, c.spans(), 1)
	assertSnapshot(t, c.spans()[0], testStartTime)
	assert.NoError(t, ptracetest.CompareTraces(first.sink.AllTraces()[0], c.sink.AllTraces()[0]))
}

func TestOptionDisabledAfterRestart(t *testing.T) {
	st := newTestStorage()
	first := newTestConnector(t, snapshotConfig(), st)
	first.consume(t, started(1))
	first.tick(t.Context())
	require.Len(t, first.spans(), 1)
	require.NoError(t, first.Shutdown(t.Context()))

	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, progress(1))
	c.at(t, t0, time.Second)
	assert.Equal(t, 0, c.sink.callCount())
	c.consume(t, ended(1))
	c.at(t, t0, 6*time.Second)
	require.Len(t, c.spans(), 1)
	assertEnded(t, c.spans()[0])
	assertNoMetric(t, c, "snapshots_emitted")
}

func TestSnapshotSkipsSpanBeingForwarded(t *testing.T) {
	for name, fail := range map[string]bool{"accepted": false, "failed": true} {
		t.Run(name, func(t *testing.T) {
			c := newTestConnector(t, snapshotConfig(), newTestStorage())
			t0 := c.clock.Now()
			c.consume(t, started(1))
			c.tick(t.Context())
			require.Len(t, c.spans(), 1)
			c.at(t, t0, time.Second)
			c.consume(t, progress(1))
			if fail {
				c.sink.failNext(errDownstream)
			}
			release := c.sink.hold()
			t.Cleanup(release)
			done := c.forwardInBackground(t, tracesOf(exportedTask(1)))

			c.at(t, t0, 2*time.Second)
			assert.Equal(t, 2, c.sink.callCount(), "no snapshot of the span being forwarded")

			release()
			err := <-done
			c.at(t, t0, 3*time.Second)
			spans := c.spans()
			require.Len(t, spans, 2)
			if fail {
				require.ErrorIs(t, err, errDownstream)
				assertSnapshot(t, spans[1], t0.Add(time.Second))
				return
			}
			require.NoError(t, err)
			assert.Equal(t, "exported task", spans[1].Name())
			assert.Equal(t, 2, c.sink.callCount())
			assert.Empty(t, c.snapshots)
			assertSpansEmitted(t, c, map[string]int64{"exported": 1})
			assertSnapshotsEmitted(t, c, 1)
		})
	}
}

// TestExportedSpanWaitsForSnapshot checks that an exported span is forwarded
// after the snapshot in flight, whatever became of it.
func TestExportedSpanWaitsForSnapshot(t *testing.T) {
	for name, err := range map[string]error{
		"accepted": nil,
		"failed":   errDownstream,
		"rejected": consumererror.NewPermanent(errDownstream),
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestConnector(t, snapshotConfig(), newTestStorage())
			t0 := c.clock.Now()
			c.consume(t, started(1))
			c.sink.failNext(err)
			release := c.sink.hold()
			t.Cleanup(release)
			tickDone := c.atInBackground(t, t0, time.Second)

			// A caller that gives up gets its context's error.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, c.traces().ConsumeTraces(ctx, tracesOf(exportedTask(1))), context.Canceled)

			done := make(chan error, 1)
			go func() { done <- c.traces().ConsumeTraces(t.Context(), tracesOf(exportedTask(1))) }()
			require.Never(t, func() bool { return c.sink.callCount() > 1 }, 50*time.Millisecond, 5*time.Millisecond)

			release()
			<-tickDone
			require.NoError(t, <-done)
			spans := c.spans()
			if err == nil {
				require.Len(t, spans, 2)
				assertSnapshot(t, spans[0], t0)
			} else {
				require.Len(t, spans, 1)
			}
			assert.Equal(t, "exported task", spans[len(spans)-1].Name())
			assertSpansEmitted(t, c, map[string]int64{"exported": 1})
			assertDropped(t, c, 0, 0)

			c.at(t, t0, time.Minute)
			assert.Equal(t, 2, c.sink.callCount())
			assert.Empty(t, c.snapshots)
		})
	}
}

// TestLateSpanDuringSnapshot checks that nothing is remembered about a snapshot
// whose record became a tombstone while it was in flight. That takes a late
// exported span whose tombstone expires while its batch is forwarded, and an
// event that then opens the span again.
func TestLateSpanDuringSnapshot(t *testing.T) {
	for name, sinkErr := range map[string]error{"accepted": nil, "failed": errDownstream} {
		t.Run(name, func(t *testing.T) {
			cfg := snapshotConfig()
			c := newTestConnector(t, cfg, newTestStorage())
			t0 := c.clock.Now()
			c.consume(t, ended(1))
			c.at(t, t0, cfg.EndedGracePeriod)
			require.NotNil(t, c.entries[spanKey(1)].Tombstone)

			releaseBatch := c.sink.hold()
			t.Cleanup(releaseBatch)
			forwarded := c.forwardInBackground(t, tracesOf(exportedTask(1), unrelated(2)))
			expired := cfg.EndedGracePeriod + cfg.EmittedRetention
			c.at(t, t0, expired)
			require.NotContains(t, c.entries, spanKey(1))
			c.consume(t, started(1))

			releaseSnapshot := c.sink.hold()
			t.Cleanup(releaseSnapshot)
			tickDone := c.atInBackground(t, t0, expired+time.Second)
			releaseBatch()
			require.NoError(t, <-forwarded)
			c.sink.failNext(sinkErr)
			releaseSnapshot()
			<-tickDone

			require.NotNil(t, c.entries[spanKey(1)].Tombstone)
			assert.Empty(t, c.snapshots)
			assert.Equal(t, 3, c.sink.callCount())
		})
	}
}

func TestEventDuringSnapshot(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	release := c.sink.hold()
	t.Cleanup(release)
	tickDone := c.atInBackground(t, t0, time.Second)

	c.clock.Set(t0.Add(2 * time.Second))
	c.consume(t, progressWith(150, "v")) // mu isn't held
	release()
	<-tickDone

	c.at(t, t0, 3*time.Second)
	c.at(t, t0, 4*time.Second)
	spans := c.spans()
	require.Len(t, spans, 2)
	assertSnapshot(t, spans[0], t0)
	assertSnapshot(t, spans[1], t0.Add(2*time.Second))
	assert.Equal(t, "v", attrK(t, spans[1]))
}

func TestEndedDuringSnapshot(t *testing.T) {
	c := newTestConnector(t, snapshotConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	release := c.sink.hold()
	t.Cleanup(release)
	tickDone := c.atInBackground(t, t0, 0)
	c.consume(t, ended(1))
	release()
	<-tickDone
	require.NotNil(t, c.entries[spanKey(1)].Record, "a snapshot leaves no tombstone")

	c.at(t, t0, 5*time.Second)
	assert.Equal(t, 2, c.sink.callCount())
	spans := c.spans()
	require.Len(t, spans, 2)
	assertSnapshot(t, spans[0], t0)
	assertEnded(t, spans[1])
}

// TestShutdownCancelsBlockedSnapshot also checks that an exported span waiting
// for the snapshot is released.
func TestShutdownCancelsBlockedSnapshot(t *testing.T) {
	c := startTestConnectorAt(t, snapshotConfig(), newTestStorage(), time.Millisecond, testStartTime)
	c.sink.setBlock(true)
	c.consume(t, started(1))
	require.Eventually(t, func() bool { return c.sink.callCount() > 0 }, 10*time.Second, time.Millisecond)

	in := &tracesInput{cicdConnector: c.cicdConnector, next: consumertest.NewNop()}
	forwarded := make(chan error, 1)
	go func() { forwarded <- in.ConsumeTraces(t.Context(), tracesOf(exportedTask(1))) }()
	require.Never(t, func() bool { return len(forwarded) > 0 }, 50*time.Millisecond, 5*time.Millisecond)

	stopped := make(chan error, 1)
	go func() { stopped <- c.Shutdown(t.Context()) }()
	timeout := time.After(10 * time.Second)
	select {
	case err := <-stopped:
		require.NoError(t, err)
	case <-timeout:
		t.Fatal("Shutdown blocked on the downstream")
	}
	select {
	case err := <-forwarded:
		// It races with Shutdown for the state.
		if err != nil {
			require.ErrorIs(t, err, errNotRunning)
		}
	case <-timeout:
		t.Fatal("the exported span still waits for the snapshot")
	}
}
