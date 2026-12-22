// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
)

var errDownstream = errors.New("downstream unavailable")

// at sets the clock to start+d and runs one tick.
func (c *testConn) at(t *testing.T, start time.Time, d time.Duration) {
	t.Helper()
	c.clock.Set(start.Add(d))
	c.tick(t.Context())
}

func (c *testConn) consume(t *testing.T, records ...lr) {
	t.Helper()
	require.NoError(t, c.ConsumeLogs(t.Context(), logsOf(t, records...)))
}

// spans returns every span the sink received, in order.
func (c *testConn) spans() []ptrace.Span {
	var out []ptrace.Span
	for _, td := range c.sink.AllTraces() {
		for _, rs := range td.ResourceSpans().All() {
			for _, ss := range rs.ScopeSpans().All() {
				for _, sp := range ss.Spans().All() {
					out = append(out, sp)
				}
			}
		}
	}
	return out
}

func assertNoMetric(t *testing.T, c *testConn, name string) {
	t.Helper()
	_, err := c.tt.GetMetric("otelcol_connector_cicdevents_" + name)
	assert.Error(t, err, name)
}

func started(span byte) lr {
	return lr{name: lifecycle.EventTaskStarted, span: span, ts: 100, attrs: map[string]any{lifecycle.AttrSpanName: "task"}}
}

func ended(span byte) lr {
	return lr{name: lifecycle.EventTaskEnded, span: span, ts: 200, attrs: map[string]any{lifecycle.AttrStatusCode: "OK"}}
}

func progress(span byte) lr {
	return lr{name: lifecycle.EventTaskProgress, span: span, ts: 150}
}

func TestEmitAfterGracePeriod(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))

	c.at(t, t0, 4*time.Second)
	assert.Equal(t, 0, c.sink.callCount())
	require.NotNil(t, c.entries[spanKey(1)].Record)

	c.at(t, t0, 5*time.Second)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, "task", spans[0].Name())
	assert.Equal(t, ptrace.StatusCodeOk, spans[0].Status().Code())
	assert.Equal(t, pcommon.Timestamp(200), spans[0].EndTimestamp())
	ts := c.entries[spanKey(1)].Tombstone
	require.NotNil(t, ts)
	assert.Equal(t, t0.Add(5*time.Second), ts.EmittedAt)
	assert.Equal(t, t0.Add(5*time.Second+time.Hour), ts.Deadline)

	metadatatest.AssertEqualConnectorCicdeventsSpansEmitted(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("outcome", "ended")),
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(0)}, metricdatatest.IgnoreTimestamp())

	c.at(t, t0, 10*time.Second)
	assert.Equal(t, 1, c.sink.SpanCount())
}

func TestEmitAbandoned(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))

	c.at(t, t0, 30*time.Minute-time.Nanosecond)
	assert.Equal(t, 0, c.sink.callCount())

	c.at(t, t0, 30*time.Minute)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, pcommon.NewTimestampFromTime(t0.Add(30*time.Minute)), spans[0].EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeError, spans[0].Status().Code())
	assert.Equal(t, "no ended event within 30m0s", spans[0].Status().Message())
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	metadatatest.AssertEqualConnectorCicdeventsSpansEmitted(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("outcome", "abandoned")),
	}, metricdatatest.IgnoreTimestamp())
}

func TestHeartbeatKeepsAlive(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	for d := 10 * time.Minute; d <= time.Hour; d += 10 * time.Minute {
		c.at(t, t0, d)
		c.consume(t, progress(1))
		c.tick(t.Context())
	}
	assert.Equal(t, 0, c.sink.callCount())
	require.NotNil(t, c.entries[spanKey(1)].Record)
}

func TestLateEventAfterEmissionDropped(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	c.at(t, t0, 5*time.Second)
	require.Equal(t, 1, c.sink.SpanCount())

	for d := 10 * time.Minute; d <= 2*time.Hour; d += 10 * time.Minute {
		c.at(t, t0, d)
		c.consume(t, progress(1))
		c.tick(t.Context())
		e := c.entries[spanKey(1)]
		require.Nil(t, e.Record)
		require.NotNil(t, e.Tombstone)
	}
	assert.Equal(t, 1, c.sink.SpanCount())
}

func TestTombstoneExpires(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	emitted := 5 * time.Second
	c.at(t, t0, emitted)
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)

	c.at(t, t0, emitted+time.Hour-time.Nanosecond)
	require.Contains(t, c.entries, spanKey(1))

	c.at(t, t0, emitted+time.Hour)
	assert.NotContains(t, c.entries, spanKey(1))
	v, err := st.client.Get(t.Context(), spanKey(1))
	require.NoError(t, err)
	assert.Nil(t, v)

	restarted := newTestConnector(t, testConfig(), st)
	assert.Empty(t, restarted.entries)
}

func TestRetryOnError(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream)

	c.at(t, t0, 30*time.Minute)
	assert.Equal(t, 1, c.sink.callCount())
	assert.Equal(t, 0, c.sink.SpanCount())
	metadatatest.AssertEqualConnectorCicdeventsEmitRetries(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	assertNoMetric(t, c, "spans_emitted")
	rec := c.entries[spanKey(1)].Record
	require.NotNil(t, rec)
	assert.Equal(t, t0.Add(30*time.Minute), rec.AbandonedAt)

	c.at(t, t0, 30*time.Minute+999*time.Millisecond)
	assert.Equal(t, 1, c.sink.callCount(), "no attempt before the backoff")

	c.at(t, t0, 30*time.Minute+time.Second)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, pcommon.NewTimestampFromTime(t0.Add(30*time.Minute)), spans[0].EndTimestamp())
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	assert.Empty(t, c.retries)
	metadatatest.AssertEqualConnectorCicdeventsSpansEmitted(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("outcome", "abandoned")),
	}, metricdatatest.IgnoreTimestamp())
}

func TestRetryBackoffDoublesAndCaps(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	fails := make([]error, 10)
	for i := range fails {
		fails[i] = errDownstream
	}
	c.sink.failNext(fails...)

	now := t0.Add(5 * time.Second)
	c.clock.Set(now)
	want := []time.Duration{1, 2, 4, 8, 16, 32, 60, 60}
	for i, w := range want {
		c.tick(t.Context())
		r := c.retries[spanKey(1)]
		assert.Equal(t, i+1, r.attempts)
		assert.Equal(t, now.Add(w*time.Second), r.next, "attempt %d", i+1)
		now = r.next
		c.clock.Set(now)
	}
	metadatatest.AssertEqualConnectorCicdeventsEmitRetries(t, c.tt, []metricdata.DataPoint[int64]{dp(int64(len(want)))}, metricdatatest.IgnoreTimestamp())
}

func TestAbandonedAtSurvivesRestart(t *testing.T) {
	st := newTestStorage()
	c1 := newTestConnector(t, testConfig(), st)
	t0 := c1.clock.Now()
	c1.consume(t, started(1))
	c1.sink.failNext(errDownstream)
	c1.at(t, t0, 30*time.Minute)
	require.NoError(t, c1.Shutdown(t.Context()))

	c2 := newTestConnector(t, testConfig(), st)
	c2.at(t, t0, 40*time.Minute)
	spans := c2.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, pcommon.NewTimestampFromTime(t0.Add(30*time.Minute)), spans[0].EndTimestamp())
}

func TestEndedAfterAbandonedFailure(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream)
	c.at(t, t0, 30*time.Minute)

	c.clock.Set(t0.Add(30*time.Minute + time.Second))
	c.consume(t, ended(1))
	c.at(t, t0, 30*time.Minute+5*time.Second)
	assert.Equal(t, 1, c.sink.callCount(), "an ended span waits for the grace period")

	c.at(t, t0, 30*time.Minute+6*time.Second)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, pcommon.Timestamp(200), spans[0].EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeOk, spans[0].Status().Code())
	metadatatest.AssertEqualConnectorCicdeventsSpansEmitted(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("outcome", "ended")),
	}, metricdatatest.IgnoreTimestamp())
}

func TestPermanentErrorTombstones(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	c.sink.failNext(consumererror.NewPermanent(errDownstream))

	c.at(t, t0, 5*time.Second)
	assert.Equal(t, 0, c.sink.SpanCount())
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	assert.Empty(t, c.retries)
	assertNoMetric(t, c, "spans_emitted")
	assertNoMetric(t, c, "emit_retries")
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(0)}, metricdatatest.IgnoreTimestamp())
	assert.Equal(t, 1, c.logs.FilterLevelExact(zapcore.ErrorLevel).FilterField(zap.Int("spans", 1)).Len())

	c.at(t, t0, 10*time.Second)
	assert.Equal(t, 1, c.sink.callCount())
}

func TestRestartDuePastDeadline(t *testing.T) {
	st := newTestStorage()
	c1 := newTestConnector(t, testConfig(), st)
	t0 := c1.clock.Now()
	c1.consume(t, started(1), ended(1))
	require.NoError(t, c1.Shutdown(t.Context()))

	c2 := newTestConnector(t, testConfig(), st)
	c2.at(t, t0, 10*time.Minute)
	assert.Equal(t, 1, c2.sink.SpanCount())
	c2.at(t, t0, 11*time.Minute)
	assert.Equal(t, 1, c2.sink.SpanCount())
	assert.Equal(t, 0, c1.sink.callCount())
}

// TestCrashBeforeTombstoneReemits documents at-least-once delivery: when the
// tombstone can't be written after a successful ConsumeTraces, the span is
// emitted again.
func TestCrashBeforeTombstoneReemits(t *testing.T) {
	st := newTestStorage()
	c1 := newTestConnector(t, testConfig(), st)
	t0 := c1.clock.Now()
	c1.consume(t, started(1), ended(1))

	st.client.setBatchErr(errBatch)
	c1.at(t, t0, 5*time.Second)
	assert.Equal(t, 1, c1.sink.SpanCount())
	require.NotNil(t, c1.entries[spanKey(1)].Record, "in-memory state is kept as before the commit")
	metadatatest.AssertEqualConnectorCicdeventsStorageErrors(t, c1.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c1.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())

	c1.at(t, t0, 5*time.Second+999*time.Millisecond)
	assert.Equal(t, 1, c1.sink.callCount(), "a failed commit backs off like a failed emission")
	require.NoError(t, c1.Shutdown(t.Context()))

	st.client.setBatchErr(nil)
	c2 := newTestConnector(t, testConfig(), st)
	c2.at(t, t0, 6*time.Second)
	assert.Equal(t, 1, c2.sink.SpanCount())
	assert.Equal(t, 2, c1.sink.SpanCount()+c2.sink.SpanCount(), "emitted twice")
}

func TestGroupingByResource(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1), started(2), ended(2))
	other := logsOf(t, started(3), ended(3))
	other.ResourceLogs().At(0).Resource().Attributes().PutStr("service.name", "other")
	require.NoError(t, c.ConsumeLogs(t.Context(), other))

	c.at(t, t0, 5*time.Second)
	require.Len(t, c.sink.AllTraces(), 1)
	rss := c.sink.AllTraces()[0].ResourceSpans()
	require.Equal(t, 2, rss.Len())
	counts := map[string]int{}
	for _, rs := range rss.All() {
		name, _ := rs.Resource().Attributes().Get("service.name")
		require.Equal(t, 1, rs.ScopeSpans().Len())
		counts[name.Str()] = rs.ScopeSpans().At(0).Spans().Len()
	}
	assert.Equal(t, map[string]int{"ci": 2, "other": 1}, counts)
}

func TestGroupingByScope(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	other := logsOf(t, started(2), ended(2))
	other.ResourceLogs().At(0).ScopeLogs().At(0).Scope().SetName("other")
	require.NoError(t, c.ConsumeLogs(t.Context(), other))

	c.at(t, t0, 5*time.Second)
	rss := c.sink.AllTraces()[0].ResourceSpans()
	require.Equal(t, 1, rss.Len())
	assert.Equal(t, 2, rss.At(0).ScopeSpans().Len())
}

func TestEmitCountsFallbacksAndInconsistencies(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t,
		progress(1),
		lr{name: lifecycle.EventTaskStarted, span: 2, ts: 300},
		lr{name: lifecycle.EventTaskEnded, span: 2, ts: 200},
	)
	c.sink.failNext(errDownstream)
	c.at(t, t0, 30*time.Minute)
	assertNoMetric(t, c, "start_time_fallbacks")

	c.at(t, t0, 31*time.Minute)
	require.Equal(t, 2, c.sink.SpanCount())
	metadatatest.AssertEqualConnectorCicdeventsStartTimeFallbacks(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsInconsistencies(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("field", state.FieldStartTime)),
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsSpansEmitted(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("outcome", "ended")),
		dp(1, attribute.String("outcome", "abandoned")),
	}, metricdatatest.IgnoreTimestamp())
}

func TestTickDeletesUndecodableKeys(t *testing.T) {
	st := newTestStorage()
	seed := newTestConnector(t, testConfig(), st)
	seed.consume(t, started(1), started(2))
	require.NoError(t, seed.Shutdown(t.Context()))
	require.NoError(t, st.client.Set(t.Context(), spanKey(2), []byte("garbage")))

	c := newTestConnector(t, testConfig(), st)
	c.tick(t.Context())
	v, err := st.client.Get(t.Context(), spanKey(2))
	require.NoError(t, err)
	assert.Nil(t, v)
	assert.Empty(t, c.skipped)
	require.NoError(t, c.Shutdown(t.Context()))

	restarted := newTestConnector(t, testConfig(), st)
	assert.Equal(t, 0, restarted.logs.FilterLevelExact(zapcore.WarnLevel).Len())
	assertNoMetric(t, restarted, "storage_errors")
	assert.Contains(t, restarted.entries, spanKey(1))
}

func TestTickKeepsUndecodableKeysOnCommitFailure(t *testing.T) {
	st := newTestStorage()
	seed := newTestConnector(t, testConfig(), st)
	seed.consume(t, started(1), started(2))
	require.NoError(t, seed.Shutdown(t.Context()))
	require.NoError(t, st.client.Set(t.Context(), spanKey(2), []byte("garbage")))

	c := newTestConnector(t, testConfig(), st)
	st.client.setBatchErr(errBatch)
	c.tick(t.Context())
	assert.Equal(t, []string{spanKey(2)}, c.skipped)

	st.client.setBatchErr(nil)
	c.tick(t.Context())
	assert.Empty(t, c.skipped)
	v, err := st.client.Get(t.Context(), spanKey(2))
	require.NoError(t, err)
	assert.Nil(t, v)
}

func TestTickWithoutChangesDoesNotCommit(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	c.consume(t, started(1))
	before := st.client.batchCount()
	c.tick(t.Context())
	assert.Equal(t, before, st.client.batchCount())
	assert.Equal(t, 0, c.sink.callCount())
}

func TestTickerEmits(t *testing.T) {
	cfg := testConfig()
	cfg.EndedGracePeriod = 0
	c := startTestConnector(t, cfg, newTestStorage(), time.Millisecond)
	c.consume(t, started(1), ended(1))
	require.Eventually(t, func() bool { return c.sink.SpanCount() == 1 }, 10*time.Second, time.Millisecond)
	require.NoError(t, c.Shutdown(t.Context()))
}

func TestCommitFailureAfterEmitRetriesAfterBackoff(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))

	st.client.setBatchErr(errBatch)
	c.at(t, t0, 5*time.Second)
	st.client.setBatchErr(nil)
	c.at(t, t0, 5*time.Second+999*time.Millisecond)
	assert.Equal(t, 1, c.sink.callCount())

	c.at(t, t0, 6*time.Second)
	assert.Equal(t, 2, c.sink.SpanCount(), "emitted again after the backoff")
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	assert.Empty(t, c.retries)
	assertNoMetric(t, c, "emit_retries")
}

func TestSkippedKeyRewrittenByConsumeLogs(t *testing.T) {
	st := newTestStorage()
	seed := newTestConnector(t, testConfig(), st)
	seed.consume(t, started(1))
	require.NoError(t, seed.Shutdown(t.Context()))
	require.NoError(t, st.client.Set(t.Context(), spanKey(1), []byte("garbage")))

	c := newTestConnector(t, testConfig(), st)
	require.Equal(t, []string{spanKey(1)}, c.skipped)
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	assert.Empty(t, c.skipped)

	c.at(t, t0, 5*time.Second)
	assert.Equal(t, 1, c.sink.SpanCount())
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(0)}, metricdatatest.IgnoreTimestamp())
}

func TestTickNeverDeletesLiveSkippedKey(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	c.skipped = []string{spanKey(1)}

	c.at(t, t0, 5*time.Second)
	assert.Equal(t, 1, c.sink.SpanCount())
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	assert.Empty(t, c.skipped)
}

func TestShutdownCancelsBlockedEmit(t *testing.T) {
	cfg := testConfig()
	cfg.EndedGracePeriod = 0
	c := startTestConnector(t, cfg, newTestStorage(), time.Millisecond)
	c.sink.setBlock(true)
	c.consume(t, started(1), ended(1))
	require.Eventually(t, func() bool { return c.sink.callCount() > 0 }, 10*time.Second, time.Millisecond)

	done := make(chan error, 1)
	go func() { done <- c.Shutdown(t.Context()) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("Shutdown blocked on the downstream")
	}
	require.NotNil(t, c.entries[spanKey(1)].Record, "a canceled emission is retried later")
}

func TestConsumeLogsNotBlockedByEmit(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1), started(2))
	release := c.sink.hold()
	t.Cleanup(release)

	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		c.at(t, t0, 5*time.Second)
	}()
	require.Eventually(t, func() bool { return c.sink.callCount() == 1 }, 10*time.Second, time.Millisecond)

	consumed := make(chan error, 1)
	ld := logsOf(t, progress(2), progress(1))
	go func() {
		consumed <- c.ConsumeLogs(t.Context(), ld)
	}()
	select {
	case err := <-consumed:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("ConsumeLogs blocked on the downstream")
	}
	select {
	case <-tickDone:
		t.Fatal("tick returned before the downstream accepted the spans")
	default:
	}

	release()
	<-tickDone
	assert.Equal(t, 1, c.sink.SpanCount())
	require.NotNil(t, c.entries[spanKey(1)].Tombstone, "the in-flight span is tombstoned")
	rec := c.entries[spanKey(2)].Record
	require.NotNil(t, rec, "the other span stays open")
	assert.Equal(t, t0.Add(5*time.Second), rec.LastSeen)
	assert.Empty(t, c.retries)
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())

	c.consume(t, progress(1))
	metadatatest.AssertEqualConnectorCicdeventsEventsDropped(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("reason", "late")),
	}, metricdatatest.IgnoreTimestamp())
}

func TestFailedEmitKeepsEventsMergedInFlight(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream)
	release := c.sink.hold()
	t.Cleanup(release)

	abandonAt := t0.Add(c.cfg.AbandonedTimeout)
	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		c.at(t, abandonAt, 0)
	}()
	require.Eventually(t, func() bool { return c.sink.callCount() == 1 }, 10*time.Second, time.Millisecond)
	c.consume(t, lr{name: lifecycle.EventTaskProgress, span: 1, ts: 150, attrs: map[string]any{"k": "v"}})
	release()
	<-tickDone

	rec := c.entries[spanKey(1)].Record
	require.NotNil(t, rec)
	assert.Equal(t, abandonAt, rec.AbandonedAt, "the abandon time is kept for the retry")
	v, ok := rec.Draft.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0).Attributes().Get("k")
	require.True(t, ok, "the event merged in flight is kept")
	assert.Equal(t, "v", v.Str())
	require.Contains(t, c.retries, spanKey(1))
}

func TestEndedInFlightAfterFailedAbandonedEmit(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream)
	release := c.sink.hold()
	t.Cleanup(release)

	tickDone := make(chan struct{})
	go func() {
		defer close(tickDone)
		c.at(t, t0, c.cfg.AbandonedTimeout)
	}()
	require.Eventually(t, func() bool { return c.sink.callCount() == 1 }, 10*time.Second, time.Millisecond)
	c.consume(t, ended(1))
	release()
	<-tickDone

	rec := c.entries[spanKey(1)].Record
	require.NotNil(t, rec)
	assert.True(t, rec.HasEnded())
	assert.True(t, rec.AbandonedAt.IsZero(), "a span that ended in flight is not abandoned")
}

func TestEmitCountsNameFallbacks(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, progress(1), ended(2), started(3), ended(3))
	c.sink.failNext(errDownstream)
	c.at(t, t0, 30*time.Minute)
	assertNoMetric(t, c, "name_fallbacks")

	c.at(t, t0, 31*time.Minute)
	names := map[pcommon.SpanID]string{}
	for _, sp := range c.spans() {
		names[sp.SpanID()] = sp.Name()
	}
	assert.Equal(t, map[pcommon.SpanID]string{{1}: "cicd.pipeline.task", {2}: "cicd.pipeline.task", {3}: "task"}, names)
	metadatatest.AssertEqualConnectorCicdeventsNameFallbacks(t, c.tt, []metricdata.DataPoint[int64]{dp(2)}, metricdatatest.IgnoreTimestamp())
}
