// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/ptracetest"
)

// traces returns the traces input of c, with the same output as the logs input.
func (c *testConn) traces() *tracesInput {
	return &tracesInput{cicdConnector: c.cicdConnector, next: c.sink}
}

func (c *testConn) consumeSpans(t *testing.T, spans ...ptrace.Span) {
	t.Helper()
	require.NoError(t, c.traces().ConsumeTraces(t.Context(), tracesOf(spans...)))
}

// exportedTask returns the task run span that the producer exports for the
// lifecycle events of the given span, with a link and a span event.
func exportedTask(span byte) ptrace.Span {
	sp := ptrace.NewSpan()
	sp.SetTraceID(testTraceID)
	sp.SetSpanID(pcommon.SpanID{span})
	sp.SetName("exported task")
	sp.SetKind(ptrace.SpanKindInternal)
	sp.SetStartTimestamp(100)
	sp.SetEndTimestamp(200)
	sp.Attributes().PutStr("cicd.pipeline.task.name", "task")
	sp.Attributes().PutStr("cicd.pipeline.task.run.id", "7")
	sp.Attributes().PutStr("cicd.pipeline.task.run.result", "success")
	sp.Attributes().PutStr("cicd.pipeline.task.run.url.full", "https://ci.example.com/runs/7")
	sp.Links().AppendEmpty().SetSpanID(pcommon.SpanID{99})
	sp.Events().AppendEmpty().SetName("span event")
	return sp
}

// unrelated returns a span that isn't a CI/CD span.
func unrelated(span byte) ptrace.Span {
	sp := ptrace.NewSpan()
	sp.SetTraceID(testTraceID)
	sp.SetSpanID(pcommon.SpanID{span})
	sp.SetName("GET /")
	sp.SetKind(ptrace.SpanKindServer)
	return sp
}

func tracesOf(spans ...ptrace.Span) ptrace.Traces {
	td := ptrace.NewTraces()
	rs := td.ResourceSpans().AppendEmpty()
	rs.Resource().Attributes().PutStr("service.name", "ci")
	ss := rs.ScopeSpans().AppendEmpty()
	for _, sp := range spans {
		sp.CopyTo(ss.Spans().AppendEmpty())
	}
	return td
}

func cloneTraces(td ptrace.Traces) ptrace.Traces {
	out := ptrace.NewTraces()
	td.CopyTo(out)
	return out
}

func assertOpenSpans(t *testing.T, c *testConn, want int64) {
	t.Helper()
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(want)}, metricdatatest.IgnoreTimestamp())
}

func assertSpansEmitted(t *testing.T, c *testConn, want map[string]int64) {
	t.Helper()
	var dps []metricdata.DataPoint[int64]
	for outcome, n := range want {
		dps = append(dps, dp(n, attribute.String("outcome", outcome)))
	}
	metadatatest.AssertEqualConnectorCicdeventsSpansEmitted(t, c.tt, dps, metricdatatest.IgnoreTimestamp())
}

func assertDropped(t *testing.T, c *testConn, lateSpans, lateEvents int64) {
	t.Helper()
	late := attribute.String("reason", "late")
	if lateSpans == 0 {
		assertNoMetric(t, c, "spans_dropped")
	} else {
		metadatatest.AssertEqualConnectorCicdeventsSpansDropped(t, c.tt, []metricdata.DataPoint[int64]{dp(lateSpans, late)}, metricdatatest.IgnoreTimestamp())
	}
	if lateEvents == 0 {
		assertNoMetric(t, c, "events_dropped")
	} else {
		metadatatest.AssertEqualConnectorCicdeventsEventsDropped(t, c.tt, []metricdata.DataPoint[int64]{dp(lateEvents, late)}, metricdatatest.IgnoreTimestamp())
	}
}

func TestExportedSpanEndsStartedSpan(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.clock.Set(t0.Add(time.Minute))
	c.consumeSpans(t, exportedTask(1))

	c.at(t, t0, 31*time.Minute)
	c.at(t, t0, 50*time.Minute)
	spans := c.spans()
	require.Len(t, spans, 1, "nothing is emitted as abandoned later")
	assert.Equal(t, "exported task", spans[0].Name())
	assert.Equal(t, 1, spans[0].Links().Len())
	assert.Equal(t, 1, spans[0].Events().Len())

	ts := c.entries[spanKey(1)].Tombstone
	require.NotNil(t, ts)
	assert.True(t, ts.Forwarded)
	assert.Equal(t, t0.Add(time.Minute), ts.EmittedAt)
	assert.Equal(t, t0.Add(time.Minute+time.Hour), ts.Deadline)
	assertOpenSpans(t, c, 0)
	assertSpansEmitted(t, c, map[string]int64{"exported": 1})
	assertDropped(t, c, 0, 0)
}

// TestExportedSpanMatchedByID checks that a span with a record is matched by
// its IDs alone, also when it lacks attributes that its definition requires.
func TestExportedSpanMatchedByID(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	c.consume(t, started(1))
	c.consumeSpans(t, unrelated(1))
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	assertOpenSpans(t, c, 0)
}

func TestExportedSpanBeforeItsEvents(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consumeSpans(t, exportedTask(1))
	require.Len(t, c.spans(), 1)

	c.consume(t, started(1), progress(1), ended(1))
	c.at(t, t0, 5*time.Second)
	c.at(t, t0, 30*time.Minute)
	assert.Len(t, c.spans(), 1)
	require.NotNil(t, c.entries[spanKey(1)].Tombstone)
	assertDropped(t, c, 0, 3)
	assertOpenSpans(t, c, 0)
}

func TestExportedSpanWithinGracePeriod(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	c.clock.Set(t0.Add(4 * time.Second))
	c.consumeSpans(t, exportedTask(1))
	c.at(t, t0, 5*time.Second)
	c.at(t, t0, 30*time.Minute)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, "exported task", spans[0].Name())
	assertOpenSpans(t, c, 0)
}

func TestExportedSpanAfterEmission(t *testing.T) {
	for name, tt := range map[string]struct {
		events []lr
		after  time.Duration
	}{
		"rebuilt":   {events: []lr{started(1), ended(1)}, after: 5 * time.Second},
		"abandoned": {events: []lr{started(1)}, after: 30 * time.Minute},
	} {
		t.Run(name, func(t *testing.T) {
			c := newTestConnector(t, testConfig(), newTestStorage())
			t0 := c.clock.Now()
			c.consume(t, tt.events...)
			c.at(t, t0, tt.after)
			require.Len(t, c.spans(), 1)

			// The late span is dropped, also from a read-only batch, and the
			// rest of the batch is forwarded.
			td := tracesOf(unrelated(50), exportedTask(1), exportedTask(2))
			onlyLate := td.ResourceSpans().AppendEmpty()
			onlyLate.Resource().Attributes().PutStr("service.name", "only late")
			exportedTask(1).CopyTo(onlyLate.ScopeSpans().AppendEmpty().Spans().AppendEmpty())
			before := cloneTraces(td)
			td.MarkReadOnly()
			lateAt := t0.Add(tt.after + 10*time.Minute)
			c.clock.Set(lateAt)
			require.NoError(t, c.traces().ConsumeTraces(t.Context(), td))
			require.NoError(t, ptracetest.CompareTraces(before, td), "the input isn't modified")

			require.Len(t, c.sink.AllTraces(), 2)
			require.NoError(t, ptracetest.CompareTraces(tracesOf(unrelated(50), exportedTask(2)), c.sink.AllTraces()[1]))
			ts := c.entries[spanKey(1)].Tombstone
			require.NotNil(t, ts)
			assert.False(t, ts.Forwarded, "still emitted by the connector")
			assert.Equal(t, t0.Add(tt.after), ts.EmittedAt)
			assert.Equal(t, lateAt.Add(time.Hour), ts.Deadline)
			assertDropped(t, c, 2, 0)

			// A batch of only late spans isn't forwarded.
			calls := c.sink.callCount()
			c.consumeSpans(t, exportedTask(1))
			assert.Equal(t, calls, c.sink.callCount())
			assertDropped(t, c, 3, 0)
		})
	}
}

func TestExportedSpanReceivedTwice(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.consumeSpans(t, exportedTask(1))
	c.consume(t, progress(1)) // a late event keeps the tombstone's origin
	c.clock.Set(t0.Add(time.Minute))
	c.consumeSpans(t, exportedTask(1))
	assert.Len(t, c.spans(), 2)
	assert.Equal(t, t0.Add(time.Minute+time.Hour), c.entries[spanKey(1)].Tombstone.Deadline)

	restarted := newTestConnector(t, testConfig(), st)
	restarted.consumeSpans(t, exportedTask(1))
	assert.Len(t, restarted.spans(), 1, "also after a restart")
	assertOpenSpans(t, c, 0)
	assertDropped(t, c, 0, 1)
}

func TestExportedSpanTwiceInOneBatch(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	c.consume(t, started(1), started(2))
	c.consumeSpans(t, exportedTask(1), exportedTask(1))
	assert.Len(t, c.spans(), 2)
	assertOpenSpans(t, c, 1)
	assertSpansEmitted(t, c, map[string]int64{"exported": 2})
}

// TestExportedSpanAfterStoredTombstone uses a tombstone as stored before the
// connector could receive exported spans.
func TestExportedSpanAfterStoredTombstone(t *testing.T) {
	st := newTestStorage()
	require.NoError(t, st.client.Set(t.Context(), "index", []byte(`["`+spanKey(1)+`"]`)))
	stored := `{"v":1,"kind":"tombstone","emitted_at":"1970-01-12T13:46:40Z","deadline":"1970-01-12T14:46:40Z"}`
	require.NoError(t, st.client.Set(t.Context(), spanKey(1), []byte(stored)))
	c := newTestConnector(t, testConfig(), st)
	assertNoMetric(t, c, "storage_errors")
	c.consumeSpans(t, exportedTask(1))
	assert.Equal(t, 0, c.sink.callCount())
	assertDropped(t, c, 1, 0)
}

func TestUnrelatedSpansPassUnchanged(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	noIDs := exportedTask(1)
	noIDs.SetTraceID(pcommon.NewTraceIDEmpty())
	noSpanID := exportedTask(2)
	noSpanID.SetSpanID(pcommon.NewSpanIDEmpty())
	td := tracesOf(unrelated(3), unrelated(4), noIDs, noSpanID)
	td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty() // empty, but kept
	want := cloneTraces(td)
	require.NoError(t, c.traces().ConsumeTraces(t.Context(), td))

	require.Len(t, c.sink.AllTraces(), 1)
	got := c.sink.AllTraces()[0]
	wantBytes, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(want)
	require.NoError(t, err)
	gotBytes, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(got)
	require.NoError(t, err)
	assert.Equal(t, wantBytes, gotBytes)
	assert.Empty(t, c.entries)
	assert.Equal(t, 0, st.client.batchCount())
	assertNoMetric(t, c, "spans_emitted")
}

func TestExportedSpanDownstreamError(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1), started(2), ended(2))
	c.at(t, t0, 5*time.Second)
	require.Len(t, c.spans(), 1)
	before, batches := encodedEntries(t, c.entries), st.client.batchCount()

	batch := func() ptrace.Traces { return tracesOf(exportedTask(1), exportedTask(2), exportedTask(3)) }
	c.sink.failNext(errDownstream)
	require.ErrorIs(t, c.traces().ConsumeTraces(t.Context(), batch()), errDownstream)
	assert.Equal(t, before, encodedEntries(t, c.entries))
	assert.Equal(t, batches, st.client.batchCount())
	assertOpenSpans(t, c, 1)
	assertDropped(t, c, 0, 0)

	// The upstream's retry is forwarded, without the late span.
	require.NoError(t, c.traces().ConsumeTraces(t.Context(), batch()))
	assert.Len(t, c.spans(), 3)
	assertOpenSpans(t, c, 0)
	assertDropped(t, c, 1, 0)
	assertSpansEmitted(t, c, map[string]int64{"ended": 1, "exported": 2})
}

// TestExportedSpanDownstreamErrorThenAbandoned checks that a failed forward
// doesn't keep the emitter from sending the span.
func TestExportedSpanDownstreamErrorThenAbandoned(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream)
	require.Error(t, c.traces().ConsumeTraces(t.Context(), tracesOf(exportedTask(1))))
	c.at(t, t0, 30*time.Minute)
	assertSpansEmitted(t, c, map[string]int64{"abandoned": 1})
}

// TestExportedSpanStorageError checks that a failed tombstone write after the
// span was forwarded isn't returned, so the upstream doesn't resend the batch,
// and that the emitter goroutine writes the tombstone later.
func TestExportedSpanStorageError(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1))
	st.client.setBatchErr(errBatch)
	c.consumeSpans(t, exportedTask(1), exportedTask(2))
	metadatatest.AssertEqualConnectorCicdeventsStorageErrors(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	assertOpenSpans(t, c, 0)

	c.at(t, t0, time.Second)
	st.client.setBatchErr(nil)
	c.consume(t, progress(1)) // late, although the tombstone isn't stored yet
	assertDropped(t, c, 0, 1)
	c.at(t, t0, 2*time.Second)
	batches := st.client.batchCount()
	c.at(t, t0, 3*time.Second)
	assert.Equal(t, batches, st.client.batchCount(), "written once")
	assertOpenSpans(t, c, 0)

	restarted := newTestConnector(t, testConfig(), st)
	assert.Equal(t, encodedEntries(t, c.entries), encodedEntries(t, restarted.entries))
	restarted.at(t, t0, 40*time.Minute)
	assert.Empty(t, restarted.spans())
	assert.Len(t, c.spans(), 2)
}

func TestShutdownWritesUnsavedTombstones(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1))
	st.client.setBatchErr(errBatch)
	c.consumeSpans(t, exportedTask(1))
	st.client.setBatchErr(nil)
	require.NoError(t, c.Shutdown(t.Context()))

	restarted := newTestConnector(t, testConfig(), st)
	restarted.at(t, t0, 40*time.Minute)
	assert.Empty(t, restarted.spans())
}

// TestCrashBeforeForwardedTombstone documents at-least-once delivery: when
// the collector stops before the tombstone of a forwarded span could be
// written, the span is also emitted as abandoned.
func TestCrashBeforeForwardedTombstone(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1))
	st.client.setBatchErr(errBatch)
	c.consumeSpans(t, exportedTask(1))

	st.client.setBatchErr(nil)
	restarted := newTestConnector(t, testConfig(), st)
	restarted.at(t, t0, 40*time.Minute)
	assertSpansEmitted(t, restarted, map[string]int64{"abandoned": 1})
}

func TestExportedSpanAfterRestart(t *testing.T) {
	st := newTestStorage()
	first := newTestConnector(t, testConfig(), st)
	t0 := first.clock.Now()
	first.consume(t, started(1))
	require.NoError(t, first.Shutdown(t.Context()))

	second := newTestConnector(t, testConfig(), st)
	second.consumeSpans(t, exportedTask(1))
	second.at(t, t0, 40*time.Minute)
	spans := second.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, "exported task", spans[0].Name())
	assertOpenSpans(t, second, 0)
}

func TestExportedSpanReplacesFailedEmission(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	c.consume(t, started(1))
	c.sink.failNext(errDownstream)
	c.at(t, t0, 30*time.Minute)
	require.Contains(t, c.retries, spanKey(1))

	c.consumeSpans(t, exportedTask(1))
	assert.Empty(t, c.retries)
	c.at(t, t0, 40*time.Minute)
	assertSpansEmitted(t, c, map[string]int64{"exported": 1})
}

// forwardInBackground starts forwarding td and waits until it reached the
// held sink.
func (c *testConn) forwardInBackground(t *testing.T, td ptrace.Traces) <-chan error {
	t.Helper()
	calls := c.sink.callCount()
	done := make(chan error, 1)
	go func() { done <- c.traces().ConsumeTraces(t.Context(), td) }()
	require.Eventually(t, func() bool { return c.sink.callCount() == calls+1 }, 10*time.Second, time.Millisecond)
	return done
}

func TestEmitterSkipsSpanBeingForwarded(t *testing.T) {
	for name, fail := range map[string]bool{"accepted": false, "failed": true} {
		t.Run(name, func(t *testing.T) {
			c := newTestConnector(t, testConfig(), newTestStorage())
			t0 := c.clock.Now()
			c.consume(t, started(1))
			if fail {
				c.sink.failNext(errDownstream)
			}
			release := c.sink.hold()
			t.Cleanup(release)
			done := c.forwardInBackground(t, tracesOf(exportedTask(1)))

			c.at(t, t0, 30*time.Minute)
			assert.Equal(t, 1, c.sink.callCount(), "the emitter doesn't send the span too")
			c.consume(t, started(2)) // mu isn't held

			release()
			err := <-done
			c.at(t, t0, 30*time.Minute+time.Second)
			if fail {
				require.ErrorIs(t, err, errDownstream)
				assertSpansEmitted(t, c, map[string]int64{"abandoned": 1})
				return
			}
			require.NoError(t, err)
			assertSpansEmitted(t, c, map[string]int64{"exported": 1})
			assertOpenSpans(t, c, 1)
		})
	}
}

// TestEventsWhileSpanIsForwarded checks that a record created for a span
// while it is being forwarded doesn't start a second span.
func TestEventsWhileSpanIsForwarded(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	t0 := c.clock.Now()
	release := c.sink.hold()
	t.Cleanup(release)
	done := c.forwardInBackground(t, tracesOf(exportedTask(1)))
	c.consume(t, started(1), ended(1))
	c.at(t, t0, 5*time.Second)
	assert.Equal(t, 1, c.sink.callCount())
	release()
	require.NoError(t, <-done)
	c.at(t, t0, 30*time.Minute)
	assert.Len(t, c.spans(), 1)
	assertOpenSpans(t, c, 0)
}

// TestExportedSpanWaitsForEmission checks that a span the emitter is sending
// is dropped as late if that succeeds, and forwarded otherwise.
func TestExportedSpanWaitsForEmission(t *testing.T) {
	for name, fail := range map[string]bool{"emitted": false, "emission failed": true} {
		t.Run(name, func(t *testing.T) {
			c := newTestConnector(t, testConfig(), newTestStorage())
			t0 := c.clock.Now()
			c.consume(t, started(1))
			if fail {
				c.sink.failNext(errDownstream)
			}
			release := c.sink.hold()
			t.Cleanup(release)
			tickDone := make(chan struct{})
			go func() {
				defer close(tickDone)
				c.at(t, t0, 30*time.Minute)
			}()
			require.Eventually(t, func() bool { return c.sink.callCount() == 1 }, 10*time.Second, time.Millisecond)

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
			require.Len(t, c.spans(), 1)
			if fail {
				assertSpansEmitted(t, c, map[string]int64{"exported": 1})
				return
			}
			assertSpansEmitted(t, c, map[string]int64{"abandoned": 1})
			assertDropped(t, c, 1, 0)
		})
	}
}

func TestShutdownWhileForwarding(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	c.consume(t, started(1))
	release := c.sink.hold()
	t.Cleanup(release)
	done := c.forwardInBackground(t, tracesOf(exportedTask(1)))
	require.NoError(t, c.Shutdown(t.Context()))
	release()
	require.NoError(t, <-done, "the span was forwarded")
}

func TestExportedPipelineRunEndsRun(t *testing.T) {
	c := newTestConnector(t, testConfig(), newTestStorage())
	run := unrelated(1)
	run.Attributes().PutStr("cicd.pipeline.result", "success")
	c.consumeSpans(t, run)
	c.consume(t, lr{name: lifecycle.EventPipelineRunStarted, span: 1, ts: 100})
	assertDropped(t, c, 0, 1)
}

func TestCapabilities(t *testing.T) {
	assert.False(t, newTestConnector(t, testConfig(), newTestStorage()).traces().Capabilities().MutatesData)
}

// TestExportedSpanAfterUnsavedEmission documents at-least-once delivery: when
// the tombstone of an emitted span can't be written, the span still counts as
// open, so its exported span is forwarded too.
func TestExportedSpanAfterUnsavedEmission(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	t0 := c.clock.Now()
	c.consume(t, started(1), ended(1))
	st.client.setBatchErr(errBatch)
	c.at(t, t0, 5*time.Second)
	st.client.setBatchErr(nil)
	c.consumeSpans(t, exportedTask(1))
	c.at(t, t0, time.Minute)
	assertSpansEmitted(t, c, map[string]int64{"ended": 1, "exported": 1})
	assertDropped(t, c, 0, 0)
}
