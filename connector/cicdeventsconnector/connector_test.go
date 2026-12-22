// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"context"
	"errors"
	"math"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componenttest"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/store"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
)

var (
	testTraceID   = pcommon.TraceID{1, 2, 3}
	testStorageID = storagetest.NewStorageID("cicd")
	errBatch      = errors.New("batch failed")
)

// clock is a manual collector clock.
type clock struct {
	mu sync.Mutex
	t  time.Time
}

func (c *clock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.t
}

func (c *clock) Set(t time.Time) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.t = t
}

// testClient wraps an in-memory client shared across connector instances: it
// counts Batch calls, can make them fail, and ignores Close so that a
// restarted connector sees the same data.
type testClient struct {
	storage.Client
	mu        sync.Mutex
	batchErr  error
	batches   int
	closeHits int
}

func (c *testClient) Batch(ctx context.Context, ops ...*storage.Operation) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.batchErr != nil {
		return c.batchErr
	}
	c.batches++
	return c.Client.Batch(ctx, ops...)
}

func (c *testClient) Close(context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.closeHits++
	return nil
}

func (c *testClient) setBatchErr(err error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.batchErr = err
}

func (c *testClient) batchCount() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.batches
}

// testStorage is a storage extension whose clients all share one testClient.
// storagetest's in-memory extension returns a new, empty client on every
// GetClient call, so it can't model a restart.
type testStorage struct {
	component.StartFunc
	component.ShutdownFunc
	client *testClient
}

var _ storage.Extension = (*testStorage)(nil)

func newTestStorage() *testStorage {
	return &testStorage{client: &testClient{
		Client: storagetest.NewInMemoryClient(component.KindConnector, component.MustNewID("cicdevents"), ""),
	}}
}

func (s *testStorage) GetClient(context.Context, component.Kind, component.ID, string) (storage.Client, error) {
	return s.client, nil
}

// testSink is a traces sink that returns the queued errors, one per call,
// before accepting data.
type testSink struct {
	consumertest.TracesSink
	mu    sync.Mutex
	errs  []error
	calls int
	// block makes every call wait until its context is done.
	block bool
	// gate, if not nil, makes every call wait until it is closed or the
	// context is done.
	gate chan struct{}
}

func (s *testSink) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	s.mu.Lock()
	s.calls++
	if s.block {
		s.mu.Unlock()
		<-ctx.Done()
		return ctx.Err()
	}
	if gate := s.gate; gate != nil {
		s.mu.Unlock()
		select {
		case <-gate:
		case <-ctx.Done():
			return ctx.Err()
		}
		s.mu.Lock()
	}
	var err error
	if len(s.errs) > 0 {
		err, s.errs = s.errs[0], s.errs[1:]
	}
	s.mu.Unlock()
	if err != nil {
		return err
	}
	return s.TracesSink.ConsumeTraces(ctx, td)
}

func (s *testSink) failNext(errs ...error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.errs = append(s.errs, errs...)
}

func (s *testSink) setBlock(b bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.block = b
}

// hold makes the next calls wait until the returned function is called.
func (s *testSink) hold() (release func()) {
	s.mu.Lock()
	defer s.mu.Unlock()
	gate := make(chan struct{})
	s.gate = gate
	return sync.OnceFunc(func() {
		s.mu.Lock()
		s.gate = nil
		s.mu.Unlock()
		close(gate)
	})
}

func (s *testSink) callCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// testStartTime is the default start time of the manual clock.
var testStartTime = time.Unix(1_000_000, 0).UTC()

type testConn struct {
	*cicdConnector
	sink  *testSink
	clock *clock
	tt    *componenttest.Telemetry
	logs  *observer.ObservedLogs
}

// testConfig returns the default config with the storage and the grace period
// that the tests' timings are based on.
func testConfig() *Config {
	cfg := createDefaultConfig().(*Config)
	cfg.Storage = testStorageID
	cfg.EndedGracePeriod = 5 * time.Second
	return cfg
}

// newTestConnector starts a connector on st with a manual clock set to a
// fixed time. Its ticker never fires, so tests call tick directly.
func newTestConnector(t *testing.T, cfg *Config, st *testStorage) *testConn {
	t.Helper()
	return newTestConnectorAt(t, cfg, st, testStartTime)
}

// newTestConnectorAt is newTestConnector with the manual clock set to start,
// e.g. to restart a connector after a downtime.
func newTestConnectorAt(t *testing.T, cfg *Config, st *testStorage, start time.Time) *testConn {
	t.Helper()
	return startTestConnectorAt(t, cfg, st, time.Duration(math.MaxInt64), start)
}

// startTestConnector is newTestConnector with the given tick interval.
func startTestConnector(t *testing.T, cfg *Config, st *testStorage, interval time.Duration) *testConn {
	t.Helper()
	return startTestConnectorAt(t, cfg, st, interval, testStartTime)
}

func startTestConnectorAt(t *testing.T, cfg *Config, st *testStorage, interval time.Duration, start time.Time) *testConn {
	t.Helper()
	tt := componenttest.NewTelemetry()
	t.Cleanup(func() { require.NoError(t, tt.Shutdown(context.WithoutCancel(t.Context()))) })
	set := metadatatest.NewSettings(tt)
	core, logs := observer.New(zapcore.DebugLevel)
	set.Logger = zap.New(core)
	sink := new(testSink)
	c, err := newConnector(set, cfg, sink)
	require.NoError(t, err)
	c.interval = interval
	clk := &clock{t: start}
	c.now = clk.Now
	host := storagetest.NewStorageHost().WithExtension(cfg.Storage, st)
	require.NoError(t, c.Start(t.Context(), host))
	t.Cleanup(func() { require.NoError(t, c.Shutdown(context.WithoutCancel(t.Context()))) })
	return &testConn{cicdConnector: c, sink: sink, clock: clk, tt: tt, logs: logs}
}

// lr describes one log record of a test batch.
type lr struct {
	name  string
	span  byte // 0 leaves the trace context empty
	ts    pcommon.Timestamp
	attrs map[string]any
}

func logsOf(t *testing.T, records ...lr) plog.Logs {
	t.Helper()
	ld := plog.NewLogs()
	rl := ld.ResourceLogs().AppendEmpty()
	rl.Resource().Attributes().PutStr("service.name", "ci")
	lrs := rl.ScopeLogs().AppendEmpty().LogRecords()
	for _, r := range records {
		rec := lrs.AppendEmpty()
		rec.SetEventName(r.name)
		if r.span != 0 {
			rec.SetTraceID(testTraceID)
			rec.SetSpanID(pcommon.SpanID{r.span})
		}
		rec.SetTimestamp(r.ts)
		require.NoError(t, rec.Attributes().FromRaw(r.attrs))
	}
	return ld
}

func spanKey(span byte) string {
	return store.SpanKey(testTraceID, pcommon.SpanID{span})
}

// encodedEntries encodes entries so that they can be compared deeply.
func encodedEntries(t *testing.T, entries map[string]store.Entry) map[string][]byte {
	t.Helper()
	out := make(map[string][]byte, len(entries))
	for k, e := range entries {
		var b []byte
		var err error
		if e.Record != nil {
			b, err = state.EncodeRecord(e.Record)
		} else {
			b, err = state.EncodeTombstone(*e.Tombstone)
		}
		require.NoError(t, err)
		out[k] = b
	}
	return out
}

func dp(v int64, kvs ...attribute.KeyValue) metricdata.DataPoint[int64] {
	return metricdata.DataPoint[int64]{Value: v, Attributes: attribute.NewSet(kvs...)}
}

func TestConsumeLogsMergesAndPersists(t *testing.T) {
	st := newTestStorage()
	c1 := newTestConnector(t, testConfig(), st)
	require.NoError(t, c1.ConsumeLogs(t.Context(), logsOf(t, lr{
		name: lifecycle.EventPipelineRunStarted, span: 1, ts: 100,
		attrs: map[string]any{lifecycle.AttrSpanName: "build", "cicd.pipeline.name": "build"},
	})))
	c1.clock.Set(c1.clock.Now().Add(time.Minute))
	require.NoError(t, c1.ConsumeLogs(t.Context(), logsOf(t, lr{
		name: lifecycle.EventPipelineRunProgress, span: 1, ts: 200,
		attrs: map[string]any{"cicd.pipeline.run.url.full": "https://ci/1"},
	})))
	require.NoError(t, c1.Shutdown(t.Context()))

	rec := c1.entries[spanKey(1)].Record
	require.NotNil(t, rec)
	assert.Equal(t, c1.clock.Now(), rec.LastSeen)
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c1.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsEventsReceived(t, c1.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("event_name", lifecycle.EventPipelineRunStarted)),
		dp(1, attribute.String("event_name", lifecycle.EventPipelineRunProgress)),
	}, metricdatatest.IgnoreTimestamp())

	c2 := newTestConnector(t, testConfig(), st)
	assert.Equal(t, encodedEntries(t, c1.entries), encodedEntries(t, c2.entries))
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c2.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
}

func TestConsumeLogsBatchFailureIsAtomic(t *testing.T) {
	first := logsOf(t, lr{name: lifecycle.EventTaskStarted, span: 1, ts: 100, attrs: map[string]any{lifecycle.AttrSpanName: "a"}})
	second := logsOf(t,
		lr{name: lifecycle.EventTaskProgress, span: 1, ts: 200, attrs: map[string]any{"k": "v"}},
		lr{name: lifecycle.EventTaskStarted, span: 2, ts: 150, attrs: map[string]any{lifecycle.AttrSpanName: "b"}},
	)

	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	require.NoError(t, c.ConsumeLogs(t.Context(), first))
	before := encodedEntries(t, c.entries)

	st.client.setBatchErr(errBatch)
	require.ErrorIs(t, c.ConsumeLogs(t.Context(), second), errBatch)
	assert.Equal(t, before, encodedEntries(t, c.entries))
	metadatatest.AssertEqualConnectorCicdeventsStorageErrors(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	// Effects of the failed call are not recorded.
	metadatatest.AssertEqualConnectorCicdeventsEventsReceived(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("event_name", lifecycle.EventTaskStarted)),
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())

	st.client.setBatchErr(nil)
	require.NoError(t, c.ConsumeLogs(t.Context(), second))
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(2)}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsEventsReceived(t, c.tt, []metricdata.DataPoint[int64]{
		dp(2, attribute.String("event_name", lifecycle.EventTaskStarted)),
		dp(1, attribute.String("event_name", lifecycle.EventTaskProgress)),
	}, metricdatatest.IgnoreTimestamp())

	clean := newTestConnector(t, testConfig(), newTestStorage())
	require.NoError(t, clean.ConsumeLogs(t.Context(), first))
	require.NoError(t, clean.ConsumeLogs(t.Context(), second))
	assert.Equal(t, encodedEntries(t, clean.entries), encodedEntries(t, c.entries))

	restarted := newTestConnector(t, testConfig(), st)
	assert.Equal(t, encodedEntries(t, clean.entries), encodedEntries(t, restarted.entries))
}

func TestConsumeLogsSameSpanInOneBatch(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	require.NoError(t, c.ConsumeLogs(t.Context(), logsOf(t,
		lr{name: lifecycle.EventTaskStarted, span: 1, ts: 100, attrs: map[string]any{lifecycle.AttrSpanName: "a"}},
		lr{name: lifecycle.EventTaskProgress, span: 1, ts: 150, attrs: map[string]any{"k": "v"}},
		lr{name: lifecycle.EventTaskEnded, span: 1, ts: 200, attrs: map[string]any{lifecycle.AttrStatusCode: "OK"}},
		lr{name: lifecycle.EventTaskStarted, span: 2, ts: 120, attrs: map[string]any{lifecycle.AttrSpanName: "b"}},
	)))

	require.Len(t, c.entries, 2)
	a, b := c.entries[spanKey(1)].Record, c.entries[spanKey(2)].Record
	require.NotNil(t, a)
	require.NotNil(t, b)
	assert.True(t, a.HasEnded())
	assert.False(t, b.HasEnded())
	sp := a.Draft.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
	assert.Equal(t, "a", sp.Name())
	v, ok := sp.Attributes().Get("k")
	require.True(t, ok)
	assert.Equal(t, "v", v.Str())
	assert.Equal(t, 1, st.client.batchCount())
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(2)}, metricdatatest.IgnoreTimestamp())
}

func TestConsumeLogsDropsUnknownAndNoContext(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	require.NoError(t, c.ConsumeLogs(t.Context(), logsOf(t,
		lr{name: "something.else", span: 1, ts: 100},
		lr{name: "", span: 1, ts: 100},
		lr{name: lifecycle.EventTaskStarted, ts: 100},
		lr{name: lifecycle.EventTaskStarted, span: 1, ts: 100, attrs: map[string]any{lifecycle.AttrSpanName: int64(3)}},
	)))

	metadatatest.AssertEqualConnectorCicdeventsEventsDropped(t, c.tt, []metricdata.DataPoint[int64]{
		dp(2, attribute.String("reason", "unknown_event")),
		dp(1, attribute.String("reason", "no_trace_context")),
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsEventsReceived(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("event_name", lifecycle.EventTaskStarted)),
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsInvalidFields(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("field", lifecycle.AttrSpanName)),
	}, metricdatatest.IgnoreTimestamp())
	assert.Equal(t, 1, c.logs.FilterLevelExact(zapcore.WarnLevel).FilterField(zap.String("field", lifecycle.AttrSpanName)).Len())
	assert.Len(t, c.entries, 1)
}

func TestConsumeLogsCountsInconsistenciesAndConflicts(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	require.NoError(t, c.ConsumeLogs(t.Context(), logsOf(t,
		lr{name: lifecycle.EventTaskStarted, span: 1, ts: 100, attrs: map[string]any{lifecycle.AttrSpanParentID: "0102030405060708"}},
		lr{name: lifecycle.EventTaskProgress, span: 1, ts: 150, attrs: map[string]any{lifecycle.AttrSpanParentID: "0807060504030201"}},
		lr{name: lifecycle.EventTaskEnded, span: 1, ts: 200},
	)))
	require.NoError(t, c.ConsumeLogs(t.Context(), logsOf(t,
		lr{name: lifecycle.EventTaskEnded, span: 1, ts: 300},
	)))

	metadatatest.AssertEqualConnectorCicdeventsInconsistencies(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("field", state.FieldParent)),
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsEventsDropped(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("reason", "conflicting_ended")),
	}, metricdatatest.IgnoreTimestamp())
	warns := c.logs.FilterLevelExact(zapcore.WarnLevel)
	assert.Equal(t, 1, warns.FilterField(zap.String("field", state.FieldParent)).Len())
	assert.Equal(t, 2, warns.Len())
}

func TestConsumeLogsTombstoneSlides(t *testing.T) {
	st := newTestStorage()
	cfg := testConfig()
	c := newTestConnector(t, cfg, st)
	deadline := c.clock.Now().Add(time.Hour)
	key := spanKey(1)
	ts := &state.Tombstone{EmittedAt: c.clock.Now(), Deadline: deadline}
	require.NoError(t, c.store.Commit(t.Context(), map[string]store.Entry{key: {Tombstone: ts}}, nil))
	c.entries[key] = store.Entry{Tombstone: ts}

	now := deadline.Add(-time.Second)
	c.clock.Set(now)
	require.NoError(t, c.ConsumeLogs(t.Context(), logsOf(t, lr{name: lifecycle.EventTaskProgress, span: 1, ts: 100})))

	got := c.entries[key]
	require.NotNil(t, got.Tombstone)
	assert.Nil(t, got.Record)
	assert.Equal(t, now.Add(cfg.EmittedRetention), got.Tombstone.Deadline)
	assert.Equal(t, deadline, ts.Deadline, "the previous tombstone is not modified")
	metadatatest.AssertEqualConnectorCicdeventsEventsDropped(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("reason", "late")),
	}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsEventsReceived(t, c.tt, []metricdata.DataPoint[int64]{
		dp(1, attribute.String("event_name", lifecycle.EventTaskProgress)),
	}, metricdatatest.IgnoreTimestamp())
	assert.Equal(t, 1, c.logs.FilterLevelExact(zapcore.DebugLevel).Len())

	restarted := newTestConnector(t, cfg, st)
	assert.Equal(t, encodedEntries(t, c.entries), encodedEntries(t, restarted.entries))
}
