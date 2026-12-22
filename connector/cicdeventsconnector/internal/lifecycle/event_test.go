// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package lifecycle

import (
	"maps"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

var (
	testTraceID = pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	testSpanID  = pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
)

func newRecord(name string, mutate func(lr plog.LogRecord)) plog.LogRecord {
	lr := plog.NewLogRecord()
	lr.SetEventName(name)
	lr.SetTraceID(testTraceID)
	lr.SetSpanID(testSpanID)
	lr.SetTimestamp(10)
	if mutate != nil {
		mutate(lr)
	}
	return lr
}

func parse(t *testing.T, lr plog.LogRecord, received pcommon.Timestamp) (Event, bool, []InvalidField, error) {
	t.Helper()
	return Parse(pcommon.NewResource(), "res-url", pcommon.NewInstrumentationScope(), "scope-url", lr, received)
}

func invalidKeys(inv []InvalidField) []string {
	keys := make([]string, 0, len(inv))
	for _, f := range inv {
		keys = append(keys, f.Key)
	}
	return keys
}

func TestParseFullStarted(t *testing.T) {
	lr := newRecord(EventPipelineRunStarted, func(lr plog.LogRecord) {
		lr.SetFlags(plog.LogRecordFlags(0x1ff))
		a := lr.Attributes()
		a.PutStr(AttrSpanName, "build")
		a.PutStr(AttrSpanParentID, "00f067aa0ba902b7")
		a.PutStr(AttrSpanTraceState, "k=v")
		a.PutInt(AttrSpanStartTime, 5)
		a.PutStr(AttrSpanParentOrigin, "remote")
		a.PutStr(AttrStatusCode, "ERROR")
		a.PutStr(AttrStatusDescription, "boom")
		a.PutStr(AttrPipelineRunState, "executing")
		a.PutStr("cicd.pipeline.result", "success")
	})
	res := pcommon.NewResource()
	res.Attributes().PutStr("service.name", "ci")
	scope := pcommon.NewInstrumentationScope()
	scope.SetName("sc")

	ev, ok, invalid, err := Parse(res, "res-url", scope, "scope-url", lr, 99)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Empty(t, invalid)

	assert.Equal(t, testTraceID, ev.TraceID)
	assert.Equal(t, testSpanID, ev.SpanID)
	assert.Equal(t, uint8(0xff), ev.TraceFlags)
	assert.Equal(t, PipelineRun, ev.Type)
	assert.Equal(t, ptrace.SpanKindServer, Kind(ev.Type))
	assert.Equal(t, Started, ev.Phase)
	assert.Equal(t, pcommon.Timestamp(10), ev.Timestamp)
	assert.True(t, ev.HasName)
	assert.Equal(t, "build", ev.Name)
	assert.True(t, ev.HasParent)
	assert.Equal(t, pcommon.SpanID{0x00, 0xf0, 0x67, 0xaa, 0x0b, 0xa9, 0x02, 0xb7}, ev.ParentSpanID)
	assert.Equal(t, OriginRemote, ev.ParentOrigin)
	assert.True(t, ev.HasTraceState)
	assert.Equal(t, "k=v", ev.TraceState)
	assert.True(t, ev.HasStartTime)
	assert.Equal(t, pcommon.Timestamp(5), ev.StartTime)
	assert.Equal(t, 1, ev.Attributes.Len())
	v, found := ev.Attributes.Get("cicd.pipeline.result")
	require.True(t, found)
	assert.Equal(t, "success", v.Str())
	assert.Equal(t, "ci", func() string { v, _ := ev.Resource.Attributes().Get("service.name"); return v.Str() }())
	assert.Equal(t, "res-url", ev.ResourceSchemaURL)
	assert.Equal(t, "sc", ev.Scope.Name())
	assert.Equal(t, "scope-url", ev.ScopeSchemaURL)
	assert.Equal(t, "build", func() string { v, _ := ev.Raw.Attributes().Get(AttrSpanName); return v.Str() }())
}

func TestParseCopiesInput(t *testing.T) {
	lr := newRecord(EventPipelineRunStarted, func(lr plog.LogRecord) { lr.Attributes().PutStr("a", "b") })
	res := pcommon.NewResource()
	res.Attributes().PutStr("r", "1")
	ev, ok, _, err := Parse(res, "", pcommon.NewInstrumentationScope(), "", lr, 0)
	require.NoError(t, err)
	require.True(t, ok)
	lr.Attributes().PutStr("a", "changed")
	res.Attributes().PutStr("r", "changed")
	v, _ := ev.Attributes.Get("a")
	assert.Equal(t, "b", v.Str())
	v, _ = ev.Resource.Attributes().Get("r")
	assert.Equal(t, "1", v.Str())
}

func TestParseHeartbeat(t *testing.T) {
	ev, ok, invalid, err := parse(t, newRecord(EventTaskProgress, nil), 0)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Empty(t, invalid)
	assert.Equal(t, TaskRun, ev.Type)
	assert.Equal(t, Progress, ev.Phase)
	assert.Equal(t, ptrace.SpanKindInternal, Kind(ev.Type))
	assert.False(t, ev.HasName)
	assert.False(t, ev.HasParent)
	assert.False(t, ev.HasTraceState)
	assert.False(t, ev.HasStartTime)
	assert.Equal(t, OriginUnknown, ev.ParentOrigin)
	assert.Equal(t, 0, ev.Attributes.Len())
}

func TestParseAllEventNames(t *testing.T) {
	for name, want := range map[string]struct {
		typ   SpanType
		phase Phase
	}{
		EventPipelineRunStarted:  {PipelineRun, Started},
		EventPipelineRunProgress: {PipelineRun, Progress},
		EventPipelineRunEnded:    {PipelineRun, Ended},
		EventTaskStarted:         {TaskRun, Started},
		EventTaskProgress:        {TaskRun, Progress},
		EventTaskEnded:           {TaskRun, Ended},
	} {
		ev, ok, _, err := parse(t, newRecord(name, nil), 0)
		require.NoError(t, err, name)
		require.True(t, ok, name)
		assert.Equal(t, want.typ, ev.Type, name)
		assert.Equal(t, want.phase, ev.Phase, name)
	}
}

func TestParseEventNameAttribute(t *testing.T) {
	lr := newRecord("", func(lr plog.LogRecord) {
		lr.Attributes().PutStr(AttrEventName, EventTaskEnded)
		lr.Attributes().PutStr("x", "y")
	})
	ev, ok, _, err := parse(t, lr, 0)
	require.NoError(t, err)
	require.True(t, ok)
	assert.Equal(t, Ended, ev.Phase)
	_, found := ev.Attributes.Get(AttrEventName)
	assert.False(t, found)
	assert.Equal(t, 1, ev.Attributes.Len())
}

func TestParseNotLifecycle(t *testing.T) {
	_, ok, _, err := parse(t, newRecord("foo.bar", nil), 0)
	require.NoError(t, err)
	assert.False(t, ok)

	_, ok, _, err = parse(t, newRecord("", nil), 0)
	require.NoError(t, err)
	assert.False(t, ok)

	lr := newRecord("", func(lr plog.LogRecord) { lr.Attributes().PutInt(AttrEventName, 1) })
	_, ok, _, err = parse(t, lr, 0)
	require.NoError(t, err)
	assert.False(t, ok)
}

func TestParseNoTraceContext(t *testing.T) {
	_, _, _, err := parse(t, newRecord(EventTaskStarted, func(lr plog.LogRecord) { lr.SetTraceID(pcommon.NewTraceIDEmpty()) }), 0)
	assert.ErrorIs(t, err, ErrNoTraceContext)
	_, _, _, err = parse(t, newRecord(EventTaskStarted, func(lr plog.LogRecord) { lr.SetSpanID(pcommon.NewSpanIDEmpty()) }), 0)
	assert.ErrorIs(t, err, ErrNoTraceContext)
}

func TestParseTimestampFallback(t *testing.T) {
	lr := newRecord(EventTaskStarted, func(lr plog.LogRecord) { lr.SetTimestamp(0); lr.SetObservedTimestamp(42) })
	ev, _, _, err := parse(t, lr, 99)
	require.NoError(t, err)
	assert.Equal(t, pcommon.Timestamp(42), ev.Timestamp)

	lr = newRecord(EventTaskStarted, func(lr plog.LogRecord) { lr.SetTimestamp(0) })
	ev, _, _, err = parse(t, lr, 99)
	require.NoError(t, err)
	assert.Equal(t, pcommon.Timestamp(99), ev.Timestamp)
}

func TestParseInvalidFields(t *testing.T) {
	tests := []struct {
		name   string
		mutate func(a pcommon.Map)
		key    string
		check  func(t *testing.T, ev Event)
	}{
		{
			name:   "parent id",
			mutate: func(a pcommon.Map) { a.PutStr(AttrSpanParentID, "xyz") },
			key:    AttrSpanParentID,
			check:  func(t *testing.T, ev Event) { assert.False(t, ev.HasParent) },
		},
		{
			name:   "parent id wrong length",
			mutate: func(a pcommon.Map) { a.PutStr(AttrSpanParentID, "00f067aa") },
			key:    AttrSpanParentID,
			check:  func(t *testing.T, ev Event) { assert.False(t, ev.HasParent) },
		},
		{
			name:   "parent id not string",
			mutate: func(a pcommon.Map) { a.PutInt(AttrSpanParentID, 1) },
			key:    AttrSpanParentID,
			check:  func(t *testing.T, ev Event) { assert.False(t, ev.HasParent) },
		},
		{
			name:   "start time string",
			mutate: func(a pcommon.Map) { a.PutStr(AttrSpanStartTime, "1") },
			key:    AttrSpanStartTime,
			check:  func(t *testing.T, ev Event) { assert.False(t, ev.HasStartTime) },
		},
		{
			name:   "start time negative",
			mutate: func(a pcommon.Map) { a.PutInt(AttrSpanStartTime, -1) },
			key:    AttrSpanStartTime,
			check:  func(t *testing.T, ev Event) { assert.False(t, ev.HasStartTime) },
		},
		{
			name:   "status code",
			mutate: func(a pcommon.Map) { a.PutStr(AttrStatusCode, "FOO") },
			key:    AttrStatusCode,
			check: func(t *testing.T, ev Event) {
				_, found := ev.Attributes.Get(AttrStatusCode)
				assert.False(t, found)
			},
		},
		{
			name:   "origin",
			mutate: func(a pcommon.Map) { a.PutStr(AttrSpanParentOrigin, "weird") },
			key:    AttrSpanParentOrigin,
			check:  func(t *testing.T, ev Event) { assert.Equal(t, OriginUnknown, ev.ParentOrigin) },
		},
		{
			name:   "trace state",
			mutate: func(a pcommon.Map) { a.PutInt(AttrSpanTraceState, 1) },
			key:    AttrSpanTraceState,
			check:  func(t *testing.T, ev Event) { assert.False(t, ev.HasTraceState) },
		},
		{
			name:   "name",
			mutate: func(a pcommon.Map) { a.PutInt(AttrSpanName, 1) },
			key:    AttrSpanName,
			check:  func(t *testing.T, ev Event) { assert.False(t, ev.HasName) },
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			lr := newRecord(EventTaskStarted, func(lr plog.LogRecord) {
				lr.Attributes().PutStr("keep", "me")
				tt.mutate(lr.Attributes())
			})
			ev, ok, invalid, err := parse(t, lr, 0)
			require.NoError(t, err)
			require.True(t, ok)
			assert.Equal(t, []string{tt.key}, invalidKeys(invalid))
			assert.NotEmpty(t, invalid[0].Reason)
			tt.check(t, ev)
			assert.Equal(t, Started, ev.Phase)
			assert.Equal(t, 1, ev.Attributes.Len())
		})
	}
}

func TestParseValidValues(t *testing.T) {
	lr := newRecord(EventTaskStarted, func(lr plog.LogRecord) {
		lr.Attributes().PutStr(AttrStatusCode, "OK")
		lr.Attributes().PutStr(AttrSpanParentOrigin, "none")
		lr.Attributes().PutStr(AttrStatusDescription, "d")
	})
	ev, _, invalid, err := parse(t, lr, 0)
	require.NoError(t, err)
	assert.Empty(t, invalid)
	assert.Equal(t, 0, ev.Attributes.Len(), "status keys are not span attributes")
	assert.Equal(t, OriginNone, ev.ParentOrigin)

	lr = newRecord(EventTaskStarted, func(lr plog.LogRecord) { lr.Attributes().PutStr(AttrSpanParentOrigin, "local") })
	ev, _, _, _ = parse(t, lr, 0)
	assert.Equal(t, OriginLocal, ev.ParentOrigin)
}

func TestIsExportedSpan(t *testing.T) {
	task := map[string]any{
		"cicd.pipeline.task.name":         "test",
		"cicd.pipeline.task.run.id":       "7",
		"cicd.pipeline.task.run.result":   "success",
		"cicd.pipeline.task.run.url.full": "https://ci.example.com/runs/7",
	}
	without := func(key string) map[string]any {
		m := maps.Clone(task)
		delete(m, key)
		return m
	}
	tests := map[string]struct {
		kind  ptrace.SpanKind
		attrs map[string]any
		want  bool
	}{
		"pipeline run":                     {ptrace.SpanKindServer, map[string]any{"cicd.pipeline.result": "success"}, true},
		"pipeline run of another kind":     {ptrace.SpanKindInternal, map[string]any{"cicd.pipeline.result": "success"}, false},
		"server span without a result":     {ptrace.SpanKindServer, map[string]any{"http.route": "/"}, false},
		"task run":                         {ptrace.SpanKindInternal, task, true},
		"task run of another kind":         {ptrace.SpanKindClient, task, false},
		"task run without its name":        {ptrace.SpanKindInternal, without("cicd.pipeline.task.name"), false},
		"task run without its run ID":      {ptrace.SpanKindInternal, without("cicd.pipeline.task.run.id"), false},
		"task run without its result":      {ptrace.SpanKindInternal, without("cicd.pipeline.task.run.result"), false},
		"task run without its URL":         {ptrace.SpanKindInternal, without("cicd.pipeline.task.run.url.full"), false},
		"internal span without attributes": {ptrace.SpanKindInternal, nil, false},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			sp := ptrace.NewSpan()
			sp.SetKind(tt.kind)
			require.NoError(t, sp.Attributes().FromRaw(tt.attrs))
			assert.Equal(t, tt.want, IsExportedSpan(sp))
		})
	}
}
