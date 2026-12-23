// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package state

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/ptracetest"
)

func builtSpan(rs ptrace.ResourceSpans) ptrace.Span {
	return rs.ScopeSpans().At(0).Spans().At(0)
}

func TestBuildSpanEnded(t *testing.T) {
	r, _ := merge(t, restartSeq, 1)
	r.Origin = lifecycle.OriginRemote
	span(r).TraceState().FromRaw("k=v")
	before := ptrace.NewTraces()
	r.Draft.CopyTo(before)

	rs, startFallback, inc := r.BuildSpan(30 * time.Minute)
	assert.False(t, startFallback)
	assert.Empty(t, inc)
	require.Equal(t, 1, rs.ScopeSpans().Len())
	require.Equal(t, 1, rs.ScopeSpans().At(0).Spans().Len())
	s := builtSpan(rs)
	assert.Equal(t, ptrace.SpanKindServer, s.Kind())
	assert.Equal(t, testTraceID, s.TraceID())
	assert.Equal(t, testSpanID, s.SpanID())
	assert.Equal(t, "k=v", s.TraceState().AsRaw())
	assert.Equal(t, uint32(0x01|0x100|0x200), s.Flags())
	assert.Equal(t, spanID(t, parentP), s.ParentSpanID())
	assert.Equal(t, t0, s.StartTimestamp())
	assert.Equal(t, t9, s.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeError, s.Status().Code())
	assert.Equal(t, "ci", func() string { v, _ := rs.Resource().Attributes().Get("service.name"); return v.Str() }())

	// The record is not mutated, and the output does not alias it.
	require.NoError(t, ptracetest.CompareTraces(before, r.Draft))
	s.SetName("changed")
	rs.Resource().Attributes().PutStr("x", "y")
	require.NoError(t, ptracetest.CompareTraces(before, r.Draft))
}

func TestBuildSpanFlagsLocal(t *testing.T) {
	r, _ := merge(t, restartSeq, 1)
	r.Origin = lifecycle.OriginLocal
	rs, _, _ := r.BuildSpan(time.Minute)
	assert.Equal(t, uint32(0x01|0x100), builtSpan(rs).Flags())
}

func TestBuildSpanAbandoned(t *testing.T) {
	r, _ := merge(t, restartSeq[:1], 1)
	span(r).Status().SetCode(ptrace.StatusCodeOk)
	abandonedAt := time.Date(2026, 11, 30, 13, 0, 0, 0, time.UTC)
	r.AbandonedAt = abandonedAt

	rs, startFallback, inc := r.BuildSpan(30 * time.Minute)
	assert.False(t, startFallback)
	assert.Empty(t, inc)
	s := builtSpan(rs)
	assert.Equal(t, pcommon.NewTimestampFromTime(abandonedAt), s.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeError, s.Status().Code())
	assert.Equal(t, "no ended event within 30m0s", s.Status().Message())
	assert.Equal(t, ptrace.StatusCodeOk, span(r).Status().Code())
	assert.Equal(t, pcommon.Timestamp(0), span(r).EndTimestamp())
}

func TestBuildSpanStartFallback(t *testing.T) {
	r, _ := merge(t, restartSeq[1:3], 1)
	require.False(t, r.StartKnown)
	r.AbandonedAt = time.Unix(0, 1_000_000)
	rs, startFallback, inc := r.BuildSpan(time.Minute)
	assert.True(t, startFallback)
	assert.Empty(t, inc)
	assert.Equal(t, t1, builtSpan(rs).StartTimestamp())
	assert.Equal(t, pcommon.Timestamp(0), span(r).StartTimestamp())
}

func TestBuildSpanStartAfterEnd(t *testing.T) {
	seq := []in{{name: lifecycle.EventPipelineRunEnded, ts: t1, attrs: map[string]any{
		lifecycle.AttrSpanStartTime: int64(t9),
	}}}
	r, _ := merge(t, seq, 1)
	rs, startFallback, inc := r.BuildSpan(time.Minute)
	assert.False(t, startFallback)
	assert.Equal(t, []string{"start_time"}, inc)
	s := builtSpan(rs)
	assert.Equal(t, t9, s.StartTimestamp())
	assert.Equal(t, t1, s.EndTimestamp())
}

func TestBuildSpanOriginNone(t *testing.T) {
	r, _ := merge(t, restartSeq, 1)
	r.Origin = lifecycle.OriginNone
	require.False(t, span(r).ParentSpanID().IsEmpty())
	rs, _, _ := r.BuildSpan(time.Minute)
	s := builtSpan(rs)
	assert.True(t, s.ParentSpanID().IsEmpty())
	assert.Equal(t, uint32(0x01|0x100), s.Flags())
	assert.False(t, span(r).ParentSpanID().IsEmpty())
}

func TestBuildSpanAbandonedErrorType(t *testing.T) {
	tests := map[string]struct {
		seq  []in
		want map[string]any
	}{
		"no event carried error.type or a result": {
			seq: []in{
				{name: lifecycle.EventPipelineRunStarted, ts: t0, attrs: map[string]any{lifecycle.AttrSpanName: "RUN build"}},
			},
			want: map[string]any{"error.type": "abandoned"},
		},
		"heartbeats only": {
			seq:  []in{{name: lifecycle.EventPipelineRunProgress, ts: t1}},
			want: map[string]any{"error.type": "abandoned"},
		},
		"progress carried error.type": {
			seq: []in{
				{name: lifecycle.EventPipelineRunStarted, ts: t0},
				{name: lifecycle.EventPipelineRunProgress, ts: t1, attrs: map[string]any{"error.type": "timeout"}},
			},
			want: map[string]any{"error.type": "timeout"},
		},
		"progress carried a pipeline run result": {
			seq: []in{
				{name: lifecycle.EventPipelineRunProgress, ts: t1, attrs: map[string]any{"cicd.pipeline.result": "failure"}},
			},
			want: map[string]any{"cicd.pipeline.result": "failure", "error.type": "abandoned"},
		},
		"progress carried a task run result": {
			seq: []in{
				{name: lifecycle.EventTaskProgress, ts: t1, attrs: map[string]any{"cicd.pipeline.task.run.result": "success"}},
			},
			want: map[string]any{"cicd.pipeline.task.run.result": "success", "error.type": "abandoned"},
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r, _ := merge(t, tt.seq, 1)
			r.AbandonedAt = testNow
			before := span(r).Attributes().AsRaw()
			rs, _, _ := r.BuildSpan(time.Minute)
			assert.Equal(t, tt.want, builtSpan(rs).Attributes().AsRaw())
			assert.Equal(t, before, span(r).Attributes().AsRaw(), "the record is not modified")
		})
	}
}

func TestBuildSpanEndedAddsNoErrorType(t *testing.T) {
	r, _ := merge(t, []in{{name: lifecycle.EventTaskEnded, ts: t9, attrs: map[string]any{
		lifecycle.AttrSpanStartTime: int64(t0), lifecycle.AttrStatusCode: "ERROR",
	}}}, 1)
	rs, _, _ := r.BuildSpan(time.Minute)
	assert.Empty(t, builtSpan(rs).Attributes().AsRaw())
}

func TestBuildSpanNameFallback(t *testing.T) {
	named := func(event string, ts pcommon.Timestamp, name string) in {
		return in{name: event, ts: ts, attrs: map[string]any{lifecycle.AttrSpanName: name}}
	}
	tests := map[string]struct {
		seq     []in
		want    string
		hasName bool
	}{
		"abandoned pipeline run, heartbeats only": {
			seq:  []in{{name: lifecycle.EventPipelineRunProgress, ts: t1}, {name: lifecycle.EventPipelineRunProgress, ts: t2}},
			want: "cicd.server.pipeline.run",
		},
		"abandoned task run, heartbeats only": {
			seq:  []in{{name: lifecycle.EventTaskProgress, ts: t1}},
			want: "cicd.pipeline.task",
		},
		"ended pipeline run without a name": {
			seq:  []in{{name: lifecycle.EventPipelineRunEnded, ts: t9}},
			want: "cicd.server.pipeline.run",
		},
		"ended task run with an empty name": {
			seq:  []in{named(lifecycle.EventTaskEnded, t9, "")},
			want: "cicd.pipeline.task",
		},
		"an empty name doesn't replace an earlier one": {
			seq:  []in{named(lifecycle.EventTaskStarted, t0, "test"), named(lifecycle.EventTaskEnded, t9, "")},
			want: "test", hasName: true,
		},
		"an empty name doesn't block an earlier one received later": {
			seq:  []in{named(lifecycle.EventTaskEnded, t9, ""), named(lifecycle.EventTaskStarted, t0, "test")},
			want: "test", hasName: true,
		},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r, _ := merge(t, tt.seq, 1)
			r.AbandonedAt = testNow
			rs, _, _ := r.BuildSpan(time.Minute)
			assert.Equal(t, tt.want, builtSpan(rs).Name())
			assert.Equal(t, tt.hasName, r.HasName())
		})
	}
}

func TestBuildSnapshot(t *testing.T) {
	r, _ := merge(t, restartSeq[:3], 1)
	r.Origin = lifecycle.OriginRemote
	span(r).TraceState().FromRaw("k=v")
	span(r).Status().SetCode(ptrace.StatusCodeError)
	span(r).Status().SetMessage("stale")
	span(r).SetEndTimestamp(t9)
	before := r.Clone()

	ended := r.Clone()
	ended.AbandonedAt = testNow
	built, _, _ := ended.BuildSpan(time.Minute)
	want := builtSpan(built)

	rs := r.BuildSnapshot()
	require.Equal(t, 1, rs.ScopeSpans().Len())
	require.Equal(t, 1, rs.ScopeSpans().At(0).Spans().Len())
	s := builtSpan(rs)
	assert.Equal(t, pcommon.Timestamp(0), s.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeUnset, s.Status().Code())
	assert.Empty(t, s.Status().Message())
	_, ok := s.Attributes().Get("error.type")
	assert.False(t, ok)
	lastSeen, ok := s.Attributes().Get(AttrLastSeen)
	require.True(t, ok)
	assert.Equal(t, pcommon.ValueTypeInt, lastSeen.Type())
	assert.Equal(t, r.LastSeen.UnixNano(), lastSeen.Int())

	assert.Equal(t, want.Name(), s.Name())
	assert.Equal(t, want.Kind(), s.Kind())
	assert.Equal(t, want.TraceID(), s.TraceID())
	assert.Equal(t, want.SpanID(), s.SpanID())
	assert.Equal(t, want.TraceState().AsRaw(), s.TraceState().AsRaw())
	assert.Equal(t, want.StartTimestamp(), s.StartTimestamp())
	assert.Equal(t, want.ParentSpanID(), s.ParentSpanID())
	assert.Equal(t, want.Flags(), s.Flags())
	attrs := s.Attributes().AsRaw()
	delete(attrs, AttrLastSeen)
	wantAttrs := want.Attributes().AsRaw()
	delete(wantAttrs, "error.type")
	assert.Equal(t, wantAttrs, attrs)
	assert.Equal(t, built.Resource().Attributes().AsRaw(), rs.Resource().Attributes().AsRaw())

	// The record is not mutated, and the output does not alias it.
	s.SetName("changed")
	rs.Resource().Attributes().PutStr("x", "y")
	require.NoError(t, ptracetest.CompareTraces(before.Draft, r.Draft))
	assert.Equal(t, before, r)
}

func TestBuildSnapshotKeepsErrorType(t *testing.T) {
	r, _ := merge(t, []in{
		{name: lifecycle.EventPipelineRunStarted, ts: t0},
		{name: lifecycle.EventPipelineRunProgress, ts: t1, attrs: map[string]any{"error.type": "timeout"}},
	}, 1)
	v, ok := builtSpan(r.BuildSnapshot()).Attributes().Get("error.type")
	require.True(t, ok)
	assert.Equal(t, "timeout", v.Str())
}

func TestBuildSnapshotFallbacks(t *testing.T) {
	r, _ := merge(t, []in{{name: lifecycle.EventTaskProgress, ts: t2}, {name: lifecycle.EventTaskProgress, ts: t1}}, 1)
	require.False(t, r.StartKnown)
	s := builtSpan(r.BuildSnapshot())
	assert.Equal(t, t1, s.StartTimestamp())
	assert.Equal(t, "cicd.pipeline.task", s.Name())
	assert.Equal(t, pcommon.Timestamp(0), span(r).StartTimestamp())
	assert.Empty(t, span(r).Name())
}

func TestBuildSpanHasNoLastSeen(t *testing.T) {
	ended, _ := merge(t, restartSeq, 1)
	abandoned, _ := merge(t, restartSeq[:1], 1)
	abandoned.AbandonedAt = testNow
	for name, r := range map[string]*Record{"ended": ended, "abandoned": abandoned} {
		t.Run(name, func(t *testing.T) {
			rs, _, _ := r.BuildSpan(time.Minute)
			_, ok := builtSpan(rs).Attributes().Get(AttrLastSeen)
			assert.False(t, ok)
		})
	}
}
