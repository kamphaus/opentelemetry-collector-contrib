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
	assert.Equal(t, "abandoned: no ended event within 30m0s", s.Status().Message())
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
