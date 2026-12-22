// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package state

import (
	"encoding/hex"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/plogtest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/ptracetest"
)

const (
	t0 pcommon.Timestamp = 1_000
	t1 pcommon.Timestamp = 2_000
	t2 pcommon.Timestamp = 3_000
	t9 pcommon.Timestamp = 10_000

	parentP  = "00f067aa0ba902b7"
	parentP1 = "1111111111111111"
	parentP2 = "2222222222222222"
)

var (
	testTraceID = pcommon.TraceID{1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16}
	testSpanID  = pcommon.SpanID{1, 2, 3, 4, 5, 6, 7, 8}
	testNow     = time.Date(2026, 11, 30, 12, 0, 0, 0, time.UTC)
)

// in describes a lifecycle log record to parse into an event.
type in struct {
	name    string
	ts      pcommon.Timestamp
	attrs   map[string]any
	service string // resource service.name; "ci" when empty
}

func (i in) event(t *testing.T) lifecycle.Event {
	t.Helper()
	lr := plog.NewLogRecord()
	lr.SetEventName(i.name)
	lr.SetTraceID(testTraceID)
	lr.SetSpanID(testSpanID)
	lr.SetFlags(1)
	lr.SetTimestamp(i.ts)
	require.NoError(t, lr.Attributes().FromRaw(i.attrs))
	res := pcommon.NewResource()
	svc := i.service
	if svc == "" {
		svc = "ci"
	}
	res.Attributes().PutStr("service.name", svc)
	scope := pcommon.NewInstrumentationScope()
	scope.SetName("scope-" + svc)
	ev, ok, invalid, err := lifecycle.Parse(res, "res-url", scope, "scope-url", lr, 0)
	require.NoError(t, err)
	require.True(t, ok)
	require.Empty(t, invalid)
	return ev
}

func merge(t *testing.T, seq []in, times int) (*Record, []MergeResult) {
	t.Helper()
	var r *Record
	var results []MergeResult
	for _, i := range seq {
		ev := i.event(t)
		if r == nil {
			r = NewRecord(ev)
		}
		for range times {
			results = append(results, r.Merge(ev, testNow))
		}
	}
	return r, results
}

func span(r *Record) ptrace.Span {
	return r.Draft.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
}

func spanID(t *testing.T, s string) pcommon.SpanID {
	t.Helper()
	b, err := hex.DecodeString(s)
	require.NoError(t, err)
	var id pcommon.SpanID
	copy(id[:], b)
	return id
}

var (
	restartSeq = []in{
		{name: lifecycle.EventPipelineRunStarted, ts: t0, attrs: map[string]any{
			lifecycle.AttrSpanName: "RUN build", lifecycle.AttrSpanParentID: parentP,
		}},
		{name: lifecycle.EventPipelineRunProgress, ts: t1},
		{name: lifecycle.EventPipelineRunProgress, ts: t2, attrs: map[string]any{
			lifecycle.AttrPipelineRunState: "executing",
		}},
		{name: lifecycle.EventPipelineRunEnded, ts: t9, attrs: map[string]any{
			lifecycle.AttrSpanName: "RUN build", lifecycle.AttrSpanParentID: parentP,
			lifecycle.AttrSpanStartTime: int64(t0), "cicd.pipeline.result": "timeout",
			lifecycle.AttrStatusCode: "ERROR", "error.type": "timeout",
		}},
	}
	endedOnlySeq = restartSeq[3:]

	laterWinsSeq = []in{
		{name: lifecycle.EventTaskProgress, ts: 20, attrs: map[string]any{"k": "later"}},
		{name: lifecycle.EventTaskProgress, ts: 10, attrs: map[string]any{"k": "earlier"}},
	}
	equalKeepsSeq = []in{
		{name: lifecycle.EventTaskProgress, ts: 10, attrs: map[string]any{"k": "first"}},
		{name: lifecycle.EventTaskProgress, ts: 10, attrs: map[string]any{"k": "second"}},
	}
	endedWinsSeq = []in{
		{name: lifecycle.EventTaskEnded, ts: 10, attrs: map[string]any{"k": "ended"}},
		{name: lifecycle.EventTaskProgress, ts: 20, attrs: map[string]any{"k": "progress", "j": "x"}},
	}
	nothingRemovedSeq = []in{
		{name: lifecycle.EventTaskStarted, ts: 10, attrs: map[string]any{"s": "kept"}},
		{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{"e": "v"}},
	}
	inconsistencySeq = []in{
		{name: lifecycle.EventTaskStarted, ts: 10, attrs: map[string]any{lifecycle.AttrSpanParentID: parentP1}},
		{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{lifecycle.AttrSpanParentID: parentP2}},
	}
	secondEndedSeq = []in{
		{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{"k": "a", lifecycle.AttrStatusCode: "ERROR"}},
		{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{
			"k": "a", "x": "y", lifecycle.AttrStatusCode: "ERROR", lifecycle.AttrStatusDescription: "boom",
		}},
	}
	resourceSeq = []in{
		{name: lifecycle.EventTaskStarted, ts: 10, service: "A"},
		{name: lifecycle.EventTaskEnded, ts: 20, service: "B"},
		{name: lifecycle.EventTaskProgress, ts: 30, service: "C"},
	}
)

func TestMergeRestartExample(t *testing.T) {
	r, results := merge(t, restartSeq, 1)
	s := span(r)
	assert.Equal(t, testTraceID, s.TraceID())
	assert.Equal(t, testSpanID, s.SpanID())
	assert.Equal(t, ptrace.SpanKindServer, s.Kind())
	assert.Equal(t, "RUN build", s.Name())
	assert.Equal(t, spanID(t, parentP), s.ParentSpanID())
	assert.Equal(t, uint32(1), s.Flags())
	assert.Equal(t, t0, s.StartTimestamp())
	assert.Equal(t, t9, s.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeError, s.Status().Code())
	assert.Equal(t, map[string]any{"cicd.pipeline.result": "timeout", "error.type": "timeout"}, s.Attributes().AsRaw())

	assert.True(t, r.HasEnded())
	assert.True(t, r.StartKnown)
	assert.Equal(t, t0, r.EarliestTS)
	assert.Equal(t, t9, r.EndedTS)
	assert.Equal(t, testNow, r.EndedAt)
	assert.Equal(t, testNow, r.LastSeen)
	require.Equal(t, 1, r.Ended.LogRecordCount())
	assert.Equal(t, "timeout", r.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).
		Attributes().AsRaw()["error.type"])

	for i, res := range results {
		assert.Equal(t, MergeResult{}, res, "event %d", i)
	}
}

func TestMergeEndedOnly(t *testing.T) {
	full, _ := merge(t, restartSeq, 1)
	only, results := merge(t, endedOnlySeq, 1)
	require.NoError(t, ptracetest.CompareTraces(full.Draft, only.Draft))
	assert.Equal(t, []MergeResult{{}}, results)
	assert.True(t, only.StartKnown)
}

func TestMergeStartedOnly(t *testing.T) {
	r, _ := merge(t, restartSeq[:1], 1)
	s := span(r)
	assert.Equal(t, t0, s.StartTimestamp())
	assert.Equal(t, pcommon.Timestamp(0), s.EndTimestamp())
	assert.Equal(t, ptrace.StatusCodeUnset, s.Status().Code())
	assert.True(t, r.StartKnown)
	assert.False(t, r.HasEnded())
}

func TestMergeLaterTimestampWins(t *testing.T) {
	r, _ := merge(t, laterWinsSeq, 1)
	assert.Equal(t, map[string]any{"k": "later"}, span(r).Attributes().AsRaw())
	assert.False(t, r.StartKnown)
	assert.Equal(t, pcommon.Timestamp(10), r.EarliestTS)
}

func TestMergeEqualTimestampKeepsStored(t *testing.T) {
	r, _ := merge(t, equalKeepsSeq, 1)
	assert.Equal(t, map[string]any{"k": "first"}, span(r).Attributes().AsRaw())
}

func TestMergeEndedWinsRegardlessOfOrder(t *testing.T) {
	r, _ := merge(t, endedWinsSeq, 1)
	assert.Equal(t, map[string]any{"k": "ended", "j": "x"}, span(r).Attributes().AsRaw())
	assert.Equal(t, pcommon.Timestamp(10), span(r).EndTimestamp())
}

func TestMergeNothingRemoved(t *testing.T) {
	r, _ := merge(t, nothingRemovedSeq, 1)
	assert.Equal(t, map[string]any{"s": "kept", "e": "v"}, span(r).Attributes().AsRaw())
}

func TestMergeFixedFieldInconsistency(t *testing.T) {
	r, results := merge(t, inconsistencySeq, 1)
	assert.Equal(t, spanID(t, parentP2), span(r).ParentSpanID())
	assert.Empty(t, results[0].Inconsistencies)
	assert.Equal(t, []string{"parent"}, results[1].Inconsistencies)
}

func TestMergeFixedFieldInconsistencyLosing(t *testing.T) {
	// The inconsistency is reported even though the incoming value loses.
	r, results := merge(t, []in{
		{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{lifecycle.AttrSpanTraceState: "a=1"}},
		{name: lifecycle.EventTaskProgress, ts: 30, attrs: map[string]any{lifecycle.AttrSpanTraceState: "a=2"}},
	}, 1)
	assert.Equal(t, "a=1", span(r).TraceState().AsRaw())
	assert.Equal(t, []string{"trace_state"}, results[1].Inconsistencies)
}

func TestMergeSecondEnded(t *testing.T) {
	first := in{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{"k": "a"}}

	endedAttrs := func(r *Record) map[string]any {
		return r.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw()
	}

	t.Run("identical", func(t *testing.T) {
		r, _ := merge(t, []in{first}, 1)
		before := r.Clone()
		res := r.Merge(first.event(t), testNow.Add(time.Second))
		assert.Equal(t, MergeResult{}, res)
		require.NoError(t, ptracetest.CompareTraces(before.Draft, r.Draft))
		assert.Equal(t, endedAttrs(before), endedAttrs(r))
		assert.Equal(t, testNow, r.EndedAt)
	})

	t.Run("extra key", func(t *testing.T) {
		r, _ := merge(t, []in{
			{name: lifecycle.EventTaskProgress, ts: 30, attrs: map[string]any{"x": "progress"}},
			{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{"k": "a", lifecycle.AttrStatusCode: "ERROR"}},
		}, 1)
		res := r.Merge(in{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{
			"k": "a", "x": "ended", lifecycle.AttrStatusCode: "ERROR", lifecycle.AttrStatusDescription: "boom",
		}}.event(t), testNow)
		assert.Equal(t, MergeResult{}, res)
		s := span(r)
		assert.Equal(t, map[string]any{"k": "a", "x": "ended"}, s.Attributes().AsRaw())
		assert.Equal(t, ptrace.StatusCodeError, s.Status().Code())
		assert.Equal(t, "boom", s.Status().Message())
		assert.Equal(t, map[string]any{
			"k": "a", "x": "ended", lifecycle.AttrStatusCode: "ERROR", lifecycle.AttrStatusDescription: "boom",
		}, endedAttrs(r))
	})

	descriptionCases := map[string]struct {
		code string
		want string
	}{
		"error": {code: "ERROR", want: "boom"},
		"ok":    {code: "OK", want: ""},
	}
	for name, tc := range descriptionCases {
		t.Run("extra description "+name, func(t *testing.T) {
			r, _ := merge(t, []in{{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{
				lifecycle.AttrStatusCode: tc.code,
			}}}, 1)
			res := r.Merge(in{name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{
				lifecycle.AttrStatusCode: tc.code, lifecycle.AttrStatusDescription: "boom",
			}}.event(t), testNow)
			assert.Equal(t, MergeResult{}, res)
			assert.Equal(t, tc.want, span(r).Status().Message())
			assert.Equal(t, "boom", endedAttrs(r)[lifecycle.AttrStatusDescription])
		})
	}

	conflicts := map[string]in{
		"different timestamp": {name: lifecycle.EventTaskEnded, ts: 21, attrs: map[string]any{"k": "a", "y": "b"}},
		"different value":     {name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{"k": "b", "y": "b"}},
		"status code where the first has none": {name: lifecycle.EventTaskEnded, ts: 20, attrs: map[string]any{
			"k": "a", "y": "b", lifecycle.AttrStatusCode: "ERROR", lifecycle.AttrStatusDescription: "boom",
		}},
	}
	for name, second := range conflicts {
		t.Run(name, func(t *testing.T) {
			r, _ := merge(t, []in{first}, 1)
			before := r.Clone()
			later := testNow.Add(time.Minute)
			res := r.Merge(second.event(t), later)
			assert.Equal(t, MergeResult{ConflictingEnded: true}, res)
			require.NoError(t, ptracetest.CompareTraces(before.Draft, r.Draft))
			assert.Equal(t, endedAttrs(before), endedAttrs(r))
			assert.Equal(t, before.AttrStamps, r.AttrStamps)
			assert.Equal(t, before.EarliestTS, r.EarliestTS)
			assert.Equal(t, later, r.LastSeen)
		})
	}
}

func TestMergeIdempotent(t *testing.T) {
	seqs := map[string][]in{
		"restart":         restartSeq,
		"ended only":      endedOnlySeq,
		"later wins":      laterWinsSeq,
		"equal keeps":     equalKeepsSeq,
		"ended wins":      endedWinsSeq,
		"nothing removed": nothingRemovedSeq,
		"inconsistency":   inconsistencySeq,
		"resource":        resourceSeq,
		"second ended":    secondEndedSeq,
	}
	for name, seq := range seqs {
		t.Run(name, func(t *testing.T) {
			once, _ := merge(t, seq, 1)
			twice, _ := merge(t, seq, 2)
			require.NoError(t, ptracetest.CompareTraces(once.Draft, twice.Draft))
			require.NoError(t, plogtest.CompareLogs(once.Ended, twice.Ended))
		})
	}
}

func TestMergeSecondEndedOrderIndependentStatus(t *testing.T) {
	ended := func(attrs map[string]any) in {
		return in{name: lifecycle.EventTaskEnded, ts: 20, attrs: attrs}
	}
	cases := map[string]struct {
		e1, e2      in
		code        ptrace.StatusCode
		description string
	}{
		"ok code then ok with description": {
			e1:   ended(map[string]any{lifecycle.AttrStatusCode: "OK"}),
			e2:   ended(map[string]any{lifecycle.AttrStatusCode: "OK", lifecycle.AttrStatusDescription: "x"}),
			code: ptrace.StatusCodeOk,
		},
		"error code then description": {
			e1:   ended(map[string]any{lifecycle.AttrStatusCode: "ERROR"}),
			e2:   ended(map[string]any{lifecycle.AttrStatusCode: "ERROR", lifecycle.AttrStatusDescription: "boom"}),
			code: ptrace.StatusCodeError, description: "boom",
		},
		"description only": {
			e1: ended(map[string]any{lifecycle.AttrStatusDescription: "boom"}),
			e2: ended(map[string]any{"k": "v"}),
		},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			ab, abRes := merge(t, []in{tc.e1, tc.e2}, 1)
			ba, baRes := merge(t, []in{tc.e2, tc.e1}, 1)
			assert.False(t, abRes[1].ConflictingEnded)
			assert.False(t, baRes[1].ConflictingEnded)
			for _, r := range []*Record{ab, ba} {
				assert.Equal(t, tc.code, span(r).Status().Code())
				assert.Equal(t, tc.description, span(r).Status().Message())
			}
			require.NoError(t, ptracetest.CompareTraces(ab.Draft, ba.Draft))
			assert.Equal(t, ab.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw(),
				ba.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().AsRaw())
		})
	}
}

// TestMergeSecondEndedStatusConflict checks merge rule 4: when ended events
// are compared, one without otel.status_code carries the status UNSET.
func TestMergeSecondEndedStatusConflict(t *testing.T) {
	ended := func(attrs map[string]any) in {
		return in{name: lifecycle.EventTaskEnded, ts: 20, attrs: attrs}
	}
	none := ended(map[string]any{"k": "v"})
	description := ended(map[string]any{lifecycle.AttrStatusDescription: "boom"})
	okCode := ended(map[string]any{lifecycle.AttrStatusCode: "OK"})
	errorCode := ended(map[string]any{lifecycle.AttrStatusCode: "ERROR"})
	tests := map[string]struct {
		first, second in
		conflict      bool
		code          ptrace.StatusCode
	}{
		"none then error":        {none, errorCode, true, ptrace.StatusCodeUnset},
		"none then ok":           {none, okCode, true, ptrace.StatusCodeUnset},
		"description then error": {description, errorCode, true, ptrace.StatusCodeUnset},
		"error then none":        {errorCode, none, true, ptrace.StatusCodeError},
		"error then ok":          {errorCode, okCode, true, ptrace.StatusCodeError},
		"error then error":       {errorCode, errorCode, false, ptrace.StatusCodeError},
		"none then none":         {none, description, false, ptrace.StatusCodeUnset},
	}
	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			r, res := merge(t, []in{tt.first, tt.second}, 1)
			assert.Equal(t, tt.conflict, res[1].ConflictingEnded)
			assert.Equal(t, tt.code, span(r).Status().Code())
			assert.Empty(t, span(r).Status().Message())
		})
	}
}

// TestMergeSecondEndedInvalidStatusCode checks that an unusable status code,
// which is ignored for the span status, compares as UNSET too.
func TestMergeSecondEndedInvalidStatusCode(t *testing.T) {
	first := in{name: lifecycle.EventTaskEnded, ts: 20}.event(t)
	r := NewRecord(first)
	r.Merge(first, testNow)
	second := in{name: lifecycle.EventTaskEnded, ts: 20}.event(t)
	second.Raw.Attributes().PutStr(lifecycle.AttrStatusCode, "BAD")
	assert.False(t, r.Merge(second, testNow).ConflictingEnded)
	assert.Equal(t, ptrace.StatusCodeUnset, span(r).Status().Code())
}

func TestMergeResourceFromEnded(t *testing.T) {
	r, _ := merge(t, resourceSeq, 1)
	rs := r.Draft.ResourceSpans().At(0)
	assert.Equal(t, map[string]any{"service.name": "B"}, rs.Resource().Attributes().AsRaw())
	assert.Equal(t, "res-url", rs.SchemaUrl())
	assert.Equal(t, "scope-B", rs.ScopeSpans().At(0).Scope().Name())
	assert.Equal(t, "scope-url", rs.ScopeSpans().At(0).SchemaUrl())

	r, _ = merge(t, []in{resourceSeq[0], resourceSeq[2]}, 1)
	assert.Equal(t, map[string]any{"service.name": "C"}, r.Draft.ResourceSpans().At(0).Resource().Attributes().AsRaw())
}

func TestMergeDoesNotAliasEvent(t *testing.T) {
	ev := restartSeq[3].event(t)
	r := NewRecord(ev)
	r.Merge(ev, testNow)
	ev.Attributes.PutStr("error.type", "mutated")
	ev.Resource.Attributes().PutStr("service.name", "mutated")
	ev.Raw.Attributes().PutStr("error.type", "mutated")
	assert.Equal(t, "timeout", span(r).Attributes().AsRaw()["error.type"])
	assert.Equal(t, "ci", r.Draft.ResourceSpans().At(0).Resource().Attributes().AsRaw()["service.name"])
	assert.Equal(t, "timeout", r.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).
		Attributes().AsRaw()["error.type"])
}

func TestClone(t *testing.T) {
	r, _ := merge(t, restartSeq, 1)
	c := r.Clone()
	require.NoError(t, ptracetest.CompareTraces(r.Draft, c.Draft))
	assert.Equal(t, r.AttrStamps, c.AttrStamps)
	assert.Equal(t, r.FieldStamps, c.FieldStamps)

	span(c).Attributes().PutStr("error.type", "mutated")
	c.AttrStamps["error.type"] = Stamp{TS: 1}
	c.FieldStamps["name"] = Stamp{TS: 1}
	c.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).Attributes().PutStr("error.type", "mutated")

	assert.Equal(t, "timeout", span(r).Attributes().AsRaw()["error.type"])
	assert.Equal(t, Stamp{TS: t9, FromEnded: true}, r.AttrStamps["error.type"])
	assert.Equal(t, Stamp{TS: t9, FromEnded: true}, r.FieldStamps["name"])
	assert.Equal(t, "timeout", r.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0).
		Attributes().AsRaw()["error.type"])
}
