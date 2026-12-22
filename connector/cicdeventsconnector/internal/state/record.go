// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package state holds the per-span state rebuilt from lifecycle events.
package state // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"

import (
	"maps"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
)

// Field names used as FieldStamps keys. The fixed ones are also the
// inconsistency names reported in metrics.
const (
	FieldName       = "name"
	FieldParent     = "parent"
	FieldOrigin     = "origin"
	FieldTraceState = "trace_state"
	FieldStartTime  = "start_time"
	FieldTraceFlags = "trace_flags"
	FieldType       = "type"
	FieldResource   = "resource"
)

// Stamp records which event set a value: its timestamp and whether it was an
// ended event. It is persisted: its JSON names are part of the stored format.
type Stamp struct {
	TS        pcommon.Timestamp `json:"ts"`
	FromEnded bool              `json:"from_ended,omitempty"`
}

// replaces reports whether a value stamped s replaces one stamped cur. ok is
// false when no value is stored yet. Equal stamps keep the stored value by
// design, so that receiving an event again doesn't change the result.
func (s Stamp) replaces(cur Stamp, ok bool) bool {
	switch {
	case !ok:
		return true
	case s.FromEnded != cur.FromEnded:
		return s.FromEnded
	default:
		return s.TS > cur.TS
	}
}

// Record is the merged state of one span.
type Record struct {
	// Draft holds exactly one ResourceSpans, ScopeSpans and Span: the span's
	// current merged fields. Its flags hold only the trace flags.
	Draft ptrace.Traces
	// AttrStamps holds the stamp of each span attribute key.
	AttrStamps map[string]Stamp
	// FieldStamps holds the stamp of each other span field, keyed by the Field* names.
	FieldStamps map[string]Stamp
	// Origin is the parent origin.
	Origin lifecycle.Origin
	// Ended is empty, or holds exactly one record: the first ended event's
	// Raw, with the keys of later non-conflicting ended events added.
	Ended plog.Logs
	// EndedTS is the timestamp of the first ended event.
	EndedTS pcommon.Timestamp
	// EndedAt is the collector time at which the first ended event was received.
	EndedAt time.Time
	// StartKnown is true once an event gave the start time.
	StartKnown bool
	// EarliestTS is the earliest event timestamp seen, 0 if none.
	EarliestTS pcommon.Timestamp
	// LastSeen is the collector time of the last merged event.
	LastSeen time.Time
	// AbandonedAt is zero until the span is declared abandoned. It is
	// persisted so that retries keep the same end time.
	AbandonedAt time.Time
}

// MergeResult reports what merging an event did.
type MergeResult struct {
	// ConflictingEnded is true when the event was an ended event differing
	// from the first one; it was ignored.
	ConflictingEnded bool
	// Inconsistencies lists the fixed fields whose incoming value differed
	// from the stored one.
	Inconsistencies []string
}

// NewRecord returns an empty record for the span identified by ev.
func NewRecord(ev lifecycle.Event) *Record {
	td := ptrace.NewTraces()
	sp := td.ResourceSpans().AppendEmpty().ScopeSpans().AppendEmpty().Spans().AppendEmpty()
	sp.SetTraceID(ev.TraceID)
	sp.SetSpanID(ev.SpanID)
	sp.SetKind(lifecycle.Kind(ev.Type))
	return &Record{
		Draft:       td,
		AttrStamps:  map[string]Stamp{},
		FieldStamps: map[string]Stamp{},
		Ended:       plog.NewLogs(),
	}
}

// Clone returns a deep copy of r.
func (r *Record) Clone() *Record {
	c := *r
	c.Draft = ptrace.NewTraces()
	r.Draft.CopyTo(c.Draft)
	c.Ended = plog.NewLogs()
	r.Ended.CopyTo(c.Ended)
	c.AttrStamps = maps.Clone(r.AttrStamps)
	c.FieldStamps = maps.Clone(r.FieldStamps)
	return &c
}

// HasEnded reports whether an ended event was merged.
func (r *Record) HasEnded() bool {
	return r.Ended.LogRecordCount() > 0
}

// HasName reports whether an event gave a non-empty span name. BuildSpan uses
// the span type as the name otherwise.
func (r *Record) HasName() bool {
	return r.span().Name() != ""
}

func (r *Record) span() ptrace.Span {
	return r.Draft.ResourceSpans().At(0).ScopeSpans().At(0).Spans().At(0)
}

func (r *Record) endedRecord() plog.LogRecord {
	return r.Ended.ResourceLogs().At(0).ScopeLogs().At(0).LogRecords().At(0)
}

// conflicts reports whether ended event ev differs from the stored ended
// record (the first ended event, with the keys of later non-conflicting ones
// added): a different timestamp, a different status, or a different value for
// a key both carry. The status always counts as carried: it is UNSET without a
// usable status code.
func (r *Record) conflicts(ev lifecycle.Event) bool {
	if ev.Timestamp != r.EndedTS {
		return true
	}
	stored := r.endedRecord().Attributes()
	if statusCode(ev.Raw.Attributes()) != statusCode(stored) {
		return true
	}
	conflict := false
	ev.Raw.Attributes().Range(func(k string, v pcommon.Value) bool {
		if k == lifecycle.AttrStatusCode {
			return true
		}
		if sv, ok := stored.Get(k); ok && !sv.Equal(v) {
			conflict = true
		}
		return !conflict
	})
	return conflict
}

// Merge merges ev into r according to the lifecycle merge rules. now is the
// collector time.
func (r *Record) Merge(ev lifecycle.Event, now time.Time) MergeResult {
	var res MergeResult
	r.LastSeen = now
	ended := ev.Phase == lifecycle.Ended
	firstEnded := ended && !r.HasEnded()
	if ended && !firstEnded && r.conflicts(ev) {
		res.ConflictingEnded = true
		return res
	}
	if r.EarliestTS == 0 || ev.Timestamp < r.EarliestTS {
		r.EarliestTS = ev.Timestamp
	}

	in := Stamp{TS: ev.Timestamp, FromEnded: ended}
	changeable := func(field string, apply func()) {
		cur, ok := r.FieldStamps[field]
		if in.replaces(cur, ok) {
			r.FieldStamps[field] = in
			apply()
		}
	}
	fixed := func(field string, differs bool, apply func()) {
		if _, ok := r.FieldStamps[field]; ok && differs {
			res.Inconsistencies = append(res.Inconsistencies, field)
		}
		changeable(field, apply)
	}

	sp := r.span()
	// An empty name is no name: it must not hide one from another event.
	if ev.HasName && ev.Name != "" {
		changeable(FieldName, func() { sp.SetName(ev.Name) })
	}
	if ev.HasParent {
		fixed(FieldParent, sp.ParentSpanID() != ev.ParentSpanID, func() { sp.SetParentSpanID(ev.ParentSpanID) })
	}
	if ev.ParentOrigin != lifecycle.OriginUnknown {
		fixed(FieldOrigin, r.Origin != ev.ParentOrigin, func() { r.Origin = ev.ParentOrigin })
	}
	if ev.HasTraceState {
		fixed(FieldTraceState, sp.TraceState().AsRaw() != ev.TraceState, func() { sp.TraceState().FromRaw(ev.TraceState) })
	}
	var start pcommon.Timestamp
	hasStart := false
	switch {
	case ev.Phase == lifecycle.Started:
		start, hasStart = ev.Timestamp, true
	case ended && ev.HasStartTime:
		start, hasStart = ev.StartTime, true
	}
	if hasStart {
		r.StartKnown = true
		fixed(FieldStartTime, sp.StartTimestamp() != start, func() { sp.SetStartTimestamp(start) })
	}
	fixed(FieldTraceFlags, sp.Flags() != uint32(ev.TraceFlags), func() { sp.SetFlags(uint32(ev.TraceFlags)) })
	kind := lifecycle.Kind(ev.Type)
	fixed(FieldType, sp.Kind() != kind, func() { sp.SetKind(kind) })
	changeable(FieldResource, func() {
		rs := r.Draft.ResourceSpans().At(0)
		ev.Resource.CopyTo(rs.Resource())
		rs.SetSchemaUrl(ev.ResourceSchemaURL)
		ss := rs.ScopeSpans().At(0)
		ev.Scope.CopyTo(ss.Scope())
		ss.SetSchemaUrl(ev.ScopeSchemaURL)
	})

	attrs := sp.Attributes()
	ev.Attributes.Range(func(k string, v pcommon.Value) bool {
		if cur, ok := r.AttrStamps[k]; in.replaces(cur, ok) {
			r.AttrStamps[k] = in
			v.CopyTo(attrs.PutEmpty(k))
		}
		return true
	})

	switch {
	case firstEnded:
		sp.SetEndTimestamp(ev.Timestamp)
		rl := r.Ended.ResourceLogs().AppendEmpty()
		ev.Resource.CopyTo(rl.Resource())
		rl.SetSchemaUrl(ev.ResourceSchemaURL)
		sl := rl.ScopeLogs().AppendEmpty()
		ev.Scope.CopyTo(sl.Scope())
		sl.SetSchemaUrl(ev.ScopeSchemaURL)
		ev.Raw.CopyTo(sl.LogRecords().AppendEmpty())
		r.EndedTS = ev.Timestamp
		r.EndedAt = now
	case ended:
		// A non-conflicting later ended event: only the keys the first lacked change.
		stored := r.endedRecord().Attributes()
		ev.Raw.Attributes().Range(func(k string, v pcommon.Value) bool {
			if _, ok := stored.Get(k); !ok {
				v.CopyTo(stored.PutEmpty(k))
			}
			return true
		})
	}
	if ended {
		setStatus(sp.Status(), r.endedRecord().Attributes())
	}
	return res
}

// setStatus derives the span status from the merged ended record's
// attributes, so it doesn't depend on the order ended events arrive in. A
// description applies only to an Error status.
func setStatus(status ptrace.Status, attrs pcommon.Map) {
	code := statusCode(attrs)
	status.SetCode(code)
	status.SetMessage("")
	if v, ok := attrs.Get(lifecycle.AttrStatusDescription); ok && code == ptrace.StatusCodeError {
		status.SetMessage(v.AsString())
	}
}

// statusCode returns the span status code that the attributes of an ended
// event give, UNSET if they have no usable one.
func statusCode(attrs pcommon.Map) ptrace.StatusCode {
	if v, ok := attrs.Get(lifecycle.AttrStatusCode); ok {
		switch v.AsString() {
		case "OK":
			return ptrace.StatusCodeOk
		case "ERROR":
			return ptrace.StatusCodeError
		}
	}
	return ptrace.StatusCodeUnset
}
