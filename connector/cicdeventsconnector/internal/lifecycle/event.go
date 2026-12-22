// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package lifecycle parses CI/CD lifecycle log records into stateless events.
package lifecycle // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"

import (
	"encoding/hex"
	"errors"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

// Lifecycle event names.
const (
	EventPipelineRunStarted  = "cicd.server.pipeline.run.started"
	EventPipelineRunProgress = "cicd.server.pipeline.run.progress"
	EventPipelineRunEnded    = "cicd.server.pipeline.run.ended"
	EventTaskStarted         = "cicd.pipeline.task.started"
	EventTaskProgress        = "cicd.pipeline.task.progress"
	EventTaskEnded           = "cicd.pipeline.task.ended"
)

// Special attribute keys, never copied to span attributes.
const (
	AttrEventName         = "event.name"
	AttrSpanName          = "cicd.span.name"
	AttrSpanParentID      = "cicd.span.parent.id"
	AttrSpanTraceState    = "cicd.span.trace_state"
	AttrSpanStartTime     = "cicd.span.start_time"
	AttrSpanParentOrigin  = "otel.span.parent.origin"
	AttrStatusCode        = "otel.status_code"
	AttrStatusDescription = "otel.status_description"
	AttrPipelineRunState  = "cicd.pipeline.run.state"
)

// SpanType is the kind of CI/CD span an event belongs to.
type SpanType uint8

// Span types.
const (
	PipelineRun SpanType = iota
	TaskRun
)

// String returns the name of the span definition in the semantic conventions.
func (t SpanType) String() string {
	if t == PipelineRun {
		return "cicd.server.pipeline.run"
	}
	return "cicd.pipeline.task"
}

// Phase is the lifecycle phase of an event.
type Phase uint8

// Phases.
const (
	Started Phase = iota
	Progress
	Ended
)

// Origin is the value of otel.span.parent.origin.
type Origin uint8

// Origins. The values are persisted in the stored span state: never change
// or reuse them.
const (
	OriginUnknown Origin = 0 // attribute absent or invalid
	OriginNone    Origin = 1
	OriginLocal   Origin = 2
	OriginRemote  Origin = 3
)

// Event is a parsed lifecycle log record.
type Event struct {
	TraceID    pcommon.TraceID
	SpanID     pcommon.SpanID
	TraceFlags uint8
	Type       SpanType
	Phase      Phase
	Timestamp  pcommon.Timestamp

	Name    string
	HasName bool

	ParentSpanID pcommon.SpanID
	HasParent    bool
	ParentOrigin Origin

	TraceState    string
	HasTraceState bool

	StartTime    pcommon.Timestamp
	HasStartTime bool

	// Attributes holds span attributes only, with special keys removed.
	Attributes pcommon.Map

	Resource          pcommon.Resource
	ResourceSchemaURL string
	Scope             pcommon.InstrumentationScope
	ScopeSchemaURL    string

	// Raw is a copy of the source record, used for the ended snapshot.
	Raw plog.LogRecord
}

// InvalidField describes a special attribute that was present but unusable.
type InvalidField struct {
	Key    string
	Reason string
}

// ErrNoTraceContext is returned for lifecycle events lacking a trace ID or span ID.
var ErrNoTraceContext = errors.New("log record has no trace ID or span ID")

type eventKind struct {
	typ   SpanType
	phase Phase
}

var eventKinds = map[string]eventKind{
	EventPipelineRunStarted:  {PipelineRun, Started},
	EventPipelineRunProgress: {PipelineRun, Progress},
	EventPipelineRunEnded:    {PipelineRun, Ended},
	EventTaskStarted:         {TaskRun, Started},
	EventTaskProgress:        {TaskRun, Progress},
	EventTaskEnded:           {TaskRun, Ended},
}

// Kind returns the span kind used for spans of the given type.
func Kind(t SpanType) ptrace.SpanKind {
	if t == PipelineRun {
		return ptrace.SpanKindServer
	}
	return ptrace.SpanKindInternal
}

// TypeOfKind returns the span type whose spans have the given kind, the
// inverse of Kind.
func TypeOfKind(k ptrace.SpanKind) SpanType {
	if k == ptrace.SpanKindServer {
		return PipelineRun
	}
	return TaskRun
}

func eventName(lr plog.LogRecord) string {
	if n := lr.EventName(); n != "" {
		return n
	}
	if v, ok := lr.Attributes().Get(AttrEventName); ok && v.Type() == pcommon.ValueTypeStr {
		return v.Str()
	}
	return ""
}

// Parse converts a log record into a lifecycle Event. ok is false, with a nil
// error, when the record is not a lifecycle event. Unusable special attributes
// are reported in invalid and otherwise ignored.
//
// The event timestamp is the record's Timestamp, else its ObservedTimestamp,
// else received. In the last case a resent event gets a new timestamp, so
// receiving it again isn't idempotent.
func Parse(res pcommon.Resource, resURL string, scope pcommon.InstrumentationScope, scopeURL string, lr plog.LogRecord, received pcommon.Timestamp) (ev Event, ok bool, invalid []InvalidField, err error) {
	kind, isLifecycle := eventKinds[eventName(lr)]
	if !isLifecycle {
		return Event{}, false, nil, nil
	}
	if lr.TraceID().IsEmpty() || lr.SpanID().IsEmpty() {
		return Event{}, false, nil, ErrNoTraceContext
	}

	ev = Event{
		TraceID:           lr.TraceID(),
		SpanID:            lr.SpanID(),
		TraceFlags:        uint8(lr.Flags() & 0xff),
		Type:              kind.typ,
		Phase:             kind.phase,
		Timestamp:         lr.Timestamp(),
		Attributes:        pcommon.NewMap(),
		Resource:          pcommon.NewResource(),
		ResourceSchemaURL: resURL,
		Scope:             pcommon.NewInstrumentationScope(),
		ScopeSchemaURL:    scopeURL,
		Raw:               plog.NewLogRecord(),
	}
	if ev.Timestamp == 0 {
		ev.Timestamp = lr.ObservedTimestamp()
	}
	if ev.Timestamp == 0 {
		ev.Timestamp = received
	}
	res.CopyTo(ev.Resource)
	scope.CopyTo(ev.Scope)
	lr.CopyTo(ev.Raw)

	bad := func(key, reason string) { invalid = append(invalid, InvalidField{Key: key, Reason: reason}) }

	lr.Attributes().Range(func(k string, v pcommon.Value) bool {
		switch k {
		case AttrEventName, AttrPipelineRunState, AttrStatusDescription:
		case AttrSpanName:
			if v.Type() != pcommon.ValueTypeStr {
				bad(k, "not a string")
				break
			}
			ev.Name, ev.HasName = v.Str(), true
		case AttrSpanTraceState:
			if v.Type() != pcommon.ValueTypeStr {
				bad(k, "not a string")
				break
			}
			ev.TraceState, ev.HasTraceState = v.Str(), true
		case AttrSpanParentID:
			if v.Type() != pcommon.ValueTypeStr {
				bad(k, "not a string")
				break
			}
			b, derr := hex.DecodeString(v.Str())
			if derr != nil || len(b) != len(ev.ParentSpanID) {
				bad(k, "not a 16-character hex span ID")
				break
			}
			copy(ev.ParentSpanID[:], b)
			ev.HasParent = true
		case AttrSpanStartTime:
			if v.Type() != pcommon.ValueTypeInt || v.Int() < 0 {
				bad(k, "not a non-negative integer")
				break
			}
			ev.StartTime, ev.HasStartTime = pcommon.Timestamp(v.Int()), true
		case AttrSpanParentOrigin:
			switch v.AsString() {
			case "none":
				ev.ParentOrigin = OriginNone
			case "local":
				ev.ParentOrigin = OriginLocal
			case "remote":
				ev.ParentOrigin = OriginRemote
			default:
				bad(k, "not one of none, local, remote")
			}
		case AttrStatusCode:
			// The span status is derived from the merged ended record, see
			// state.Record.Merge; only an unusable value is reported here.
			if s := v.AsString(); s != "OK" && s != "ERROR" {
				bad(k, "not one of OK, ERROR")
			}
		default:
			v.CopyTo(ev.Attributes.PutEmpty(k))
		}
		return true
	})
	return ev, true, invalid, nil
}
