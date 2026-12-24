// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package state // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"

import (
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
)

// Span flag bits from the OTLP span flags: the low byte holds the W3C trace
// flags.
const (
	spanFlagsTraceMask uint32 = 0xff
	spanFlagsHasRemote uint32 = 0x100
	spanFlagsIsRemote  uint32 = 0x200
)

// error.type is set to abandoned on an abandoned span if no event carried it.
const (
	attrErrorType      = "error.type"
	errorTypeAbandoned = "abandoned"
)

// AttrLastSeen is the attribute holding the collector time of the span's last
// event, in nanoseconds since the UNIX epoch. Snapshots have it, and so do
// abandoned spans if snapshots are enabled.
const AttrLastSeen = "cicd.span.last_seen"

// BuildSpan returns a new ResourceSpans holding the span r describes, without
// modifying r. startFallback is true when no event gave the start time and
// the earliest event timestamp was used instead. inconsistencies holds
// "start_time" when the start is after the end; both values are kept. If no
// event gave the span name (see HasName), the span type is used as the name.
//
// A record without an ended event is built as abandoned: the caller must have
// set AbandonedAt. If it didn't, the span is still built, with end time 0.
func (r *Record) BuildSpan(abandonedTimeout time.Duration) (rs ptrace.ResourceSpans, startFallback bool, inconsistencies []string) {
	rs, s, startFallback := r.buildCommon()

	if !r.HasEnded() {
		if r.AbandonedAt.IsZero() {
			s.SetEndTimestamp(0)
		} else {
			s.SetEndTimestamp(pcommon.NewTimestampFromTime(r.AbandonedAt))
		}
		s.Status().SetCode(ptrace.StatusCodeError)
		s.Status().SetMessage("no ended event within " + abandonedTimeout.String())
		// The result isn't known, so it is kept if an event carried it and
		// never added.
		if _, ok := s.Attributes().Get(attrErrorType); !ok {
			s.Attributes().PutStr(attrErrorType, errorTypeAbandoned)
		}
	}

	if s.StartTimestamp() > s.EndTimestamp() {
		inconsistencies = []string{FieldStartTime}
	}
	return rs, startFallback, inconsistencies
}

// BuildSnapshot returns a new ResourceSpans holding a span that hasn't ended as
// it is known so far, without modifying r. Its end time is 0, its status is
// Unset, and AttrLastSeen holds LastSeen. The start time and name fallbacks are
// those of BuildSpan.
func (r *Record) BuildSnapshot() ptrace.ResourceSpans {
	rs, s, _ := r.buildCommon()
	s.SetEndTimestamp(0)
	s.Status().SetCode(ptrace.StatusCodeUnset)
	s.Status().SetMessage("")
	r.PutLastSeen(rs)
	return rs
}

// PutLastSeen sets AttrLastSeen on the span in rs, which was built from r. On an
// abandoned span, it can be after the end time: the end time is kept while the
// span is sent again, but events can still arrive.
func (r *Record) PutLastSeen(rs ptrace.ResourceSpans) {
	rs.ScopeSpans().At(0).Spans().At(0).Attributes().PutInt(AttrLastSeen, r.LastSeen.UnixNano())
}

// buildCommon returns a copy of the draft with what BuildSpan and BuildSnapshot
// share: the span's flags, parent, start time and name. s is the span in rs.
func (r *Record) buildCommon() (rs ptrace.ResourceSpans, s ptrace.Span, startFallback bool) {
	rs = ptrace.NewResourceSpans()
	r.Draft.ResourceSpans().At(0).CopyTo(rs)
	s = rs.ScopeSpans().At(0).Spans().At(0)

	flags := s.Flags() & spanFlagsTraceMask
	if r.Origin != lifecycle.OriginUnknown {
		flags |= spanFlagsHasRemote
	}
	if r.Origin == lifecycle.OriginRemote {
		flags |= spanFlagsIsRemote
	}
	s.SetFlags(flags)

	if r.Origin == lifecycle.OriginNone {
		s.SetParentSpanID(pcommon.NewSpanIDEmpty())
	}

	if !r.StartKnown {
		s.SetStartTimestamp(r.EarliestTS)
		startFallback = true
	}

	if !r.HasName() {
		s.SetName(lifecycle.TypeOfKind(s.Kind()).String())
	}
	return rs, s, startFallback
}
