// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package state // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"

import (
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
)

const (
	codecVersion  = 1
	kindRecord    = "record"
	kindTombstone = "tombstone"
)

// envelope is the stored form of a record or a tombstone. Fields not used by
// the kind are omitted. Every field has an explicit JSON name, so renaming a
// Go field doesn't change the stored format.
type envelope struct {
	Version int    `json:"v"`
	Kind    string `json:"kind"`

	// Record fields. Draft and Ended are protobuf encoded.
	Draft       []byte            `json:"draft,omitempty"`
	AttrStamps  map[string]Stamp  `json:"attr_stamps,omitempty"`
	FieldStamps map[string]Stamp  `json:"field_stamps,omitempty"`
	Origin      lifecycle.Origin  `json:"origin,omitempty"`
	Ended       []byte            `json:"ended,omitempty"`
	EndedTS     pcommon.Timestamp `json:"ended_ts,omitempty"`
	EndedAt     time.Time         `json:"ended_at,omitzero"`
	StartKnown  bool              `json:"start_known,omitempty"`
	EarliestTS  pcommon.Timestamp `json:"earliest_ts,omitempty"`
	LastSeen    time.Time         `json:"last_seen,omitzero"`
	AbandonedAt time.Time         `json:"abandoned_at,omitzero"`

	// Tombstone fields.
	EmittedAt time.Time `json:"emitted_at,omitzero"`
	Deadline  time.Time `json:"deadline,omitzero"`
	Forwarded bool      `json:"forwarded,omitempty"`
}

func decodeEnvelope(b []byte, kind string) (*envelope, error) {
	var e envelope
	if err := json.Unmarshal(b, &e); err != nil {
		return nil, fmt.Errorf("decode %s: %w", kind, err)
	}
	if e.Version != codecVersion {
		return nil, fmt.Errorf("decode %s: unsupported version %d", kind, e.Version)
	}
	if e.Kind != kind {
		return nil, fmt.Errorf("decode %s: unexpected kind %q", kind, e.Kind)
	}
	return &e, nil
}

// EncodeRecord encodes r for storage.
func EncodeRecord(r *Record) ([]byte, error) {
	draft, err := (&ptrace.ProtoMarshaler{}).MarshalTraces(r.Draft)
	if err != nil {
		return nil, fmt.Errorf("encode draft: %w", err)
	}
	ended, err := (&plog.ProtoMarshaler{}).MarshalLogs(r.Ended)
	if err != nil {
		return nil, fmt.Errorf("encode ended: %w", err)
	}
	return json.Marshal(envelope{
		Version:     codecVersion,
		Kind:        kindRecord,
		Draft:       draft,
		AttrStamps:  r.AttrStamps,
		FieldStamps: r.FieldStamps,
		Origin:      r.Origin,
		Ended:       ended,
		EndedTS:     r.EndedTS,
		EndedAt:     r.EndedAt,
		StartKnown:  r.StartKnown,
		EarliestTS:  r.EarliestTS,
		LastSeen:    r.LastSeen,
		AbandonedAt: r.AbandonedAt,
	})
}

// DecodeRecord decodes a record encoded by EncodeRecord.
func DecodeRecord(b []byte) (*Record, error) {
	e, err := decodeEnvelope(b, kindRecord)
	if err != nil {
		return nil, err
	}
	draft, err := (&ptrace.ProtoUnmarshaler{}).UnmarshalTraces(e.Draft)
	if err != nil {
		return nil, fmt.Errorf("decode draft: %w", err)
	}
	// Merge relies on the draft holding exactly one span.
	if draft.ResourceSpans().Len() != 1 || draft.ResourceSpans().At(0).ScopeSpans().Len() != 1 ||
		draft.ResourceSpans().At(0).ScopeSpans().At(0).Spans().Len() != 1 {
		return nil, errors.New("decode draft: want exactly one span")
	}
	ended, err := (&plog.ProtoUnmarshaler{}).UnmarshalLogs(e.Ended)
	if err != nil {
		return nil, fmt.Errorf("decode ended: %w", err)
	}
	// Merge and endedRecord rely on ended being empty or holding exactly one
	// ResourceLogs, ScopeLogs and LogRecord.
	if rls := ended.ResourceLogs(); rls.Len() != 0 && (rls.Len() != 1 || rls.At(0).ScopeLogs().Len() != 1 ||
		rls.At(0).ScopeLogs().At(0).LogRecords().Len() != 1) {
		return nil, errors.New("decode ended: want no record or exactly one")
	}
	if e.AttrStamps == nil {
		e.AttrStamps = map[string]Stamp{}
	}
	if e.FieldStamps == nil {
		e.FieldStamps = map[string]Stamp{}
	}
	return &Record{
		Draft:       draft,
		AttrStamps:  e.AttrStamps,
		FieldStamps: e.FieldStamps,
		Origin:      e.Origin,
		Ended:       ended,
		EndedTS:     e.EndedTS,
		EndedAt:     e.EndedAt,
		StartKnown:  e.StartKnown,
		EarliestTS:  e.EarliestTS,
		LastSeen:    e.LastSeen,
		AbandonedAt: e.AbandonedAt,
	}, nil
}

// EncodeTombstone encodes t for storage.
func EncodeTombstone(t Tombstone) ([]byte, error) {
	return json.Marshal(envelope{
		Version:   codecVersion,
		Kind:      kindTombstone,
		EmittedAt: t.EmittedAt,
		Deadline:  t.Deadline,
		Forwarded: t.Forwarded,
	})
}

// DecodeTombstone decodes a tombstone encoded by EncodeTombstone.
func DecodeTombstone(b []byte) (Tombstone, error) {
	e, err := decodeEnvelope(b, kindTombstone)
	if err != nil {
		return Tombstone{}, err
	}
	return Tombstone{EmittedAt: e.EmittedAt, Deadline: e.Deadline, Forwarded: e.Forwarded}, nil
}
