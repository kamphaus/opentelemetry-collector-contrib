// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package state

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/plogtest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/ptracetest"
)

func requireRecordsEqual(t *testing.T, want, got *Record) {
	t.Helper()
	require.NoError(t, ptracetest.CompareTraces(want.Draft, got.Draft))
	require.NoError(t, plogtest.CompareLogs(want.Ended, got.Ended))
	assert.Equal(t, want.HasEnded(), got.HasEnded())
	assert.Equal(t, want.AttrStamps, got.AttrStamps)
	assert.Equal(t, want.FieldStamps, got.FieldStamps)
	assert.Equal(t, want.Origin, got.Origin)
	assert.Equal(t, want.EndedTS, got.EndedTS)
	assert.Equal(t, want.StartKnown, got.StartKnown)
	assert.Equal(t, want.EarliestTS, got.EarliestTS)
	for name, pair := range map[string][2]time.Time{
		"EndedAt":     {want.EndedAt, got.EndedAt},
		"LastSeen":    {want.LastSeen, got.LastSeen},
		"AbandonedAt": {want.AbandonedAt, got.AbandonedAt},
	} {
		assert.True(t, pair[0].Equal(pair[1]), name)
		assert.Equal(t, pair[0].IsZero(), pair[1].IsZero(), name)
	}
}

func TestRecordRoundTrip(t *testing.T) {
	r, _ := merge(t, restartSeq, 1)
	r.Origin = lifecycle.OriginRemote
	r.AbandonedAt = testNow.Add(time.Hour)
	require.NotEmpty(t, r.AttrStamps)
	require.NotEmpty(t, r.FieldStamps)

	b, err := EncodeRecord(r)
	require.NoError(t, err)
	got, err := DecodeRecord(b)
	require.NoError(t, err)
	requireRecordsEqual(t, r, got)
	assert.True(t, got.HasEnded())
}

func TestRecordRoundTripNoEnded(t *testing.T) {
	r, _ := merge(t, restartSeq[:1], 1)
	require.False(t, r.HasEnded())
	require.True(t, r.EndedAt.IsZero())
	require.True(t, r.AbandonedAt.IsZero())

	b, err := EncodeRecord(r)
	require.NoError(t, err)
	got, err := DecodeRecord(b)
	require.NoError(t, err)
	requireRecordsEqual(t, r, got)
	assert.False(t, got.HasEnded())
	assert.True(t, got.EndedAt.IsZero())
	assert.True(t, got.AbandonedAt.IsZero())
}

func TestRecordRoundTripEmptyMaps(t *testing.T) {
	r := NewRecord(restartSeq[0].event(t))
	r.AttrStamps = nil
	r.FieldStamps = nil
	b, err := EncodeRecord(r)
	require.NoError(t, err)
	got, err := DecodeRecord(b)
	require.NoError(t, err)
	assert.NotNil(t, got.AttrStamps)
	assert.NotNil(t, got.FieldStamps)
	assert.Empty(t, got.AttrStamps)
	assert.Empty(t, got.FieldStamps)
	assert.Equal(t, plog.NewLogs().LogRecordCount(), got.Ended.LogRecordCount())
}

func TestTombstoneRoundTrip(t *testing.T) {
	ts := Tombstone{EmittedAt: testNow, Deadline: testNow.Add(time.Hour)}
	b, err := EncodeTombstone(ts)
	require.NoError(t, err)
	got, err := DecodeTombstone(b)
	require.NoError(t, err)
	assert.True(t, ts.EmittedAt.Equal(got.EmittedAt))
	assert.True(t, ts.Deadline.Equal(got.Deadline))

	b, err = EncodeTombstone(Tombstone{})
	require.NoError(t, err)
	got, err = DecodeTombstone(b)
	require.NoError(t, err)
	assert.True(t, got.EmittedAt.IsZero())
	assert.True(t, got.Deadline.IsZero())
}

func TestDecodeUnknownVersion(t *testing.T) {
	_, err := DecodeRecord([]byte(`{"v":2,"kind":"record"}`))
	require.Error(t, err)
	_, err = DecodeTombstone([]byte(`{"v":2,"kind":"tombstone"}`))
	require.Error(t, err)
}

func TestDecodeWrongKind(t *testing.T) {
	r, _ := merge(t, restartSeq, 1)
	rb, err := EncodeRecord(r)
	require.NoError(t, err)
	tb, err := EncodeTombstone(Tombstone{EmittedAt: testNow, Deadline: testNow})
	require.NoError(t, err)

	_, err = DecodeTombstone(rb)
	require.Error(t, err)
	_, err = DecodeRecord(tb)
	require.Error(t, err)
}

func TestDecodeGarbage(t *testing.T) {
	for _, in := range []string{
		``, `not json`, `null`, `[]`, `{}`,
		`{"v":1,"kind":"record"}`,
		`{"v":1,"kind":"record","draft":"AAAA"}`,
		`{"v":1,"kind":"record","draft":"!!!"}`,
		`{"v":1,"kind":"record","draft":"","ended":"/w=="}`,
		`{"v":1,"kind":"tombstone","emitted_at":"yesterday"}`,
	} {
		assert.NotPanics(t, func() {
			_, err := DecodeRecord([]byte(in))
			assert.Error(t, err, in)
			_, err = DecodeTombstone([]byte(in))
			assert.Error(t, err, in)
		}, in)
	}
}

// withEnded returns the encoding of a valid record without an ended event,
// with its ended payload replaced by ended.
func withEnded(t *testing.T, ended []byte) []byte {
	t.Helper()
	b, err := EncodeRecord(NewRecord(restartSeq[0].event(t)))
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(b, &m))
	m["ended"] = ended
	b, err = json.Marshal(m)
	require.NoError(t, err)
	return b
}

func TestDecodeRecordEndedShape(t *testing.T) {
	marshal := func(ld plog.Logs) []byte {
		b, err := (&plog.ProtoMarshaler{}).MarshalLogs(ld)
		require.NoError(t, err)
		return b
	}
	for name, tc := range map[string]struct {
		build func(ld plog.Logs)
		ok    bool
	}{
		"empty": {build: func(plog.Logs) {}, ok: true},
		"one record": {
			build: func(ld plog.Logs) {
				ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			},
			ok: true,
		},
		"two records": {
			build: func(ld plog.Logs) {
				lrs := ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords()
				lrs.AppendEmpty()
				lrs.AppendEmpty()
			},
		},
		"empty scope then record": {
			build: func(ld plog.Logs) {
				sls := ld.ResourceLogs().AppendEmpty().ScopeLogs()
				sls.AppendEmpty()
				sls.AppendEmpty().LogRecords().AppendEmpty()
			},
		},
		"two scopes": {
			build: func(ld plog.Logs) {
				sls := ld.ResourceLogs().AppendEmpty().ScopeLogs()
				sls.AppendEmpty().LogRecords().AppendEmpty()
				sls.AppendEmpty().LogRecords().AppendEmpty()
			},
		},
		"empty resource then record": {
			build: func(ld plog.Logs) {
				ld.ResourceLogs().AppendEmpty()
				ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty().LogRecords().AppendEmpty()
			},
		},
		"empty resource": {
			build: func(ld plog.Logs) { ld.ResourceLogs().AppendEmpty() },
		},
		"empty scope": {
			build: func(ld plog.Logs) { ld.ResourceLogs().AppendEmpty().ScopeLogs().AppendEmpty() },
		},
	} {
		t.Run(name, func(t *testing.T) {
			ld := plog.NewLogs()
			tc.build(ld)
			var got *Record
			var err error
			require.NotPanics(t, func() { got, err = DecodeRecord(withEnded(t, marshal(ld))) })
			if !tc.ok {
				require.ErrorContains(t, err, "decode ended: want no record or exactly one")
				return
			}
			require.NoError(t, err)
			// Merging an ended event into the decoded record must not panic.
			ev := restartSeq[len(restartSeq)-1].event(t)
			assert.NotPanics(t, func() { got.Merge(ev, testNow) })
		})
	}
}

func TestDecodeRecordBadEndedPayload(t *testing.T) {
	_, err := DecodeRecord(withEnded(t, []byte{0xff}))
	require.ErrorContains(t, err, "decode ended")
	assert.NotContains(t, err.Error(), "want no record")
}

func TestStoredFormatNames(t *testing.T) {
	b, err := json.Marshal(map[string]Stamp{"k": {TS: 5, FromEnded: true}})
	require.NoError(t, err)
	assert.JSONEq(t, `{"k":{"ts":5,"from_ended":true}}`, string(b))

	r := NewRecord(restartSeq[0].event(t))
	r.Origin = lifecycle.OriginRemote
	b, err = EncodeRecord(r)
	require.NoError(t, err)
	var m map[string]any
	require.NoError(t, json.Unmarshal(b, &m))
	assert.Equal(t, float64(3), m["origin"])
}

func TestTombstoneRoundTripForwarded(t *testing.T) {
	b, err := EncodeTombstone(Tombstone{EmittedAt: testNow, Deadline: testNow.Add(time.Hour), Forwarded: true})
	require.NoError(t, err)
	got, err := DecodeTombstone(b)
	require.NoError(t, err)
	assert.True(t, got.Forwarded)
}

// TestDecodeTombstoneWithoutForwarded decodes a tombstone as stored before
// the connector could receive exported spans.
func TestDecodeTombstoneWithoutForwarded(t *testing.T) {
	const stored = `{"v":1,"kind":"tombstone","emitted_at":"2026-11-30T12:00:00Z","deadline":"2026-11-30T13:00:00Z"}`
	got, err := DecodeTombstone([]byte(stored))
	require.NoError(t, err)
	assert.Equal(t, Tombstone{EmittedAt: testNow, Deadline: testNow.Add(time.Hour)}, got)
	assert.False(t, got.Forwarded, "counts as emitted by the connector")

	b, err := EncodeTombstone(got)
	require.NoError(t, err)
	assert.JSONEq(t, stored, string(b), "the stored form is unchanged")
}
