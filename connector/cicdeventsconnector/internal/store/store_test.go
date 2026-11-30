// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
)

func newClient() storage.Client {
	return storagetest.NewInMemoryClient(component.KindConnector, component.MustNewID("cicdevents"), "")
}

func testRecord(t *testing.T, spanByte byte, name string) (string, *state.Record) {
	t.Helper()
	lr := plog.NewLogRecord()
	lr.SetEventName(lifecycle.EventTaskStarted)
	lr.SetTraceID(pcommon.TraceID{1})
	lr.SetSpanID(pcommon.SpanID{spanByte})
	lr.SetTimestamp(100)
	lr.Attributes().PutStr(lifecycle.AttrSpanName, name)
	ev, ok, _, err := lifecycle.Parse(pcommon.NewResource(), "", pcommon.NewInstrumentationScope(), "", lr, 100)
	require.NoError(t, err)
	require.True(t, ok)
	r := state.NewRecord(ev)
	r.Merge(ev, time.Unix(10, 0).UTC())
	return SpanKey(ev.TraceID, ev.SpanID), r
}

func encoded(t *testing.T, e Entry) []byte {
	t.Helper()
	var b []byte
	var err error
	if e.Record != nil {
		b, err = state.EncodeRecord(e.Record)
	} else {
		b, err = state.EncodeTombstone(*e.Tombstone)
	}
	require.NoError(t, err)
	return b
}

func TestSpanKey(t *testing.T) {
	tid := pcommon.TraceID{0x01, 0x02, 15: 0xff}
	sid := pcommon.SpanID{0xab, 7: 0xcd}
	assert.Equal(t, "span/010200000000000000000000000000ffab000000000000cd", SpanKey(tid, sid))
}

func TestCommitAndOpen(t *testing.T) {
	ctx := t.Context()
	client := newClient()
	s, entries, _, err := Open(ctx, client)
	require.NoError(t, err)
	assert.Empty(t, entries)

	k1, r1 := testRecord(t, 1, "a")
	k2, r2 := testRecord(t, 2, "b")
	k3 := SpanKey(pcommon.TraceID{1}, pcommon.SpanID{3})
	ts := &state.Tombstone{EmittedAt: time.Unix(20, 0).UTC(), Deadline: time.Unix(3620, 0).UTC()}
	puts := map[string]Entry{k1: {Record: r1}, k2: {Record: r2}, k3: {Tombstone: ts}}
	require.NoError(t, s.Commit(ctx, puts, nil))

	_, got, _, err := Open(ctx, client)
	require.NoError(t, err)
	require.Len(t, got, 3)
	for k, want := range puts {
		require.Contains(t, got, k)
		assert.Equal(t, encoded(t, want), encoded(t, got[k]), k)
	}
	assert.Nil(t, got[k1].Tombstone)
	assert.Nil(t, got[k3].Record)
	assert.Equal(t, *ts, *got[k3].Tombstone)
}

func TestCommitDelete(t *testing.T) {
	ctx := t.Context()
	client := newClient()
	s, _, _, err := Open(ctx, client)
	require.NoError(t, err)
	k1, r1 := testRecord(t, 1, "a")
	k2, r2 := testRecord(t, 2, "b")
	require.NoError(t, s.Commit(ctx, map[string]Entry{k1: {Record: r1}, k2: {Record: r2}}, nil))

	require.NoError(t, s.Commit(ctx, nil, []string{k1}))

	v, err := client.Get(ctx, k1)
	require.NoError(t, err)
	assert.Nil(t, v)
	var index []string
	b, err := client.Get(ctx, indexKey)
	require.NoError(t, err)
	require.NoError(t, json.Unmarshal(b, &index))
	assert.Equal(t, []string{k2}, index)

	_, got, _, err := Open(ctx, client)
	require.NoError(t, err)
	assert.Len(t, got, 1)
	assert.Contains(t, got, k2)
}

func TestOpenMissingKey(t *testing.T) {
	ctx := t.Context()
	client := newClient()
	k1, r1 := testRecord(t, 1, "a")
	missing := SpanKey(pcommon.TraceID{9}, pcommon.SpanID{9})
	require.NoError(t, client.Set(ctx, k1, encoded(t, Entry{Record: r1})))
	b, err := json.Marshal([]string{k1, missing})
	require.NoError(t, err)
	require.NoError(t, client.Set(ctx, indexKey, b))

	s, got, _, err := Open(ctx, client)
	require.NoError(t, err)
	assert.Len(t, got, 1)
	assert.Contains(t, got, k1)
	assert.Equal(t, map[string]struct{}{k1: {}}, s.index)
}

func TestOpenUndecodableValue(t *testing.T) {
	ctx := t.Context()
	client := newClient()
	k1, r1 := testRecord(t, 1, "a")
	bad := SpanKey(pcommon.TraceID{1}, pcommon.SpanID{2})
	require.NoError(t, client.Set(ctx, k1, encoded(t, Entry{Record: r1})))
	require.NoError(t, client.Set(ctx, bad, []byte("garbage")))
	b, err := json.Marshal([]string{k1, bad})
	require.NoError(t, err)
	require.NoError(t, client.Set(ctx, indexKey, b))

	s, got, skipped, err := Open(ctx, client)
	require.NoError(t, err)
	assert.Len(t, got, 1)
	assert.Contains(t, got, k1)
	require.Len(t, skipped, 1)
	assert.Error(t, skipped[bad])
	assert.Equal(t, map[string]struct{}{k1: {}}, s.index)

	// The next commit that changes the key set drops the key from the stored index.
	k3, r3 := testRecord(t, 3, "c")
	require.NoError(t, s.Commit(ctx, map[string]Entry{k3: {Record: r3}}, nil))
	b, err = client.Get(ctx, indexKey)
	require.NoError(t, err)
	var index []string
	require.NoError(t, json.Unmarshal(b, &index))
	assert.ElementsMatch(t, []string{k1, k3}, index)
}

func TestOpenGetError(t *testing.T) {
	ctx := t.Context()
	inner := newClient()
	k1, r1 := testRecord(t, 1, "a")
	s, _, _, err := Open(ctx, inner)
	require.NoError(t, err)
	require.NoError(t, s.Commit(ctx, map[string]Entry{k1: {Record: r1}}, nil))

	_, _, _, err = Open(ctx, &getErrClient{Client: inner, key: indexKey})
	require.ErrorContains(t, err, "boom")
	_, _, _, err = Open(ctx, &getErrClient{Client: inner, key: k1})
	require.ErrorContains(t, err, "boom")
}

// getErrClient fails Get for one key.
type getErrClient struct {
	storage.Client
	key string
}

func (c *getErrClient) Get(ctx context.Context, key string) ([]byte, error) {
	if key == c.key {
		return nil, errors.New("boom")
	}
	return c.Client.Get(ctx, key)
}

func TestCommitIndexOnlyWhenKeySetChanges(t *testing.T) {
	ctx := t.Context()
	rec := &recordingClient{Client: newClient()}
	s, _, _, err := Open(ctx, rec)
	require.NoError(t, err)
	k1, r1 := testRecord(t, 1, "a")
	require.NoError(t, s.Commit(ctx, map[string]Entry{k1: {Record: r1}}, nil))
	require.Len(t, rec.batches, 1)
	assert.Equal(t, []string{k1, indexKey}, rec.batches[0])

	require.NoError(t, s.Commit(ctx, map[string]Entry{k1: {Record: r1}}, nil))
	require.Len(t, rec.batches, 2)
	assert.Equal(t, []string{k1}, rec.batches[1])
}

func TestCommitBatchError(t *testing.T) {
	ctx := t.Context()
	fc := &recordingClient{Client: newClient()}
	s, _, _, err := Open(ctx, fc)
	require.NoError(t, err)
	k1, r1 := testRecord(t, 1, "a")
	require.NoError(t, s.Commit(ctx, map[string]Entry{k1: {Record: r1}}, nil))
	before := map[string]struct{}{k1: {}}
	require.Equal(t, before, s.index)

	fc.err = errors.New("boom")
	k2, r2 := testRecord(t, 2, "b")
	require.ErrorContains(t, s.Commit(ctx, map[string]Entry{k2: {Record: r2}}, []string{k1}), "boom")
	assert.Equal(t, before, s.index)

	fc.err = nil
	require.NoError(t, s.Commit(ctx, nil, []string{k1}))
	assert.Empty(t, s.index)
}

func TestCommitRejectsInvalidEntry(t *testing.T) {
	s, _, _, err := Open(t.Context(), newClient())
	require.NoError(t, err)
	k1, r1 := testRecord(t, 1, "a")
	require.Error(t, s.Commit(t.Context(), map[string]Entry{k1: {}}, nil))
	require.Error(t, s.Commit(t.Context(), map[string]Entry{k1: {Record: r1, Tombstone: &state.Tombstone{}}}, nil))
	assert.Empty(t, s.index)
}

// recordingClient records the keys of each Batch call and can make Batch fail.
type recordingClient struct {
	storage.Client
	err     error
	batches [][]string
}

func (c *recordingClient) Batch(ctx context.Context, ops ...*storage.Operation) error {
	if c.err != nil {
		return c.err
	}
	keys := make([]string, 0, len(ops))
	for _, op := range ops {
		keys = append(keys, op.Key)
	}
	c.batches = append(c.batches, keys)
	return c.Client.Batch(ctx, ops...)
}
