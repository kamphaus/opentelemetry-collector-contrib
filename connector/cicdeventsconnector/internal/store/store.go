// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

// Package store persists span records and tombstones in a storage client.
package store // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/store"

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"

	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
)

// indexKey holds a JSON array of the span keys (records and tombstones) in storage.
const indexKey = "index"

// SpanKey returns the storage key of the span with the given IDs.
func SpanKey(tid pcommon.TraceID, sid pcommon.SpanID) string {
	return "span/" + hex.EncodeToString(tid[:]) + hex.EncodeToString(sid[:])
}

// Entry is the stored state of one span key. Exactly one field is non-nil.
type Entry struct {
	Record    *state.Record
	Tombstone *state.Tombstone
}

func (e Entry) encode() ([]byte, error) {
	switch {
	case e.Record != nil && e.Tombstone == nil:
		return state.EncodeRecord(e.Record)
	case e.Tombstone != nil && e.Record == nil:
		return state.EncodeTombstone(*e.Tombstone)
	default:
		return nil, errors.New("entry must hold exactly one of a record or a tombstone")
	}
}

func decodeEntry(b []byte) (Entry, error) {
	r, rerr := state.DecodeRecord(b)
	if rerr == nil {
		return Entry{Record: r}, nil
	}
	t, terr := state.DecodeTombstone(b)
	if terr == nil {
		return Entry{Tombstone: &t}, nil
	}
	return Entry{}, errors.Join(rerr, terr)
}

// Store wraps a storage client and keeps the index of stored span keys.
type Store struct {
	client storage.Client
	index  map[string]struct{}
}

// Open reads the index and every key it lists. Keys listed in the index but
// missing in storage, and keys whose value can't be decoded, are dropped from
// the in-memory index; the stored index is rewritten by the next Commit that
// changes the key set. The undecodable keys are returned in skipped with
// their decode errors. Only a failure to read storage returns an error.
//
// The stored index may therefore list keys that are missing in storage (see
// Commit); Open tolerates them.
func Open(ctx context.Context, c storage.Client) (s *Store, entries map[string]Entry, skipped map[string]error, err error) {
	s = &Store{client: c, index: map[string]struct{}{}}
	b, err := c.Get(ctx, indexKey)
	if err != nil {
		return nil, nil, nil, fmt.Errorf("read index: %w", err)
	}
	entries = map[string]Entry{}
	skipped = map[string]error{}
	if b == nil {
		return s, entries, skipped, nil
	}
	var keys []string
	if err := json.Unmarshal(b, &keys); err != nil {
		return nil, nil, nil, fmt.Errorf("decode index: %w", err)
	}
	for _, k := range keys {
		v, err := c.Get(ctx, k)
		if err != nil {
			return nil, nil, nil, fmt.Errorf("read %q: %w", k, err)
		}
		if v == nil {
			continue
		}
		e, err := decodeEntry(v)
		if err != nil {
			skipped[k] = err
			continue
		}
		entries[k] = e
		s.index[k] = struct{}{}
	}
	return s, entries, skipped, nil
}

// Commit writes puts and removes deletes in one Batch, together with the
// index when the key set changes. The in-memory index changes only if the
// Batch succeeds.
//
// Deleting a key that Open dropped from the in-memory index (a skipped or
// missing key) doesn't change the key set, so the stored index keeps listing
// it until the next Commit that does change the key set.
func (s *Store) Commit(ctx context.Context, puts map[string]Entry, deletes []string) error {
	index := maps.Clone(s.index)
	ops := make([]*storage.Operation, 0, len(puts)+len(deletes)+1)
	for _, k := range slices.Sorted(maps.Keys(puts)) {
		b, err := puts[k].encode()
		if err != nil {
			return fmt.Errorf("encode %q: %w", k, err)
		}
		ops = append(ops, storage.SetOperation(k, b))
		index[k] = struct{}{}
	}
	for _, k := range deletes {
		ops = append(ops, storage.DeleteOperation(k))
		delete(index, k)
	}
	if !maps.Equal(index, s.index) {
		b, err := json.Marshal(slices.Sorted(maps.Keys(index)))
		if err != nil {
			return fmt.Errorf("encode index: %w", err)
		}
		ops = append(ops, storage.SetOperation(indexKey, b))
	}
	if len(ops) == 0 {
		return nil
	}
	if err := s.client.Batch(ctx, ops...); err != nil {
		return err
	}
	s.index = index
	return nil
}
