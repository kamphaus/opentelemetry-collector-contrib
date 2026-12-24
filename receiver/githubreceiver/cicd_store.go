// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

// cicd_store.go saves the list of open runs in a storage extension, so that it
// survives a restart.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/xpdata"
	"go.uber.org/zap"
)

const (
	// storageName tells this storage apart from others of the same receiver.
	storageName = "cicd_events"
	// storageIndexKey holds a JSON array of the keys of all saved runs, because
	// not every storage extension can list its keys.
	storageIndexKey = "runs"
	// savedRunVersion is the version of the format of savedRun.
	savedRunVersion = 1
)

var errStoreClosed = errors.New("the storage is closed")

// savedRun is the stored form of a runEntry.
type savedRun struct {
	Version int    `json:"version"`
	Owner   string `json:"owner"`
	Repo    string `json:"repo"`
	RunID   int64  `json:"run_id"`
	Attempt int    `json:"attempt"`
	// Resource is a map value in OTLP's JSON format, which keeps the types of
	// the attributes.
	Resource  json.RawMessage     `json:"resource"`
	Added     time.Time           `json:"added"`
	Finished  time.Time           `json:"finished,omitzero"`
	NoPolling bool                `json:"no_polling,omitempty"`
	Run       spanState           `json:"run"`
	Jobs      map[int64]spanState `json:"jobs,omitempty"`
}

// eventStore saves entries of the list of open runs. A nil eventStore saves
// nothing, so the list is only kept in memory.
type eventStore struct {
	client storage.Client
	logger *zap.Logger

	// mu is held during every access to the storage, so that the stored index
	// always is the latest one, and nothing uses the client after it was closed.
	mu     sync.Mutex
	index  map[string]struct{}
	closed bool
}

// newEventStore opens the storage of the receiver in the given extension.
func newEventStore(ctx context.Context, host component.Host, storageID, receiverID component.ID, logger *zap.Logger) (*eventStore, error) {
	ext, ok := host.GetExtensions()[storageID]
	if !ok {
		return nil, fmt.Errorf("storage extension %q not found", storageID)
	}
	storageExt, ok := ext.(storage.Extension)
	if !ok {
		return nil, fmt.Errorf("extension %q is not a storage extension", storageID)
	}
	client, err := storageExt.GetClient(ctx, component.KindReceiver, receiverID, storageName)
	if err != nil {
		return nil, fmt.Errorf("failed to open storage extension %q: %w", storageID, err)
	}
	return &eventStore{client: client, logger: logger, index: map[string]struct{}{}}, nil
}

// load returns all saved entries. An entry that can't be read is removed with a
// warning. It only fails if the index can't be read.
func (s *eventStore) load(ctx context.Context) ([]*runEntry, error) {
	if s == nil {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	value, err := s.client.Get(ctx, storageIndexKey)
	if err != nil {
		return nil, fmt.Errorf("failed to read the index of runs: %w", err)
	}
	if value == nil {
		return nil, nil
	}
	var keys []string
	if err := json.Unmarshal(value, &keys); err != nil {
		return nil, fmt.Errorf("failed to decode the index of runs: %w", err)
	}

	entries := make([]*runEntry, 0, len(keys))
	index := make(map[string]struct{}, len(keys))
	var unreadable []*storage.Operation
	for _, key := range keys {
		entry, err := s.read(ctx, key)
		if err != nil {
			s.logger.Warn("skipping a saved workflow run that can't be read", zap.String("key", key), zap.Error(err))
			unreadable = append(unreadable, storage.DeleteOperation(key))
			continue
		}
		entries = append(entries, entry)
		index[key] = struct{}{}
	}
	s.index = index

	if len(unreadable) > 0 {
		if err := s.writeWithIndex(ctx, index, unreadable...); err != nil {
			s.logger.Warn("failed to remove unreadable workflow runs from the storage", zap.Error(err))
		}
	}
	return entries, nil
}

func (s *eventStore) read(ctx context.Context, key string) (*runEntry, error) {
	value, err := s.client.Get(ctx, key)
	if err != nil {
		return nil, err
	}
	if value == nil {
		return nil, errors.New("not found")
	}
	entry, err := decodeRun(value)
	if err != nil {
		return nil, err
	}
	if storageKey(entry.Key) != key {
		return nil, fmt.Errorf("it holds another run: %s", storageKey(entry.Key))
	}
	return entry, nil
}

// save saves an entry, which must be locked.
func (s *eventStore) save(ctx context.Context, entry *runEntry) error {
	if s == nil {
		return nil
	}
	value, err := encodeRun(entry)
	if err != nil {
		return err
	}
	key := storageKey(entry.Key)

	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	if _, ok := s.index[key]; ok {
		return s.client.Set(ctx, key, value)
	}
	index := maps.Clone(s.index)
	index[key] = struct{}{}
	return s.writeWithIndex(ctx, index, storage.SetOperation(key, value))
}

// remove removes a run. The run's entry must be locked, so that this can't
// remove what is saved for a new entry with the same key.
func (s *eventStore) remove(ctx context.Context, key runKey) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errStoreClosed
	}
	index := maps.Clone(s.index)
	delete(index, storageKey(key))
	return s.writeWithIndex(ctx, index, storage.DeleteOperation(storageKey(key)))
}

// close closes the storage. Whoever saves or removes a run later gets an error.
func (s *eventStore) close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil
	}
	s.closed = true
	return s.client.Close(ctx)
}

// writeWithIndex runs the operations and stores the new index in one batch. The
// store must be locked.
func (s *eventStore) writeWithIndex(ctx context.Context, index map[string]struct{}, ops ...*storage.Operation) error {
	value, err := json.Marshal(slices.Sorted(maps.Keys(index)))
	if err != nil {
		return fmt.Errorf("failed to encode the index of runs: %w", err)
	}
	if err := s.client.Batch(ctx, append(ops, storage.SetOperation(storageIndexKey, value))...); err != nil {
		return err
	}
	s.index = index
	return nil
}

func storageKey(key runKey) string {
	return fmt.Sprintf("run/%d/%d", key.RunID, key.Attempt)
}

func encodeRun(entry *runEntry) ([]byte, error) {
	attrs := pcommon.NewValueMap()
	if err := attrs.Map().FromRaw(entry.Resource); err != nil {
		return nil, fmt.Errorf("failed to encode the resource: %w", err)
	}
	resource, err := (&xpdata.JSONMarshaler{}).MarshalValue(attrs)
	if err != nil {
		return nil, fmt.Errorf("failed to encode the resource: %w", err)
	}

	jobs := make(map[int64]spanState, len(entry.Jobs))
	for id, job := range entry.Jobs {
		jobs[id] = *job
	}
	return json.Marshal(savedRun{
		Version:   savedRunVersion,
		Owner:     entry.Owner,
		Repo:      entry.Repo,
		RunID:     entry.Key.RunID,
		Attempt:   entry.Key.Attempt,
		Resource:  resource,
		Added:     entry.Added,
		Finished:  entry.Finished,
		NoPolling: entry.NoPolling,
		Run:       entry.Run,
		Jobs:      jobs,
	})
}

func decodeRun(value []byte) (*runEntry, error) {
	var saved savedRun
	if err := json.Unmarshal(value, &saved); err != nil {
		return nil, err
	}
	if saved.Version != savedRunVersion {
		return nil, fmt.Errorf("unknown version %d", saved.Version)
	}
	resource, err := (&xpdata.JSONUnmarshaler{}).UnmarshalValue(saved.Resource)
	if err != nil {
		return nil, fmt.Errorf("failed to decode the resource: %w", err)
	}
	if resource.Type() != pcommon.ValueTypeMap {
		return nil, errors.New("the resource is not a map")
	}

	jobs := make(map[int64]*spanState, len(saved.Jobs))
	for id, job := range saved.Jobs {
		jobs[id] = &job
	}
	return &runEntry{
		Owner:     saved.Owner,
		Repo:      saved.Repo,
		Key:       runKey{RunID: saved.RunID, Attempt: saved.Attempt},
		Resource:  resource.Map().AsRaw(),
		Added:     saved.Added,
		Finished:  saved.Finished,
		NoPolling: saved.NoPolling,
		Run:       saved.Run,
		Jobs:      jobs,
	}, nil
}
