// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

// cicd_store.go saves the list of open runs in a storage extension, so that it
// survives a restart. It's written in the background, because webhooks must be
// answered in time, however slow the storage is.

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

	// storageTimeout limits each write, if the storage extension heeds it.
	storageTimeout = 5 * time.Second
	// storageCloseTimeout is enough for a running write and the last one.
	storageCloseTimeout = 2 * storageTimeout
)

// savedRun is the stored form of a runEntry.
type savedRun struct {
	Version int    `json:"version"`
	Owner   string `json:"owner"`
	Repo    string `json:"repo"`
	RunID   int64  `json:"run_id"`
	Attempt int    `json:"attempt"`
	// Resource is a map value in OTLP's JSON format, which keeps the types of
	// the attributes.
	Resource     json.RawMessage     `json:"resource"`
	Added        time.Time           `json:"added"`
	Finished     time.Time           `json:"finished,omitzero"`
	NoPolling    bool                `json:"no_polling,omitempty"`
	NotFoundSeen int                 `json:"not_found_seen,omitempty"`
	Run          spanState           `json:"run"`
	Jobs         map[int64]spanState `json:"jobs,omitempty"`
}

// eventStore saves entries of the list of open runs. A nil eventStore saves
// nothing, so the list is only kept in memory.
type eventStore struct {
	client storage.Client
	logger *zap.Logger

	// index holds the keys of all stored runs. Like the client, it's only used by
	// load, then by the writer, and at last by close.
	index map[string]struct{}

	// mu is never held during an access to the storage.
	mu sync.Mutex
	// pending holds the changes that aren't written yet: the latest value of a
	// key, or nil if the key is to be deleted.
	pending map[string][]byte
	closed  bool

	// changed tells the writer that something is pending.
	changed chan struct{}
	stop    chan struct{}
	writer  sync.WaitGroup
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
	return &eventStore{
		client:  client,
		logger:  logger,
		index:   map[string]struct{}{},
		pending: map[string][]byte{},
		changed: make(chan struct{}, 1),
		stop:    make(chan struct{}),
	}, nil
}

// load returns all saved entries. It must be called before start. An entry that
// can't be decoded is deleted with a warning. One that the storage fails to
// return is skipped, but stays there for the next start. Load only fails if the
// index can't be read.
func (s *eventStore) load(ctx context.Context) ([]*runEntry, error) {
	if s == nil {
		return nil, nil
	}
	// If the index can't be read, the next write replaces it. The runs that it
	// listed stay in the storage, but nothing uses them anymore.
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
	for _, key := range keys {
		s.index[key] = struct{}{}
		value, err := s.client.Get(ctx, key)
		if err != nil {
			s.logger.Warn("skipping a saved workflow run that can't be read", zap.String("key", key), zap.Error(err))
			continue
		}
		entry, err := decodeRun(key, value)
		if err != nil {
			s.logger.Warn("deleting a saved workflow run that can't be decoded", zap.String("key", key), zap.Error(err))
			s.change(key, nil)
			continue
		}
		entries = append(entries, entry)
	}
	return entries, nil
}

// start starts to write changes, until close is called.
func (s *eventStore) start() {
	if s == nil {
		return
	}
	s.writer.Go(func() {
		for {
			select {
			case <-s.stop:
				return
			case <-s.changed:
				if err := s.writePending(); err != nil {
					s.logger.Error("failed to save open workflow runs, trying again with the next change", zap.Error(err))
				}
			}
		}
	})
}

// save saves an entry, which must be locked. It doesn't wait for the storage.
func (s *eventStore) save(entry *runEntry) {
	if s == nil {
		return
	}
	value, err := encodeRun(entry)
	if err != nil {
		s.logger.Error("failed to encode an open workflow run", zap.String("key", storageKey(entry.Key)), zap.Error(err))
		return
	}
	s.change(storageKey(entry.Key), value)
}

// remove removes a run. It doesn't wait for the storage. Of save and remove for
// the same run, the last call counts.
func (s *eventStore) remove(key runKey) {
	if s == nil {
		return
	}
	s.change(storageKey(key), nil)
}

// change makes a change pending. A nil value deletes the key.
func (s *eventStore) change(key string, value []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		s.logger.Warn("a workflow run changed after the storage was closed, the change is not saved", zap.String("key", key))
		return
	}
	s.pending[key] = value
	select {
	case s.changed <- struct{}{}:
	default: // The writer already has to look.
	}
}

// close writes what is pending and closes the storage. If the storage takes too
// long, close returns an error and leaves the rest to the background, because
// the client must not be closed during a write.
func (s *eventStore) close(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.mu.Lock()
	wasClosed := s.closed
	s.closed = true
	s.mu.Unlock()
	if wasClosed {
		return nil
	}

	close(s.stop)
	closed := make(chan error, 1)
	go func() {
		s.writer.Wait()
		if err := s.writePending(); err != nil {
			s.logger.Error("failed to save open workflow runs, their last changes are lost", zap.Error(err))
		}
		closeCtx, cancel := context.WithTimeout(context.Background(), storageTimeout)
		defer cancel()
		closed <- s.client.Close(closeCtx)
	}()

	ctx, cancel := context.WithTimeout(ctx, storageCloseTimeout)
	defer cancel()
	select {
	case err := <-closed:
		return err
	case <-ctx.Done():
		return fmt.Errorf("the storage of open workflow runs is still busy, their last changes may be lost: %w", ctx.Err())
	}
}

// writePending writes all pending changes and the new index in one batch. If that
// fails, they are pending again, unless there is a newer change of the same key.
func (s *eventStore) writePending() error {
	s.mu.Lock()
	changes := s.pending
	s.pending = map[string][]byte{}
	s.mu.Unlock()
	if len(changes) == 0 {
		return nil
	}

	err := s.write(changes)
	if err != nil {
		s.mu.Lock()
		defer s.mu.Unlock()
		maps.Copy(changes, s.pending)
		s.pending = changes
	}
	return err
}

func (s *eventStore) write(changes map[string][]byte) error {
	index := maps.Clone(s.index)
	ops := make([]*storage.Operation, 0, len(changes)+1)
	for key, value := range changes {
		if value == nil {
			delete(index, key)
			ops = append(ops, storage.DeleteOperation(key))
		} else {
			index[key] = struct{}{}
			ops = append(ops, storage.SetOperation(key, value))
		}
	}
	value, err := json.Marshal(slices.Sorted(maps.Keys(index)))
	if err != nil {
		return fmt.Errorf("failed to encode the index of runs: %w", err)
	}
	ops = append(ops, storage.SetOperation(storageIndexKey, value))

	ctx, cancel := context.WithTimeout(context.Background(), storageTimeout)
	defer cancel()
	if err := s.client.Batch(ctx, ops...); err != nil {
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
		Version:      savedRunVersion,
		Owner:        entry.Owner,
		Repo:         entry.Repo,
		RunID:        entry.Key.RunID,
		Attempt:      entry.Key.Attempt,
		Resource:     resource,
		Added:        entry.Added,
		Finished:     entry.Finished,
		NoPolling:    entry.NoPolling,
		NotFoundSeen: entry.NotFoundSeen,
		Run:          entry.Run,
		Jobs:         jobs,
	})
}

// decodeRun decodes the value that is stored under the key.
func decodeRun(key string, value []byte) (*runEntry, error) {
	if value == nil {
		return nil, errors.New("not found")
	}
	var saved savedRun
	if err := json.Unmarshal(value, &saved); err != nil {
		return nil, err
	}
	if saved.Version != savedRunVersion {
		return nil, fmt.Errorf("unknown version %d", saved.Version)
	}
	entryKey := runKey{RunID: saved.RunID, Attempt: saved.Attempt}
	if storageKey(entryKey) != key {
		return nil, fmt.Errorf("it holds another run: %s", storageKey(entryKey))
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
		Owner:        saved.Owner,
		Repo:         saved.Repo,
		Key:          entryKey,
		Resource:     resource.Map().AsRaw(),
		Added:        saved.Added,
		Finished:     saved.Finished,
		NoPolling:    saved.NoPolling,
		NotFoundSeen: saved.NotFoundSeen,
		Run:          saved.Run,
		Jobs:         jobs,
	}, nil
}
