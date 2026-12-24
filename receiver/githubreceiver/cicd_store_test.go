// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/go-github/v93/github"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/receiver/receivertest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
	"go.uber.org/zap/zaptest/observer"

	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/metadata"
)

var (
	errStorage = errors.New("storage failed")

	receiverID = component.NewID(metadata.Type)
	storageID  = storagetest.NewStorageID("test")
)

// testStorage is a storage extension with one client, which keeps its data when
// it's closed.
type testStorage struct {
	component.StartFunc
	component.ShutdownFunc

	// onWrite is called before each write, with its keys. The write fails if it
	// returns an error.
	onWrite func(keys []string) error
	// failGet is the key that can't be read.
	failGet string

	// The fields above must not change while the store is running.

	mu     sync.Mutex
	data   map[string]string
	closed int
}

func (s *testStorage) GetClient(context.Context, component.Kind, component.ID, string) (storage.Client, error) {
	return s, nil
}

func (s *testStorage) Get(_ context.Context, key string) ([]byte, error) {
	if key == s.failGet {
		return nil, errStorage
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if v, ok := s.data[key]; ok {
		return []byte(v), nil
	}
	return nil, nil
}

func (s *testStorage) Set(ctx context.Context, key string, value []byte) error {
	return s.Batch(ctx, storage.SetOperation(key, value))
}

func (s *testStorage) Delete(ctx context.Context, key string) error {
	return s.Batch(ctx, storage.DeleteOperation(key))
}

func (s *testStorage) Batch(_ context.Context, ops ...*storage.Operation) error {
	if s.onWrite != nil {
		keys := make([]string, 0, len(ops))
		for _, op := range ops {
			keys = append(keys, op.Key)
		}
		if err := s.onWrite(keys); err != nil {
			return err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.data == nil {
		s.data = map[string]string{}
	}
	for _, op := range ops {
		if op.Type == storage.Set {
			s.data[op.Key] = string(op.Value)
		} else {
			delete(s.data, op.Key)
		}
	}
	return nil
}

func (s *testStorage) Close(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closed++
	return nil
}

// keys returns what is stored, without the values.
func (s *testStorage) keys() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	keys := make([]string, 0, len(s.data))
	for key := range s.data {
		keys = append(keys, key)
	}
	return keys
}

func (s *testStorage) get(key string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.data[key]
}

func openTestStore(t *testing.T, ext component.Component, logger *zap.Logger) *eventStore {
	host := storagetest.NewStorageHost().WithExtension(storageID, ext)
	store, err := newEventStore(t.Context(), host, storageID, receiverID, logger)
	require.NoError(t, err)
	return store
}

// newStoredTracker returns a tracker with a store, and what they log. The store
// isn't started, so a test decides itself when it writes.
func newStoredTracker(t *testing.T, ext component.Component) (*tracker, *logsPipeline, *testClock, *observer.ObservedLogs) {
	core, observed := observer.New(zapcore.WarnLevel)
	tr, pipeline, clock := newTestTracker()
	tr.logger = zap.New(core)
	tr.store = openTestStore(t, ext, tr.logger)
	return tr, pipeline, clock, observed
}

func TestStoreRoundTrip(t *testing.T) {
	want := &runEntry{
		Owner: "org",
		Repo:  "repo",
		Key:   runKey{RunID: 14460881260, Attempt: 13},
		Resource: map[string]any{
			"string":  "a",
			"empty":   "",
			"int":     int64(1) << 60,
			"double":  1.5,
			"whole":   float64(3),
			"boolean": true,
			"list":    []any{"a", int64(2), 2.0, false},
		},
		Added:     eventTime,
		Finished:  eventTime.Add(time.Hour + time.Nanosecond),
		NoPolling: true, NotFoundSeen: 2,
		Run: spanState{Started: true, Ended: true, Dropped: true, State: "executing", SentSinceCheck: true, DoneSeen: 1, MissingSeen: 2, Rev: 3},
		Jobs: map[int64]*spanState{
			40685651258: {Started: true, State: "queued", Rev: 1},
			40685651300: {Ended: true},
		},
	}
	other := &runEntry{Key: runKey{RunID: 14460881260, Attempt: 14}, Resource: map[string]any{}, Added: eventTime, Jobs: map[int64]*spanState{}}
	removed := &runEntry{Key: runKey{RunID: 1, Attempt: 1}}
	dir := t.TempDir()

	store := openTestStore(t, storagetest.NewFileBackedStorageExtension("test", dir), zap.NewNop())
	entries, err := store.load(t.Context())
	require.NoError(t, err)
	assert.Empty(t, entries)
	for _, entry := range []*runEntry{want, removed, other} {
		store.save(entry)
	}
	require.NoError(t, store.writePending())
	store.remove(removed.Key)
	require.NoError(t, store.close(t.Context()))

	store = openTestStore(t, storagetest.NewFileBackedStorageExtension("test", dir), zap.NewNop())
	entries, err = store.load(t.Context())
	require.NoError(t, err)
	assert.ElementsMatch(t, []*runEntry{want, other}, entries)
	added := &runEntry{Key: runKey{RunID: 2, Attempt: 1}, Resource: map[string]any{}, Jobs: map[int64]*spanState{}}
	store.save(added)
	require.NoError(t, store.close(t.Context()))

	store = openTestStore(t, storagetest.NewFileBackedStorageExtension("test", dir), zap.NewNop())
	entries, err = store.load(t.Context())
	require.NoError(t, err)
	assert.ElementsMatch(t, []*runEntry{want, other, added}, entries, "a new entry doesn't replace the loaded ones")
	require.NoError(t, store.close(t.Context()))
}

// The format must stay readable for later versions.
func TestStoredFormat(t *testing.T) {
	ext := &testStorage{}
	store := openTestStore(t, ext, zap.NewNop())
	store.save(&runEntry{
		Owner:    "org",
		Repo:     "repo",
		Key:      runKey{RunID: 2, Attempt: 1},
		Resource: map[string]any{"service.name": "repo"},
		Added:    eventTime,
		Run:      spanState{Started: true, State: "pending", Rev: 1},
		Jobs:     map[int64]*spanState{10: {Ended: true}},
	})
	store.save(&runEntry{Key: runKey{RunID: 1, Attempt: 3}})
	require.NoError(t, store.writePending())

	assert.ElementsMatch(t, []string{"runs", "run/1/3", "run/2/1"}, ext.keys())
	assert.JSONEq(t, `["run/1/3", "run/2/1"]`, ext.data["runs"])
	assert.JSONEq(t, `{
		"version": 1,
		"owner": "org",
		"repo": "repo",
		"run_id": 2,
		"attempt": 1,
		"resource": {"kvlistValue": {"values": [{"key": "service.name", "value": {"stringValue": "repo"}}]}},
		"added": "2025-04-16T21:15:00Z",
		"run": {"started": true, "state": "pending", "rev": 1},
		"jobs": {"10": {"ended": true}}
	}`, ext.data["run/2/1"])
}

func TestNilStore(t *testing.T) {
	var store *eventStore
	entries, err := store.load(t.Context())
	require.NoError(t, err)
	assert.Empty(t, entries)
	store.start()
	store.save(&runEntry{})
	store.remove(runKey{})
	require.NoError(t, store.close(t.Context()))
}

func TestUnreadableEntry(t *testing.T) {
	const valid = `{"version": 1, "run_id": 1, "attempt": 1, "resource": {"kvlistValue": {}}}`
	tests := []struct {
		name    string
		value   string // the entry isn't stored if it's empty
		failGet string
		// wantStored says whether the entry is still stored afterwards.
		wantStored bool
	}{
		{name: "missing"},
		{name: "not JSON", value: "{"},
		{name: "null", value: "null"},
		{name: "other version", value: strings.Replace(valid, `"version": 1`, `"version": 2`, 1)},
		{name: "other run", value: strings.Replace(valid, `"run_id": 1`, `"run_id": 3`, 1)},
		{name: "no resource", value: `{"version": 1, "run_id": 1, "attempt": 1}`},
		{name: "resource isn't a map", value: strings.Replace(valid, `{"kvlistValue": {}}`, `{"stringValue": "a"}`, 1)},
		{name: "reading fails", value: valid, failGet: "run/1/1", wantStored: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ext := &testStorage{failGet: tt.failGet, data: map[string]string{
				"runs":    `["run/1/1", "run/2/1"]`,
				"run/2/1": strings.Replace(valid, `"run_id": 1`, `"run_id": 2`, 1),
			}}
			if tt.value != "" {
				ext.data["run/1/1"] = tt.value
			}
			core, observed := observer.New(zapcore.WarnLevel)
			store := openTestStore(t, ext, zap.New(core))
			entries, err := store.load(t.Context())
			require.NoError(t, err)
			require.Len(t, entries, 1)
			assert.Equal(t, runKey{RunID: 2, Attempt: 1}, entries[0].Key)
			require.Equal(t, 1, observed.Len())
			assert.Equal(t, zapcore.WarnLevel, observed.All()[0].Level)
			assert.Equal(t, "run/1/1", observed.All()[0].ContextMap()["key"])

			// The next start sees what is left, also after other changes.
			store.save(&runEntry{Key: runKey{RunID: 3, Attempt: 1}})
			require.NoError(t, store.close(t.Context()))
			if tt.wantStored {
				assert.JSONEq(t, `["run/1/1", "run/2/1", "run/3/1"]`, ext.data["runs"])
				assert.Equal(t, tt.value, ext.data["run/1/1"])
			} else {
				assert.JSONEq(t, `["run/2/1", "run/3/1"]`, ext.data["runs"])
				assert.NotContains(t, ext.keys(), "run/1/1")
			}
		})
	}
	t.Run("valid", func(t *testing.T) {
		ext := &testStorage{data: map[string]string{"runs": `["run/1/1"]`, "run/1/1": valid}}
		entries, err := openTestStore(t, ext, zap.NewNop()).load(t.Context())
		require.NoError(t, err)
		assert.Len(t, entries, 1, "the other cases must fail for their own reason only")
	})
}

func TestUnreadableIndex(t *testing.T) {
	for name, ext := range map[string]*testStorage{
		"not JSON":   {data: map[string]string{"runs": "{"}},
		"read fails": {failGet: "runs"},
	} {
		t.Run(name, func(t *testing.T) {
			tr, pipeline, _, observed := newStoredTracker(t, ext)
			tr.useStore(t.Context(), tr.store)
			require.Equal(t, 1, observed.Len())
			assert.Empty(t, tr.entries)

			sendRun(t, tr, 1, 1, "queued")
			assert.Equal(t, []string{eventRunStarted}, pipeline.names())
			require.NoError(t, tr.store.close(t.Context()))
			assert.JSONEq(t, `["run/1/1"]`, ext.data["runs"])
		})
	}
}

// startTestReceiver starts a receiver with a logs pipeline.
func startTestReceiver(t *testing.T, cfg *Config, host component.Host, logger *zap.Logger, logs consumer.Logs) component.Component {
	set := receivertest.NewNopSettings(metadata.Type)
	set.ID = receiverID // the default is another one each time
	set.Logger = logger
	r, err := NewFactory().CreateLogs(t.Context(), set, cfg, logs)
	require.NoError(t, err)
	require.NoError(t, r.Start(t.Context(), host))
	return r
}

func TestRestartWithStorage(t *testing.T) {
	// sendAndRestart sends webhooks of a run and a job before and after a
	// restart, and returns the events.
	sendAndRestart := func(t *testing.T, storageID *component.ID) []plog.Logs {
		cfg := newCICDEventsTestConfig(t)
		cfg.WebHook.CICDEvents.Storage = storageID
		dir := t.TempDir()
		sink := new(consumertest.LogsSink)
		for _, status := range []struct{ run, job string }{{"run-requested", "job-queued"}, {"run-in_progress", "job-in_progress"}} {
			host := storagetest.NewStorageHost().WithFileBackedStorageExtension("test", dir)
			r := startTestReceiver(t, cfg, host, zap.NewNop(), sink)
			assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", readEvent[github.WorkflowRunEvent](t, status.run)))
			assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_job", readEvent[github.WorkflowJobEvent](t, status.job)))
			require.NoError(t, r.Shutdown(t.Context()))
		}
		require.Len(t, sink.AllLogs(), 4)
		return sink.AllLogs()
	}
	names := func(events []plog.Logs) []string {
		names := make([]string, 0, len(events))
		for _, ld := range events {
			names = append(names, eventOf(ld).EventName())
		}
		return names
	}

	t.Run("with storage", func(t *testing.T) {
		events := sendAndRestart(t, &storageID)
		assert.Equal(t, []string{eventRunStarted, eventTaskStarted, eventRunProgress, eventTaskProgress}, names(events))
		assert.Equal(t, events[0].ResourceLogs().At(0).Resource().Attributes().AsRaw(), events[2].ResourceLogs().At(0).Resource().Attributes().AsRaw())
	})

	t.Run("without storage", func(t *testing.T) {
		events := sendAndRestart(t, nil)
		assert.Equal(t, []string{eventRunStarted, eventTaskStarted, eventRunStarted, eventTaskStarted}, names(events))
		for i := range 2 {
			first, second := eventOf(events[i]), eventOf(events[i+2])
			assert.Equal(t, first.Timestamp(), second.Timestamp())
			assert.Equal(t, first.TraceID(), second.TraceID())
			assert.Equal(t, first.SpanID(), second.SpanID())
			for _, key := range []string{attributeCICDSpanName, attributeCICDSpanParentID} {
				want, wantOK := first.Attributes().Get(key)
				got, gotOK := second.Attributes().Get(key)
				require.Equal(t, wantOK, gotOK, key)
				if wantOK {
					assert.Equal(t, want.Str(), got.Str(), key)
				}
			}
		}
	})
}

func TestStorageMissing(t *testing.T) {
	nonStorage := storagetest.NewNonStorageID("test")
	host := storagetest.NewStorageHost().WithNonStorageExtension("test")
	for name, id := range map[string]component.ID{"missing": storageID, "not a storage": nonStorage} {
		t.Run(name, func(t *testing.T) {
			gtr := newCICDEventsTestReceiver(t, nil, consumertest.NewNop())
			gtr.cfg.WebHook.CICDEvents.Storage = &id

			assert.ErrorContains(t, gtr.Start(t.Context(), host), id.String())
			assert.Nil(t, gtr.server, "the server must not run")
			assert.NoError(t, gtr.Shutdown(t.Context()))
		})
	}
}

// Without events, it doesn't matter that the extension is missing.
func TestStorageUnusedWithoutEvents(t *testing.T) {
	tests := []struct {
		name    string
		enabled bool
		logs    consumer.Logs
	}{
		{name: "flag off", logs: consumertest.NewNop()},
		{name: "no logs pipeline", enabled: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gtr := newCICDEventsTestReceiver(t, consumertest.NewNop(), tt.logs)
			gtr.cfg.WebHook.ServerConfig.NetAddr.Endpoint = "localhost:0"
			gtr.cfg.WebHook.CICDEvents.Enabled = tt.enabled
			gtr.cfg.WebHook.CICDEvents.Storage = &storageID

			startComponent(t, gtr)
		})
	}
}

func TestStorageFailure(t *testing.T) {
	cfg := newCICDEventsTestConfig(t)
	cfg.WebHook.CICDEvents.Storage = &storageID
	var recovered atomic.Bool
	ext := &testStorage{onWrite: func([]string) error {
		if recovered.Load() {
			return nil
		}
		return errStorage
	}}
	core, observed := observer.New(zapcore.WarnLevel)
	sink := new(consumertest.LogsSink)
	r := startTestReceiver(t, cfg, storagetest.NewStorageHost().WithExtension(storageID, ext), zap.New(core), sink)

	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", testRunWebhook(1, 1, "queued")))
	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", testRunWebhook(1, 1, "in_progress")))
	assert.Equal(t, 2, sink.LogRecordCount(), "the list in memory still works")
	require.Eventually(t, func() bool { return observed.Len() > 0 }, 10*time.Second, time.Millisecond)
	assert.Empty(t, ext.keys())

	// What couldn't be saved is saved at the latest when the receiver stops.
	recovered.Store(true)
	require.NoError(t, r.Shutdown(t.Context()))
	assert.ElementsMatch(t, []string{"runs", "run/1/1"}, ext.keys())
	assert.Contains(t, ext.data["run/1/1"], "executing")
	assert.Equal(t, 1, ext.closed)
}

// The responses must not depend on how slow the storage is. The server's
// default write timeout is 500ms.
func TestBlockedStorage(t *testing.T) {
	cfg := newCICDEventsTestConfig(t)
	cfg.WebHook.CICDEvents.Storage = &storageID
	writing, unblocked := make(chan struct{}), make(chan struct{})
	signalWriting := sync.OnceFunc(func() { close(writing) })
	unblock := sync.OnceFunc(func() { close(unblocked) })
	ext := &testStorage{onWrite: func([]string) error {
		signalWriting()
		<-unblocked
		return nil
	}}
	core, observed := observer.New(zapcore.WarnLevel)
	r := startTestReceiver(t, cfg, storagetest.NewStorageHost().WithExtension(storageID, ext), zap.New(core), new(consumertest.LogsSink))
	defer func() { assert.NoError(t, r.Shutdown(t.Context())) }()
	defer unblock()
	observed.TakeAll() // The start warns about the missing secret.

	url := webhookURL(cfg)
	assert.Equal(t, http.StatusOK, postWebhook(t, url, "workflow_run", testRunWebhook(1, 1, "queued")))
	<-writing
	assert.Equal(t, http.StatusOK, postWebhook(t, url, "workflow_run", testRunWebhook(1, 1, "in_progress")))
	assert.Equal(t, http.StatusOK, postWebhook(t, url, "workflow_job", testJobWebhook(10, "completed")))
	assert.Equal(t, http.StatusOK, postWebhook(t, url, "workflow_run", testRunWebhook(2, 1, "queued")))
	assert.Empty(t, ext.keys())

	unblock()
	assert.Eventually(t, func() bool {
		run := ext.get("run/1/1")
		return strings.Contains(run, "executing") && strings.Contains(run, `"ended":true`) && ext.get("run/2/1") != ""
	}, 10*time.Second, time.Millisecond)
	assert.JSONEq(t, `["run/1/1", "run/2/1"]`, ext.get("runs"))
	assert.Zero(t, observed.Len())
}

func TestSaveOnlyChanges(t *testing.T) {
	var writes [][]string
	tr, pipeline, _, _ := newStoredTracker(t, &testStorage{onWrite: func(keys []string) error {
		writes = append(writes, keys)
		return nil
	}})
	run := func(status string) func() error {
		return func() error { return tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, status)) }
	}
	job := func(status string) func() error {
		return func() error { return tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(10, status)) }
	}
	steps := []struct {
		name      string
		refuse    bool
		send      func() error
		wantWrite bool
	}{
		{name: "new run, refused", refuse: true, send: run("queued"), wantWrite: true},
		{name: "refused again", refuse: true, send: run("queued")},
		{name: "accepted", send: run("in_progress"), wantWrite: true},
		{name: "no event", send: run("queued")},
		{name: "event without a change", send: run("in_progress")},
		{name: "new job, refused", refuse: true, send: job("queued"), wantWrite: true},
		{name: "job ended", send: job("completed"), wantWrite: true},
	}
	for _, step := range steps {
		writes, pipeline.refuse = nil, step.refuse
		err := step.send()
		require.NoError(t, tr.store.writePending())
		assert.Equal(t, step.refuse, err != nil, step.name)
		if step.wantWrite {
			assert.Equal(t, [][]string{{"run/1/1", "runs"}}, writes, step.name)
		} else {
			assert.Empty(t, writes, step.name)
		}
	}
}

// A failed write is repeated, but not over changes that came in meanwhile.
func TestFailedWrite(t *testing.T) {
	entry := func(runID int64, owner string) *runEntry {
		return &runEntry{Key: runKey{RunID: runID, Attempt: 1}, Owner: owner}
	}
	ext := &testStorage{}
	store := openTestStore(t, ext, zap.NewNop())
	store.save(entry(1, "stored"))
	store.save(entry(2, "stored"))
	require.NoError(t, store.writePending())

	store.save(entry(1, "old"))
	store.remove(runKey{RunID: 2, Attempt: 1})
	store.save(entry(3, "old"))
	store.save(entry(4, "old"))
	ext.onWrite = func([]string) error {
		// If the store were locked during a write, this would never return.
		store.save(entry(1, "new"))
		store.save(entry(2, "new"))
		store.remove(runKey{RunID: 3, Attempt: 1})
		return errStorage
	}
	require.ErrorIs(t, store.writePending(), errStorage)
	assert.JSONEq(t, `["run/1/1", "run/2/1"]`, ext.data["runs"])

	ext.onWrite = nil
	require.NoError(t, store.writePending())
	assert.JSONEq(t, `["run/1/1", "run/2/1", "run/4/1"]`, ext.data["runs"])
	assert.ElementsMatch(t, []string{"runs", "run/1/1", "run/2/1", "run/4/1"}, ext.keys())
	assert.Contains(t, ext.data["run/1/1"], "new")
	assert.Contains(t, ext.data["run/2/1"], "new")
	assert.Contains(t, ext.data["run/4/1"], "old")
}

func TestOldEntryIsRemovedFromStorage(t *testing.T) {
	t.Run("webhook of another run", func(t *testing.T) {
		ext := &testStorage{}
		tr, _, clock, _ := newStoredTracker(t, ext)
		sendRun(t, tr, 1, 1, "completed")
		require.NoError(t, tr.store.writePending())
		clock.advance(time.Hour)
		sendRun(t, tr, 2, 1, "queued")
		require.NoError(t, tr.store.writePending())
		assert.ElementsMatch(t, []string{"runs", "run/2/1"}, ext.keys())
	})

	t.Run("webhook of the same run", func(t *testing.T) {
		ext := &testStorage{}
		tr, _, clock, _ := newStoredTracker(t, ext)
		sendRun(t, tr, 1, 1, "completed")
		clock.advance(time.Hour)
		sendRun(t, tr, 1, 1, "queued")
		require.NoError(t, tr.store.writePending())
		assert.Contains(t, ext.data["run/1/1"], "pending", "the new entry is saved")
	})

	t.Run("at the start", func(t *testing.T) {
		ext := &testStorage{}
		tr, _, _, _ := newStoredTracker(t, ext)
		sendRun(t, tr, 1, 1, "completed")
		sendRun(t, tr, 2, 1, "queued")
		require.NoError(t, tr.store.writePending())

		restarted, _, clock := newTestTracker()
		clock.advance(time.Hour)
		restarted.useStore(t.Context(), openTestStore(t, ext, zap.NewNop()))
		require.NoError(t, restarted.store.close(t.Context()))
		assert.Len(t, restarted.entries, 1)
		assert.Contains(t, restarted.entries, runKey{RunID: 2, Attempt: 1})
		assert.ElementsMatch(t, []string{"runs", "run/2/1"}, ext.keys())
	})
}

// If a new entry could be added before the old one's delete is queued, the delete
// could undo the save of the new entry.
func TestDeleteIsQueuedBeforeNewEntry(t *testing.T) {
	tr, _, clock, _ := newStoredTracker(t, &testStorage{})
	key := runKey{RunID: 1, Attempt: 1}
	sendRun(t, tr, 1, 1, "completed")
	entry := tr.entries[key]
	clock.advance(time.Hour)

	// A closed store logs changes instead of queueing them, so the hook runs at
	// the very moment at which the delete would be queued. The first log entry is
	// the delete, the second one the save of run 2.
	require.NoError(t, tr.store.close(t.Context()))
	checked := false
	core, observed := observer.New(zapcore.WarnLevel)
	tr.store.logger = zap.New(core, zap.Hooks(func(zapcore.Entry) error {
		if !checked && tr.mu.TryLock() {
			defer tr.mu.Unlock()
			assert.Same(t, entry, tr.entries[key], "a new entry can already be added")
		}
		checked = true
		return nil
	}))
	sendRun(t, tr, 2, 1, "queued")

	require.Equal(t, 2, observed.Len())
	assert.Equal(t, "run/1/1", observed.All()[0].ContextMap()["key"])
	assert.Equal(t, "run/2/1", observed.All()[1].ContextMap()["key"])
	assert.NotContains(t, tr.entries, key)
}

// The client must not be closed during a write, however long that takes.
func TestCloseDuringBlockedWrite(t *testing.T) {
	writing, unblock := make(chan struct{}), make(chan struct{})
	var blocks atomic.Bool
	blocks.Store(true)
	ext := &testStorage{onWrite: func([]string) error {
		// Only the first write blocks, so that nothing else delays closing the client.
		if blocks.CompareAndSwap(true, false) {
			close(writing)
			<-unblock
		}
		return nil
	}}
	store := openTestStore(t, ext, zap.NewNop())
	store.start()
	store.save(&runEntry{Key: runKey{RunID: 1, Attempt: 1}})
	<-writing
	store.save(&runEntry{Key: runKey{RunID: 2, Attempt: 1}})

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.ErrorIs(t, store.close(ctx), context.DeadlineExceeded)
	closed := func() int {
		ext.mu.Lock()
		defer ext.mu.Unlock()
		return ext.closed
	}
	assert.Zero(t, closed())

	close(unblock)
	assert.Eventually(t, func() bool { return closed() == 1 }, 10*time.Second, time.Millisecond)
	assert.ElementsMatch(t, []string{"runs", "run/1/1", "run/2/1"}, ext.keys())
}

func TestStoreClosedIfStartFails(t *testing.T) {
	ln, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "localhost:0")
	require.NoError(t, err)
	defer ln.Close()
	ext := &testStorage{}
	gtr := newCICDEventsTestReceiver(t, nil, consumertest.NewNop())
	gtr.cfg.WebHook.ServerConfig.NetAddr.Endpoint = ln.Addr().String()
	gtr.cfg.WebHook.CICDEvents.Storage = &storageID

	require.Error(t, gtr.Start(t.Context(), storagetest.NewStorageHost().WithExtension(storageID, ext)))
	assert.Equal(t, 1, ext.closed)

	// The collector also shuts down components that failed to start.
	require.NoError(t, gtr.Shutdown(t.Context()))
	assert.Equal(t, 1, ext.closed)
}

// startBlockedWebhook starts a receiver with the storage and gives it a webhook,
// which waits in the logs pipeline until release is called. The channel is closed
// when the webhook was handled.
func startBlockedWebhook(t *testing.T, ext *testStorage) (gtr *githubTracesReceiver, observed *observer.ObservedLogs, release func(), handled chan struct{}) {
	sending, released := make(chan struct{}), make(chan struct{})
	logs, err := consumer.NewLogs(func(context.Context, plog.Logs) error {
		close(sending)
		<-released
		return nil
	})
	require.NoError(t, err)
	core, observed := observer.New(zapcore.WarnLevel)
	gtr = newCICDEventsTestReceiver(t, nil, logs)
	gtr.logger = zap.New(core)
	gtr.cfg.WebHook.ServerConfig.NetAddr.Endpoint = "localhost:0"
	gtr.cfg.WebHook.CICDEvents.Storage = &storageID
	require.NoError(t, gtr.Start(t.Context(), storagetest.NewStorageHost().WithExtension(storageID, ext)))
	observed.TakeAll() // The start warns about the missing secret.

	req := newWebhookRequest(t, "workflow_run", testRunWebhook(1, 1, "completed"))
	handled = make(chan struct{})
	go func() {
		defer close(handled)
		gtr.handleReq(httptest.NewRecorder(), req)
	}()
	<-sending
	return gtr, observed, func() { close(released) }, handled
}

// Otherwise the ended event would be forgotten, and the run would go on after
// the next start.
func TestShutdownWaitsForWebhook(t *testing.T) {
	ext := &testStorage{}
	gtr, observed, release, handled := startBlockedWebhook(t, ext)

	time.AfterFunc(50*time.Millisecond, release)
	require.NoError(t, gtr.Shutdown(t.Context()))
	<-handled

	assert.Contains(t, ext.data["run/1/1"], `"ended":true`)
	assert.Zero(t, observed.Len())
}

func TestShutdownDuringSlowWebhook(t *testing.T) {
	ext := &testStorage{}
	gtr, observed, release, handled := startBlockedWebhook(t, ext)

	// The wait for the webhook uses up the context. So whether closing the store
	// is also cut short is a matter of luck, and the error doesn't matter here.
	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	start := time.Now()
	_ = gtr.Shutdown(ctx)
	assert.Less(t, time.Since(start), shutdownTimeout)
	assert.Equal(t, 1, observed.Len(), "it says that a webhook is still being handled")
	release()
	<-handled

	assert.Equal(t, 2, observed.Len(), "the change is dropped with a log entry")
	assert.Empty(t, ext.keys())
}
