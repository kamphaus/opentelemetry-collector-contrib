// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"sync"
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

	// onWrite is called before each write, with its context and the keys it sets
	// and deletes. The write fails if it returns an error.
	onWrite func(ctx context.Context, set, deleted []string) error
	// failGet is the key that can't be read.
	failGet string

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

func (s *testStorage) Batch(ctx context.Context, ops ...*storage.Operation) error {
	if s.onWrite != nil {
		var set, deleted []string
		for _, op := range ops {
			if op.Type == storage.Set {
				set = append(set, op.Key)
			} else {
				deleted = append(deleted, op.Key)
			}
		}
		if err := s.onWrite(ctx, set, deleted); err != nil {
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

func openTestStore(t *testing.T, ext component.Component, logger *zap.Logger) *eventStore {
	host := storagetest.NewStorageHost().WithExtension(storageID, ext)
	store, err := newEventStore(t.Context(), host, storageID, receiverID, logger)
	require.NoError(t, err)
	return store
}

// newStoredTracker returns a tracker with a store, and what it logs.
func newStoredTracker(t *testing.T, ext component.Component) (*tracker, *logsPipeline, *testClock, *observer.ObservedLogs) {
	core, observed := observer.New(zapcore.WarnLevel)
	tr, pipeline, clock := newTestTracker()
	tr.logger = zap.New(core)
	tr.useStore(t.Context(), openTestStore(t, ext, tr.logger))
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
		NoPolling: true,
		Run:       spanState{Started: true, Ended: true, Dropped: true, State: "executing", SentSinceCheck: true, DoneSeen: 1, MissingSeen: 2, Rev: 3},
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
		require.NoError(t, store.save(t.Context(), entry))
	}
	require.NoError(t, store.remove(t.Context(), removed.Key))
	require.NoError(t, store.close(t.Context()))

	store = openTestStore(t, storagetest.NewFileBackedStorageExtension("test", dir), zap.NewNop())
	entries, err = store.load(t.Context())
	require.NoError(t, err)
	assert.ElementsMatch(t, []*runEntry{want, other}, entries)
	added := &runEntry{Key: runKey{RunID: 2, Attempt: 1}, Resource: map[string]any{}, Jobs: map[int64]*spanState{}}
	require.NoError(t, store.save(t.Context(), added))
	entries, err = store.load(t.Context())
	require.NoError(t, err)
	assert.ElementsMatch(t, []*runEntry{want, other, added}, entries, "a new entry doesn't replace the loaded ones")
	require.NoError(t, store.close(t.Context()))
}

// The format must stay readable for later versions.
func TestStoredFormat(t *testing.T) {
	ext := &testStorage{}
	store := openTestStore(t, ext, zap.NewNop())
	require.NoError(t, store.save(t.Context(), &runEntry{
		Owner:    "org",
		Repo:     "repo",
		Key:      runKey{RunID: 2, Attempt: 1},
		Resource: map[string]any{"service.name": "repo"},
		Added:    eventTime,
		Run:      spanState{Started: true, State: "pending", Rev: 1},
		Jobs:     map[int64]*spanState{10: {Ended: true}},
	}))
	require.NoError(t, store.save(t.Context(), &runEntry{Key: runKey{RunID: 1, Attempt: 3}}))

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
	require.NoError(t, store.save(t.Context(), &runEntry{}))
	require.NoError(t, store.remove(t.Context(), runKey{}))
	require.NoError(t, store.close(t.Context()))
}

func TestUnreadableEntry(t *testing.T) {
	const valid = `{"version": 1, "run_id": 1, "attempt": 1, "resource": {"kvlistValue": {}}}`
	tests := []struct {
		name  string
		value string // the entry isn't stored if it's empty
	}{
		{name: "missing"},
		{name: "not JSON", value: "{"},
		{name: "null", value: "null"},
		{name: "other version", value: strings.Replace(valid, `"version": 1`, `"version": 2`, 1)},
		{name: "other run", value: strings.Replace(valid, `"run_id": 1`, `"run_id": 3`, 1)},
		{name: "no resource", value: `{"version": 1, "run_id": 1, "attempt": 1}`},
		{name: "resource isn't a map", value: strings.Replace(valid, `{"kvlistValue": {}}`, `{"stringValue": "a"}`, 1)},
	}
	check := func(t *testing.T, ext *testStorage) {
		core, observed := observer.New(zapcore.WarnLevel)
		entries, err := openTestStore(t, ext, zap.New(core)).load(t.Context())

		require.NoError(t, err)
		require.Len(t, entries, 1)
		assert.Equal(t, runKey{RunID: 2, Attempt: 1}, entries[0].Key)
		require.Equal(t, 1, observed.Len())
		assert.Equal(t, zapcore.WarnLevel, observed.All()[0].Level)
		assert.Equal(t, "run/1/1", observed.All()[0].ContextMap()["key"])

		// It's gone for good, so there is no warning at the next start.
		assert.ElementsMatch(t, []string{"runs", "run/2/1"}, ext.keys())
		assert.JSONEq(t, `["run/2/1"]`, ext.data["runs"])
	}
	newStorage := func(value string) *testStorage {
		ext := &testStorage{data: map[string]string{
			"runs":    `["run/1/1", "run/2/1"]`,
			"run/2/1": strings.Replace(valid, `"run_id": 1`, `"run_id": 2`, 1),
		}}
		if value != "" {
			ext.data["run/1/1"] = value
		}
		return ext
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) { check(t, newStorage(tt.value)) })
	}
	t.Run("read fails", func(t *testing.T) {
		ext := newStorage(valid)
		ext.failGet = "run/1/1"
		check(t, ext)
	})
	t.Run("valid", func(t *testing.T) {
		entries, err := openTestStore(t, newStorage(valid), zap.NewNop()).load(t.Context())
		require.NoError(t, err)
		assert.Len(t, entries, 2, "the other cases must fail for their own reason only")
	})
}

func TestUnreadableIndex(t *testing.T) {
	for name, ext := range map[string]*testStorage{
		"not JSON":   {data: map[string]string{"runs": "{"}},
		"read fails": {failGet: "runs"},
	} {
		t.Run(name, func(t *testing.T) {
			tr, pipeline, _, observed := newStoredTracker(t, ext)
			require.Equal(t, 1, observed.Len())
			assert.Empty(t, tr.entries)

			sendRun(t, tr, 1, 1, "queued")
			assert.Equal(t, []string{eventRunStarted}, pipeline.names())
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
	fails := true
	ext := &testStorage{onWrite: func(context.Context, []string, []string) error {
		if fails {
			return errStorage
		}
		return nil
	}}
	core, observed := observer.New(zapcore.WarnLevel)
	sink := new(consumertest.LogsSink)
	r := startTestReceiver(t, cfg, storagetest.NewStorageHost().WithExtension(storageID, ext), zap.New(core), sink)

	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", testRunWebhook(1, 1, "queued")))
	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", testRunWebhook(1, 1, "in_progress")))
	assert.Equal(t, 2, sink.LogRecordCount(), "the list in memory still works")
	assert.Equal(t, 2, observed.Len())
	assert.Empty(t, ext.keys())

	// What couldn't be saved is saved later, also if nothing else changes.
	fails = false
	assert.Equal(t, http.StatusOK, postWebhook(t, webhookURL(cfg), "workflow_run", testRunWebhook(1, 1, "queued")))
	assert.ElementsMatch(t, []string{"runs", "run/1/1"}, ext.keys())
	assert.Contains(t, ext.data["run/1/1"], "executing")
	require.NoError(t, r.Shutdown(t.Context()))
	assert.Equal(t, 1, ext.closed)
}

func TestSaveOnlyChanges(t *testing.T) {
	var writes [][]string
	tr, pipeline, _, _ := newStoredTracker(t, &testStorage{onWrite: func(_ context.Context, set, _ []string) error {
		writes = append(writes, set)
		return nil
	}})
	steps := []struct {
		name   string
		refuse bool
		send   func() error
		want   [][]string
	}{
		{name: "new run, refused", refuse: true, send: func() error {
			return tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued"))
		}, want: [][]string{{"run/1/1", "runs"}}},
		{name: "refused again", refuse: true, send: func() error {
			return tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued"))
		}},
		{name: "accepted", send: func() error {
			return tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "in_progress"))
		}, want: [][]string{{"run/1/1"}}},
		{name: "no event", send: func() error {
			return tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued"))
		}},
		{name: "event without a change", send: func() error {
			return tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "in_progress"))
		}},
		{name: "new job, refused", refuse: true, send: func() error {
			return tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(10, "queued"))
		}, want: [][]string{{"run/1/1"}}},
		{name: "job ended", send: func() error {
			return tr.handleJob(t.Context(), testResource("repo"), testJobWebhook(10, "completed"))
		}, want: [][]string{{"run/1/1"}}},
	}
	for _, step := range steps {
		writes, pipeline.refuse = nil, step.refuse
		err := step.send()
		assert.Equal(t, step.refuse, err != nil, step.name)
		assert.Equal(t, step.want, writes, step.name)
	}
}

// A client that hangs up, or a storage that hangs, must not decide what is saved.
func TestSaveContext(t *testing.T) {
	saved := false
	tr, _, _, _ := newStoredTracker(t, &testStorage{onWrite: func(ctx context.Context, _, _ []string) error {
		saved = true
		assert.NoError(t, ctx.Err())
		_, ok := ctx.Deadline()
		assert.True(t, ok)
		return nil
	}})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	require.NoError(t, tr.handleRun(ctx, testResource("repo"), testRunWebhook(1, 1, "queued")))
	assert.True(t, saved)
}

func TestOldEntryIsRemovedFromStorage(t *testing.T) {
	ext := &testStorage{}
	tr, _, clock, observed := newStoredTracker(t, ext)
	sendRun(t, tr, 1, 1, "completed")
	sendRun(t, tr, 2, 1, "queued")
	clock.advance(time.Hour)
	ext.onWrite = func(_ context.Context, _, deleted []string) error {
		if assert.True(t, tr.mu.TryLock(), "storage must not hold up all runs") {
			tr.mu.Unlock()
		}
		if len(deleted) > 0 {
			assert.JSONEq(t, `["run/1/1", "run/2/1"]`, ext.data["runs"])
			assert.Contains(t, ext.data["run/2/1"], "executing", "the webhook's own event goes first")
		}
		return nil
	}

	sendRun(t, tr, 2, 1, "in_progress")

	assert.ElementsMatch(t, []string{"runs", "run/2/1"}, ext.keys())
	assert.JSONEq(t, `["run/2/1"]`, ext.data["runs"])
	assert.Zero(t, observed.Len())
}

func TestFailedRemoval(t *testing.T) {
	ext := &testStorage{}
	tr, _, clock, observed := newStoredTracker(t, ext)
	sendRun(t, tr, 1, 1, "completed")
	clock.advance(time.Hour)
	ext.onWrite = func(_ context.Context, _, deleted []string) error {
		if len(deleted) > 0 {
			return errStorage
		}
		return nil
	}

	sendRun(t, tr, 2, 1, "queued")

	assert.NotContains(t, tr.entries, runKey{RunID: 1, Attempt: 1})
	assert.Equal(t, 1, observed.Len())
	assert.ElementsMatch(t, []string{"runs", "run/1/1", "run/2/1"}, ext.keys())

	// The next start tries again.
	ext.onWrite = nil
	restarted, _, _ := newTestTracker()
	restarted.now = clock.now
	restarted.useStore(t.Context(), openTestStore(t, ext, zap.NewNop()))
	assert.Len(t, restarted.entries, 1)
	assert.Contains(t, restarted.entries, runKey{RunID: 2, Attempt: 1})
	assert.ElementsMatch(t, []string{"runs", "run/2/1"}, ext.keys())
}

// A webhook of a run whose old entry is being removed gets a new entry, and the
// removal doesn't delete what is saved for it.
func TestNewEntryDuringRemoval(t *testing.T) {
	ext := &testStorage{}
	tr, pipeline, clock, _ := newStoredTracker(t, ext)
	sendRun(t, tr, 1, 1, "completed")
	clock.advance(time.Hour)

	removing, release := make(chan struct{}), make(chan struct{})
	ext.onWrite = func(_ context.Context, _, deleted []string) error {
		if len(deleted) > 0 {
			close(removing)
			<-release
		}
		return nil
	}
	var wg sync.WaitGroup
	wg.Go(func() {
		assert.NoError(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(2, 1, "queued")))
	})
	<-removing
	wg.Go(func() {
		assert.NoError(t, tr.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued")))
	})
	close(release)
	wg.Wait()

	assert.ElementsMatch(t, []string{eventRunEnded, eventRunStarted, eventRunStarted}, pipeline.names())
	assert.Len(t, tr.entries, 2)
	assert.ElementsMatch(t, []string{"runs", "run/1/1", "run/2/1"}, ext.keys())
	assert.Contains(t, ext.data["run/1/1"], "pending")
	assert.JSONEq(t, `["run/1/1", "run/2/1"]`, ext.data["runs"])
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

// The server doesn't wait for its handlers when it's closed.
func TestShutdownDuringWebhook(t *testing.T) {
	ext := &testStorage{}
	sending, release := make(chan struct{}), make(chan struct{})
	logs, err := consumer.NewLogs(func(context.Context, plog.Logs) error {
		close(sending)
		<-release
		return nil
	})
	require.NoError(t, err)
	core, observed := observer.New(zapcore.WarnLevel)
	gtr := newCICDEventsTestReceiver(t, nil, logs)
	gtr.cfg.WebHook.ServerConfig.NetAddr.Endpoint = "localhost:0"
	gtr.cfg.WebHook.CICDEvents.Storage = &storageID
	gtr.tracker.logger = zap.New(core)
	require.NoError(t, gtr.Start(t.Context(), storagetest.NewStorageHost().WithExtension(storageID, ext)))

	handled := make(chan error, 1)
	go func() {
		handled <- gtr.tracker.handleRun(t.Context(), testResource("repo"), testRunWebhook(1, 1, "queued"))
	}()
	<-sending
	require.NoError(t, gtr.Shutdown(t.Context()))
	assert.Equal(t, 1, ext.closed)
	close(release)

	require.NoError(t, <-handled)
	assert.Equal(t, 1, observed.Len())
	assert.Empty(t, ext.keys(), "nothing is written to a closed storage")
}
