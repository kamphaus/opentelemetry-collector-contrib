// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/extension/xextension/storage"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/store"
)

// Values of the reason attribute of the events_dropped metric. spans_dropped
// only uses reasonLate.
const (
	reasonUnknownEvent     = "unknown_event"
	reasonNoTraceContext   = "no_trace_context"
	reasonLate             = "late"
	reasonConflictingEnded = "conflicting_ended"
)

// errNotRunning is returned for data received before Start or after Shutdown.
var errNotRunning = errors.New("connector is not running")

// cicdConnector is the connector that both inputs share. It is itself the
// logs input; tracesInput is the traces input.
type cicdConnector struct {
	cfg *Config
	// instances tracks the open inputs, nil if the connector isn't shared.
	instances *instances
	// next, logger and tb are set before Start.
	next   consumer.Traces
	logger *zap.Logger
	tb     *metadata.TelemetryBuilder
	id     component.ID
	now    func() time.Time
	// interval is the tick period of the emitter goroutine.
	interval time.Duration

	// lifecycleMu serializes Start and Shutdown, which each input calls.
	lifecycleMu sync.Mutex
	// cancel stops the emitter goroutine, which closes done on exit; both
	// are nil while it isn't running.
	cancel context.CancelFunc
	done   chan struct{}

	mu sync.Mutex
	// startedAt is the time of Start, from which the startup grace period runs.
	startedAt time.Time
	client    storage.Client
	store     *store.Store
	entries   map[string]store.Entry
	// retries holds the backoff state of records whose emission failed.
	retries map[string]retryState
	// snapshots holds what is remembered about the snapshots of open spans. It
	// stays empty unless EmitInProgressSpans is set.
	snapshots map[string]snapshotState
	// skipped holds the undecodable keys found by Start, deleted by the next
	// successful tick commit unless ConsumeLogs rewrote them first.
	skipped []string
	// unsaved holds the keys of entries whose commit failed after their
	// exported span was forwarded. The next tick or Shutdown writes them.
	unsaved map[string]struct{}
	// forwarding counts the ConsumeTraces calls that are forwarding the
	// exported span of a key. The emitter doesn't send these spans.
	forwarding map[string]int
	// emitting holds the spans that the emitter is sending, nil if none.
	emitting *emission
}

var _ connector.Logs = (*cicdConnector)(nil)

func newConnector(set connector.Settings, cfg *Config, next consumer.Traces) (*cicdConnector, error) {
	c := &cicdConnector{
		cfg:        cfg,
		id:         set.ID,
		now:        time.Now,
		interval:   tickInterval,
		entries:    map[string]store.Entry{},
		retries:    map[string]retryState{},
		snapshots:  map[string]snapshotState{},
		unsaved:    map[string]struct{}{},
		forwarding: map[string]int{},
	}
	if err := c.setOutput(set, next); err != nil {
		return nil, err
	}
	return c, nil
}

// setOutput sets the telemetry and the consumer of the emitted spans. It must
// not be called after Start.
func (c *cicdConnector) setOutput(set connector.Settings, next consumer.Traces) error {
	tb, err := metadata.NewTelemetryBuilder(set.TelemetrySettings)
	if err != nil {
		return err
	}
	c.next, c.logger, c.tb = next, set.Logger, tb
	return nil
}

// Start loads the state and starts the emitter goroutine. Each input calls
// it; it does nothing if the connector is already running.
func (c *cicdConnector) Start(ctx context.Context, host component.Host) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.cancel != nil {
		return nil
	}
	ext, ok := host.GetExtensions()[c.cfg.Storage]
	if !ok {
		return fmt.Errorf("storage extension %q not found", c.cfg.Storage)
	}
	storageExt, ok := ext.(storage.Extension)
	if !ok {
		return fmt.Errorf("extension %q is not a storage extension", c.cfg.Storage)
	}
	client, err := storageExt.GetClient(ctx, component.KindConnector, c.id, "")
	if err != nil {
		return fmt.Errorf("get storage client: %w", err)
	}
	s, entries, skipped, err := store.Open(ctx, client)
	if err != nil {
		return errors.Join(fmt.Errorf("load state: %w", err), client.Close(ctx))
	}
	skippedKeys := slices.Sorted(maps.Keys(skipped))
	for _, k := range skippedKeys {
		c.logger.Warn("dropped undecodable span state from storage", zap.String("key", k), zap.Error(skipped[k]))
		c.tb.ConnectorCicdeventsStorageErrors.Add(ctx, 1)
	}

	c.mu.Lock()
	c.client, c.store, c.entries, c.skipped = client, s, entries, skippedKeys
	c.startedAt = c.now()
	c.tb.ConnectorCicdeventsOpenSpans.Add(ctx, countRecords(entries))
	c.mu.Unlock()

	runCtx, cancel := context.WithCancel(context.Background())
	c.cancel, c.done = cancel, make(chan struct{})
	go c.run(runCtx, c.done)
	return nil
}

// Shutdown stops the connector if the traces input doesn't use it anymore.
func (c *cicdConnector) Shutdown(ctx context.Context) error {
	return c.shutdownInput(ctx, inputLogs)
}

// shutdownInput stops the connector once every input is shut down: the
// pipeline of the other input may still be flushing. It stops the emitter
// goroutine, canceling a running tick's ConsumeTraces and waiting for the tick
// to finish, then closes the storage client. Open spans stay in storage.
func (c *cicdConnector) shutdownInput(ctx context.Context, in input) error {
	c.lifecycleMu.Lock()
	defer c.lifecycleMu.Unlock()
	if c.instances != nil && !c.instances.close(in, c) {
		return nil
	}
	if c.cancel != nil {
		c.cancel()
		<-c.done
		c.cancel, c.done = nil, nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.client == nil {
		return nil
	}
	err := c.saveUnsaved(ctx)
	if err != nil {
		err = fmt.Errorf("persist the state of forwarded spans: %w", err)
	}
	err = errors.Join(err, c.client.Close(ctx))
	c.client, c.store = nil, nil
	return err
}

// saveUnsaved writes the unsaved entries. c.mu must be held.
func (c *cicdConnector) saveUnsaved(ctx context.Context) error {
	puts := c.unsavedEntries()
	if len(puts) == 0 {
		return nil
	}
	if err := c.store.Commit(ctx, puts, nil); err != nil {
		c.tb.ConnectorCicdeventsStorageErrors.Add(ctx, 1)
		return err
	}
	c.applyPuts(ctx, puts)
	return nil
}

func (c *cicdConnector) unsavedEntries() map[string]store.Entry {
	puts := make(map[string]store.Entry, len(c.unsaved))
	for k := range c.unsaved {
		puts[k] = c.entries[k]
	}
	return puts
}

// applyPuts updates the in-memory state and the open_spans metric with
// entries that were committed. c.mu must be held.
func (c *cicdConnector) applyPuts(ctx context.Context, puts map[string]store.Entry) {
	var opened int64
	for k, e := range puts {
		if c.entries[k].Record != nil {
			opened--
		}
		if e.Record != nil {
			opened++
		} else {
			delete(c.retries, k)
			delete(c.snapshots, k)
		}
		delete(c.unsaved, k)
	}
	maps.Copy(c.entries, puts)
	c.skipped = slices.DeleteFunc(c.skipped, func(k string) bool {
		_, written := puts[k]
		return written
	})
	if opened != 0 {
		c.tb.ConnectorCicdeventsOpenSpans.Add(ctx, opened)
	}
}

// Capabilities returns the same for both inputs: ConsumeTraces copies the data
// before it removes late spans from it, which is rare.
func (*cicdConnector) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

// ConsumeLogs merges the lifecycle events of ld into the span records and
// writes every changed record or tombstone in one storage commit. If the
// commit fails, the in-memory state and the telemetry are left as they were,
// so that the upstream can retry the whole batch.
func (c *cicdConnector) ConsumeLogs(ctx context.Context, ld plog.Logs) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.store == nil {
		return errNotRunning
	}

	now := c.now()
	received := pcommon.NewTimestampFromTime(now)
	var fx effects
	puts := map[string]store.Entry{}

	for _, rl := range ld.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			for _, lr := range sl.LogRecords().All() {
				ev, ok, invalid, err := lifecycle.Parse(rl.Resource(), rl.SchemaUrl(), sl.Scope(), sl.SchemaUrl(), lr, received)
				if errors.Is(err, lifecycle.ErrNoTraceContext) {
					c.dropped(&fx, reasonNoTraceContext)
					continue
				}
				if !ok {
					c.dropped(&fx, reasonUnknownEvent)
					continue
				}
				name := eventName(ev)
				fx.count(c.tb.ConnectorCicdeventsEventsReceived, attribute.String("event_name", name))
				for _, f := range invalid {
					fx.count(c.tb.ConnectorCicdeventsInvalidFields, attribute.String("field", f.Key))
					fx.log(zapcore.WarnLevel, "invalid lifecycle event field",
						zap.String("event_name", name), zap.String("field", f.Key), zap.String("reason", f.Reason))
				}
				c.merge(&fx, puts, ev, name, now)
			}
		}
	}

	if len(puts) > 0 {
		if err := c.store.Commit(ctx, puts, nil); err != nil {
			c.tb.ConnectorCicdeventsStorageErrors.Add(ctx, 1)
			return fmt.Errorf("persist span state: %w", err)
		}
	}
	c.applyPuts(ctx, puts)
	fx.apply(ctx, c.logger)
	return nil
}

// merge applies ev to the working copy of its span in puts, cloning the
// committed entry on first touch so that c.entries stays unchanged until the
// commit succeeds.
func (c *cicdConnector) merge(fx *effects, puts map[string]store.Entry, ev lifecycle.Event, name string, now time.Time) {
	key := store.SpanKey(ev.TraceID, ev.SpanID)
	e, touched := puts[key]
	if !touched {
		e = cloneEntry(c.entries[key])
	}
	spanFields := []zap.Field{
		zap.String("event_name", name), zap.Stringer("trace_id", ev.TraceID), zap.Stringer("span_id", ev.SpanID),
	}

	if e.Tombstone != nil {
		e.Tombstone.Deadline = now.Add(c.cfg.EmittedRetention)
		puts[key] = e
		c.dropped(fx, reasonLate)
		fx.log(zapcore.DebugLevel, "dropped lifecycle event for an already emitted span", spanFields...)
		return
	}
	if e.Record == nil {
		e.Record = state.NewRecord(ev)
	}
	res := e.Record.Merge(ev, now)
	puts[key] = e
	if res.ConflictingEnded {
		c.dropped(fx, reasonConflictingEnded)
		fx.log(zapcore.WarnLevel, "ignored ended event that conflicts with the first ended event", spanFields...)
	}
	for _, f := range res.Inconsistencies {
		fx.count(c.tb.ConnectorCicdeventsInconsistencies, attribute.String("field", f))
		fx.log(zapcore.WarnLevel, "inconsistent value for a fixed span field", append(spanFields, zap.String("field", f))...)
	}
}

func (c *cicdConnector) dropped(fx *effects, reason string) {
	fx.count(c.tb.ConnectorCicdeventsEventsDropped, attribute.String("reason", reason))
}

func cloneEntry(e store.Entry) store.Entry {
	switch {
	case e.Record != nil:
		return store.Entry{Record: e.Record.Clone()}
	case e.Tombstone != nil:
		t := *e.Tombstone
		return store.Entry{Tombstone: &t}
	default:
		return store.Entry{}
	}
}

func countRecords(entries map[string]store.Entry) int64 {
	var n int64
	for _, e := range entries {
		if e.Record != nil {
			n++
		}
	}
	return n
}

// eventName returns the lifecycle event name of ev.
func eventName(ev lifecycle.Event) string {
	switch {
	case ev.Type == lifecycle.PipelineRun && ev.Phase == lifecycle.Started:
		return lifecycle.EventPipelineRunStarted
	case ev.Type == lifecycle.PipelineRun && ev.Phase == lifecycle.Progress:
		return lifecycle.EventPipelineRunProgress
	case ev.Type == lifecycle.PipelineRun:
		return lifecycle.EventPipelineRunEnded
	case ev.Phase == lifecycle.Started:
		return lifecycle.EventTaskStarted
	case ev.Phase == lifecycle.Progress:
		return lifecycle.EventTaskProgress
	default:
		return lifecycle.EventTaskEnded
	}
}

// effects buffers telemetry until the outcome it depends on is known: the
// commit of a ConsumeLogs call, so that a replayed batch isn't counted twice,
// or the downstream acceptance of the spans of a tick.
type effects struct {
	counts []countEffect
	logs   []logEffect
}

type countEffect struct {
	counter metric.Int64Counter
	attrs   []attribute.KeyValue
}

type logEffect struct {
	level  zapcore.Level
	msg    string
	fields []zap.Field
}

func (fx *effects) count(counter metric.Int64Counter, attrs ...attribute.KeyValue) {
	fx.counts = append(fx.counts, countEffect{counter: counter, attrs: attrs})
}

func (fx *effects) log(level zapcore.Level, msg string, fields ...zap.Field) {
	fx.logs = append(fx.logs, logEffect{level: level, msg: msg, fields: fields})
}

func (fx *effects) apply(ctx context.Context, logger *zap.Logger) {
	for _, e := range fx.counts {
		e.counter.Add(ctx, 1, metric.WithAttributes(e.attrs...))
	}
	for _, e := range fx.logs {
		logger.Log(e.level, e.msg, e.fields...)
	}
}
