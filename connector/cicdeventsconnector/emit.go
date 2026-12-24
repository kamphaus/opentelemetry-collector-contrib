// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"context"
	"maps"
	"slices"
	"time"

	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/pdata/xpdata/xhash"
	"go.opentelemetry.io/otel/attribute"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/store"
)

// tickInterval is the period at which due spans are emitted.
const tickInterval = time.Second

// Bounds of the exponential backoff between emission retries.
const (
	minRetryBackoff = time.Second
	maxRetryBackoff = time.Minute
)

// Values of the outcome attribute of the spans_emitted metric.
const (
	outcomeEnded     = "ended"
	outcomeAbandoned = "abandoned"
	outcomeExported  = "exported"
)

// emission holds the spans that the emitter is sending.
type emission struct {
	keys map[string]struct{}
	// done is closed when the outcome was applied to the state.
	done chan struct{}
}

func newEmission(keys []string) *emission {
	e := &emission{keys: make(map[string]struct{}, len(keys)), done: make(chan struct{})}
	for _, k := range keys {
		e.keys[k] = struct{}{}
	}
	return e
}

func (e *emission) hasAny(spans []exportedSpan) bool {
	if e == nil {
		return false
	}
	return slices.ContainsFunc(spans, func(sp exportedSpan) bool {
		_, ok := e.keys[sp.key]
		return ok
	})
}

// endEmission ends the emission in progress, if any. Waiting ConsumeTraces
// calls go on once c.mu, which must be held, is released.
func (c *cicdConnector) endEmission() {
	if c.emitting != nil {
		close(c.emitting.done)
		c.emitting = nil
	}
}

// retryState is the backoff state of a record whose emission failed.
type retryState struct {
	attempts int
	next     time.Time
}

// failedAt returns r after one more failed attempt at now.
func (r retryState) failedAt(now time.Time) retryState {
	return retryState{attempts: r.attempts + 1, next: now.Add(backoff(r.attempts))}
}

func backoff(attempts int) time.Duration {
	d := minRetryBackoff
	for range attempts {
		d *= 2
		if d >= maxRetryBackoff {
			return maxRetryBackoff
		}
	}
	return d
}

// run calls tick every interval until ctx is canceled. Canceling ctx also
// cancels a running tick's ConsumeTraces, which is then retried like any
// non-permanent failure.
func (c *cicdConnector) run(ctx context.Context, done chan<- struct{}) {
	defer close(done)
	t := time.NewTicker(c.interval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			c.tick(ctx)
		}
	}
}

// tick emits the due spans, then the snapshots of open spans if they are
// enabled. Both share the emitter goroutine, so the final span of a span always
// follows its snapshots. They are separate calls, and the outcome of the first
// is applied before the second starts, so that a snapshot can't make a final
// span fail or be sent again.
func (c *cicdConnector) tick(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	now := c.now()
	c.emitDue(ctx, now)
	if c.cfg.EmitInProgressSpans {
		c.emitSnapshots(ctx, now)
	}
}

// emitDue emits the due spans in one ConsumeTraces call, then writes their
// tombstones, the abandon times of newly abandoned records, the entries that
// ConsumeTraces couldn't write, and the removal of expired tombstones and
// undecodable keys in one storage commit.
//
// c.mu is released during ConsumeTraces, so that a slow downstream doesn't
// block ConsumeLogs. Only the emitter goroutine calls emitDue, so calls never
// overlap. Events merged into a span while it is in flight are not part of
// the emitted span: on acceptance it is tombstoned whatever its record
// became, and later events are dropped as late. ConsumeTraces waits for the
// outcome before it handles the exported span of a span in flight, and emitDue
// skips the spans whose exported span is being forwarded.
//
// If the commit fails, the records and tombstones are left as before it, so
// spans accepted downstream may be emitted again (at-least-once), and every
// emitted key gets a retry backoff so that a storage outage doesn't resend
// them on every tick. The backoff is not persisted: a restart emits them
// again. If both the emission and the commit fail, the new AbandonedAt
// isn't kept either, so the abandoned end time of that span may move to a
// later tick.
func (c *cicdConnector) emitDue(ctx context.Context, now time.Time) {
	b, ok := c.collectDue(now)
	if !ok {
		return
	}
	var accepted bool
	if len(b.due) > 0 {
		accepted = c.emit(ctx, b)
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.endEmission()
	if c.store == nil {
		return
	}
	puts := c.unsavedEntries()
	var retries map[string]retryState
	if accepted {
		for _, k := range b.due {
			puts[k] = store.Entry{Tombstone: &state.Tombstone{EmittedAt: now, Deadline: now.Add(c.cfg.EmittedRetention)}}
		}
	} else {
		retries = make(map[string]retryState, len(b.due))
		for _, k := range b.due {
			retries[k] = c.nextRetry(k, now)
		}
		// Keep the abandon times so that the retries emit the same end time,
		// applied to the current records so that the events ConsumeLogs merged
		// meanwhile are kept. A record that ended meanwhile is no longer
		// abandoned.
		for k, at := range b.abandoned {
			if cur := c.entries[k].Record; cur != nil && !cur.HasEnded() && cur.AbandonedAt.IsZero() {
				rec := cur.Clone()
				rec.AbandonedAt = at
				puts[k] = store.Entry{Record: rec}
			}
		}
	}
	deletes := c.collectDeletes(now)
	for _, k := range deletes {
		delete(puts, k)
	}

	if len(puts) > 0 || len(deletes) > 0 {
		// The commit must not be skipped once Shutdown cancels ctx, e.g.
		// during ConsumeTraces: Shutdown waits for it before closing storage.
		if err := c.store.Commit(context.WithoutCancel(ctx), puts, deletes); err != nil {
			c.tb.ConnectorCicdeventsStorageErrors.Add(ctx, 1)
			c.logger.Error("failed to persist emitted span state", zap.Error(err))
			if accepted {
				// The spans were accepted or permanently rejected downstream.
				for _, k := range b.due {
					c.retries[k] = c.nextRetry(k, now)
				}
				if c.cfg.EmitInProgressSpans {
					// Their records don't tell that they were sent as abandoned.
					for k := range b.abandoned {
						c.markAbandonedSent(k)
					}
				}
			}
			maps.Copy(c.retries, retries)
			return
		}
	}

	c.applyPuts(ctx, puts)
	for _, k := range deletes {
		delete(c.entries, k)
		delete(c.unsaved, k)
		delete(c.snapshots, k)
	}
	maps.Copy(c.retries, retries)
	c.skipped = nil
}

// batch holds the spans of one tick, built under c.mu and emitted without it.
type batch struct {
	// due holds the sorted keys of the spans in td.
	due []string
	// abandoned holds the abandon time of each due record that was declared
	// abandoned by this tick.
	abandoned map[string]time.Time
	td        ptrace.Traces
	// fx holds the telemetry applied once td is accepted.
	fx effects
}

// collectDue builds the spans due at now. ok is false when the connector
// isn't started.
func (c *cicdConnector) collectDue(now time.Time) (b batch, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.store == nil {
		return batch{}, false
	}
	recs := map[string]*state.Record{}
	b.abandoned = map[string]time.Time{}
	for k, e := range c.entries {
		if e.Record == nil {
			continue
		}
		if c.forwarding[k] > 0 {
			continue
		}
		if r, ok := c.retries[k]; ok && now.Before(r.next) {
			continue
		}
		rec, ok := c.dueRecord(e.Record, now)
		if !ok {
			continue
		}
		if rec != e.Record {
			b.abandoned[k] = rec.AbandonedAt
		}
		recs[k] = rec
		b.due = append(b.due, k)
	}
	slices.Sort(b.due)
	if len(b.due) > 0 {
		c.emitting = newEmission(b.due)
	}

	b.td = ptrace.NewTraces()
	g := newGrouper(b.td)
	for _, k := range b.due {
		rec := recs[k]
		rs, fallback, inconsistencies := rec.BuildSpan(c.cfg.AbandonedTimeout)
		outcome := outcomeAbandoned
		if rec.HasEnded() {
			outcome = outcomeEnded
		} else if c.cfg.EmitInProgressSpans {
			rec.PutLastSeen(rs)
		}
		g.add(rs)
		b.fx.count(c.tb.ConnectorCicdeventsSpansEmitted, attribute.String("outcome", outcome))
		if fallback {
			b.fx.count(c.tb.ConnectorCicdeventsStartTimeFallbacks)
		}
		if !rec.HasName() {
			b.fx.count(c.tb.ConnectorCicdeventsNameFallbacks)
		}
		for _, f := range inconsistencies {
			b.fx.count(c.tb.ConnectorCicdeventsInconsistencies, attribute.String("field", f))
		}
	}
	return b, true
}

// collectDeletes returns the sorted keys to remove at now: expired
// tombstones, and undecodable keys that ConsumeLogs didn't rewrite.
func (c *cicdConnector) collectDeletes(now time.Time) []string {
	var deletes []string
	for _, k := range c.skipped {
		// A key that ConsumeLogs rewrote holds a live entry: never delete it.
		if _, live := c.entries[k]; !live {
			deletes = append(deletes, k)
		}
	}
	for k, e := range c.entries {
		if e.Tombstone != nil && !now.Before(e.Tombstone.Deadline) {
			deletes = append(deletes, k)
		}
	}
	slices.Sort(deletes)
	return deletes
}

// emit sends the spans of b in one ConsumeTraces call, without holding c.mu.
// accepted is true on success or a permanent error, when the spans must not
// be sent again.
func (c *cicdConnector) emit(ctx context.Context, b batch) (accepted bool) {
	err := c.next.ConsumeTraces(ctx, b.td)
	switch {
	case err == nil:
		b.fx.apply(ctx, c.logger)
	case consumererror.IsPermanent(err):
		c.logger.Error("dropped spans rejected by the next consumer", zap.Int("spans", len(b.due)), zap.Error(err))
	default:
		c.tb.ConnectorCicdeventsEmitRetries.Add(ctx, int64(len(b.due)))
		c.logger.Warn("failed to emit spans, will retry", zap.Int("spans", len(b.due)), zap.Error(err))
		return false
	}
	return true
}

// nextRetry returns the retry state of key after one more failed attempt at now.
func (c *cicdConnector) nextRetry(key string, now time.Time) retryState {
	return c.retries[key].failedAt(now)
}

// dueRecord reports whether rec is due at now. A record that is due as
// abandoned for the first time is returned as a clone with AbandonedAt set,
// leaving rec unchanged until the commit succeeds. Once AbandonedAt is set,
// the record stays due as abandoned until it is emitted or an ended event
// makes it an ended span. No record is due as abandoned during the startup
// grace period, even if AbandonedAt was set before a restart: its ended event
// may be queued upstream.
func (c *cicdConnector) dueRecord(rec *state.Record, now time.Time) (*state.Record, bool) {
	if rec.HasEnded() {
		return rec, !now.Before(rec.EndedAt.Add(c.cfg.EndedGracePeriod))
	}
	if now.Before(c.startedAt.Add(c.cfg.StartupGracePeriod)) {
		return nil, false
	}
	if !rec.AbandonedAt.IsZero() {
		return rec, true
	}
	if now.Before(rec.LastSeen.Add(c.cfg.AbandonedTimeout)) {
		return nil, false
	}
	rec = rec.Clone()
	rec.AbandonedAt = now
	return rec, true
}

type resourceKey struct {
	schemaURL string
	attrs     [16]byte
}

type scopeKey struct {
	resource  resourceKey
	schemaURL string
	name      string
	version   string
	attrs     [16]byte
}

// grouper merges single-span ResourceSpans into td, one ResourceSpans per
// distinct resource and one ScopeSpans per distinct scope within it.
type grouper struct {
	td        ptrace.Traces
	resources map[resourceKey]ptrace.ResourceSpans
	scopes    map[scopeKey]ptrace.ScopeSpans
}

func newGrouper(td ptrace.Traces) *grouper {
	return &grouper{td: td, resources: map[resourceKey]ptrace.ResourceSpans{}, scopes: map[scopeKey]ptrace.ScopeSpans{}}
}

func (g *grouper) add(src ptrace.ResourceSpans) {
	rk := resourceKey{schemaURL: src.SchemaUrl(), attrs: xhash.MapHash(src.Resource().Attributes())}
	srcScope := src.ScopeSpans().At(0)
	sk := scopeKey{
		resource:  rk,
		schemaURL: srcScope.SchemaUrl(),
		name:      srcScope.Scope().Name(),
		version:   srcScope.Scope().Version(),
		attrs:     xhash.MapHash(srcScope.Scope().Attributes()),
	}
	ss, ok := g.scopes[sk]
	if !ok {
		rs, ok := g.resources[rk]
		if !ok {
			rs = g.td.ResourceSpans().AppendEmpty()
			src.Resource().CopyTo(rs.Resource())
			rs.SetSchemaUrl(src.SchemaUrl())
			g.resources[rk] = rs
		}
		ss = rs.ScopeSpans().AppendEmpty()
		srcScope.Scope().CopyTo(ss.Scope())
		ss.SetSchemaUrl(srcScope.SchemaUrl())
		g.scopes[sk] = ss
	}
	srcScope.Spans().MoveAndAppendTo(ss.Spans())
}
