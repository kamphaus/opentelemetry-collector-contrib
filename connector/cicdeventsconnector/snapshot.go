// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"context"
	"slices"
	"time"

	"go.opentelemetry.io/collector/consumer/consumererror"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
)

// snapshotState is what the connector remembers about a span's snapshots. It
// isn't persisted, so a restart sends a snapshot of every open span again.
type snapshotState struct {
	// sentLastSeen is the LastSeen of the last snapshot that was accepted or
	// permanently rejected.
	sentLastSeen time.Time
	// retry is the backoff of failed snapshots. It is separate from
	// cicdConnector.retries, so that it never delays the final span.
	retry retryState
	// abandonedSent is true if the span was sent as abandoned, but its
	// tombstone couldn't be stored. A snapshot would replace that span.
	abandonedSent bool
}

// snapshotBatch holds the snapshots of one tick, built under c.mu and sent
// without it.
type snapshotBatch struct {
	// lastSeen holds the LastSeen that each snapshot in td was built with.
	lastSeen map[string]time.Time
	td       ptrace.Traces
}

// emitSnapshots sends a snapshot of each open span that received an event
// since its last one, all in one ConsumeTraces call. It writes nothing to
// storage and leaves the records as they are.
//
// As in emitDue, c.mu is released during ConsumeTraces, and exported spans wait
// for the snapshot of their span. They are then forwarded, because a snapshot
// leaves no tombstone. An event merged while the snapshot is in flight makes
// the span due for another one.
func (c *cicdConnector) emitSnapshots(ctx context.Context, now time.Time) {
	if ctx.Err() != nil {
		return
	}
	b := c.collectSnapshots(now)
	if len(b.lastSeen) == 0 {
		return
	}
	n := len(b.lastSeen)
	err := c.next.ConsumeTraces(ctx, b.td)
	// The backoff counts from here, not from the start of the tick: a call that
	// took longer than the backoff would otherwise be repeated at once.
	returned := c.now()
	failed := false
	switch {
	case err == nil:
		c.tb.ConnectorCicdeventsSnapshotsEmitted.Add(ctx, int64(n))
	case consumererror.IsPermanent(err):
		c.logger.Error("dropped snapshots rejected by the next consumer", zap.Int("snapshots", n), zap.Error(err))
	default:
		failed = true
		c.logger.Warn("failed to emit snapshots, will retry", zap.Int("snapshots", n), zap.Error(err))
	}

	c.mu.Lock()
	defer c.mu.Unlock()
	c.endEmission()
	for k, lastSeen := range b.lastSeen {
		// A late exported span doesn't wait for the snapshot if the record was
		// created after its batch arrived, because the tombstone had expired. It
		// then replaces the record with a tombstone, which needs no state here.
		if c.entries[k].Record == nil {
			continue
		}
		s := c.snapshots[k]
		if failed {
			s.retry = s.retry.failedAt(returned)
		} else {
			s.sentLastSeen = lastSeen
			s.retry = retryState{}
		}
		c.snapshots[k] = s
	}
}

// collectSnapshots builds the snapshots due at now, and marks their spans as
// being sent. It returns none if the connector isn't started.
func (c *cicdConnector) collectSnapshots(now time.Time) snapshotBatch {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.store == nil {
		return snapshotBatch{}
	}
	var due []string
	for k, e := range c.entries {
		if e.Record != nil && c.forwarding[k] == 0 && c.snapshots[k].due(e.Record, now) {
			due = append(due, k)
		}
	}
	if len(due) == 0 {
		return snapshotBatch{}
	}
	slices.Sort(due)
	c.emitting = newEmission(due)

	b := snapshotBatch{lastSeen: make(map[string]time.Time, len(due)), td: ptrace.NewTraces()}
	g := newGrouper(b.td)
	for _, k := range due {
		rec := c.entries[k].Record
		g.add(rec.BuildSnapshot())
		b.lastSeen[k] = rec.LastSeen
	}
	return b
}

// due reports whether a snapshot of rec has to be sent at now. A span that
// ended or was declared abandoned gets none, even if its final span wasn't
// accepted yet.
func (s snapshotState) due(rec *state.Record, now time.Time) bool {
	return !rec.HasEnded() &&
		rec.AbandonedAt.IsZero() &&
		!s.abandonedSent &&
		!rec.LastSeen.Equal(s.sentLastSeen) &&
		!now.Before(s.retry.next)
}

// markAbandonedSent remembers that the span of key was sent as abandoned
// without its tombstone being stored. c.mu must be held.
func (c *cicdConnector) markAbandonedSent(key string) {
	s := c.snapshots[key]
	s.abandonedSent = true
	c.snapshots[key] = s
}
