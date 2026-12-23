// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"context"

	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/metric"
	"go.uber.org/zap"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/store"
)

// tracesInput is the traces input of a connector. It shares everything with
// the logs input except next, its own output for the forwarded spans.
type tracesInput struct {
	*cicdConnector
	next consumer.Traces
}

var _ connector.Traces = (*tracesInput)(nil)

// Shutdown stops the connector if the logs input doesn't use it anymore.
func (t *tracesInput) Shutdown(ctx context.Context) error {
	return t.shutdownInput(ctx, inputTraces)
}

// ConsumeTraces forwards td, and ends the spans whose exported span it holds:
// their record, if any, is replaced by a tombstone. Exported spans that the
// connector already emitted, rebuilt or as abandoned, are dropped instead.
//
// If the next consumer fails, its error is returned and the state is left as
// it was. If only the storage commit fails, nil is returned, because the
// upstream would otherwise resend spans that were accepted: the tombstones are
// kept in memory, and written by a later tick or by Shutdown. Until then, a
// crash loses them, and the span may be emitted a second time.
//
// c.mu isn't held while the next consumer is called. The emitter goroutine
// doesn't send the spans being forwarded, and a span that it is sending is
// waited for: the outcome decides whether the exported span is late, and a
// snapshot must not arrive after the exported span.
func (t *tracesInput) ConsumeTraces(ctx context.Context, td ptrace.Traces) error {
	c := t.cicdConnector
	f, err := c.beginForward(ctx, exportedSpans(td))
	if err != nil {
		return err
	}
	// td belongs to the next consumer once it is called, so it isn't used after.
	if out, ok := withoutSpans(td, f.late); ok {
		if err := t.next.ConsumeTraces(ctx, out); err != nil {
			c.abortForward(f)
			return err
		}
	}
	c.finishForward(ctx, f)
	return nil
}

// exportedSpan identifies a received span.
type exportedSpan struct {
	key string
	// cicd is true if the span itself tells that it is a CI/CD span.
	cicd bool
}

// exportedSpans returns the spans of td that have a valid span context.
func exportedSpans(td ptrace.Traces) []exportedSpan {
	spans := make([]exportedSpan, 0, td.SpanCount())
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, sp := range ss.Spans().All() {
				if sp.TraceID().IsEmpty() || sp.SpanID().IsEmpty() {
					continue
				}
				spans = append(spans, exportedSpan{
					key:  store.SpanKey(sp.TraceID(), sp.SpanID()),
					cicd: lifecycle.IsExportedSpan(sp),
				})
			}
		}
	}
	return spans
}

// withoutSpans returns td without the spans in late, and without the scopes
// and resources this leaves empty. ok is false if no span is left. td isn't
// modified: it is copied if a span has to be removed.
func withoutSpans(td ptrace.Traces, late map[string]int64) (out ptrace.Traces, ok bool) {
	if len(late) == 0 {
		return td, true
	}
	out = ptrace.NewTraces()
	td.CopyTo(out)
	out.ResourceSpans().RemoveIf(func(rs ptrace.ResourceSpans) bool {
		scopes := rs.ScopeSpans().Len()
		rs.ScopeSpans().RemoveIf(func(ss ptrace.ScopeSpans) bool {
			spans := ss.Spans().Len()
			ss.Spans().RemoveIf(func(sp ptrace.Span) bool {
				return late[store.SpanKey(sp.TraceID(), sp.SpanID())] > 0
			})
			return spans > 0 && ss.Spans().Len() == 0
		})
		return scopes > 0 && rs.ScopeSpans().Len() == 0
	})
	return out, out.SpanCount() > 0
}

// forward holds the CI/CD spans of one ConsumeTraces call: the number of
// spans received for each key.
type forward struct {
	// forwarded holds the spans to forward and tombstone.
	forwarded map[string]int64
	// late holds the spans to drop, because the connector emitted them.
	late map[string]int64
}

// beginForward decides what to do with each span and marks the ones to
// forward as in flight. The caller must then call abortForward or
// finishForward. It waits while the emitter is sending one of the spans.
func (c *cicdConnector) beginForward(ctx context.Context, spans []exportedSpan) (forward, error) {
	for {
		c.mu.Lock()
		if c.store == nil {
			c.mu.Unlock()
			return forward{}, errNotRunning
		}
		if !c.emitting.hasAny(spans) {
			break
		}
		done := c.emitting.done
		c.mu.Unlock()
		select {
		case <-done:
		case <-ctx.Done():
			return forward{}, ctx.Err()
		}
	}
	defer c.mu.Unlock()

	f := forward{forwarded: map[string]int64{}, late: map[string]int64{}}
	for _, sp := range spans {
		e := c.entries[sp.key]
		switch {
		case e.Tombstone != nil && !e.Tombstone.Forwarded:
			f.late[sp.key]++
		case e.Tombstone != nil || e.Record != nil || sp.cicd:
			f.forwarded[sp.key]++
		}
	}
	for k := range f.forwarded {
		c.forwarding[k]++
	}
	return f, nil
}

func (c *cicdConnector) abortForward(f forward) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endForward(f)
}

// endForward unmarks the spans of f as in flight. c.mu must be held.
func (c *cicdConnector) endForward(f forward) {
	for k := range f.forwarded {
		c.forwarding[k]--
		if c.forwarding[k] == 0 {
			delete(c.forwarding, k)
		}
	}
}

// finishForward writes the tombstones of the forwarded spans and extends those
// of the late ones, once the next consumer accepted the batch.
func (c *cicdConnector) finishForward(ctx context.Context, f forward) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.endForward(f)
	if len(f.forwarded) == 0 && len(f.late) == 0 {
		return
	}

	now := c.now()
	deadline := now.Add(c.cfg.EmittedRetention)
	puts := make(map[string]store.Entry, len(f.forwarded)+len(f.late))
	var forwarded, late int64
	for k, n := range f.forwarded {
		// Events merged into a record meanwhile are superseded, as for a span
		// that the emitter sends.
		puts[k] = store.Entry{Tombstone: &state.Tombstone{EmittedAt: now, Deadline: deadline, Forwarded: true}}
		forwarded += n
	}
	for k, n := range f.late {
		// The tombstone can have expired while the batch was forwarded.
		t := state.Tombstone{EmittedAt: now}
		if cur := c.entries[k].Tombstone; cur != nil {
			t = *cur
		}
		t.Deadline = deadline
		puts[k] = store.Entry{Tombstone: &t}
		late += n
		c.logger.Debug("dropped exported span for an already emitted span", zap.String("key", k))
	}
	if forwarded > 0 {
		c.tb.ConnectorCicdeventsSpansEmitted.Add(ctx, forwarded, metric.WithAttributes(attribute.String("outcome", outcomeExported)))
	}
	if late > 0 {
		c.tb.ConnectorCicdeventsSpansDropped.Add(ctx, late, metric.WithAttributes(attribute.String("reason", reasonLate)))
	}

	if c.store == nil {
		// Only if the upstream didn't wait for this call before Shutdown.
		c.logger.Error("stopped before the state of forwarded spans was persisted; they may be emitted again after a restart", zap.Int("spans", len(puts)))
		return
	}
	// The spans were accepted, so the commit isn't skipped if ctx is canceled.
	err := c.store.Commit(context.WithoutCancel(ctx), puts, nil)
	c.applyPuts(ctx, puts)
	if err != nil {
		c.tb.ConnectorCicdeventsStorageErrors.Add(ctx, 1)
		c.logger.Error("failed to persist the state of forwarded spans, will retry", zap.Int("spans", len(puts)), zap.Error(err))
		for k := range puts {
			c.unsaved[k] = struct{}{}
		}
	}
}
