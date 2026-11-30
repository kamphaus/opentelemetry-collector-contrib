// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"fmt"
	"math/rand/v2"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"

	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/golden"
	"github.com/open-telemetry/opentelemetry-collector-contrib/pkg/pdatatest/ptracetest"
)

// e2eCases are the directories under testdata/e2e. Each holds input.yaml, the
// lifecycle events in the order they're fed, and expected.yaml, the spans
// emitted once every deadline has passed.
var e2eCases = []string{
	"restart_example",
	"ended_only",
	"takeover_extra_keys",
	"abandoned",
	"two_tasks_one_run",
}

// e2eFeedTime is the collector time at which every event is fed, after the
// timestamps of all input events. The abandoned end time in expected.yaml is
// e2eFeedTime + abandoned_timeout.
var e2eFeedTime = time.Unix(1_700_003_700, 0).UTC()

// readRecords returns each log record of the case's input.yaml as its own
// plog.Logs, keeping its resource and scope, in file order.
func readRecords(t *testing.T, name string) []plog.Logs {
	t.Helper()
	ld, err := golden.ReadLogs(filepath.Join("testdata", "e2e", name, "input.yaml"))
	require.NoError(t, err)
	var out []plog.Logs
	for _, rl := range ld.ResourceLogs().All() {
		for _, sl := range rl.ScopeLogs().All() {
			for _, rec := range sl.LogRecords().All() {
				one := plog.NewLogs()
				orl := one.ResourceLogs().AppendEmpty()
				rl.Resource().CopyTo(orl.Resource())
				orl.SetSchemaUrl(rl.SchemaUrl())
				osl := orl.ScopeLogs().AppendEmpty()
				sl.Scope().CopyTo(osl.Scope())
				osl.SetSchemaUrl(sl.SchemaUrl())
				rec.CopyTo(osl.LogRecords().AppendEmpty())
				out = append(out, one)
			}
		}
	}
	require.NotEmpty(t, out)
	return out
}

// runE2E feeds records one per ConsumeLogs call at e2eFeedTime, ticks past the
// grace period and the abandoned timeout, and compares the emitted spans to
// the case's expected.yaml.
func runE2E(t *testing.T, name string, records []plog.Logs) {
	t.Helper()
	cfg := testConfig()
	c := newTestConnector(t, cfg, newTestStorage())
	c.clock.Set(e2eFeedTime)
	for _, ld := range records {
		require.NoError(t, c.ConsumeLogs(t.Context(), ld))
	}
	c.at(t, e2eFeedTime, cfg.EndedGracePeriod)
	c.at(t, e2eFeedTime, cfg.AbandonedTimeout)

	got := ptrace.NewTraces()
	for _, td := range c.sink.AllTraces() {
		td.ResourceSpans().MoveAndAppendTo(got.ResourceSpans())
	}
	want, err := golden.ReadTraces(filepath.Join("testdata", "e2e", name, "expected.yaml"))
	require.NoError(t, err)
	require.NoError(t, ptracetest.CompareTraces(want, got,
		ptracetest.IgnoreResourceSpansOrder(), ptracetest.IgnoreSpansOrder()))
	// CompareTraces doesn't compare span flags.
	assert.Equal(t, spanFlags(want), spanFlags(got))
}

func spanFlags(td ptrace.Traces) map[pcommon.SpanID]uint32 {
	out := map[pcommon.SpanID]uint32{}
	for _, rs := range td.ResourceSpans().All() {
		for _, ss := range rs.ScopeSpans().All() {
			for _, sp := range ss.Spans().All() {
				out[sp.SpanID()] = sp.Flags()
			}
		}
	}
	return out
}

func TestGolden(t *testing.T) {
	for _, name := range e2eCases {
		t.Run(name, func(t *testing.T) {
			runE2E(t, name, readRecords(t, name))
		})
	}
}

// TestGoldenShuffledAndReplayed checks that the order of the events and
// receiving each one twice don't change the result. takeover_extra_keys is
// left out: there the first ended event received is final by definition.
func TestGoldenShuffledAndReplayed(t *testing.T) {
	for _, name := range e2eCases {
		if name == "takeover_extra_keys" {
			continue
		}
		for seed := uint64(1); seed <= 5; seed++ {
			t.Run(fmt.Sprintf("%s/seed_%d", name, seed), func(t *testing.T) {
				records := readRecords(t, name)
				records = append(records, records...)
				rand.New(rand.NewPCG(seed, seed)).Shuffle(len(records), func(i, j int) {
					records[i], records[j] = records[j], records[i]
				})
				runE2E(t, name, records)
			})
		}
	}
}
