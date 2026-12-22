// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/ptrace"
)

const testDowntime = 2 * time.Hour

// restartAfterDowntime stores records, stops the connector that consumed
// them, and starts another one on the same storage testDowntime later.
func restartAfterDowntime(t *testing.T, cfg *Config, records ...lr) (c *testConn, restart time.Time) {
	t.Helper()
	st := newTestStorage()
	first := newTestConnector(t, cfg, st)
	first.consume(t, records...)
	require.NoError(t, first.Shutdown(t.Context()))
	restart = testStartTime.Add(testDowntime)
	return newTestConnectorAt(t, cfg, st, restart), restart
}

func TestStartupGracePeriodDelaysAbandonment(t *testing.T) {
	cfg := testConfig()
	c, restart := restartAfterDowntime(t, cfg, started(1))

	c.at(t, restart, cfg.StartupGracePeriod-time.Nanosecond)
	assert.Equal(t, 0, c.sink.callCount())

	c.at(t, restart, cfg.StartupGracePeriod)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, ptrace.StatusCodeError, spans[0].Status().Code())
	assert.Equal(t, pcommon.NewTimestampFromTime(restart.Add(cfg.StartupGracePeriod)), spans[0].EndTimestamp())
}

func TestStartupGracePeriodMergesQueuedEnded(t *testing.T) {
	cfg := testConfig()
	c, restart := restartAfterDowntime(t, cfg, started(1))

	c.at(t, restart, time.Minute)
	c.consume(t, ended(1))
	c.at(t, restart, time.Minute+cfg.EndedGracePeriod)

	// The ended span doesn't wait for the end of the startup grace period.
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, ptrace.StatusCodeOk, spans[0].Status().Code())
	assert.Equal(t, pcommon.Timestamp(200), spans[0].EndTimestamp())
}

func TestStartupGracePeriodForwardsQueuedExportedSpan(t *testing.T) {
	cfg := testConfig()
	c, restart := restartAfterDowntime(t, cfg, started(1))

	c.at(t, restart, time.Minute)
	c.consumeSpans(t, exportedTask(1))
	c.at(t, restart, cfg.StartupGracePeriod)

	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, "exported task", spans[0].Name())
	assertSpansEmitted(t, c, map[string]int64{"exported": 1})
}

func TestStartupGracePeriodMergesQueuedProgress(t *testing.T) {
	cfg := testConfig()
	c, restart := restartAfterDowntime(t, cfg, started(1))

	c.at(t, restart, time.Minute)
	c.consume(t, progress(1))
	c.at(t, restart, cfg.StartupGracePeriod)
	assert.Equal(t, 0, c.sink.callCount())

	c.at(t, restart, time.Minute+cfg.AbandonedTimeout)
	assert.Equal(t, 1, c.sink.SpanCount())
}

func TestStartupGracePeriodDoesNotDelayStoredEnded(t *testing.T) {
	c, restart := restartAfterDowntime(t, testConfig(), started(1), ended(1))

	c.at(t, restart, time.Second)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, ptrace.StatusCodeOk, spans[0].Status().Code())
}

func TestZeroStartupGracePeriodAbandonsOnFirstTick(t *testing.T) {
	cfg := testConfig()
	cfg.StartupGracePeriod = 0
	c, restart := restartAfterDowntime(t, cfg, started(1))

	c.at(t, restart, 0)
	spans := c.spans()
	require.Len(t, spans, 1)
	assert.Equal(t, ptrace.StatusCodeError, spans[0].Status().Code())
}

// TestStartupGracePeriodHoldsStoredAbandonment restarts with a span that was
// declared abandoned before the shutdown but not accepted downstream.
func TestStartupGracePeriodHoldsStoredAbandonment(t *testing.T) {
	for _, tt := range []struct {
		name       string
		queued     []lr
		wantStatus ptrace.StatusCode
		wantEnd    pcommon.Timestamp
	}{
		{
			name:       "ended arrives",
			queued:     []lr{ended(1)},
			wantStatus: ptrace.StatusCodeOk,
			wantEnd:    200,
		},
		{
			name:       "no event arrives",
			wantStatus: ptrace.StatusCodeError,
			wantEnd:    pcommon.NewTimestampFromTime(testStartTime.Add(30 * time.Minute)),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg := testConfig()
			st := newTestStorage()
			first := newTestConnector(t, cfg, st)
			first.consume(t, started(1))
			first.sink.failNext(errDownstream)
			first.at(t, testStartTime, cfg.AbandonedTimeout)
			require.False(t, first.entries[spanKey(1)].Record.AbandonedAt.IsZero())
			require.NoError(t, first.Shutdown(t.Context()))

			restart := testStartTime.Add(testDowntime)
			c := newTestConnectorAt(t, cfg, st, restart)
			c.at(t, restart, time.Second)
			require.Equal(t, 0, c.sink.callCount())
			c.consume(t, tt.queued...)

			c.at(t, restart, cfg.StartupGracePeriod)
			spans := c.spans()
			require.Len(t, spans, 1)
			assert.Equal(t, tt.wantStatus, spans[0].Status().Code())
			assert.Equal(t, tt.wantEnd, spans[0].EndTimestamp())
		})
	}
}
