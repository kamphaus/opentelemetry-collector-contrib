// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/connector/connectortest"
	"go.opentelemetry.io/collector/connector/xconnector"
	"go.opentelemetry.io/collector/consumer/consumertest"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"go.opentelemetry.io/otel/sdk/metric/metricdata/metricdatatest"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadatatest"
	"github.com/open-telemetry/opentelemetry-collector-contrib/extension/storage/storagetest"
)

func createTestConnector(t *testing.T, cfg *Config) *cicdConnector {
	t.Helper()
	xf := NewFactory().(xconnector.Factory)
	conn, err := xf.CreateLogsToTraces(t.Context(), connectortest.NewNopSettings(metadata.Type), cfg, consumertest.NewNop())
	require.NoError(t, err)
	return conn.(*cicdConnector)
}

func TestLifecycle(t *testing.T) {
	cfg := testConfig()
	c := createTestConnector(t, cfg)
	host := storagetest.NewStorageHost().WithInMemoryStorageExtension("cicd")
	require.NoError(t, c.Start(t.Context(), host))
	require.NoError(t, c.Shutdown(t.Context()))
}

func TestShutdownWithoutStart(t *testing.T) {
	require.NoError(t, createTestConnector(t, testConfig()).Shutdown(t.Context()))
}

func TestStartMissingStorage(t *testing.T) {
	cfg := testConfig()
	c := createTestConnector(t, cfg)
	err := c.Start(t.Context(), storagetest.NewStorageHost())
	require.ErrorContains(t, err, cfg.Storage.String())
	require.NoError(t, c.Shutdown(t.Context()))
}

func TestStartNonStorageExtension(t *testing.T) {
	cfg := testConfig()
	cfg.Storage = storagetest.NewNonStorageID("cicd")
	c := createTestConnector(t, cfg)
	err := c.Start(t.Context(), storagetest.NewStorageHost().WithNonStorageExtension("cicd"))
	require.ErrorContains(t, err, cfg.Storage.String())
	require.NoError(t, c.Shutdown(t.Context()))
}

func TestShutdownClosesClient(t *testing.T) {
	st := newTestStorage()
	c := newTestConnector(t, testConfig(), st)
	require.NoError(t, c.Shutdown(t.Context()))
	require.Equal(t, 1, st.client.closeHits)
}

func TestStartSkipsUndecodableValue(t *testing.T) {
	st := newTestStorage()
	seed := newTestConnector(t, testConfig(), st)
	require.NoError(t, seed.ConsumeLogs(t.Context(), logsOf(t,
		lr{name: lifecycle.EventTaskStarted, span: 1, ts: 100},
		lr{name: lifecycle.EventTaskStarted, span: 2, ts: 100},
	)))
	require.NoError(t, st.client.Set(t.Context(), spanKey(2), []byte("garbage")))

	c := newTestConnector(t, testConfig(), st)
	assert.Len(t, c.entries, 1)
	assert.Contains(t, c.entries, spanKey(1))
	metadatatest.AssertEqualConnectorCicdeventsStorageErrors(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	metadatatest.AssertEqualConnectorCicdeventsOpenSpans(t, c.tt, []metricdata.DataPoint[int64]{dp(1)}, metricdatatest.IgnoreTimestamp())
	warns := c.logs.FilterLevelExact(zapcore.WarnLevel).FilterField(zap.String("key", spanKey(2)))
	assert.Equal(t, 1, warns.Len())
}
