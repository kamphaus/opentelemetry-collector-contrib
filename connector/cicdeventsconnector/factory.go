// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/connector/xconnector"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadata"
)

// NewFactory returns a ConnectorFactory.
func NewFactory() connector.Factory {
	shared := newInstances()
	return xconnector.NewFactory(
		metadata.Type,
		createDefaultConfig,
		xconnector.WithLogsToTraces(shared.createLogsToTraces, metadata.LogsToTracesStability),
		xconnector.WithTracesToTraces(shared.createTracesToTraces, metadata.TracesToTracesStability),
	)
}

func createDefaultConfig() component.Config {
	return &Config{
		EndedGracePeriod: 5 * time.Second,
		AbandonedTimeout: 30 * time.Minute,
		EmittedRetention: time.Hour,
	}
}
