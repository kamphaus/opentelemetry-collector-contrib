// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"context"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
)

type cicdConnector struct {
	cfg  *Config
	next consumer.Traces
}

var _ connector.Logs = (*cicdConnector)(nil)

//nolint:unparam // the error return is used once the connector is fully implemented
func newConnector(_ connector.Settings, cfg *Config, next consumer.Traces) (*cicdConnector, error) {
	return &cicdConnector{cfg: cfg, next: next}, nil
}

func (*cicdConnector) Start(context.Context, component.Host) error { return nil }

func (*cicdConnector) Shutdown(context.Context) error { return nil }

func (*cicdConnector) Capabilities() consumer.Capabilities {
	return consumer.Capabilities{MutatesData: false}
}

func (*cicdConnector) ConsumeLogs(context.Context, plog.Logs) error { return nil }
