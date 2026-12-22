// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"context"
	"sync"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/connector"
	"go.opentelemetry.io/collector/consumer"
)

// input is one of the inputs of a connector.
type input uint8

const (
	inputLogs input = iota
	inputTraces
)

// instances holds the running connector of each config. The Collector calls
// the factory once per signal pair, with the same config pointer, and both
// inputs must share one connector.
//
// internal/sharedcomponent isn't used because it stops the component on the
// first Shutdown, while the other input's pipeline may still be flushing.
type instances struct {
	mu       sync.Mutex
	byConfig map[*Config]*instance
}

type instance struct {
	conn *cicdConnector
	// open holds the inputs that were created and not yet shut down.
	open map[input]struct{}
}

func newInstances() *instances {
	return &instances{byConfig: map[*Config]*instance{}}
}

// open returns the connector of cfg for the given input, creating it if no
// other input did. The Collector gives both inputs equivalent outputs, but
// with their own telemetry attributes. The emitted spans are the result of the
// logs input, so its settings and output are used if there is one, whichever
// input is created first.
func (s *instances) open(in input, set connector.Settings, cfg *Config, next consumer.Traces) (*cicdConnector, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst, ok := s.byConfig[cfg]
	switch {
	case !ok:
		conn, err := newConnector(set, cfg, next)
		if err != nil {
			return nil, err
		}
		conn.instances = s
		inst = &instance{conn: conn, open: map[input]struct{}{}}
		s.byConfig[cfg] = inst
	case in == inputLogs:
		if err := inst.conn.setOutput(set, next); err != nil {
			return nil, err
		}
	}
	inst.open[in] = struct{}{}
	return inst.conn, nil
}

// close reports whether conn has no open input left once in is shut down. If
// so, its config is released, and creates a new connector from then on.
func (s *instances) close(in input, conn *cicdConnector) (last bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	inst, ok := s.byConfig[conn.cfg]
	if !ok || inst.conn != conn {
		return true
	}
	delete(inst.open, in)
	if len(inst.open) > 0 {
		return false
	}
	delete(s.byConfig, conn.cfg)
	return true
}

func (s *instances) createLogsToTraces(_ context.Context, set connector.Settings, cfg component.Config, next consumer.Traces) (connector.Logs, error) {
	return s.open(inputLogs, set, cfg.(*Config), next)
}

func (s *instances) createTracesToTraces(_ context.Context, set connector.Settings, cfg component.Config, next consumer.Traces) (connector.Traces, error) {
	conn, err := s.open(inputTraces, set, cfg.(*Config), next)
	if err != nil {
		return nil, err
	}
	return &tracesInput{cicdConnector: conn, next: next}, nil
}
