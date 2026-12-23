// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector"

import (
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/component"
)

// Config defines the configuration for the CI/CD events connector.
type Config struct {
	// Storage is the ID of the storage extension used to persist span state.
	Storage component.ID `mapstructure:"storage"`
	// EndedGracePeriod is how long to wait after an ended event before emitting the span.
	EndedGracePeriod time.Duration `mapstructure:"ended_grace_period"`
	// AbandonedTimeout is how long a span may stay open without an ended event before it is emitted as abandoned.
	AbandonedTimeout time.Duration `mapstructure:"abandoned_timeout"`
	// StartupGracePeriod is how long after start no span is emitted as abandoned, so that events queued upstream while the collector was down can still arrive.
	StartupGracePeriod time.Duration `mapstructure:"startup_grace_period"`
	// EmittedRetention is how long to remember emitted spans to deduplicate late events.
	EmittedRetention time.Duration `mapstructure:"emitted_retention"`
	// EmitInProgressSpans is experimental: it emits a snapshot of each open span, with its end time unset, and may change or be removed.
	EmitInProgressSpans bool `mapstructure:"emit_in_progress_spans"`

	_ struct{} // Prevent unkeyed literal initialization
}

// Validate checks the configuration.
func (c *Config) Validate() error {
	var errs []error
	if c.Storage == (component.ID{}) {
		errs = append(errs, errors.New("storage must be set to the ID of a storage extension"))
	}
	if c.EndedGracePeriod < 0 {
		errs = append(errs, fmt.Errorf("ended_grace_period must not be negative, got %s", c.EndedGracePeriod))
	}
	if c.AbandonedTimeout <= c.EndedGracePeriod {
		errs = append(errs, fmt.Errorf("abandoned_timeout (%s) must be greater than ended_grace_period (%s)", c.AbandonedTimeout, c.EndedGracePeriod))
	}
	if c.StartupGracePeriod < 0 {
		errs = append(errs, fmt.Errorf("startup_grace_period must not be negative, got %s", c.StartupGracePeriod))
	}
	if c.EmittedRetention <= 0 {
		errs = append(errs, fmt.Errorf("emitted_retention must be greater than 0, got %s", c.EmittedRetention))
	}
	return errors.Join(errs...)
}
