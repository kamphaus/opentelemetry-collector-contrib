// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package cicdeventsconnector

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/confmap/confmaptest"

	"github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/metadata"
)

func TestLoadConfig(t *testing.T) {
	cm, err := confmaptest.LoadConf(filepath.Join("testdata", "config.yaml"))
	require.NoError(t, err)

	tests := []struct {
		id       component.ID
		expected *Config
	}{
		{
			id: component.NewID(metadata.Type),
			expected: &Config{
				Storage:             component.MustNewID("file_storage"),
				EndedGracePeriod:    15 * time.Second,
				AbandonedTimeout:    30 * time.Minute,
				StartupGracePeriod:  5 * time.Minute,
				EmittedRetention:    time.Hour,
				EmitInProgressSpans: false,
			},
		},
		{
			id: component.NewIDWithName(metadata.Type, "custom"),
			expected: &Config{
				Storage:             component.MustNewID("file_storage"),
				EndedGracePeriod:    time.Second,
				AbandonedTimeout:    10 * time.Minute,
				StartupGracePeriod:  2 * time.Minute,
				EmittedRetention:    2 * time.Hour,
				EmitInProgressSpans: true,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.id.String(), func(t *testing.T) {
			cfg := NewFactory().CreateDefaultConfig()
			sub, err := cm.Sub(tt.id.String())
			require.NoError(t, err)
			require.NoError(t, sub.Unmarshal(cfg))
			assert.Equal(t, tt.expected, cfg)
		})
	}
}

func TestValidate(t *testing.T) {
	valid := func(mutate func(*Config)) *Config {
		cfg := &Config{
			Storage:          component.MustNewID("file_storage"),
			EndedGracePeriod: time.Second,
			AbandonedTimeout: 10 * time.Minute,
			EmittedRetention: 2 * time.Hour,
		}
		if mutate != nil {
			mutate(cfg)
		}
		return cfg
	}
	tests := []struct {
		name    string
		cfg     *Config
		wantErr string
	}{
		{name: "valid", cfg: valid(nil)},
		{name: "zero grace period is valid", cfg: valid(func(c *Config) { c.EndedGracePeriod = 0 })},
		{name: "missing storage", cfg: valid(func(c *Config) { c.Storage = component.ID{} }), wantErr: "storage"},
		{name: "abandoned_timeout equal to grace", cfg: valid(func(c *Config) { c.AbandonedTimeout = c.EndedGracePeriod }), wantErr: "abandoned_timeout"},
		{name: "abandoned_timeout below grace", cfg: valid(func(c *Config) { c.AbandonedTimeout = time.Millisecond }), wantErr: "abandoned_timeout"},
		{name: "zero emitted_retention", cfg: valid(func(c *Config) { c.EmittedRetention = 0 }), wantErr: "emitted_retention"},
		{name: "negative emitted_retention", cfg: valid(func(c *Config) { c.EmittedRetention = -time.Second }), wantErr: "emitted_retention"},
		{name: "negative grace period", cfg: valid(func(c *Config) { c.EndedGracePeriod = -time.Second }), wantErr: "ended_grace_period"},
		{name: "zero startup grace period is valid", cfg: valid(func(c *Config) { c.StartupGracePeriod = 0 })},
		{name: "startup grace period above abandoned_timeout is valid", cfg: valid(func(c *Config) { c.StartupGracePeriod = time.Hour })},
		{name: "negative startup grace period", cfg: valid(func(c *Config) { c.StartupGracePeriod = -time.Second }), wantErr: "startup_grace_period"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			err := tt.cfg.Validate()
			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}
