// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver

import (
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/configauth"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/config/configopaque"
	"go.opentelemetry.io/collector/config/configoptional"
	"go.opentelemetry.io/collector/confmap"
	"go.opentelemetry.io/collector/otelcol/otelcoltest"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/scraper/githubscraper"
)

func TestLoadConfig(t *testing.T) {
	factories, err := otelcoltest.NopFactories()
	require.NoError(t, err)

	factory := NewFactory()
	factories.Receivers[metadata.Type] = factory
	cfg, err := otelcoltest.LoadConfigAndValidate(filepath.Join("testdata", "config.yaml"), factories)

	require.NoError(t, err)
	require.NotNil(t, cfg)

	assert.Len(t, cfg.Receivers, 2)

	r0 := cfg.Receivers[component.NewID(metadata.Type)]
	defaultConfigGitHubReceiver := factory.CreateDefaultConfig()

	defaultConfigGitHubReceiver.(*Config).Scrapers = map[string]internal.Config{
		githubscraper.TypeStr: (&githubscraper.Factory{}).CreateDefaultConfig(),
	}

	defaultServerConfig := confighttp.NewDefaultServerConfig()
	defaultServerConfig.NetAddr = confignet.AddrConfig{
		Transport: confignet.TransportTypeTCP,
		Endpoint:  "localhost:8080",
	}
	defaultServerConfig.ReadTimeout = 500 * time.Millisecond
	defaultServerConfig.WriteTimeout = 500 * time.Millisecond
	defaultConfigGitHubReceiver.(*Config).WebHook = WebHook{
		ServerConfig: defaultServerConfig,
		Path:         "some/path",
		HealthPath:   "health/path",
		RequiredHeaders: map[string]configopaque.String{
			"key": "value-present",
		},
		GitHubHeaders: GitHubHeaders{
			Customizable: map[string]string{
				"User-Agent": "",
			},
			Fixed: map[string]string{
				"X-GitHub-Delivery":   "",
				"X-GitHub-Event":      "",
				"X-GitHub-Hook-ID":    "",
				"X-Hub-Signature-256": "",
			},
		},
		CICDEvents: defaultCICDEventsConfig(),
	}

	assert.Equal(t, defaultConfigGitHubReceiver, r0)

	r1 := cfg.Receivers[component.NewIDWithName(metadata.Type, "customname")].(*Config)
	expectedServerConfig := confighttp.NewDefaultServerConfig()
	expectedServerConfig.NetAddr = confignet.AddrConfig{
		Transport: confignet.TransportTypeTCP,
		Endpoint:  "localhost:8080",
	}
	expectedServerConfig.ReadTimeout = 500 * time.Millisecond
	expectedServerConfig.WriteTimeout = 500 * time.Millisecond
	storageID := component.MustNewIDWithName("file_storage", "github")
	expectedClientConfig := confighttp.NewDefaultClientConfig()
	expectedClientConfig.Endpoint = "https://github.example.com"
	expectedClientConfig.Timeout = 20 * time.Second
	expectedClientConfig.Auth = configoptional.Some(configauth.Config{
		AuthenticatorID: component.MustNewID("githubappauth"),
	})
	expectedConfig := &Config{
		ControllerConfig: scraperhelper.ControllerConfig{
			CollectionInterval: 30 * time.Second,
			InitialDelay:       1 * time.Second,
		},
		Scrapers: map[string]internal.Config{
			githubscraper.TypeStr: (&githubscraper.Factory{}).CreateDefaultConfig(),
		},
		MetricsBuilderConfig: metadata.NewDefaultMetricsBuilderConfig(),
		WebHook: WebHook{
			ServerConfig: expectedServerConfig,
			Path:         "some/path",
			HealthPath:   "health/path",
			RequiredHeaders: map[string]configopaque.String{
				"key": "value-present",
			},
			GitHubHeaders: GitHubHeaders{
				Customizable: map[string]string{
					"User-Agent": "",
				},
				Fixed: map[string]string{
					"X-GitHub-Delivery":   "",
					"X-GitHub-Event":      "",
					"X-GitHub-Hook-ID":    "",
					"X-Hub-Signature-256": "",
				},
			},
			CICDEvents: CICDEventsConfig{
				Enabled:      true,
				PollInterval: time.Minute,
				Storage:      &storageID,
				ClientConfig: expectedClientConfig,
			},
		},
	}

	assert.Equal(t, expectedConfig, r1)
}

// defaultCICDEventsConfig is what a receiver without `cicd_events` settings gets.
func defaultCICDEventsConfig() CICDEventsConfig {
	clientConfig := confighttp.NewDefaultClientConfig()
	clientConfig.Timeout = 15 * time.Second
	return CICDEventsConfig{
		PollInterval: 5 * time.Minute,
		ClientConfig: clientConfig,
	}
}

func TestDefaultCICDEventsConfig(t *testing.T) {
	cfg := createDefaultConfig().(*Config)

	assert.Equal(t, defaultCICDEventsConfig(), cfg.WebHook.CICDEvents)
}

func TestValidateCICDEventsPollInterval(t *testing.T) {
	tests := []struct {
		name         string
		enabled      bool
		pollInterval time.Duration
		wantErr      string
	}{
		{
			name:         "too short",
			enabled:      true,
			pollInterval: 29 * time.Second,
			wantErr:      "poll_interval must be at least 30s",
		},
		{
			name:         "minimum",
			enabled:      true,
			pollInterval: 30 * time.Second,
		},
		{
			name:         "too short but disabled",
			enabled:      false,
			pollInterval: 29 * time.Second,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			cfg := createDefaultConfig().(*Config)
			cfg.Scrapers = map[string]internal.Config{
				githubscraper.TypeStr: (&githubscraper.Factory{}).CreateDefaultConfig(),
			}
			cfg.WebHook.CICDEvents.Enabled = tt.enabled
			cfg.WebHook.CICDEvents.PollInterval = tt.pollInterval

			err := cfg.Validate()

			if tt.wantErr == "" {
				assert.NoError(t, err)
				return
			}
			assert.ErrorContains(t, err, tt.wantErr)
		})
	}
}

func TestLoadInvalidConfig_NoScrapers(t *testing.T) {
	factories, err := otelcoltest.NopFactories()
	require.NoError(t, err)

	factory := NewFactory()
	factories.Receivers[metadata.Type] = factory
	_, err = otelcoltest.LoadConfigAndValidate(filepath.Join("testdata", "config-noscrapers.yaml"), factories)

	require.ErrorContains(t, err, "must specify at least one scraper")
}

func TestLoadInvalidConfig_InvalidScraperKey(t *testing.T) {
	factories, err := otelcoltest.NopFactories()
	require.NoError(t, err)

	factory := NewFactory()
	factories.Receivers[metadata.Type] = factory
	_, err = otelcoltest.LoadConfigAndValidate(filepath.Join("testdata", "config-invalidscraperkey.yaml"), factories)

	require.ErrorContains(t, err, "invalid scraper key: \"invalidscraperkey\"")
}

func TestConfig_Unmarshal(t *testing.T) {
	type fields struct {
		ControllerConfig     scraperhelper.ControllerConfig
		Scrapers             map[string]internal.Config
		MetricsBuilderConfig metadata.MetricsBuilderConfig
	}

	type args struct {
		componentParser *confmap.Conf
	}

	tests := []struct {
		name    string
		fields  fields
		args    args
		wantErr bool
	}{
		{
			name:    "Empty Component Parser",
			fields:  fields{},
			args:    args{componentParser: nil},
			wantErr: false,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cfg := &Config{
				ControllerConfig:     test.fields.ControllerConfig,
				Scrapers:             test.fields.Scrapers,
				MetricsBuilderConfig: test.fields.MetricsBuilderConfig,
			}
			if err := cfg.Unmarshal(test.args.componentParser); (err != nil) != test.wantErr {
				t.Errorf("Config.Unmarshal() error = %v, wantErr %v", err, test.wantErr)
			}
		})
	}
}

func TestIncludeSpanEventsConfig(t *testing.T) {
	tests := []struct {
		name     string
		config   *Config
		expected bool
	}{
		{
			name:     "default config has span events disabled",
			config:   createDefaultConfig().(*Config),
			expected: false,
		},
		{
			name: "span events can be enabled",
			config: &Config{
				WebHook: WebHook{
					IncludeSpanEvents: true,
				},
			},
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.expected, tt.config.WebHook.IncludeSpanEvents)
		})
	}
}
