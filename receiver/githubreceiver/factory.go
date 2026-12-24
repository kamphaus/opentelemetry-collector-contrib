// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/config/confighttp"
	"go.opentelemetry.io/collector/config/confignet"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pipeline"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/scraper"
	"go.opentelemetry.io/collector/scraper/scraperhelper"

	"github.com/open-telemetry/opentelemetry-collector-contrib/internal/sharedcomponent"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/metadata"
	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/scraper/githubscraper"
)

// This file implements a factory for the github receiver

const (
	defaultReadTimeout       = 500 * time.Millisecond
	defaultWriteTimeout      = 500 * time.Millisecond
	defaultPath              = "/events"
	defaultHealthPath        = "/health"
	defaultEndpoint          = "localhost:8080"
	defaultIncludeSpanEvents = false
	defaultPollInterval      = 5 * time.Minute
	defaultHTTPTimeout       = 15 * time.Second
)

var (
	scraperFactories = map[string]internal.ScraperFactory{
		githubscraper.TypeStr: &githubscraper.Factory{},
	}

	errConfigNotValid = errors.New("configuration is not valid for the github receiver")
	// The receiver_creator tries every signal that has a pipeline, and only goes on
	// without the ones that fail with ErrSignalNotSupported.
	errCICDEventsNotEnabled = fmt.Errorf("the github receiver is in a logs pipeline, which needs webhook.cicd_events.enabled to be true: %w", pipeline.ErrSignalNotSupported)

	// receivers holds the webhook receivers, so that traces and logs of the
	// same configuration share one server.
	receivers = sharedcomponent.NewSharedComponents()
)

// NewFactory creates a factory for the github receiver
func NewFactory() receiver.Factory {
	return receiver.NewFactory(
		metadata.Type,
		createDefaultConfig,
		receiver.WithMetrics(createMetricsReceiver, metadata.MetricsStability),
		receiver.WithTraces(createTracesReceiver, metadata.TracesStability),
		receiver.WithLogs(createLogsReceiver, metadata.LogsStability),
	)
}

// Gets a factory for defined scraper.
func getScraperFactory(key string) (internal.ScraperFactory, bool) {
	if factory, ok := scraperFactories[key]; ok {
		return factory, true
	}

	return nil, false
}

// Create the default config based on the const(s) defined above.
func createDefaultConfig() component.Config {
	netAddr := confignet.NewDefaultAddrConfig()
	netAddr.Transport = confignet.TransportTypeTCP
	netAddr.Endpoint = defaultEndpoint
	serverConfig := confighttp.NewDefaultServerConfig()
	serverConfig.NetAddr = netAddr
	serverConfig.ReadTimeout = defaultReadTimeout
	serverConfig.WriteTimeout = defaultWriteTimeout
	clientConfig := confighttp.NewDefaultClientConfig()
	clientConfig.Timeout = defaultHTTPTimeout
	return &Config{
		ControllerConfig:     scraperhelper.NewDefaultControllerConfig(),
		MetricsBuilderConfig: metadata.NewDefaultMetricsBuilderConfig(),
		WebHook: WebHook{
			ServerConfig: serverConfig,
			GitHubHeaders: GitHubHeaders{
				Customizable: map[string]string{
					defaultUserAgentHeader: "",
				},
				Fixed: map[string]string{
					defaultGitHubEventHeader:        "",
					defaultGitHubDeliveryHeader:     "",
					defaultGitHubHookIDHeader:       "",
					defaultGitHubSignature256Header: "",
				},
			},
			Path:              defaultPath,
			HealthPath:        defaultHealthPath,
			IncludeSpanEvents: defaultIncludeSpanEvents,
			CICDEvents: CICDEventsConfig{
				PollInterval: defaultPollInterval,
				ClientConfig: clientConfig,
			},
		},
	}
}

// Create the metrics receiver according to the OTEL conventions taking in the
// context, receiver params, configuration from the component, and consumer (process or exporter)
func createMetricsReceiver(
	ctx context.Context,
	params receiver.Settings,
	cfg component.Config,
	consumer consumer.Metrics,
) (receiver.Metrics, error) {
	// check that the configuration is valid
	conf, ok := cfg.(*Config)
	if !ok {
		return nil, errConfigNotValid
	}

	addScraperOpts, err := createAddScraperOpts(ctx, params, conf, scraperFactories)
	if err != nil {
		return nil, err
	}

	return scraperhelper.NewMetricsController(
		&conf.ControllerConfig,
		params,
		consumer,
		addScraperOpts...,
	)
}

func createTracesReceiver(
	_ context.Context,
	params receiver.Settings,
	cfg component.Config,
	consumer consumer.Traces,
) (receiver.Traces, error) {
	// check that the configuration is valid
	conf, ok := cfg.(*Config)
	if !ok {
		return nil, errConfigNotValid
	}

	r, err := getOrAddWebhookReceiver(params, conf)
	if err != nil {
		return nil, err
	}

	r.Unwrap().(*githubTracesReceiver).traceConsumer = consumer
	return r, nil
}

func createLogsReceiver(
	_ context.Context,
	params receiver.Settings,
	cfg component.Config,
	consumer consumer.Logs,
) (receiver.Logs, error) {
	// check that the configuration is valid
	conf, ok := cfg.(*Config)
	if !ok {
		return nil, errConfigNotValid
	}

	if !conf.WebHook.CICDEvents.Enabled {
		return nil, errCICDEventsNotEnabled
	}

	r, err := getOrAddWebhookReceiver(params, conf)
	if err != nil {
		return nil, err
	}

	r.Unwrap().(*githubTracesReceiver).logsConsumer = consumer
	return r, nil
}

// getOrAddWebhookReceiver returns the webhook receiver of the configuration,
// without consumers if it's new.
func getOrAddWebhookReceiver(params receiver.Settings, cfg *Config) (*sharedcomponent.SharedComponent, error) {
	// Create the receiver up front: sharedcomponent keeps whatever the create
	// function returns, also if creating failed. An unused one is discarded,
	// as it holds no resources before Start.
	gtr, err := newTracesReceiver(params, cfg, nil)
	if err != nil {
		return nil, err
	}

	return receivers.GetOrAdd(cfg, func() component.Component { return gtr }), nil
}

func createAddScraperOpts(
	ctx context.Context,
	params receiver.Settings,
	cfg *Config,
	factories map[string]internal.ScraperFactory,
) ([]scraperhelper.ControllerOption, error) {
	scraperControllerOptions := make([]scraperhelper.ControllerOption, 0, len(cfg.Scrapers))

	for key, cfg := range cfg.Scrapers {
		githubScraper, err := createGitHubScraper(ctx, params, key, cfg, factories)
		if err != nil {
			return nil, fmt.Errorf("failed to create scraper %q: %w", key, err)
		}

		scraperControllerOptions = append(scraperControllerOptions, scraperhelper.AddMetricsScraper(metadata.Type, githubScraper))
	}

	return scraperControllerOptions, nil
}

func createGitHubScraper(
	ctx context.Context,
	params receiver.Settings,
	key string,
	cfg internal.Config,
	factories map[string]internal.ScraperFactory,
) (s scraper.Metrics, err error) {
	factory := factories[key]
	if factory == nil {
		return nil, fmt.Errorf("factory not found for scraper %q", key)
	}

	s, err = factory.CreateMetricsScraper(ctx, params, cfg)
	if err != nil {
		return nil, err
	}

	return s, err
}
