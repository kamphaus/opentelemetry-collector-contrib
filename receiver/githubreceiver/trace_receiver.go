// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/google/go-github/v93/github"
	"go.opentelemetry.io/collector/component"
	"go.opentelemetry.io/collector/component/componentstatus"
	"go.opentelemetry.io/collector/consumer"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	"go.opentelemetry.io/collector/receiver"
	"go.opentelemetry.io/collector/receiver/receiverhelper"
	"go.uber.org/zap"
)

var (
	errMissingEndpoint = errors.New("missing a receiver endpoint")

	// The texts of these errors are the body of the response.
	errConvertEvent  = errors.New("failed to convert event")
	errConsumeTraces = errors.New("failed to consume traces")
	errSendCICDEvent = errors.New("failed to send CI/CD event")
)

// shutdownTimeout is how long Shutdown waits for the poller to stop, and then for
// webhooks that are being handled.
const shutdownTimeout = 5 * time.Second

const healthyResponse = `{"text": "GitHub receiver webhook is healthy"}`

// githubTracesReceiver receives GitHub webhooks. Despite its name, it serves
// both the traces and the logs pipeline; the consumer of a missing one is nil.
type githubTracesReceiver struct {
	traceConsumer consumer.Traces
	logsConsumer  consumer.Logs
	cfg           *Config
	server        *http.Server
	shutdownWG    sync.WaitGroup
	settings      receiver.Settings
	logger        *zap.Logger
	obsrecv       *receiverhelper.ObsReport
	ghClient      *github.Client
	// tracker decides on the CI/CD events. It's only used if sendsCICDEvents.
	tracker *tracker
	// handling is read-locked while a webhook is handled. A WaitGroup doesn't
	// work, as handlers can still start while Shutdown waits.
	handling sync.RWMutex
	// cancelPolling stops the poller. It's nil if there is none.
	cancelPolling context.CancelFunc
	pollingWG     sync.WaitGroup
}

func newTracesReceiver(
	params receiver.Settings,
	config *Config,
	traceConsumer consumer.Traces,
) (*githubTracesReceiver, error) {
	if config.WebHook.ServerConfig.NetAddr.Endpoint == "" {
		return nil, errMissingEndpoint
	}

	transport := "http"
	if config.WebHook.ServerConfig.TLS.HasValue() {
		transport = "https"
	}

	obsrecv, err := receiverhelper.NewObsReport(receiverhelper.ObsReportSettings{
		ReceiverID:             params.ID,
		Transport:              transport,
		ReceiverCreateSettings: params,
	})
	if err != nil {
		return nil, err
	}

	client, err := github.NewClient()
	if err != nil {
		return nil, err
	}

	gtr := &githubTracesReceiver{
		traceConsumer: traceConsumer,
		cfg:           config,
		settings:      params,
		logger:        params.Logger,
		obsrecv:       obsrecv,
		ghClient:      client,
	}
	gtr.tracker = newTracker(gtr.sendLogs, params.BuildInfo.Version, time.Now, params.Logger)

	return gtr, nil
}

func (gtr *githubTracesReceiver) Start(ctx context.Context, host component.Host) error {
	endpoint := fmt.Sprintf("%s%s", gtr.cfg.WebHook.ServerConfig.NetAddr.Endpoint, gtr.cfg.WebHook.Path)
	gtr.logger.Info("Starting GitHub WebHook receiving server", zap.String("endpoint", endpoint))

	// noop if not nil. if start has not been called before these values should be nil.
	if gtr.server != nil && gtr.server.Handler != nil {
		return nil
	}

	if gtr.cfg.WebHook.CICDEvents.Enabled && gtr.logsConsumer == nil {
		gtr.logger.Warn("webhook.cicd_events is enabled, but there is no logs pipeline for this receiver; no CI/CD events are sent")
	}
	if gtr.sendsCICDEvents() && gtr.cfg.WebHook.Secret == "" {
		gtr.logger.Warn("webhook.secret is not set, so anyone who can reach the webhook endpoint can add workflow runs to the list of open runs, which takes memory, storage and calls to GitHub's API")
	}

	// This comes first, as it leaves nothing to clean up if a later step fails.
	apiClient, err := gtr.newAPIClient(ctx, host)
	if err != nil {
		return err
	}
	if err := gtr.openStorage(ctx, host); err != nil {
		return err
	}
	if err := gtr.startServer(ctx, host); err != nil {
		return errors.Join(err, gtr.tracker.store.close(ctx))
	}
	if apiClient != nil {
		gtr.startPolling(apiClient)
	}
	return nil
}

// newAPIClient returns the client for GitHub's API that open runs are checked
// with, or nil if they aren't checked.
func (gtr *githubTracesReceiver) newAPIClient(ctx context.Context, host component.Host) (*github.Client, error) {
	if !gtr.sendsCICDEvents() {
		return nil, nil
	}
	cfg := &gtr.cfg.WebHook.CICDEvents.ClientConfig
	if !cfg.Auth.HasValue() {
		gtr.logger.Info("webhook.cicd_events.auth is not set, so GitHub's API isn't asked about open workflow runs; there are no heartbeats, and nothing makes up for lost webhooks")
		return nil, nil
	}

	httpClient, err := cfg.ToClient(ctx, host.GetExtensions(), gtr.settings.TelemetrySettings)
	if err != nil {
		return nil, fmt.Errorf("webhook.cicd_events: failed to create the HTTP client: %w", err)
	}
	client, err := newPollerClient(httpClient, cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("webhook.cicd_events: failed to create the client for GitHub's API: %w", err)
	}
	return client, nil
}

// startPolling checks open runs with GitHub's API until cancelPolling is called.
func (gtr *githubTracesReceiver) startPolling(client *github.Client) {
	// The context of Start only covers the start.
	ctx, cancel := context.WithCancel(context.Background())
	gtr.cancelPolling = cancel
	p := newPoller(client, gtr.tracker, gtr.cfg.WebHook.CICDEvents.PollInterval, gtr.tracker.now, gtr.logger)
	gtr.pollingWG.Go(func() { p.run(ctx) })
}

// openStorage loads the open runs from the storage extension, if CI/CD events
// are sent and one is configured.
func (gtr *githubTracesReceiver) openStorage(ctx context.Context, host component.Host) error {
	storageID := gtr.cfg.WebHook.CICDEvents.Storage
	if !gtr.sendsCICDEvents() || storageID == nil {
		return nil
	}
	store, err := newEventStore(ctx, host, *storageID, gtr.settings.ID, gtr.logger)
	if err != nil {
		return fmt.Errorf("webhook.cicd_events.storage: %w", err)
	}
	gtr.tracker.useStore(ctx, store)
	return nil
}

func (gtr *githubTracesReceiver) startServer(ctx context.Context, host component.Host) error {
	// create listener from config
	ln, err := gtr.cfg.WebHook.ServerConfig.ToListener(ctx)
	if err != nil {
		return err
	}

	// use the standard library mux to set up a router
	router := http.NewServeMux()

	// setup health route
	router.HandleFunc(gtr.cfg.WebHook.HealthPath, gtr.handleHealthCheck)

	// setup webhook route for traces
	router.HandleFunc(gtr.cfg.WebHook.Path, gtr.handleReq)

	// webhook server standup and configuration
	gtr.server, err = gtr.cfg.WebHook.ServerConfig.ToServer(ctx, host.GetExtensions(), gtr.settings.TelemetrySettings, router)
	if err != nil {
		return errors.Join(err, ln.Close())
	}

	gtr.logger.Info("Health check now listening at", zap.String("health_path", gtr.cfg.WebHook.HealthPath))

	gtr.shutdownWG.Go(func() {
		if errHTTP := gtr.server.Serve(ln); !errors.Is(errHTTP, http.ErrServerClosed) && errHTTP != nil {
			componentstatus.ReportStatus(host, componentstatus.NewFatalErrorEvent(errHTTP))
		}
	})

	return nil
}

func (gtr *githubTracesReceiver) Shutdown(ctx context.Context) error {
	var err error
	// server must exist to be closed.
	if gtr.server != nil {
		err = gtr.server.Close()
		gtr.shutdownWG.Wait()
	}

	if gtr.cancelPolling != nil {
		gtr.cancelPolling()
		// The poller can wait for a webhook of the same run, so this is limited, too.
		if waitErr := waitFor(ctx, gtr.pollingWG.Wait); waitErr != nil {
			gtr.logger.Warn("shutting down while open workflow runs are still being checked", zap.Error(waitErr))
		}
	}
	if gtr.tracker.store != nil {
		// Closing the server doesn't wait for its handlers. What a handler changes
		// after the storage was closed isn't saved. The next start then doesn't
		// know that its event was sent, and progress can follow ended.
		if waitErr := waitFor(ctx, gtr.waitForHandlers); waitErr != nil {
			gtr.logger.Warn("shutting down while webhooks are still being handled", zap.Error(waitErr))
		}
	}
	return errors.Join(err, gtr.tracker.store.close(ctx))
}

// waitForHandlers waits until no webhook is being handled.
func (gtr *githubTracesReceiver) waitForHandlers() {
	gtr.handling.Lock()
	gtr.handling.Unlock() //nolint:gocritic,staticcheck // only the wait matters
}

// waitFor calls wait. If that takes longer than shutdownTimeout, or if the context
// ends, waitFor returns an error and leaves wait running.
func waitFor(ctx context.Context, wait func()) error {
	ctx, cancel := context.WithTimeout(ctx, shutdownTimeout)
	defer cancel()

	done := make(chan struct{})
	go func() {
		wait()
		close(done)
	}()
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// handleReq handles incoming request sent to the webhook endpoint. On success
// returns a 200 response code.
func (gtr *githubTracesReceiver) handleReq(w http.ResponseWriter, req *http.Request) {
	gtr.handling.RLock()
	defer gtr.handling.RUnlock()

	ctx := req.Context()

	for k, v := range gtr.cfg.WebHook.RequiredHeaders {
		if req.Header.Get(k) != string(v) {
			gtr.logger.Sugar().Debugf("required header check failed", zap.String("header", k))
			http.Error(w, "invalid request", http.StatusBadRequest)
			return
		}
	}

	p, err := github.ValidatePayload(req, []byte(gtr.cfg.WebHook.Secret))
	if err != nil {
		gtr.logger.Sugar().Debugf("unable to validate payload", zap.Error(err))
		http.Error(w, "invalid payload", http.StatusBadRequest)
		return
	}

	eventType := github.WebHookType(req)
	event, err := github.ParseWebHook(eventType, p)
	if err != nil {
		gtr.logger.Sugar().Debugf("failed to parse event", zap.Error(err))
		http.Error(w, "failed to parse event", http.StatusBadRequest)
		return
	}

	var status string
	// convert builds the spans of a completed run or job, and sendEvent sends the
	// CI/CD event that the webhook leads to, if any.
	var convert func() (ptrace.Traces, error)
	var sendEvent func() error
	switch e := event.(type) {
	case *github.WorkflowRunEvent:
		run := e.GetWorkflowRun()
		status = run.GetStatus()
		convert = func() (ptrace.Traces, error) { return gtr.handleWorkflowRun(e, p) }
		sendEvent = func() error {
			if e.GetRepo() == nil {
				return errMissingRepository
			}
			return gtr.tracker.handleRun(ctx, gtr.runResource(e.GetRepo(), runFields{
				ID:           run.GetID(),
				WorkflowName: run.GetName(),
				HeadBranch:   run.GetHeadBranch(),
				HeadSHA:      run.GetHeadSHA(),
			}), e)
		}
	case *github.WorkflowJobEvent:
		job := e.GetWorkflowJob()
		status = job.GetStatus()
		convert = func() (ptrace.Traces, error) { return gtr.handleWorkflowJob(e, p) }
		sendEvent = func() error {
			if e.GetRepo() == nil {
				return errMissingRepository
			}
			return gtr.tracker.handleJob(ctx, gtr.runResource(e.GetRepo(), runFields{
				ID:           job.GetRunID(),
				WorkflowName: job.GetWorkflowName(),
				HeadBranch:   job.GetHeadBranch(),
				HeadSHA:      job.GetHeadSHA(),
			}), e)
		}
	case *github.PingEvent:
		w.Header().Add("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		return
	default:
		gtr.logger.Sugar().Debugf("event type not supported", zap.String("event_type", eventType))
		http.Error(w, "event type not supported", http.StatusBadRequest)
		return
	}

	completed := strings.EqualFold(status, statusCompleted)
	if !completed && !gtr.sendsCICDEvents() {
		gtr.logger.Debug("workflow run or job not complete, skipping...", zap.String("event_type", eventType), zap.String("status", status))
		w.WriteHeader(http.StatusNoContent)
		return
	}

	// The spans go first, so that the event can neither stop nor delay them. Both
	// are attempted, also if one fails.
	var errs []error
	if completed && gtr.traceConsumer != nil {
		if err := gtr.sendSpans(ctx, eventType, convert); err != nil {
			errs = append(errs, err)
		}
	}
	if gtr.sendsCICDEvents() {
		if err := sendEvent(); err != nil {
			gtr.logger.Error("failed to send CI/CD event", zap.String("event_type", eventType), zap.Error(err))
			errs = append(errs, errSendCICDEvent)
		}
	}
	if err := errors.Join(errs...); err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.WriteHeader(http.StatusOK)
}

// sendsCICDEvents says whether webhooks lead to CI/CD events.
func (gtr *githubTracesReceiver) sendsCICDEvents() bool {
	return gtr.cfg.WebHook.CICDEvents.Enabled && gtr.logsConsumer != nil
}

// sendSpans converts a webhook to spans and sends them to the traces pipeline,
// which must exist.
func (gtr *githubTracesReceiver) sendSpans(ctx context.Context, eventType string, convert func() (ptrace.Traces, error)) error {
	ctx = gtr.obsrecv.StartTracesOp(ctx)

	td, err := convert()
	if err != nil {
		gtr.obsrecv.EndTracesOp(ctx, "protobuf", 0, err)
		gtr.logger.Error("failed to convert webhook to spans", zap.String("event_type", eventType), zap.Error(err))
		return errConvertEvent
	}

	// The consumer owns the data once it has it.
	count := td.SpanCount()
	if count > 0 {
		err = gtr.traceConsumer.ConsumeTraces(ctx, td)
	}
	gtr.obsrecv.EndTracesOp(ctx, "protobuf", count, err)
	if err != nil {
		return errConsumeTraces
	}
	return nil
}

// sendLogs sends CI/CD events to the logs pipeline, which must exist.
func (gtr *githubTracesReceiver) sendLogs(ctx context.Context, ld plog.Logs) error {
	ctx = gtr.obsrecv.StartLogsOp(ctx)
	// The consumer owns the data once it has it.
	count := ld.LogRecordCount()
	err := gtr.logsConsumer.ConsumeLogs(ctx, ld)
	gtr.obsrecv.EndLogsOp(ctx, "protobuf", count, err)
	return err
}

// Simple healthcheck endpoint.
func (*githubTracesReceiver) handleHealthCheck(w http.ResponseWriter, _ *http.Request) {
	w.Header().Add("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)

	_, _ = w.Write([]byte(healthyResponse))
}
