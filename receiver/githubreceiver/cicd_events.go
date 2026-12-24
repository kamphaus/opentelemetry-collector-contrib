// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package githubreceiver // import "github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver"

// cicd_events.go builds the CI/CD span lifecycle events of workflow runs and
// jobs, as proposed in
// https://github.com/open-telemetry/semantic-conventions/pull/4382. The objects
// come from webhooks or from GitHub's API.

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/go-github/v93/github"
	"go.opentelemetry.io/collector/pdata/pcommon"
	"go.opentelemetry.io/collector/pdata/plog"
	"go.opentelemetry.io/collector/pdata/ptrace"
	conventions "go.opentelemetry.io/otel/semconv/v1.43.0"

	"github.com/open-telemetry/opentelemetry-collector-contrib/receiver/githubreceiver/internal/metadata"
)

const (
	eventRunStarted  = "cicd.server.pipeline.run.started"
	eventRunProgress = "cicd.server.pipeline.run.progress"
	eventRunEnded    = "cicd.server.pipeline.run.ended"

	eventTaskStarted  = "cicd.pipeline.task.started"
	eventTaskProgress = "cicd.pipeline.task.progress"
	eventTaskEnded    = "cicd.pipeline.task.ended"

	// These attributes are proposed with the events and aren't part of the
	// semantic conventions yet.
	attributeCICDSpanName      = "cicd.span.name"
	attributeCICDSpanStartTime = "cicd.span.start_time"
	attributeCICDSpanParentID  = "cicd.span.parent.id"
)

// eventPhase is the point in the life of a run or job that an event reports.
type eventPhase int

const (
	phaseStarted eventPhase = iota
	// phaseProgress reports what changed: the state of a run, or the runner of a job.
	phaseProgress
	// phaseHeartbeat only says that a run or job is still open.
	phaseHeartbeat
	phaseEnded
)

// runFields are the fields of a run that its Resource is built from. A run and
// its jobs have all of them.
type runFields struct {
	ID           int64
	WorkflowName string
	HeadBranch   string
	HeadSHA      string
}

// runResource returns the Resource of the events of a run and of its jobs.
func (gtr *githubTracesReceiver) runResource(repo *github.Repository, f runFields) pcommon.Resource {
	resource := pcommon.NewResource()
	attrs := resource.Attributes()

	// The error only says that the name is unknown_service, which is what the
	// events get then.
	svc, _ := gtr.getServiceName(repo.CustomProperties["service_name"], repo.GetName())
	attrs.PutStr(string(conventions.ServiceNameKey), svc)
	addCustomPropertiesToAttrs(attrs, repo.CustomProperties)

	attrs.PutStr(AttributeVCSRepositoryName, repo.GetName())
	attrs.PutStr(string(conventions.VCSProviderNameKey), conventions.VCSProviderNameGithub.Value.AsString())
	attrs.PutStr(string(conventions.VCSRefHeadNameKey), f.HeadBranch)
	attrs.PutStr(string(conventions.VCSRefHeadRevisionKey), f.HeadSHA)

	runID := strconv.FormatInt(f.ID, 10)
	attrs.PutStr(string(conventions.CICDPipelineNameKey), f.WorkflowName)
	attrs.PutStr(string(conventions.CICDPipelineRunIDKey), runID)
	attrs.PutStr(string(conventions.CICDPipelineRunURLFullKey), repo.GetHTMLURL()+"/actions/runs/"+runID)

	return resource
}

// wrapEvent returns logs that hold one event.
func wrapEvent(res pcommon.Resource, version string, lr plog.LogRecord) plog.Logs {
	logs := plog.NewLogs()
	resourceLogs := logs.ResourceLogs().AppendEmpty()
	res.CopyTo(resourceLogs.Resource())

	scopeLogs := resourceLogs.ScopeLogs().AppendEmpty()
	scopeLogs.Scope().SetName(metadata.ScopeName)
	scopeLogs.Scope().SetVersion(version)
	lr.CopyTo(scopeLogs.LogRecords().AppendEmpty())

	return logs
}

// newRunEvent returns the event of a workflow run attempt. The sender is empty
// if it isn't known, and now is the time of the receiver's clock.
func newRunEvent(p eventPhase, run *github.WorkflowRun, sender string, now time.Time) (plog.LogRecord, error) {
	traceID, err := newTraceID(run.GetID(), run.GetRunAttempt())
	if err != nil {
		return plog.LogRecord{}, fmt.Errorf("failed to generate trace ID: %w", err)
	}
	spanID, err := newParentSpanID(run.GetID(), run.GetRunAttempt())
	if err != nil {
		return plog.LogRecord{}, fmt.Errorf("failed to generate root span ID: %w", err)
	}

	lr := newEvent(traceID, spanID, now)
	attrs := lr.Attributes()
	start, end := correctActionTimestamps(run.GetRunStartedAt().Time, run.GetUpdatedAt().Time)

	switch p {
	case phaseStarted:
		lr.SetEventName(eventRunStarted)
		lr.SetTimestamp(pcommon.NewTimestampFromTime(start))
		attrs.PutStr(string(conventions.CICDPipelineRunStateKey), runState(run))
		putRunAttrs(attrs, run, sender)
	case phaseProgress:
		lr.SetEventName(eventRunProgress)
		attrs.PutStr(string(conventions.CICDPipelineRunStateKey), runState(run))
	case phaseHeartbeat:
		lr.SetEventName(eventRunProgress)
	case phaseEnded:
		lr.SetEventName(eventRunEnded)
		lr.SetTimestamp(pcommon.NewTimestampFromTime(end))
		putRunAttrs(attrs, run, sender)
		putEndedAttrs(attrs, string(conventions.CICDPipelineResultKey), run.GetConclusion(), start)
	}

	return lr, nil
}

// runState returns the cicd.pipeline.run.state of a run that isn't completed.
func runState(run *github.WorkflowRun) string {
	if strings.EqualFold(run.GetStatus(), statusInProgress) {
		return conventions.CICDPipelineRunStateExecuting.Value.AsString()
	}
	return conventions.CICDPipelineRunStatePending.Value.AsString()
}

// newJobEvent returns the event of a workflow job. The sender is empty if it
// isn't known, and now is the time of the receiver's clock.
func newJobEvent(p eventPhase, job *github.WorkflowJob, repoFullName, sender string, now time.Time) (plog.LogRecord, error) {
	runAttempt := int(job.GetRunAttempt())
	traceID, err := newTraceID(job.GetRunID(), runAttempt)
	if err != nil {
		return plog.LogRecord{}, fmt.Errorf("failed to generate trace ID: %w", err)
	}
	parentID, err := newParentSpanID(job.GetRunID(), runAttempt)
	if err != nil {
		return plog.LogRecord{}, fmt.Errorf("failed to generate parent span ID: %w", err)
	}
	spanID, err := jobSpanID(job, repoFullName)
	if err != nil {
		return plog.LogRecord{}, err
	}

	lr := newEvent(traceID, spanID, now)
	attrs := lr.Attributes()
	start, end := correctActionTimestamps(job.GetCreatedAt().Time, job.GetCompletedAt().Time)

	switch p {
	case phaseStarted:
		lr.SetEventName(eventTaskStarted)
		lr.SetTimestamp(pcommon.NewTimestampFromTime(start))
		putJobAttrs(attrs, job, parentID, sender)
	case phaseProgress:
		lr.SetEventName(eventTaskProgress)
		putRunnerAttrs(attrs, job)
	case phaseHeartbeat:
		lr.SetEventName(eventTaskProgress)
	case phaseEnded:
		lr.SetEventName(eventTaskEnded)
		lr.SetTimestamp(pcommon.NewTimestampFromTime(end))
		putJobAttrs(attrs, job, parentID, sender)
		putEndedAttrs(attrs, string(conventions.CICDPipelineTaskRunResultKey), job.GetConclusion(), start)
	}

	return lr, nil
}

// newEvent returns a log record with what all events have in common. Its time
// is now, which the phases that have a time of their own replace.
func newEvent(traceID pcommon.TraceID, spanID pcommon.SpanID, now time.Time) plog.LogRecord {
	lr := plog.NewLogRecord()
	lr.SetTraceID(traceID)
	lr.SetSpanID(spanID)
	lr.SetFlags(plog.DefaultLogRecordFlags.WithIsSampled(true))
	lr.SetSeverityNumber(plog.SeverityNumberDebug)
	lr.SetSeverityText("DEBUG")
	lr.SetTimestamp(pcommon.NewTimestampFromTime(now))
	lr.SetObservedTimestamp(pcommon.NewTimestampFromTime(now))
	return lr
}

// putRunAttrs puts all attributes of a run that are known while it is open.
func putRunAttrs(attrs pcommon.Map, run *github.WorkflowRun, sender string) {
	attrs.PutStr(attributeCICDSpanName, run.GetName())
	attrs.PutStr(string(conventions.OTelSpanParentOriginKey), conventions.OTelSpanParentOriginNone.Value.AsString())

	if sender != "" {
		attrs.PutStr(AttributeCICDPipelineRunSenderLogin, sender)
	}
	if url := run.GetPreviousAttemptURL(); url != "" {
		attrs.PutStr(AttributeCICDPipelinePreviousAttemptURLFull, replaceAPIURL(url))
	}
	for _, w := range run.ReferencedWorkflows {
		name, err := splitRefWorkflowPath(w.GetPath())
		if err != nil {
			continue
		}
		prefix := AttributeGitHubReferenceWorkflow + "." + name
		attrs.PutStr(prefix+".path", w.GetPath())
		attrs.PutStr(prefix+".revision", w.GetSHA())
		attrs.PutStr(prefix+".version", w.GetRef())
	}
}

// putJobAttrs puts all attributes of a job that are known while it is open.
func putJobAttrs(attrs pcommon.Map, job *github.WorkflowJob, parentID pcommon.SpanID, sender string) {
	attrs.PutStr(attributeCICDSpanName, job.GetName())
	attrs.PutStr(attributeCICDSpanParentID, parentID.String())
	attrs.PutStr(string(conventions.OTelSpanParentOriginKey), conventions.OTelSpanParentOriginLocal.Value.AsString())

	attrs.PutStr(string(conventions.CICDPipelineTaskNameKey), job.GetName())
	attrs.PutStr(string(conventions.CICDPipelineTaskRunIDKey), strconv.FormatInt(job.GetID(), 10))
	attrs.PutStr(string(conventions.CICDPipelineTaskRunURLFullKey), job.GetHTMLURL())
	if sender != "" {
		attrs.PutStr(AttributeCICDPipelineTaskRunSenderLogin, sender)
	}
	if len(job.Labels) > 0 {
		labels := attrs.PutEmptySlice(AttributeCICDPipelineWorkerLabels)
		labels.EnsureCapacity(len(job.Labels))
		for _, label := range job.Labels {
			labels.AppendEmpty().SetStr(strings.ToLower(label))
		}
	}
	putRunnerAttrs(attrs, job)
}

// putRunnerAttrs puts the attributes of the job's runner, once it has one.
func putRunnerAttrs(attrs pcommon.Map, job *github.WorkflowJob) {
	if job.GetRunnerID() == 0 {
		return
	}
	attrs.PutStr(string(conventions.CICDWorkerIDKey), strconv.FormatInt(job.GetRunnerID(), 10))
	attrs.PutStr(string(conventions.CICDWorkerNameKey), job.GetRunnerName())
	attrs.PutInt(AttributeCICDPipelineWorkerGroupID, job.GetRunnerGroupID())
	attrs.PutStr(AttributeCICDPipelineWorkerGroupName, job.GetRunnerGroupName())
	attrs.PutStr(AttributeCICDPipelineWorkerNodeID, job.GetNodeID())
}

// putEndedAttrs puts the attributes that only an ended run or job has.
func putEndedAttrs(attrs pcommon.Map, resultKey, conclusion string, start time.Time) {
	attrs.PutInt(attributeCICDSpanStartTime, int64(pcommon.NewTimestampFromTime(start)))

	result := eventResult(conclusion)
	if result != "" {
		attrs.PutStr(resultKey, result)
	}
	if result == conventions.CICDPipelineResultFailure.Value.AsString() ||
		result == conventions.CICDPipelineResultError.Value.AsString() {
		attrs.PutStr(string(conventions.ErrorTypeKey), strings.ToLower(conclusion))
	}

	switch conclusionStatus(conclusion) {
	case ptrace.StatusCodeOk:
		attrs.PutStr(string(conventions.OTelStatusCodeKey), conventions.OTelStatusCodeOk.Value.AsString())
	case ptrace.StatusCodeError:
		attrs.PutStr(string(conventions.OTelStatusCodeKey), conventions.OTelStatusCodeError.Value.AsString())
		attrs.PutStr(string(conventions.OTelStatusDescriptionKey), conclusion)
	}
}

// eventResult maps GitHub's conclusion to the result of a run or task run.
// Conclusions without a counterpart stay as they are.
func eventResult(conclusion string) string {
	switch c := strings.ToLower(conclusion); c {
	case "skipped":
		return conventions.CICDPipelineResultSkip.Value.AsString()
	case "cancelled":
		return conventions.CICDPipelineResultCancellation.Value.AsString()
	case "timed_out":
		return conventions.CICDPipelineResultTimeout.Value.AsString()
	case "startup_failure":
		return conventions.CICDPipelineResultError.Value.AsString()
	default:
		return c
	}
}
