// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package lifecycle // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/lifecycle"

import "go.opentelemetry.io/collector/pdata/ptrace"

// requiredAttrs holds the attributes that the span definitions in
// docs/cicd/cicd-spans.md require, whatever the span's result.
var requiredAttrs = map[SpanType][]string{
	PipelineRun: {"cicd.pipeline.result"},
	TaskRun: {
		"cicd.pipeline.task.name",
		"cicd.pipeline.task.run.id",
		"cicd.pipeline.task.run.result",
		"cicd.pipeline.task.run.url.full",
	},
}

// IsExportedSpan reports whether sp is a CI/CD pipeline run or task run span.
// OTLP doesn't carry the span type, so the span is recognized by the kind and
// all the required attributes of its definition.
func IsExportedSpan(sp ptrace.Span) bool {
	typ := TypeOfKind(sp.Kind())
	if sp.Kind() != Kind(typ) {
		return false
	}
	for _, k := range requiredAttrs[typ] {
		if _, ok := sp.Attributes().Get(k); !ok {
			return false
		}
	}
	return true
}
