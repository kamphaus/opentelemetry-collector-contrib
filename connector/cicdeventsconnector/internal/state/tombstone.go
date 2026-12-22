// Copyright The OpenTelemetry Authors
// SPDX-License-Identifier: Apache-2.0

package state // import "github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector/internal/state"

import "time"

// Tombstone marks a span as emitted, so that late events for it are dropped
// until Deadline.
type Tombstone struct {
	// EmittedAt is the collector time at which the span was emitted. It is
	// diagnostic only: nothing reads it.
	EmittedAt time.Time
	// Deadline is the collector time after which the tombstone may be removed.
	Deadline time.Time
	// Forwarded is true if the span was emitted by forwarding the exported
	// span, and false if the connector emitted it itself, rebuilt from its
	// events or as abandoned. Tombstones stored before the connector received
	// exported spans don't have it, and are correctly read as false.
	Forwarded bool
}
