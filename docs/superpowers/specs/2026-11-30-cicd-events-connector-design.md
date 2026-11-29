# CI/CD events connector — design

Status: draft, 2026-11-30. Working name: `cicdeventsconnector` (component type `cicdevents`), *my call*.

## Intent and why

[semantic-conventions#4382](https://github.com/open-telemetry/semantic-conventions/pull/4382) defines lifecycle
events (log records with an event name) for long-running CI/CD spans:
`cicd.server.pipeline.run.{started,progress,ended}` and `cicd.pipeline.task.{started,progress,ended}`, plus rules
for rebuilding the spans from them (`docs/cicd/cicd-events.md`, "Rebuilding spans"). The PR's checklist lists
"otel-collector connector to transform these events into spans" as the planned prototype.

This connector is that prototype. It receives the lifecycle events on a logs pipeline and emits the rebuilt pipeline
run and pipeline task run spans on a traces pipeline. It has two jobs:

1. Show that the merge rules can be implemented and give answers to some of the PR's open questions.
2. Be donated to contrib if the conventions are accepted. It is therefore built to contrib standards from the start.

## Goals

- Implement merge rules 1–5 of `cicd-events.md` exactly. Where the rules leave something open, decide it here and
  document the decision.
- Keep the state of open spans in a storage extension, so a collector restart loses nothing that was acknowledged.
- Keep two timeouts separate: a short grace period after `ended`, and an abandoned timeout for spans whose `ended`
  never arrives.
- Follow contrib layout and conventions: `metadata.yaml`, mdatagen, `config.schema.yaml`, `development` stability,
  telemetry for the connector itself, tests.

## Non-goals

- Live status: no UI or metrics for in-flight runs. Only rebuilt spans are emitted.
- Dropping the normally exported span. That's the `filter` processor's job. The README documents it.
- Routing all events of a span to one instance. That's the `loadbalancing` exporter's job (route on trace ID). The
  README documents it.
- Span events and links. The conventions don't carry them.
- Other span types or generic span lifecycle events (semconv#2133). Only the six CI/CD event names are handled.

## Anti-goals

- Losing acknowledged events on a crash or restart.
- Emitting a span twice for one trace ID / span ID because a late or duplicate event arrived after emission.

Delivery is **at-least-once** (decided with the user): when the two anti-goals collide, not losing wins. A crash
between a successful `ConsumeTraces` and the tombstone write, or a retry after a partial fan-out failure, can emit a
span again. This is counted and documented in the README, as for the rest of the collector's retry paths.
- Inventing semantic convention values, such as `error.type=abandoned`.

## Constraints

- Contrib's new-component process: a "Component donation" issue with a sponsor (`docs/new-components.md`). The user
  opens that issue and posts in it; AGENTS.md forbids AI-written comments. The prototype can be built before then on
  this branch.
- Collector storage client API (`go.opentelemetry.io/collector/extension/xextension/storage`): only `Get`, `Set`,
  `Delete` and `Batch`, with no key listing. The connector has to keep its own index of open spans.
- The connector must see every event of a span. With several collector instances, that is a deployment requirement.

## Approaches considered

1. **Write-through merged state per span (chosen).** Each event is merged into the span's stored record, and the
   record and the index are written in one `Batch` before `ConsumeLogs` returns. Nothing acknowledged is lost, and
   replays are idempotent because merging is. Cost: one storage write per event; heartbeats are infrequent.
2. **In-memory state with periodic snapshots.** Fewer writes, but events since the last snapshot are lost on a crash.
   Rejected: it defeats the reason for using storage.
3. **Store raw events and re-merge on emit.** The merge is easy to inspect, but storage grows with every heartbeat of
   a run that lasts hours. Rejected.

The user picked 1.

## Decisions made with the user

- **Storage:** required. The connector holds state in a storage extension (`storage` config, a component ID).
- **Grace period after `ended`** (`ended_grace_period`, short default): separate config from the abandoned timeout.
- **Abandoned spans:** end time = the moment the connector determines the span is abandoned.
- **Abandoned span status:** `Error`, with description `abandoned: no ended event within <abandoned_timeout>`. No
  extra attribute.
- **Delivery:** at-least-once, with a sliding tombstone (see Emitting).
- **Resource and instrumentation scope** of the emitted span: from `ended`. For an abandoned span, from its latest
  event (by event timestamp). This answers two of the PR's open questions the same way as "`ended` is final", and
  matches the PR's advice to drop exported spans by instrumentation scope.

## Design

### Pipeline shape

```yaml
extensions:
  file_storage/cicd: { directory: /var/lib/otelcol/cicd }
connectors:
  cicdevents:
    storage: file_storage/cicd
    ended_grace_period: 5s
    abandoned_timeout: 30m
service:
  extensions: [file_storage/cicd]
  pipelines:
    logs/cicd:   { receivers: [otlp], exporters: [cicdevents] }
    traces/cicd: { receivers: [cicdevents], exporters: [otlp] }
```

Logs in, traces out. Log records whose event name isn't one of the six lifecycle events are ignored. The connector
doesn't forward logs; users who also want the events as logs fan out the logs pipeline.

### Config

| Key | Default | Meaning |
| --- | --- | --- |
| `storage` | required | Storage extension ID. Start fails if it's missing or isn't a storage extension. |
| `ended_grace_period` | `5s` | Wait after the first `ended` before emitting, so retried events still merge. `0` emits on the next tick. |
| `abandoned_timeout` | `30m` | Time since the last lifecycle event of any type (collector clock) before the span is emitted as abandoned. Must be > `ended_grace_period`. |
| `emitted_retention` | `1h` | How long to keep a tombstone for an emitted span, so that late events are dropped instead of starting a new span. |

The defaults (5s, 30m, 1h) are *my calls*. All timers use the collector's clock, not event timestamps, because the
producer's clock may be skewed or the events may arrive late.

### Identity, event classification

- Key: trace ID + span ID, taken from the log record's trace context. Records with an empty trace ID or span ID are
  dropped and counted.
- Span type from the event name prefix (`cicd.server.pipeline.run.` → kind `SERVER`, `cicd.pipeline.task.` →
  `INTERNAL`), lifecycle phase from the suffix.
- The event name comes from the log record's `EventName` field. *My call:* also accept the `event.name` attribute as
  a fallback, for producers on older SDKs.

### Stored record (per span)

Serialized with a versioned encoding (*my call:* protobuf-free, e.g. a small JSON or gob struct with a `version`
field), holding:

- fixed fields: trace flags, parent span ID, parent origin, span type/kind, start time and TraceState, each with the
  timestamp of the event that set it;
- span name and span attributes, each key with the timestamp of the event that set it (needed for rule 2);
- the `ended` snapshot, if one was received: its timestamp, status, and the keys and values it carried (needed for
  rule 4's "first `ended` is final" check), plus when it was received (collector clock);
- Resource and scope from `ended`, or else from the latest event;
- last-seen time (collector clock) for the abandoned timeout;
- the earliest event timestamp seen, as the start time fallback (see below).

Tombstone: the key with an "emitted at" time and the `ended` snapshot digest; no span data.

Index: one key holding the set of open span keys and tombstone keys with their deadlines. *My call:* a single index
key is fine for a prototype (thousands of concurrent runs). Shard it later if needed.

### Merge (rules 1–5)

For each event, in a single critical section (one mutex for the connector, *my call*; storage writes happen
inside it, so the order of merges is the order of writes):

1. Load the record (or tombstone) from storage. An in-memory cache in front of storage is allowed but must be
   write-through.
2. If a tombstone exists: drop the event, count it as `late`, slide the tombstone's deadline, and log at debug.
3. Fixed fields: set if unset. If set and different: merge like a changeable field (later timestamp wins; `ended`
   wins over anything), count an inconsistency, and log a warning.
4. Changeable fields: per key, later timestamp wins; on equal timestamps, keep the stored value (deterministic, so a
   replay doesn't change the result). `ended`'s values always win over `started`/`progress`.
5. Missing keys never remove values.
6. `ended`: if no `ended` was stored, store its snapshot and set the emit deadline to received-at +
   `ended_grace_period`. If one was stored and this one differs (different timestamp or a different value for a key
   both carry), ignore it, count it as `conflicting_ended`, and log a warning. If it doesn't differ but carries keys
   the stored one lacks (likely after a takeover), merge those keys with `ended` priority and add them to the stored
   snapshot. The emit deadline doesn't move. *My call*, reading rule 4's "keys it lacks don't count"; the spec text
   doesn't spell this case out. If it's identical, it's a no-op (idempotent).
7. Update last-seen, and write the record and index in one `Batch`. If that fails, return the error from
   `ConsumeLogs` so the upstream retries. The merge is idempotent, so a partially processed batch is safe to replay.

Special attributes set span fields and are not copied into span attributes: `cicd.span.name`,
`cicd.span.parent.id`, `cicd.span.trace_state`, `cicd.span.start_time`, `otel.span.parent.origin`,
`otel.status_code`, `otel.status_description`. `cicd.pipeline.run.state` is dropped from the span.

### Emitting

A ticker (internal, 1s, *my call*) checks the deadlines:

- **Ended:** emit when the grace deadline passes.
- **Abandoned:** emit when last-seen + `abandoned_timeout` passes and no `ended` was stored. End time = now; status
  `Error`, description as above.

Span fields:

- trace ID, span ID; trace flags in the span's `Flags` low byte; parent origin in the `HAS_IS_REMOTE`/`IS_REMOTE`
  flag bits (`remote` → remote, `local` → not remote, `none` → no parent);
- name, kind, TraceState, parent span ID;
- start time: `cicd.span.start_time` from `ended` if present, else the `started` timestamp. If neither exists (for
  example, an abandoned span whose `started` never arrived), use the earliest event timestamp seen, and count it;
- end time: `ended` timestamp, or abandon time;
- status: `otel.status_code`/`otel.status_description` from `ended`, or `Unset`;
- attributes: merged span attributes.

Spans are grouped into ResourceSpans/ScopeSpans by Resource and scope and sent with `ConsumeTraces`. After the
downstream returns (success or permanent error), the record is replaced by a tombstone in one `Batch`. If the
downstream returns an error, the record stays and emission is retried on the next tick. *My call:* retry with
exponential backoff, capped; a permanent error (`consumererror.IsPermanent`) gives up and writes the tombstone.

Tombstones are deleted after `emitted_retention`. The retention **slides**: every event dropped because of a tombstone
moves the tombstone's deadline to now + `emitted_retention`. A run that was emitted as abandoned but keeps sending
heartbeats therefore can't start a second span. Any event that hits a tombstone (including an `ended`, conflicting or
not) is dropped and counted as `late`; `conflicting_ended` only applies before emission.

### Startup and shutdown

- `Start`: get the storage client, read the index, rebuild the in-memory deadlines, and start the ticker. Spans whose
  deadline passed while the collector was down are emitted on the first tick. Abandoned deadlines are computed from
  the stored last-seen time, so downtime counts toward the timeout. *My call*; the alternative is restarting the
  clock at startup.
- `Shutdown`: stop the ticker and close the client. Nothing is flushed early: open spans stay in storage for the next
  start.

### Connector telemetry (mdatagen)

- counters: events received (by event name), events dropped (by reason: `no_trace_context`, `unknown_event`, `late`,
  `conflicting_ended`), inconsistencies (by field), spans emitted (by outcome: `ended`, `abandoned`), emit
  retries, storage errors;
- gauge: open spans.

### Testing

- Table tests for each merge rule and each row of the `ended` comparison table in `cicd-events.md`, including the
  restart example (t0…t9) and `ended`-only.
- Idempotency: replay every test input twice and in shuffled order; the output must be the same (except where order
  is defined to matter: the first `ended` wins).
- Restart: run with the `storagetest` in-memory extension, shut down mid-span, start a new connector instance on the
  same storage, finish the span, and check it's complete and emitted once. A crash injected between `ConsumeTraces`
  and the tombstone write emits it again (at-least-once), and that test asserts this.
- Sliding tombstone: heartbeats after an abandoned emission keep the tombstone alive past `emitted_retention`.
- Timers: injectable clock; grace period, abandoned span (end time and status), tombstone expiry, late events after
  emission.
- Golden files under `testdata/` using `pdatatest` (`plogtest`/`ptracetest`).
- Generated component and lifecycle tests from mdatagen.

### Documentation

README: what it does, config, the pipeline example, routing with `loadbalancing` on trace ID, dropping the original
spans with `filter` by instrumentation scope, what a rebuilt span lacks, and the decisions above as answers to the PR's
open questions.

## Left to the builder

- Exact serialization format and package layout under `internal/`.
- The in-memory cache, if it's needed for performance.
- Backoff parameters for downstream retries.
- Changelog entry (`.chloggen`), Makefile/versions.yaml/CODEOWNERS wiring, following `docs/new-components.md`.
