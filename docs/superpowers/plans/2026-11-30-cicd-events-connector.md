# CI/CD Events Connector Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A logs-to-traces connector, `cicdeventsconnector`, that rebuilds CI/CD pipeline run and task run spans from
the lifecycle events of semantic-conventions#4382. Its state lives in a storage extension, so it survives restarts.

**Architecture:** Each log record is parsed into a `lifecycle.Event` and merged into a per-span `state.Record`, applying
merge rules 1–5. All records touched by one `ConsumeLogs` call are written through to storage in a single `Batch`
before it returns. The connector keeps every record in memory as well, loaded from storage at `Start`. A ticker emits
spans whose grace period after `ended` passed, or which are abandoned, then replaces them with tombstones. Late events
slide the tombstone's deadline.

**Tech Stack:** Go, collector `xconnector` (logs→traces), `go.opentelemetry.io/collector/extension/xextension/storage`,
mdatagen telemetry, `extension/storage/storagetest`, `pkg/golden`, `pkg/pdatatest/ptracetest`.

**Spec:** `docs/superpowers/specs/2026-11-30-cicd-events-connector-design.md`. Semconv source: semantic-conventions
PR #4382, `docs/cicd/cicd-events.md` ("Rebuilding spans") and `model/cicd/events.yaml`.

## Global Constraints

- Directory `connector/cicdeventsconnector`, module `github.com/open-telemetry/opentelemetry-collector-contrib/connector/cicdeventsconnector`, component type `cicdevents`, stability `development: [logs_to_traces]`, `warnings: [Statefulness]`, codeowners `active: [kamphaus]` (plus a sponsor once found; *don't* invent one).
- Config keys and defaults: `storage` (required `component.ID`), `ended_grace_period` 5s, `abandoned_timeout` 30m, `emitted_retention` 1h. `abandoned_timeout` must be > `ended_grace_period`. All three durations must be ≥ 0, and `abandoned_timeout`/`emitted_retention` must be > 0.
- Event names: `cicd.server.pipeline.run.{started,progress,ended}` → kind SERVER; `cicd.pipeline.task.{started,progress,ended}` → kind INTERNAL.
- Special attributes, never copied to span attributes: `cicd.span.name`, `cicd.span.parent.id`, `cicd.span.trace_state`, `cicd.span.start_time`, `otel.span.parent.origin`, `otel.status_code`, `otel.status_description`, `cicd.pipeline.run.state`.
- Abandoned span: end time = the collector time when it was declared abandoned; status `Error`, description exactly `abandoned: no ended event within <abandoned_timeout>`, using Go's `time.Duration.String()` (e.g. `abandoned: no ended event within 30m0s`). No extra attributes.
- Resource and scope of the emitted span: from the first `ended`; otherwise from the event with the latest timestamp (ties keep the stored one).
- Delivery is at-least-once. The tombstone is written only after `ConsumeTraces` succeeds, or after it fails with a permanent error.
- All timers use the collector clock (an injected `now func() time.Time`), never event timestamps.
- Commits: message prefix `[connector/cicdevents]`; trailer `Assisted-by: Claude Opus 5.5`. **Never** `Co-authored-by`.
- Copy collector dependency versions from `connector/servicegraphconnector/go.mod`; builder-config version `v0.166.0`.

## Review Focus

1. **Log record with `Timestamp` 0:** use `ObservedTimestamp`; if that is 0 too, use the collector time of receipt. The event is not dropped. Tested in Task 2.
2. **Special attribute with the wrong type or a malformed value** (`cicd.span.parent.id` not 16 hex chars, `cicd.span.start_time` not an int, `otel.status_code` not `OK`/`ERROR`, unknown `otel.span.parent.origin`): that field is ignored, the rest of the event is merged, `invalid_fields{field=<attr key>}` is incremented, and a warning is logged. Tested in Task 2.
3. **Storage `Batch` fails during `ConsumeLogs`:** `ConsumeLogs` returns the error, and the in-memory state is exactly as before the call (merge into clones, commit only on success). The same input replayed later gives the same result as if the failure never happened. Tested in Task 6.
4. **One `plog.Logs` holds `started`, `progress` and `ended` for the same span, plus events for other spans:** all are merged in record order, with one `Batch` call for the whole `ConsumeLogs`. Tested in Task 6.
5. **`ended` whose `cicd.span.start_time` is later than its own timestamp:** the span is still emitted with those values, and `inconsistencies{field=start_time}` is incremented. Tested in Task 5.

---

## File Structure

```
connector/cicdeventsconnector/
  doc.go, Makefile, go.mod, metadata.yaml, README.md, config.schema.yaml (make schemagen)
  config.go          Config + Validate
  factory.go         NewFactory, logs_to_traces
  connector.go       connector type: Start/Shutdown/ConsumeLogs, merge + write-through
  emit.go            tick(): due spans, abandon, build/group, ConsumeTraces, tombstones, retries
  *_test.go, testdata/
  internal/lifecycle/  event.go — parse plog.LogRecord into Event (no state)
  internal/state/      record.go (Record, Merge), tombstone.go, codec.go (versioned encoding), span.go (BuildSpan)
  internal/store/      store.go — storage.Client wrapper: index key, load all, atomic batch commit
  internal/metadata/   generated
```

---

### Task 1: Component skeleton, config, factory, repo wiring

**Files:**
- Create: `connector/cicdeventsconnector/{doc.go,Makefile,go.mod,metadata.yaml,README.md,config.go,factory.go,connector.go,config_test.go,factory_test.go,testdata/config.yaml}`
- Modify: `versions.yaml`, `cmd/otelcontribcol/builder-config.yaml`, `.github/CODEOWNERS` (via `make gencodeowners`), `.github/ISSUE_TEMPLATE/*.yaml` (via `make generate-gh-issue-templates`)
- Create: `.chloggen/cicdevents-connector.yaml` (`change_type: new_component`, `component: connector/cicdevents`, `note: Add a connector that rebuilds CI/CD pipeline run and task run spans from lifecycle events`, `issues: [<donation issue number; until it exists, leave the placeholder and tell the user>]`, no subtext)

**Interfaces:**
- Produces: `type Config struct { Storage component.ID \`mapstructure:"storage"\`; EndedGracePeriod time.Duration \`mapstructure:"ended_grace_period"\`; AbandonedTimeout time.Duration \`mapstructure:"abandoned_timeout"\`; EmittedRetention time.Duration \`mapstructure:"emitted_retention"\`; _ struct{} }`, `func (c *Config) Validate() error`, `func NewFactory() connector.Factory`, `func newConnector(set connector.Settings, cfg *Config, next consumer.Traces) (*cicdConnector, error)` (a stub here; Task 6 fills it in).
- `metadata.yaml` declares every telemetry metric now, so later tasks only record them: `connector_cicdevents_events_received` (sum, monotonic, `{event}`), `connector_cicdevents_events_dropped` (sum, monotonic, `{event}`), `connector_cicdevents_invalid_fields` (sum, monotonic, `{field}`), `connector_cicdevents_inconsistencies` (sum, monotonic, `{inconsistency}`), `connector_cicdevents_spans_emitted` (sum, monotonic, `{span}`), `connector_cicdevents_emit_retries` (sum, monotonic, `{retry}`), `connector_cicdevents_storage_errors` (sum, monotonic, `{error}`), `connector_cicdevents_start_time_fallbacks` (sum, monotonic, `{span}`), `connector_cicdevents_open_spans` (sum, non-monotonic, `{span}`). All are `enabled: true, stability: development`. Attributes (`event_name`, `reason`, `field`, `outcome`) are passed at record time with `metric.WithAttributes`.
- `metadata.yaml` sets `tests: skip_lifecycle: true`. The generated lifecycle test uses a nop host without storage; Task 6 adds a lifecycle test with `storagetest`.

- [ ] **Step 1: Write the failing tests.** `TestLoadConfig` loads `testdata/config.yaml` (with `cicdevents` and `cicdevents/custom: {storage: file_storage, ended_grace_period: 1s, abandoned_timeout: 10m, emitted_retention: 2h}`) and asserts the default config equals `{EndedGracePeriod: 5*time.Second, AbandonedTimeout: 30*time.Minute, EmittedRetention: time.Hour}` and the custom one equals its values. `TestValidate` is a table test: a zero `Storage` gives an error containing `storage`; `AbandonedTimeout <= EndedGracePeriod` gives an error containing `abandoned_timeout`; `EmittedRetention == 0` gives an error; a negative grace period gives an error; the valid custom config gives nil. `TestFactoryType` asserts the type is `cicdevents`, and that `CreateLogsToTraces` with a valid config returns a non-nil connector.
- [ ] **Step 2: Run them and check they fail.** `cd connector/cicdeventsconnector && go test ./...`. Expected: compile failure (`NewFactory` undefined).
- [ ] **Step 3: Implement.** Follow `docs/new-components.md` (Donation): write `doc.go` with `//go:generate make mdatagen`, `Makefile` = `include ../../Makefile.Common`, `go.mod`, `metadata.yaml`, then run `make generate` and `make schemagen`. Write `config.go`, then `factory.go` with `xconnector.NewFactory(metadata.Type, createDefaultConfig, xconnector.WithLogsToTraces(create, metadata.LogsToTracesStability))`. Write the README skeleton with the status autogenerated section. From the repo root, run `make crosslink`, add the module to `versions.yaml` and `builder-config.yaml`, run `make gencodeowners` and `make generate-gh-issue-templates`, then `cd connector/cicdeventsconnector && make tidy`.
- [ ] **Step 4: Run the tests and checks; all must pass.** `go test ./...`; from the root, `make checkdoc checkmetadata checkapi goporto`; `cd connector/cicdeventsconnector && make lint`. Expected: no errors.
- [ ] **Step 5: Commit.** `git add -A connector/cicdeventsconnector versions.yaml cmd/otelcontribcol/builder-config.yaml .github .chloggen && git commit -m "[connector/cicdevents] Add component skeleton"` (with the trailer).

---

### Task 2: Parse log records into lifecycle events

**Files:** Create `internal/lifecycle/event.go`, `internal/lifecycle/event_test.go`.

**Interfaces:**
- Produces:
  ```go
  type SpanType uint8 // PipelineRun, TaskRun
  type Phase uint8    // Started, Progress, Ended
  type Origin uint8   // OriginUnknown (absent), OriginNone, OriginLocal, OriginRemote
  type Event struct {
      TraceID pcommon.TraceID; SpanID pcommon.SpanID; TraceFlags uint8
      Type SpanType; Phase Phase; Timestamp pcommon.Timestamp
      Name string; HasName bool
      ParentSpanID pcommon.SpanID; HasParent bool
      ParentOrigin Origin
      TraceState string; HasTraceState bool
      StartTime pcommon.Timestamp; HasStartTime bool
      StatusCode ptrace.StatusCode; StatusDescription string; HasStatus bool
      Attributes pcommon.Map          // span attributes only, special keys removed
      Resource pcommon.Resource; ResourceSchemaURL string
      Scope pcommon.InstrumentationScope; ScopeSchemaURL string
      Raw plog.LogRecord              // the source record, used for the ended snapshot
  }
  type InvalidField struct{ Key string; Reason string }
  var ErrNoTraceContext = errors.New("log record has no trace ID or span ID")
  func Kind(t SpanType) ptrace.SpanKind
  func Parse(res pcommon.Resource, resURL string, scope pcommon.InstrumentationScope, scopeURL string, lr plog.LogRecord, received pcommon.Timestamp) (ev Event, ok bool, invalid []InvalidField, err error)
  ```
  `ok == false` with `err == nil` means the record isn't a lifecycle event. The event name comes from `lr.EventName()`, or else from the `event.name` attribute (string). `Attributes`, `Resource` and `Scope` are copies, never aliases of the input.
  `Origin` values come from `otel.span.parent.origin` strings: `none`, `local`, `remote`. `otel.status_code` maps `OK` → `StatusCodeOk` and `ERROR` → `StatusCodeError`; any other value is invalid.

- [ ] **Step 1: Write the failing tests.** Table test `TestParse` with these cases:
  - `cicd.server.pipeline.run.started` with all special attributes plus `cicd.pipeline.result=success` and `cicd.pipeline.run.state=executing`: asserts each `Has*` field, the values, `Attributes` having exactly the key `cicd.pipeline.result`, and `Kind(ev.Type) == ptrace.SpanKindServer`.
  - `cicd.pipeline.task.progress` with no attributes (heartbeat): `ok`, `Phase == Progress`, all `Has*` false, `Attributes.Len() == 0`, `Kind == SpanKindInternal`.
  - Event name only in the `event.name` attribute: `ok`, and `event.name` is not in `Attributes`.
  - `EventName` `foo.bar`: `ok == false`, `err == nil`.
  - Empty trace ID: `errors.Is(err, ErrNoTraceContext)`.
  - Review Focus #1: `Timestamp` 0 with `ObservedTimestamp` 42 gives `Timestamp == 42`; both 0 with `received` 99 gives `99`.
  - Review Focus #2, each with the rest of the event still parsed: `cicd.span.parent.id="xyz"` gives `HasParent == false` and invalid `{Key:"cicd.span.parent.id"}`; `cicd.span.start_time="1"` (a string) gives invalid; `otel.status_code="FOO"` gives invalid and `HasStatus == false`; `otel.span.parent.origin="weird"` gives invalid and `OriginUnknown`.
  - `cicd.span.parent.id="00f067aa0ba902b7"` gives that span ID.
  - The `TraceFlags` low byte of `lr.Flags()` is kept.
- [ ] **Step 2: Run them and check they fail.** `go test ./internal/lifecycle/`. Expected: compile failure.
- [ ] **Step 3: Implement `Parse` and `Kind`.** Parse the parent ID with `hex.DecodeString`, which must yield exactly 8 bytes.
- [ ] **Step 4: Run them and check they pass.** `go test ./internal/lifecycle/`. Expected: PASS.
- [ ] **Step 5: Commit.** `[connector/cicdevents] Parse lifecycle events`.

---

### Task 3: Span record and merge rules

**Files:** Create `internal/state/record.go`, `internal/state/record_test.go`.

**Interfaces:**
- Consumes: `lifecycle.Event`, `lifecycle.Kind`.
- Produces:
  ```go
  type Stamp struct{ TS pcommon.Timestamp; FromEnded bool }
  type Record struct {
      Draft       ptrace.Traces                 // exactly 1 ResourceSpans/1 ScopeSpans/1 Span: current merged span fields
      AttrStamps  map[string]Stamp              // per span-attribute key
      FieldStamps map[string]Stamp              // "name","parent","origin","trace_state","start_time","trace_flags","type","resource"
      Origin      lifecycle.Origin
      Ended       plog.Logs                     // empty, or exactly one record: the first ended event's Raw
      EndedTS     pcommon.Timestamp
      EndedAt     time.Time                     // collector clock, receipt of first ended
      StartKnown  bool
      EarliestTS  pcommon.Timestamp
      LastSeen    time.Time                     // collector clock
      AbandonedAt time.Time                     // zero until declared abandoned; persisted so retries keep the same end time
  }
  type MergeResult struct {
      FirstEnded       bool
      ConflictingEnded bool     // the event was ignored
      Inconsistencies  []string // field names whose fixed value differed
  }
  func NewRecord(ev lifecycle.Event) *Record      // empty record keyed by ev's trace/span ID and type
  func (r *Record) Clone() *Record
  func (r *Record) Merge(ev lifecycle.Event, now time.Time) MergeResult
  func (r *Record) HasEnded() bool
  ```
- Merge algorithm, exactly:
  - `LastSeen = now`. `EarliestTS = min(EarliestTS, ev.Timestamp)` (0 means unset).
  - If `ev` is `ended` and a first ended exists, compare: they **conflict** if `ev.Timestamp != EndedTS`, or if any key both carry (attributes and special attributes on `Raw`) has a different value (`pcommon.Value.Equal`). On a conflict, return `ConflictingEnded` without changing anything except `LastSeen`. Otherwise the event is merged as an `ended` (only the keys the first lacked change), and those keys are added to `Ended`'s record.
  - For each field and attribute the event carries, compute the incoming stamp `in = Stamp{ev.Timestamp, ev.Phase==Ended}`. It replaces the stored stamp `cur` when: the field is unset; or `in.FromEnded && !cur.FromEnded`; or `in.FromEnded == cur.FromEnded && in.TS > cur.TS`. Equal timestamps keep the stored value.
  - Fixed fields (`parent`, `origin`, `trace_state`, `start_time`, `trace_flags`, `type`): when set and the incoming value differs, append the field name to `Inconsistencies`, then apply the rule above.
  - Start time: the `started` event's timestamp sets `start_time` with its own stamp; `ended` with `HasStartTime` sets it with a `FromEnded` stamp. Set `StartKnown`.
  - `ended` additionally sets the span's end time and status (`HasStatus`; otherwise Unset). It stores `Raw` into `Ended`, `EndedTS` and `EndedAt = now` on the first ended (`FirstEnded = true`).
  - Resource and scope (`"resource"` stamp): replaced by the same rule. So the first `ended` wins, and otherwise the latest event does.
  - Nothing is ever removed.
- Inconsistency names used in metrics: `parent`, `origin`, `trace_state`, `start_time`, `trace_flags`, `type`.

- [ ] **Step 1: Write the failing tests.** Each test merges events and asserts on `r.Draft`'s span and on `MergeResult`:
  - `TestMergeRestartExample`: the doc's t0…t9 example (started, heartbeat, progress with `cicd.pipeline.run.state`, ended with `cicd.pipeline.result=timeout`, `otel.status_code=ERROR`, `error.type=timeout`, start_time=t0). Asserts name `RUN build`, parent `P`, start t0, end t9, status Error, and attributes exactly `{cicd.pipeline.result: timeout, error.type: timeout}`.
  - `TestMergeEndedOnly`: one ended gives the same span as the full sequence.
  - `TestMergeLaterTimestampWins` / `TestMergeEqualTimestampKeepsStored`: two progress events for key `k`.
  - `TestMergeEndedWinsRegardlessOfOrder`: a progress with a later timestamp arriving after ended doesn't override ended's key, but does add a key ended lacks.
  - `TestMergeNothingRemoved`: a key from started survives an ended without it.
  - `TestMergeFixedFieldInconsistency`: started parent P1, ended parent P2 gives P2 and `Inconsistencies == ["parent"]`.
  - `TestMergeSecondEnded`, three sub-cases: identical gives no change; same TS with an extra key gives the key added and present in `Ended`; different TS gives `ConflictingEnded` and no change.
  - `TestMergeIdempotent`: for every test sequence above, merging each event twice gives an equal `Draft` (`ptracetest.CompareTraces`).
  - `TestMergeResourceFromEnded`: started with resource A, ended with resource B, then a progress with resource C and a later timestamp gives B.
  - `TestClone`: mutating the clone doesn't affect the original.
- [ ] **Step 2: Run them and check they fail.** `go test ./internal/state/`. Expected: compile failure.
- [ ] **Step 3: Implement** `NewRecord`, `Clone` (deep copy via `CopyTo`), `Merge` and `HasEnded` in `record.go`.
- [ ] **Step 4: Run them and check they pass.** `go test ./internal/state/`. Expected: PASS.
- [ ] **Step 5: Commit.** `[connector/cicdevents] Merge lifecycle events into span records`.

---

### Task 4: Record and tombstone encoding

**Files:** Create `internal/state/tombstone.go`, `internal/state/codec.go`, `internal/state/codec_test.go`.

**Interfaces:**
- Produces:
  ```go
  type Tombstone struct{ EmittedAt time.Time; Deadline time.Time }
  const codecVersion = 1
  func EncodeRecord(r *Record) ([]byte, error)
  func DecodeRecord(b []byte) (*Record, error)
  func EncodeTombstone(t Tombstone) ([]byte, error)
  func DecodeTombstone(b []byte) (Tombstone, error)
  ```
  Format: JSON envelope `{"v":1,"kind":"record"|"tombstone",...}`. `Draft` uses `ptrace.ProtoMarshaler` and `Ended` uses `plog.ProtoMarshaler`, each as a base64 `[]byte` field. Decoding an unknown `v`, or the wrong `kind`, returns an error.

- [ ] **Step 1: Write the failing tests.** `TestRecordRoundTrip`: a record built from the Task 3 restart example encodes and decodes to an equal `Draft` (`ptracetest.CompareTraces`) and `Ended` (`plogtest.CompareLogs`), with equal stamps, times (`Equal`) and `AbandonedAt`. Also: `TestTombstoneRoundTrip`; `TestDecodeUnknownVersion` (`{"v":2,"kind":"record"}` gives an error); `TestDecodeWrongKind`.
- [ ] **Step 2: Run them and check they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run them and check they pass.** `go test ./internal/state/`.
- [ ] **Step 5: Commit.** `[connector/cicdevents] Encode span records for storage`.

---

### Task 5: Build the emitted span

**Files:** Create `internal/state/span.go`, `internal/state/span_test.go`.

**Interfaces:**
- Produces: `func (r *Record) BuildSpan(abandonedTimeout time.Duration) (rs ptrace.ResourceSpans, startFallback bool, inconsistencies []string)`. It returns a fresh ResourceSpans holding 1 ScopeSpans and 1 Span.
- Rules:
  - **Flags:** `Flags = uint32(traceFlags) | 0x100` (HAS_IS_REMOTE) when `Origin != OriginUnknown`, plus `0x200` (IS_REMOTE) when `Origin == OriginRemote`.
  - **Parent:** `OriginNone` gives an empty parent.
  - **Start time:** when `!StartKnown`, use `EarliestTS` and return `startFallback = true`.
  - **Abandoned record** (`!HasEnded()`; the caller set `AbandonedAt`): end time `pcommon.NewTimestampFromTime(AbandonedAt)`, status Error with description `"abandoned: no ended event within " + abandonedTimeout.String()`.
  - **Start after end:** if start > end, return `inconsistencies = ["start_time"]` but keep the values.

- [ ] **Step 1: Write the failing tests.**
  - `TestBuildSpanEnded`: the restart example gives kind SERVER, the IDs, `TraceState`, and the flags for `OriginRemote` = `0x01|0x100|0x200`.
  - `TestBuildSpanAbandoned`: started only, `AbandonedAt = T` gives end `T`, status code Error and description `abandoned: no ended event within 30m0s`.
  - `TestBuildSpanStartFallback`: a progress-only record gives start `EarliestTS` and `startFallback == true`.
  - `TestBuildSpanStartAfterEnd` (Review Focus #5): `cicd.span.start_time` greater than the ended timestamp gives both values kept and `inconsistencies == ["start_time"]`.
  - `TestBuildSpanOriginNone`: an empty parent and flags `0x100`.
- [ ] **Step 2: Run them and check they fail.**
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run them and check they pass.**
- [ ] **Step 5: Commit.** `[connector/cicdevents] Build spans from records`.

---

### Task 6: Storage wrapper and the write-through ConsumeLogs path

**Files:** Create `internal/store/store.go`, `internal/store/store_test.go`, `connector_test.go`, `lifecycle_test.go`. Modify `connector.go`, `factory.go`.

**Interfaces:**
- Consumes: `lifecycle.Parse`, `state.Record`/`Merge`/codec, generated `metadata.TelemetryBuilder`.
- Produces (store):
  ```go
  const indexKey = "index"   // JSON []string of span keys (records and tombstones)
  func SpanKey(tid pcommon.TraceID, sid pcommon.SpanID) string // "span/" + hex(tid) + hex(sid)
  type Entry struct{ Record *state.Record; Tombstone *state.Tombstone } // exactly one non-nil
  type Store struct{ /* client, index set */ }
  func Open(ctx context.Context, c storage.Client) (*Store, map[string]Entry, error) // reads index, then every key; keys listed in the index but missing in storage are dropped from the in-memory index
  func (s *Store) Commit(ctx context.Context, puts map[string]Entry, deletes []string) error // one Batch: Set/Delete ops + index Set if the key set changed; index updated in memory only after success
  ```
- Produces (connector):
  ```go
  type cicdConnector struct {
      cfg *Config; next consumer.Traces; logger *zap.Logger; tb *metadata.TelemetryBuilder
      id component.ID; now func() time.Time
      mu sync.Mutex; client storage.Client; store *store.Store
      entries map[string]store.Entry
      retry map[string]retryState // in memory only, Task 7
      stop chan struct{}; done chan struct{}
  }
  func (c *cicdConnector) Start(ctx context.Context, host component.Host) error
  func (c *cicdConnector) Shutdown(ctx context.Context) error
  func (c *cicdConnector) ConsumeLogs(ctx context.Context, ld plog.Logs) error
  func (*cicdConnector) Capabilities() consumer.Capabilities // MutatesData: false
  ```
- `Start`:
  - Look up `cfg.Storage` in `host.GetExtensions()`; error if it's missing or isn't a `storage.Extension` (pattern: `processor/drainprocessor/storage.go`).
  - `GetClient(ctx, component.KindConnector, c.id, "")`, then `store.Open`.
  - Set `open_spans` to the number of records.
  - Start the ticker goroutine (Task 7) at 1s.
- `Shutdown`: stop the ticker and close the client. Nil-safe when `Start` never ran.
- `ConsumeLogs`, under `mu`:
  - Parse each record. Not lifecycle → `events_dropped{reason=unknown_event}`. `ErrNoTraceContext` → `{reason=no_trace_context}`. Invalid fields → `invalid_fields{field}` plus a warning. Count `events_received{event_name}`.
  - Tombstone hit: slide `Deadline = now + EmittedRetention` (the tombstone goes into `puts`), `events_dropped{reason=late}`.
  - Otherwise merge into a working clone, one per key per call. `ConflictingEnded` → `{reason=conflicting_ended}` plus a warning. Inconsistencies → `inconsistencies{field}` plus a warning.
  - One `store.Commit` for all puts. On error: `storage_errors` +1, return the error, and leave `c.entries` untouched. On success: replace the entries and update `open_spans`.

- [ ] **Step 1: Write the failing tests.**
  - `store_test.go` uses `storagetest.NewInMemoryClient`:
    - `TestCommitAndOpen`: commit 2 records and 1 tombstone, `Open` with a new `Store` on the same client gives 3 entries with equal content.
    - `TestCommitDelete`: removes the key from the index.
    - `TestOpenMissingKey`: the index lists a key with no value, and `Open` succeeds without it.
    - `TestCommitBatchError`: a client wrapper whose `Batch` returns an error leaves the in-memory index unchanged.
  - `connector_test.go` uses a helper `newTestConnector(t, cfg) (*cicdConnector, *consumertest.TracesSink, *clock)`, with `storagetest.NewStorageHost().WithInMemoryStorageExtension("cicd")` and a manual `clock`:
    - `TestConsumeLogsMergesAndPersists`: started then progress, then a new connector on the same storage extension gives an equal record.
    - `TestConsumeLogsBatchFailureIsAtomic` (Review Focus #3): a failing-Batch client gives an error, `entries` deep-equal to before, and replaying after restoring the client gives the same record as a clean run.
    - `TestConsumeLogsSameSpanInOneBatch` (Review Focus #4): started, progress and ended for span A plus started for span B in one `plog.Logs` gives both records, A `HasEnded`, and exactly 1 `Batch` call (counting wrapper).
    - `TestConsumeLogsDropsUnknownAndNoContext`: uses `componenttest.NewTelemetry` and `metadatatest.AssertEqualConnectorCicdeventsEventsDropped` with the `reason` attributes.
    - `TestConsumeLogsTombstoneSlides`: a tombstone with deadline T, then a progress at now=T-1s gives `Deadline == now+EmittedRetention` and `late` +1.
  - `lifecycle_test.go`:
    - `TestLifecycle`: create via the factory, `Start` with the storagetest host, `Shutdown`.
    - `TestStartMissingStorage`: an error mentioning the ID.
    - `TestStartNonStorageExtension`: an error.
- [ ] **Step 2: Run them and check they fail.** `go test ./...`
- [ ] **Step 3: Implement** the store, then the connector's `Start`/`Shutdown`/`ConsumeLogs`, and wire `newConnector` in the factory with `now: time.Now`.
- [ ] **Step 4: Run them and check they pass.** `go test -race ./...`
- [ ] **Step 5: Commit.** `[connector/cicdevents] Persist merged span records`.

---

### Task 7: Emission, abandonment, retries, tombstone expiry

**Files:** Create `emit.go`, `emit_test.go`. Modify `connector.go` (ticker goroutine).

**Interfaces:**
- Consumes: `Record.BuildSpan`, `store.Commit`, `state.Tombstone`.
- Produces: `func (c *cicdConnector) tick(ctx context.Context)`, the only entry point tests call. `type retryState struct{ attempts int; next time.Time }`.
- `tick`, under `mu` (*builder decision recorded: the mutex is held across `ConsumeTraces`*):
  1. Find due records:
     - ended, when `now >= EndedAt + EndedGracePeriod`;
     - abandoned, when `!HasEnded() && now >= LastSeen + AbandonedTimeout`. On first detection, set `AbandonedAt = now` and persist it in the commit below, so a retry keeps the same end time.
     - Skip any key whose `retry.next > now`.
  2. Build each span. Count `start_time_fallbacks` and `inconsistencies{field}`. Group them into one `ptrace.Traces` by Resource+scope: equal `pdatautil.MapHash` of resource attributes, plus schema URL, scope name, version and attribute hash. Use `internal/pdatautil` (already used by servicegraph).
  3. Call `next.ConsumeTraces` once.
     - Success, or `consumererror.IsPermanent(err)`: replace each emitted record with `Tombstone{EmittedAt: now, Deadline: now + EmittedRetention}`. Increment `spans_emitted{outcome=ended|abandoned}`, or log the permanent error. Drop their retry state.
     - Other error: `emit_retries` +1 per span, and `retry = {attempts+1, now + min(1s·2^attempts, 1m)}`.
  4. Delete tombstones with `now >= Deadline`.
  5. Do one `store.Commit` for all changes (step 1's `AbandonedAt`, step 3's tombstones, step 4's deletes). On error: `storage_errors` +1 and keep the in-memory state as before the commit. The spans of step 3 may then be emitted again (at-least-once).
  6. Update `open_spans`.
- `Start` runs a goroutine calling `tick` every 1s until `stop`. On restart, deadlines that passed while the collector was down are due on the first tick, because `LastSeen` and `EndedAt` are persisted.

- [ ] **Step 1: Write the failing tests** (manual clock; call `tick` directly):
  - `TestEmitAfterGracePeriod`: an ended at now gives no span at +4s and 1 span at +5s, plus a tombstone.
  - `TestEmitAbandoned`: started at now; at +30m the span has end = +30m, status Error and description `abandoned: no ended event within 30m0s`, plus `spans_emitted{outcome=abandoned}`.
  - `TestHeartbeatKeepsAlive`: heartbeats every 10m mean no emission at +60m.
  - `TestLateEventAfterEmissionDropped`: after emission, a progress gives no new record and still exactly 1 span overall after +2h of ticks with heartbeats every 10m (sliding tombstone).
  - `TestTombstoneExpires`: no events, so at `EmittedRetention` after emission the key is gone from storage.
  - `TestRetryOnError`: a sink returning a non-permanent error once gives 0 spans at the first tick, 1 retry counted, and the span on the tick ≥1s later. The abandoned end time is the same across attempts.
  - `TestPermanentErrorTombstones`: `consumererror.NewPermanent` gives a tombstone and no retry.
  - `TestRestartDuePastDeadline`: ended, `Shutdown`, a new connector on the same storage with the clock +10m; the first tick emits it, exactly once.
  - `TestCrashBeforeTombstoneReemits`: the Commit after `ConsumeTraces` fails (failing wrapper), then a restart gives the span emitted twice. This documents at-least-once.
  - `TestGroupingByResource`: two spans with the same resource and one with a different resource give 2 ResourceSpans.
- [ ] **Step 2: Run them and check they fail.**
- [ ] **Step 3: Implement `tick` and the ticker goroutine.**
- [ ] **Step 4: Run them and check they pass.** `go test -race ./...`
- [ ] **Step 5: Commit.** `[connector/cicdevents] Emit rebuilt spans`.

---

### Task 8: End-to-end golden tests and README

**Files:** Create `e2e_test.go` and `testdata/e2e/<case>/{input.yaml,expected.yaml}` for the cases `restart_example`, `ended_only`, `takeover_extra_keys`, `abandoned`, `two_tasks_one_run`. Modify `README.md`.

**Interfaces:** Consumes everything above; produces nothing new.

- [ ] **Step 1: Write the failing tests.**
  - `TestGolden` runs each case: read `input.yaml` with `golden.ReadLogs`, feed it record by record, tick past every deadline, and compare the sink to `expected.yaml` with `ptracetest.CompareTraces(..., ptracetest.IgnoreResourceSpansOrder(), ptracetest.IgnoreSpansOrder())`.
  - `TestGoldenShuffledAndReplayed` runs each case except `takeover_extra_keys` (where the first `ended` deliberately matters) with the input records in 5 seeded random orders, each record fed twice. The output equals `expected.yaml`.
  - Write the expected files by hand from the semconv merge table, not by running the code.
- [ ] **Step 2: Run them; they fail until the testdata exists, then must pass.** `go test -run Golden ./...`
- [ ] **Step 3: Write the README.** Cover: what it does; config table (copy from the spec); the pipeline example; routing with `loadbalancing` (`routing_key: traceID`) for several instances; dropping the original spans with `filter` by instrumentation scope; at-least-once delivery and its two duplicate causes; what a rebuilt span lacks; the "Decisions on the semconv open questions" section (abandoned end time and status, resource and scope from `ended`, a second `ended` with extra keys); the state size limitation (everything is held in memory and in storage). Run `make generate` to refresh the status section.
- [ ] **Step 4: Run the full verification.** `go test -race ./...`, `make lint`; from the root, `make checkdoc checkmetadata goporto`. Check coverage ≥ 80% with `go test -cover ./...`.
- [ ] **Step 5: Commit.** `[connector/cicdevents] Add end-to-end tests and documentation`.
