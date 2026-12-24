# Partial spans demo: design

Status: draft, 2026-12-23. Items marked *my call* were decided by the author, not by the user.

## Intent and why

The SemConv SIG named "partial spans" (the same span ID written more than once, each write replacing the last) as an
alternative to lifecycle events on 2026-11-16
([semantic-conventions#2133](https://github.com/open-telemetry/semantic-conventions/issues/2133#issuecomment-6931200336)).

The two can also complement each other, and this prototype combines them: the instrumentation emits lifecycle events,
and the Collector turns them into partial spans. Producers then don't have to export a span more than once, and a backend
that supports partial spans can show running work without having to understand the events.

This prototype shows the SIG what partial spans look like end to end: a CI/CD run is visible in OpenSearch while it
runs, and becomes the finished, or abandoned, span under the same ID.

It has three parts:

1. an option in the `cicdevents` connector that emits a snapshot of each open span, with its end time unset;
2. a patch for Discover Traces in OpenSearch Dashboards that shows in-progress and abandoned spans;
3. a demo setup that runs both with Data Prepper and OpenSearch.

```
event producer ──OTLP logs──> Collector (cicdevents) ──OTLP──> Data Prepper ──> OpenSearch ──> Dashboards (patched)
                              snapshots, then final span        one document per span
```

## Goals

- A run and its tasks appear in Discover Traces within seconds of their `started` event.
- An unfinished span reads "In progress", with no 1970 date and no zero, negative or huge duration.
- An unfinished span shows when the connector last heard from it, so that a silent span stands out from a healthy one
  before it is declared abandoned.
- The final span replaces the snapshot: one document per span ID, before and after.
- A span the connector declared abandoned reads "Abandoned", distinct from an ordinary error.
- The SIG can see what a backend had to change. The Dashboards patch is small and readable for that reason.

## Non-goals

- Proposing conventions for partial spans. The snapshots carry no marker and no version. Their one new attribute,
  `cicd.span.last_seen`, has a placeholder name.
- Production use, high volume, several Collector instances, or parallel export.
- The classic Trace Analytics app, the APM pages and Agent Traces in Dashboards.
- The newer APM service map (`otel_apm_service_map`): it counts repeated spans as extra requests. The demo uses the
  classic `service_map` processor.
- Contributing the Dashboards patch upstream.

## Anti-goals

- A snapshot replacing a final span.
- Changing what the connector does when the option is off.
- A failing or slow snapshot making the connector lose or drop a final span.

## Constraints

- OTLP calls the end time "semantically required" and expects end >= start. An unset end time is outside that, and the
  README must say so.
- Backends differ. From reading their source: Tempo 3.1.2 keeps the first copy it sees, so a snapshot can hide the
  final span, and Jaeger shows every copy with most storage backends. The option is therefore off by default and
  documented with a warning.
- The user pushes, opens PRs and posts in issues. Nothing here does that.

## Approaches considered

1. **Connector only, stock OpenSearch.** Least work, but Dashboards shows 1970 dates, 0 ms or badly sized bars, so the
   demo would look broken at the point it makes.
2. **Connector plus patched Discover Traces.** Same connector work, and a Dashboards patch. Costs a fork to build and
   maintain. **The user picked this**, and added that the patch must support abandoned spans.
3. **Snapshot time as the end time, plus an "in progress" attribute.** Works in stock pages, but spans look finished,
   and it isn't the unset duration the user asked for.

## Decided with the user

- Snapshots keep the span's trace ID and span ID, and hold the run so far.
- Their end time is unset (0).
- They carry the time the connector last heard from the span, heartbeats included, in a new attribute. So every heartbeat
  sends a snapshot. The user chose this over "last changed", which would need fewer writes but couldn't tell a quiet span
  from a silent one.
- Data goes through Data Prepper, the documented path for traces, not this repo's OpenSearch exporter.
- Discover Traces is the page to patch, for in-progress and abandoned spans.

## Part 1: connector

### Option

`emit_in_progress_spans` (*my call* on the name), bool, default `false`. When false, behavior, telemetry and stored
state are exactly as today.

The option is documented as **experimental** (decided by the user) everywhere it is described: the README's configuration
table and its own section, the field's comment in `config.go`, and the description in `config.schema.yaml`. The README
says what that means: the option, the snapshots' content and the `cicd.span.last_seen` attribute may change or be removed
in any release, and no semantic convention defines partial spans.

### What a snapshot is

The span as `BuildSpan` builds it from the stored record, with these differences:

- end time 0;
- status `Unset`, and no `error.type` unless an event carried one;
- an extra attribute `cicd.span.last_seen`: the time the connector received the span's last event of any type, as an int
  in nanoseconds since the UNIX epoch, like `cicd.span.start_time` (*my call* on the format);
- no `start_time_fallbacks`, `name_fallbacks` or `inconsistencies` counts, which stay per emitted span.

The start time and name fallbacks still apply. `cicd.pipeline.run.state` stays off the span, as today.

The last-seen time is the one the record already stores for `abandoned_timeout`, on the Collector's clock. The span is
therefore declared abandoned `abandoned_timeout` after the time shown, startup grace aside.

An abandoned span keeps the attribute when the option is on (decided by the user on 2026-12-24; before, no final span
had it). Its end time is when the connector gave up, so without the attribute its duration hides when the span went
silent. An ended span doesn't carry it, so replacing the snapshot removes it.

### When it is sent

On the existing 1 s tick, for each span that:

- has a record without an `ended` event;
- hasn't been declared abandoned. A span that was sent as abandoned but whose state couldn't be stored counts as
  declared: the connector remembers it in memory, so no snapshot replaces the abandoned span;
- received an event since the last snapshot accepted downstream, or has none since the connector started.

So every `started` and `progress` sends one, heartbeats and repeated events included, and several events within a tick
send one. With a 30 s heartbeat that is about 120 writes an hour for each open span. The startup grace period doesn't
delay snapshots.

What was last sent is kept in memory only (*my call*), so the storage format doesn't change. After a restart, every open
span is sent once more, which replaces the document with the same content.

### Order and failure

- The final span is always sent after the span's snapshots: the same goroutine sends both, one call at a time.
- Final spans of a tick go first, in their own `ConsumeTraces` call. Snapshots follow in a separate call, so a rejected
  snapshot can't fail a final span.
- A failed snapshot is retried on a later tick with backoff, using the span's then current content. This backoff is
  separate from the one of final spans and never delays them. After a permanent error the snapshot is dropped and
  logged, and the next event sends a new one.
- With the traces input: a span being forwarded gets no snapshot, and an exported span waits for a snapshot of it that
  is in flight, then is forwarded. It isn't `late`, because a snapshot leaves no tombstone.
- If an event is merged while a snapshot is in flight, the span is sent again.

A slow downstream blocks the emitter during a snapshot, as it does today during a final span. That delays other final
spans but loses none.

Known limit: if the Collector crashes after an exported span was forwarded but before its tombstone is stored, the
restart sends a snapshot that replaces the finished span, and later the abandoned one. An event that arrives after the
tombstone expired (`emitted_retention`) has the same effect. In both cases the late abandoned span already happens
today; the snapshot before it is new. The README mentions it.

### Telemetry

A new counter for snapshots accepted downstream, `connector_cicdevents_snapshots_emitted` (*my call*). `spans_emitted`
keeps meaning finished spans.

### Documentation and tests

- README: the option, marked as experimental, what a snapshot holds, the unset end time, the placeholder
  attribute, the writes per heartbeat, which backends it doesn't suit, and the need to keep the export in order
  (`sending_queue: num_consumers: 1`).
  `metadata.yaml`, `config.schema.yaml` and generated files are updated.
- Unit tests with the fake clock for each rule above, including: off by default, a heartbeat sends one with a
  newer last-seen time and otherwise the same span, the attribute is absent from ended spans, abandoned spans have it
  only when the option is on, order with final and abandoned spans, retry, restart, and both cases with the traces input.
- An end-to-end test in the running-Collector suite: started, progress, ended gives snapshot, snapshot, final.

## Part 2: Discover Traces patch

Base: OpenSearch-Dashboards tag 3.10.0, the current release, developed in a local clone outside this repo. All changes
are in the `explore` plugin.

### One rule for the state of a span

A single helper decides, and every view uses it:

| State | Rule |
| --- | --- |
| In progress | It has a start time, and its end time is 1970-01-01 or earlier |
| Abandoned | It has an end time, and its `error.type` attribute is `abandoned` |
| Finished | Anything else |

A span without any end time keeps today's treatment: Discover Traces requires that field, and reports it as missing. That
way data that simply lacks end times doesn't start to read "In progress".

The rule isn't specific to CI/CD. The connector decides that a span is abandoned; Dashboards never guesses it from a
span's age. A span whose events carried another `error.type` keeps that value when abandoned, and shows as an ordinary
error with the connector's status message.

### What the views show

Trace details, timeline:

```
deploy-prod   ████████████████████▒▒  In progress, last seen 3s ago
├─ build      ██████                  130.00s
├─ test             ██████████████▒▒  In progress, last seen 3s ago
└─ scan             ██████▒▒▒▒▒▒▒▒▒▒  In progress, last seen 40s ago
```

| Place | In progress | Abandoned |
| --- | --- | --- |
| Timeline bar | Solid from the start to the last-seen time, then striped to the time the page loaded its data. Label "In progress, last seen 3s ago" | Error color, solid to the last-seen time, then striped to the abandon time. Without a last-seen time, solid with a dashed outline. Label "Abandoned" |
| Bar tooltip | "In progress", start, last-seen time, and time elapsed so far. No end | As today, plus "Abandoned", the status message and the last-seen time |
| Duration column | "In progress" | Duration, plus "Abandoned" |
| Span details | Status "In progress", duration "4 min so far", and "Last seen" with the time | Status "Abandoned", with the status message, and "Last seen" with the time |
| Traces list, duration cell | "In progress" | As today |
| Latency chart above the list | Left out of the average, by the Data Prepper step in part 3 | As today |

- When `scan` is declared abandoned, its bar becomes the abandoned one and its label "Abandoned".
- An in-progress span without `cicd.span.last_seen`, from another source, gets a fully striped bar and the label
  "In progress". An abandoned span without it is solid. The attribute never affects a span's state.
- The last-seen time is on the Collector's clock, the start on the producer's and "now" on the browser's. The page keeps
  it between the start and "now", or the end of an abandoned span.
- All bars of one page use the same "now", taken when the data was loaded. If a producer's clock is ahead, "now" is at
  least the latest time in the trace.
- An abandoned span still counts as an error in filters and error counts.
- Finished spans look exactly as before.
- The Gantt chart code in the plugin isn't patched: no page uses it in the source we read.

### Auto refresh

Added on 2026-12-24. The first design left live updates out, and the user asked for them later. The traces list already
has auto refresh, the page of a trace doesn't.

- The control is the list's time picker, `EuiSuperDatePicker`, in its mode that shows only auto refresh. The rest of the
  picker's code belongs to the list's query and isn't reused.
- Off by default. The interval belongs to the time filter service and is kept in the address (`_g`), as on the list.
- It refreshes until the user stops it (decided by the user). Stopping by itself when no span is in progress would miss
  late spans, and the page can't tell whether an ordinary trace is complete.
- The trace panel on the list page refreshes too (decided by the user). It follows the list's interval and has no control
  of its own.
- A refresh loads the spans and related logs. The selected span, filters, tab, timeline zoom and collapsed rows stay, and
  nothing flashes. With a filter set, it also loads the whole trace, which colors and dependencies are derived from.
- A tick is skipped while a request is still running, so slow queries don't pile up.
- If a refresh fails, the last loaded trace stays, with a note and its time. The next one that works removes the note.

### Tests

Unit tests next to the existing ones, for the helper (1970 end, missing end, abandoned, other `error.type`, finished),
for in-progress spans with and without a last-seen time, and for each changed view. The plugin's existing tests must pass.

## Part 3: demo setup

A `demo/partial-spans` directory in the connector's directory (*my call*), with a Docker Compose file, the
configuration, an event producer and a short README.

- **Versions:** OpenSearch 3.10.0, Data Prepper 2.17.1, and Dashboards built from the patch. The Collector is this
  repo's `otelcontribcol`, which includes the connector and file storage.
- **Collector:** the option on, OTLP to Data Prepper with one queue consumer, and short timeouts so that an abandoned
  span shows up in about a minute.
- **Data Prepper:** OTel output format and index type `trace-analytics-plain-raw`. Discover Traces reads attributes
  under `attributes`, which is where this format puts `error.type` and `cicd.span.last_seen`; the
  default format puts them elsewhere. One worker, so that order is kept.
- **Unset end time:** Data Prepper stores it as 1970 and computes a negative duration. A `delete_entries` step after
  `otel_traces` removes `durationInNanos` when it is negative, so averages skip the span, and `traceGroupFields` when its
  duration is negative. The 1970 `endTime` stays: Discover Traces refuses to open a trace whose first span has none.
- **Index:** a plain rollover alias, not a data stream, which would refuse the replacement. A run that spans a rollover
  (24 h or 50 GB) would leave its snapshot behind; the README says so.
- **Trace grouping:** Data Prepper remembers a trace's root for only 15 s by default in 2.17.1. After that it holds the
  trace's other spans until the root is written again, or for about 3 minutes, and may release them out of order, so a
  snapshot could replace a final span. The demo sets `trace_group_cache_ttl` above the longest run, and its runs are
  trace roots. The README states both as limits.
- **Clocks:** everything runs on one machine, so "last seen" is accurate.
- **Event producer:** a small program that sends the lifecycle events in real time for this story: a run starts; `build`
  finishes; `lint` ends with an error; `test` reports a change while running, then finishes; `scan` starts, sends
  one heartbeat and goes silent, so it becomes abandoned; the run ends with the status OK. It sends heartbeats for every other open span,
  takes 2 to 3 minutes, and can be started again for a new trace.

Success is checked by running the story and looking at both sides: the documents in OpenSearch (one per span ID at
every point) and the pages in Dashboards at four moments: all in progress, `scan` silent but not yet abandoned,
mixed, and all done.

## Order of work

1. **Check the assumptions on the stock stack.** Everything above about Data Prepper and Dashboards comes from reading
   source; nothing has been run. Send handmade spans, an unset end first and then a final one, and confirm: the
   replacement, the `delete_entries` step, the root cache setting, the field names, and what stock Discover Traces
   shows. Keep screenshots as the "before" for the SIG. If the replacement or the field handling doesn't work, stop and
   revise this design.
2. **Connector option.** After this step the demo runs with stock Dashboards: traces open, but with 1970 dates
   and 0 ms.
3. **Dashboards patch.**
4. **Full story**, with "after" screenshots.

## Where the work goes

A new branch from `cicdeventsconnector`, `cicdeventsconnector-partial-spans` (*my call*). semconv#4382 links to the
`cicdeventsconnector` branch as its prototype, and the connector is to be donated from there. The partial spans stay out
of both unless the user decides otherwise.

The Dashboards patch is delivered as a `.patch` file against tag 3.10.0 in the demo directory (*my call*), so the demo is
complete in one branch and the SIG can read the change there. The user can also push it as a fork.

## Left to the builder

- The internal structure in the connector.
- How the patched Dashboards is built and run: a full image, only the `explore` bundle on the official image, or from
  source in development mode. The demo README must give the exact steps.
- The language of the event producer, exact colors and patterns, and timeouts within the limits above.
- Which of the plugin's duration filters and sorts need the helper, following the rule that an unfinished span has no
  duration.
