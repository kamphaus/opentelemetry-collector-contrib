# Partial spans demo

This demo shows a CI/CD run in a trace view **while it is still running**.

Normally, a span is exported when it ends. The span of a pipeline run that takes an
hour is missing for that hour, and if its process is killed, it never arrives.
"Partial spans" are one way to change that: the same span, with the same span ID,
is written more than once, and each write replaces the one before. They were
mentioned as an alternative to lifecycle events in the SemConv SIG meeting of
2026-11-16, see the
[summary in semantic-conventions#2133](https://github.com/open-telemetry/semantic-conventions/issues/2133#issuecomment-6931200336).

This demo combines the two:

- The CI/CD system only sends the lifecycle events proposed in
  [semantic-conventions#4382](https://github.com/open-telemetry/semantic-conventions/pull/4382):
  `started`, `progress` (also used as heartbeat) and `ended`.
- The [`cicdevents` connector](../../README.md) in the Collector turns the events
  into spans. While a span is open, it sends snapshots of it, without an end time.
- The backend, OpenSearch, stores one document per span. Each snapshot replaces
  the last one, and the finished span replaces them all.
- OpenSearch Dashboards, the web interface, has a page for traces called Discover
  Traces. The demo contains a patch that teaches this page what an unfinished
  span is.

```
send_events.py ──events──> Collector ──spans──> Data Prepper ──> OpenSearch ──> Dashboards
                           (cicdevents)         (ingestion)      (storage)      (patched)
```

> **Partial spans are experimental, and no semantic convention defines them.**
> OTLP calls a span's end time "semantically required", so a snapshot is outside
> of what OTLP describes. The connector's option `emit_in_progress_spans` and the
> attribute `cicd.span.last_seen` are placeholders that may change or be removed.

## What it shows

The story is one run, `deploy-prod`, with four tasks. It takes 130 seconds.

| Time | What happens |
|---|---|
| 0 s | `deploy-prod` and `build` start. From here on, every running span sends a heartbeat every 10 s, but `scan` stops doing so. |
| 10 s | `scan` starts. |
| 20 s | `test` starts. `scan` sends its only heartbeat, and is never heard of again. |
| 30 s | `lint` starts. |
| 40 s | `build` ends. |
| 50 s | `lint` ends with an error. It is allowed to fail, so the run goes on. |
| 60 s | `test` reports a changed attribute. |
| 80 s | `scan` was silent for 60 s: the connector declares it abandoned. |
| 110 s | `test` ends. |
| 130 s | `deploy-prod` ends, with the status OK. |

The pictures are from one run. The timeline is one page that stayed open and refreshed
itself every 5 seconds.

**After 35 s, everything is in progress.** A bar is solid up to the time the
connector last heard from the span, and striped from there to now. `scan` missed
its last heartbeat, so its bar has the longest striped part. The bar of `lint` is
striped from the start, because it has just started and sent no heartbeat yet.

![Timeline with five bars that all read "In progress"](screenshots/after-1-in-progress.png)

**After 60 s, `scan` stands out.** `build` and `lint` are finished, and
look like any finished span: `lint` ended with an error, so its bar has red edges
and there is a warning sign next to its name. The others were heard from 10 seconds
ago, but `scan` 40 seconds ago. Nothing has decided yet that something is wrong with it.

![Timeline in which "scan" was last seen much longer ago than the others](screenshots/after-2-silent.png)

**After 90 s, `scan` is abandoned.** The connector gave up on it and sent a final
span with an error status and `error.type` = `abandoned`. `lint` has an error
status too, but it reported its end itself, with its own `error.type`. So it shows
its duration, and not "Abandoned". The run goes on.

The bar of `scan` ends when the connector gave up on it, 60 s after it was last
heard from. This part is striped: `scan` may have stopped at any point in it. The
connector keeps the attribute `cicd.span.last_seen` on abandoned spans for this.

![Timeline with "scan" in red, striped after it was last seen, and labelled "Abandoned"](screenshots/after-3-abandoned.png)

**At the end, it is an ordinary trace.** There is one document for each of the
five spans, with its final content. All that is left of the snapshots is the time
at which `scan` was last seen.

The run is OK, although two of its tasks are not: the CI/CD system decides about
the status of the run, and the connector doesn't derive it from the tasks.

![Timeline of the finished trace](screenshots/after-4-finished.png)

### Before and after the patch

This is the same trace in Dashboards as released, also after 60 s. The data is
the same, but the page doesn't expect a span without an end: the unfinished spans
are slivers of "0.00ms", the whole run seems to be over since `lint` ended, and the
status of `scan` is "OK".

![The same trace without the patch](screenshots/before-trace.png)

This is the traces list at the same moment, after 60 s, without the patch and with
it. It has one row for each span. See the "Duration" column:

![Traces list without the patch: unfinished spans take "0 ns"](screenshots/before-list.png)

![Traces list with the patch: unfinished spans are "In progress"](screenshots/after-list.png)

## Run it

You need:

- Docker with Compose 2.23.1 or later, and about 4 GB of free memory
- Python 3
- the tools to build this repository's Collector (Go and make)
- Node.js 22 and Yarn 1, and about 4 GB of disk, to build the patched page

The demo uses the ports 4318, 5601, 9200 and 21890. It has no access control, so
all of them are only open on 127.0.0.1.

Run these commands in a Bash shell, starting in the directory of this README.

### 1. Build the Collector

The image contains the connector from this branch.

```shell
DEMO=$PWD
make -C "$(git rev-parse --show-toplevel)" docker-otelcontribcol
```

### 2. Build the patched page

This gets OpenSearch Dashboards 3.10.0, applies the patch, and builds the browser
code of the one plugin that the patch changes. The result goes to
`explore-bundle/` in this directory. On a machine with 16 cores, installing the
dependencies took 4 minutes, and the build took 5.

```shell
git clone --depth 1 --branch 3.10.0 https://github.com/opensearch-project/OpenSearch-Dashboards.git ~/src/OpenSearch-Dashboards
cd ~/src/OpenSearch-Dashboards
git apply "$DEMO/discover-traces.patch"
yarn osd bootstrap
node "$DEMO/build-explore-bundle.js" .
cd "$DEMO"
```

You can skip this step and see the demo in Dashboards as released. Then put
`DASHBOARDS=stock` before each `docker compose up`, as
[shown below](#compare-with-dashboards-as-released).

### 3. Start everything

```shell
docker compose up -d
```

This also puts the page built in step 2 into a copy of the official Dashboards
image. If it isn't there yet, the command fails with
`"/explore-bundle": not found`.

### 4. Play the story

In one terminal:

```shell
python3 check_stack.py --story
```

It waits until everything has started and plays the story. After 35, 57, 90 and
140 seconds it checks the documents in OpenSearch, and stops at the first one
that isn't as expected. At the end it prints `all checks passed`.

In a second terminal, in the same directory, right after that:

```shell
python3 setup_dashboards.py
```

It waits for the first spans, tells Dashboards where the spans are, and prints the
address of the traces list. Open it, and click a span ID to open the trace.

To follow the run, turn on auto refresh. It is off at first, on each page that you
open:

- **Page of a trace:** click the clock at the top right, enter 5 seconds and click
  "Start". The page refreshes until you click "Stop", also after the run has ended.
- **Traces list:** the same setting is at the bottom of the menu of the time picker.
  If you click a time in the list, the trace opens in a panel, which refreshes
  together with the list.

The list only covers the last 15 minutes. If it is empty later, choose a longer
time range at the top right.

After the first story, run `setup_dashboards.py` once more. It only knows the
attributes that spans had when it ran. For later ones, such as `error.type`, the
traces list shows no type and offers no filter.

To play the story again, as a new trace and without the checks:

```shell
python3 send_events.py
```

### Compare with Dashboards as released

```shell
DASHBOARDS=stock docker compose up -d dashboards
```

The addresses stay the same. Both variants serve their code under the same
address too, and browsers keep it for a year. Use a new private window after each
switch, or clear the browser's cache. To go back to the patched one:

```shell
docker compose up -d dashboards
```

### Check the storage without the connector

`check_stack.py` without `--story` sends handmade snapshots and final spans, to
check only Data Prepper and OpenSearch. With `--snapshots-only` it leaves an
unfinished trace behind. Both need a Collector that passes spans on unchanged:

```shell
COLLECTOR_CONFIG=collector-passthrough.yaml docker compose up -d collector
python3 check_stack.py
docker compose up -d collector
```

The last command goes back to the connector. Every `docker compose up` without
the variable does so too.

### Stop

`docker compose down` stops the demo and keeps its data. `docker compose down -v`
also deletes the traces, the Dashboards workspace and the Collector's state. After
that, run `setup_dashboards.py` again.

The Collector remembers open spans across a restart. If you interrupt the story,
it still declares the open spans abandoned a minute later.

### If something goes wrong

- **The page looks like the "before" pictures:** the browser still has the old
  code. Use a private window.
- **Python or Go can't find the current directory, or a file next to the script:**
  on a Windows drive under WSL (`/mnt/c`), this happened a few times right after
  `docker compose up`. `cd` into the directory again.

## What a backend had to change

**Storage: configuration only.** OpenSearch replaces a document that has the same
ID, and Data Prepper builds this ID from the trace ID and the span ID. The
settings in [`data-prepper/pipelines.yaml`](data-prepper/pipelines.yaml) and
[`collector.yaml`](collector.yaml) have these effects:

- They keep the spans in order, with one queue consumer in the Collector and one
  worker per Data Prepper pipeline. Otherwise a snapshot could replace the final
  span.
- They remove the duration of unfinished spans. Data Prepper stores an unset end
  time as 1970, which makes the duration negative. With no duration stored,
  unfinished spans are left out of the average latency. A finished span whose start
  is after its end should lose its duration too (not tried).
- They make Data Prepper remember the root span of a trace for an hour
  (`trace_group_cache_ttl`), see [Limits](#limits).
- They write spans at once (`flush_timeout: -1`). With the default, spans can wait
  up to a minute. In our test, the first snapshots took 27 seconds to be stored.
- They keep the attributes under the names that OTLP gives them, below `attributes`
  (`output_format: otel`). The page looks for `error.type` and
  `cicd.span.last_seen` there. According to Data Prepper's documentation, the
  default format renames attributes, for example `http.method` to
  `span.attributes.http@method`.

**User interface: a patch.** [`discover-traces.patch`](discover-traces.patch)
changes about 800 lines of the `explore` plugin and adds about 1500 lines of
tests. It is made for this demo and wasn't proposed to OpenSearch. One function
decides about the state of a span, and all views use it:

| State | Rule |
|---|---|
| In progress | There is a start time, and the end time is 1970-01-01 or earlier |
| Abandoned | There is an end time, and `error.type` is `abandoned` |
| Finished | Everything else |

It changes the bars of the timeline and their tooltips, the span details, the span
list, the trace map, the duration in the traces list, and the filter for a minimum
duration, which leaves unfinished spans out. "Last seen" comes from the
attribute `cicd.span.last_seen`. Without this attribute, the bar of an unfinished
span is fully striped and only reads "In progress", and the bar of an abandoned one
has no stripes.

The patch also contains changes beyond partial spans:

- The page of a trace has auto refresh. In Dashboards as released, only the traces
  list has it. The control is the refresh part of the list's time picker, and the
  interval is kept in the address in the same way. A refresh loads the spans and the
  related logs, and keeps the selected span, the filters, the zoom of the timeline and
  collapsed rows. If it fails, the page keeps the trace and shows a note.
- The page of a single document has a Timeline tab too. In Dashboards as released,
  it only shows the error `selectedSpanId is not defined`, for finished traces as
  well. With the patch, it shows the timeline.
- The time scale above the bars of an unfinished trace shows fewer numbers if
  there is little space, so that they don't overlap.

## Limits

We saw most of these in the demo. Those marked with (\*) we didn't try: they come
from source code, documentation or reasoning.

Limits of the setup:

- **A run must be the root of its trace.** Data Prepper wants to know the root span
  of every trace. It holds back the other spans of a trace whose root it doesn't
  know, for about 3 minutes, and may then write them out of order (\*).
- **A run must be shorter than `trace_group_cache_ttl`**, here one hour, for the
  same reason. With the default of 15 seconds, a snapshot that was sent after
  20 seconds was not stored within 10 seconds.
- **A run must not span an index rollover** (\*). OpenSearch starts a new index
  after 24 hours or 50 GB. A final span in the new index doesn't replace its
  snapshot in the old one.
- **No data streams** (\*). They don't allow a document to be replaced.
- **An outage of Data Prepper can leave a finished span "In progress" forever**
  (\*), if it lasts more than 5 minutes or the Collector stops during it. The
  Collector then loses the final span. The connector's README explains
  [why this happens and what helps](../../README.md#lost-final-spans).
- **One queue consumer** limits how much the Collector can send (\*). The demo isn't
  made for high volume, or for several Collectors.
- **Classic service map only** (\*). The newer APM service map in Data Prepper counts
  every snapshot as a request. The classic map had no connections to show: after a
  run, its index held one entry for the service and nothing else. The reason is
  probably that the story has a single service. We didn't open the map's page.
- **Clocks** (\*): "last seen" is the Collector's time, the start is the CI/CD
  system's, and "now" is the browser's. Here they all run on one machine.

Limits of the patched page:

- Between two refreshes, the page stands still: the bars of unfinished spans don't
  grow, and "last seen 5s ago" doesn't count up.
- If you moved the trace map, a refresh can center it again when its numbers changed.
- The "Raw span" tab shows the end time as stored, in 1970. So should the traces
  list, if you add the column `endTime` (\*).
- Sorting the span list by duration, ascending, puts unfinished spans first. Sorting
  by end time should do the same (\*).
- The trace map adds up the durations of ended spans only.
- The average latency chart draws 0 where no span has ended yet.
- If you zoom into the timeline, a finished bar that starts before the visible part
  seems to end too late. Dashboards does this without the patch too.

Other backends handle repeated spans differently, see
[Backends and pipelines](../../README.md#backends-and-pipelines).
