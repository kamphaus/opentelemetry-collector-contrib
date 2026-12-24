#!/usr/bin/env python3
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""Checks how Data Prepper and OpenSearch store partial spans.

Sends handmade spans to the Collector (collector-passthrough.yaml): snapshots
without an end time first, then the finished spans under the same IDs. Exits
with an error on the first check that fails.

With --snapshots-only it sends one round of snapshots and stops, which leaves
an unfinished trace to look at in Dashboards.

With --story it checks the whole demo instead: it plays the run of
send_events.py through the connector (collector.yaml), and looks at the stored
documents at four moments.
"""

import argparse
import json
import secrets
import sys
import time
import urllib.error
import urllib.request

sys.dont_write_bytecode = True  # Keeps __pycache__ out of the repository.
import send_events

COLLECTOR = send_events.ENDPOINT
DATA_PREPPER = "http://127.0.0.1:21890"
OPENSEARCH = "http://127.0.0.1:9200"
INDEX = "otel-v1-apm-span"

LAST_SEEN = "cicd.span.last_seen"
ERROR_TYPE = "error.type"

# Longer than the 15 s for which Data Prepper remembers a trace's root span by
# default.
ROOT_CACHE_WAIT_S = 20
# A held back span takes about 3 minutes to be stored.
SECOND_SNAPSHOT_TIMEOUT_S = 10
STORE_TIMEOUT_S = 60

# The story: when to look, and the spans that have ended by then.
MOMENTS = [
    (35, set()),
    (57, {"build", "lint"}),
    (90, {"build", "lint", "scan"}),
    (140, {"build", "lint", "scan", "test", "deploy-prod"}),
]
# The error.type and the status message of the spans that end with an error. All
# others, the run included, end with the status OK.
ERRORS = {
    "lint": ("lint_failed", "3 problems found"),
    "scan": ("abandoned", "no ended event within 1m0s"),
}
DURATIONS_S = {"build": 40, "scan": 70, "test": 90, "lint": 20, "deploy-prod": 130}
# How far a duration may be off: the connector looks for abandoned spans once
# per second.
DURATION_TOLERANCE_S = 3
# The heartbeat interval, and time to store the snapshot.
FRESH_S = 15


def request(url, body=None):
    data = None if body is None else json.dumps(body).encode()
    req = urllib.request.Request(url, data, {"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as response:
        return json.load(response)


def fail(message):
    sys.exit(f"FAILED: {message}")


def check(ok, message, doc=None):
    if not ok:
        fail(message + ("" if doc is None else "\n" + json.dumps(doc, indent=2)))
    print(f"ok: {message}")


def wait_for_stack(signal, config):
    """Waits until the Collector and Data Prepper listen, which takes a while
    after "docker compose up -d". Fails if the Collector doesn't accept the
    signal, because it runs with another configuration than config."""
    start = time.monotonic()
    empty = {"traces": {"resourceSpans": []}, "logs": {"resourceLogs": []}}[signal]
    waiting = {"Collector": (f"{COLLECTOR}/v1/{signal}", empty), "Data Prepper": (DATA_PREPPER, None)}
    while True:
        for name, (url, body) in list(waiting.items()):
            try:
                request(url, body)
            except urllib.error.HTTPError as e:
                if name == "Collector" and e.code == 404:
                    fail(f"the Collector accepts no {signal}, so it isn't running with {config}. Run:\n"
                         f"  COLLECTOR_CONFIG={config} docker compose up -d collector")
                if name == "Collector":
                    raise
                # Data Prepper has nothing at this path, but it listens.
            except OSError as e:
                if time.monotonic() - start > STORE_TIMEOUT_S:
                    fail(f"{name} doesn't answer at {url} within {STORE_TIMEOUT_S} s: {e}")
                continue
            del waiting[name]
        if not waiting:
            return
        time.sleep(1)


def send(*spans):
    resource = {"attributes": send_events.attributes({"service.name": "partial-spans-check"})}
    request(f"{COLLECTOR}/v1/traces", {
        "resourceSpans": [{"resource": resource, "scopeSpans": [{"spans": list(spans)}]}]
    })


class Span:
    def __init__(self, trace_id, name, kind, parent=None):
        self.fixed = {
            "traceId": trace_id,
            "spanId": secrets.token_hex(8),
            "name": name,
            "kind": kind,
            "startTimeUnixNano": str(time.time_ns()),
        }
        if parent is not None:
            self.fixed["parentSpanId"] = parent.id

    @property
    def id(self):
        return self.fixed["spanId"]

    def snapshot(self, last_seen):
        """The unfinished span: no end time, status unset."""
        return {
            **self.fixed,
            "attributes": send_events.attributes({LAST_SEEN: last_seen, ERROR_TYPE: "timeout"}),
        }

    def final(self):
        return {
            **self.fixed,
            "endTimeUnixNano": str(time.time_ns()),
            "attributes": send_events.attributes({ERROR_TYPE: "abandoned"}),
            "status": {"code": 2, "message": "no ended event within 1m0s"},
        }


def stored(trace_id):
    """Returns the documents of the trace, as a list of search hits."""
    try:
        request(f"{OPENSEARCH}/{INDEX}/_refresh", {})
        result = request(f"{OPENSEARCH}/{INDEX}/_search", {
            "size": 100,
            "version": True,
            "query": {"term": {"traceId": trace_id}},
        })
    except urllib.error.HTTPError as e:
        if e.code == 404:  # Data Prepper hasn't created the index yet.
            return []
        raise
    return result["hits"]["hits"]


def wait_for(trace_id, condition, timeout, message):
    """Polls until condition holds for the trace's documents, by span ID."""
    start = time.monotonic()
    while True:
        hits = stored(trace_id)
        docs = {hit["_source"]["spanId"]: hit["_source"] for hit in hits}
        if condition(docs):
            print(f"ok: {message} (after {time.monotonic() - start:.1f} s)")
            check(len(hits) == 2, "the trace has 2 documents", hits)
            return hits, docs
        if time.monotonic() - start > timeout:
            fail(f"{message}: not within {timeout} s\n" + json.dumps(hits, indent=2))
        time.sleep(0.5)


def last_seen_of(doc):
    return doc["attributes"].get(LAST_SEEN)


def is_unfinished(doc):
    return doc["endTime"].startswith("1970-01-01T00:00:00")


def check_snapshot(name, doc, attributes=(LAST_SEEN,)):
    check(is_unfinished(doc), f"{name}: endTime is in 1970", doc)
    check("durationInNanos" not in doc, f"{name}: no durationInNanos", doc)
    check("traceGroupFields" not in doc, f"{name}: no traceGroupFields", doc)
    for key in attributes:
        check(key in doc["attributes"], f"{name}: attributes holds {key}", doc)
        print(f"    {key} = {json.dumps(doc['attributes'][key])}")
    check(type(last_seen_of(doc)) is int, f"{name}: {LAST_SEEN} is an integer", doc)


def check_final(name, doc, last_seen=None):
    """last_seen is what the span must have kept from its last snapshot."""
    check(not is_unfinished(doc), f"{name}: endTime is set", doc)
    check(doc.get("durationInNanos", 0) > 0, f"{name}: durationInNanos is positive", doc)
    if last_seen is None:
        check(LAST_SEEN not in doc["attributes"], f"{name}: no {LAST_SEEN}", doc)
    else:
        check(last_seen_of(doc) == last_seen, f"{name}: {LAST_SEEN} is the one of the last snapshot", doc)


def print_hits(title, hits):
    print(f"--- {title}\n{json.dumps(hits, indent=2)}\n---")


def check_handmade_spans(snapshots_only):
    trace_id = secrets.token_hex(16)
    print(f"trace {trace_id}")
    root = Span(trace_id, "deploy-prod", kind=2)
    child = Span(trace_id, "test", kind=1, parent=root)
    snapshot_attributes = (LAST_SEEN, ERROR_TYPE)

    def both(docs, condition):
        return all(span.id in docs and condition(docs[span.id]) for span in (root, child))

    seen = time.time_ns()
    send(root.snapshot(seen), child.snapshot(seen))
    hits, docs = wait_for(trace_id, lambda d: both(d, is_unfinished),
                          STORE_TIMEOUT_S, "the snapshots are stored")
    print_hits("snapshots", hits)
    check_snapshot("root", docs[root.id], snapshot_attributes)
    check_snapshot("child", docs[child.id], snapshot_attributes)
    if snapshots_only:
        return

    print(f"waiting {ROOT_CACHE_WAIT_S} s")
    time.sleep(ROOT_CACHE_WAIT_S)
    seen = time.time_ns()
    send(child.snapshot(seen))
    _, docs = wait_for(trace_id, lambda d: child.id in d and last_seen_of(d[child.id]) == seen,
                       SECOND_SNAPSHOT_TIMEOUT_S, "the child's second snapshot replaced the first")
    check_snapshot("child", docs[child.id], snapshot_attributes)

    # As in a real run, the child ends before its root.
    send(child.final())
    send(root.final())
    hits, docs = wait_for(trace_id, lambda d: both(d, lambda doc: last_seen_of(doc) is None),
                          STORE_TIMEOUT_S, "the final spans replaced the snapshots")
    print_hits("final spans", hits)
    check_final("root", docs[root.id])
    check_final("child", docs[child.id])


def check_story():
    story = send_events.Story(COLLECTOR)
    names = {span.id: name for name, span in story.spans.items()}
    print(f"trace {story.trace_id}")

    previous = {}  # The last_seen of each span when it was last unfinished.
    for at, finished in MOMENTS:
        story.play(until=at)
        print(f"--- {at} s")
        now = time.time_ns()
        hits = stored(story.trace_id)
        span_ids = sorted(hit["_source"]["spanId"] for hit in hits)
        check(span_ids == sorted(names), f"the trace has {len(names)} documents, one per span ID", hits)
        docs = {names[hit["_source"]["spanId"]]: hit["_source"] for hit in hits}

        unfinished = {name for name, doc in docs.items() if is_unfinished(doc)}
        check(unfinished == set(names.values()) - finished,
              f"spans without a real end: {', '.join(sorted(unfinished)) or 'none'}", docs)
        for name, doc in docs.items():
            if name in unfinished:
                check_snapshot(name, doc)
            else:
                check_final(name, doc, previous[name] if name == send_events.SILENT else None)
                check_story_end(name, doc)

        last_seen = {name: last_seen_of(docs[name]) for name in unfinished}
        for name in sorted(unfinished):
            if name == send_events.SILENT:
                if name in previous:
                    check(last_seen[name] == previous[name], f"{name}: {LAST_SEEN} stopped", docs[name])
                continue
            check(now - last_seen[name] < FRESH_S * 1e9, f"{name}: {LAST_SEEN} is recent", docs[name])
            if name in previous:
                check(last_seen[name] > previous[name], f"{name}: {LAST_SEEN} moved on", docs[name])
        previous.update(last_seen)

        errors = {name: doc["attributes"][ERROR_TYPE] for name, doc in docs.items() if ERROR_TYPE in doc["attributes"]}
        expected = {name: error_type for name, (error_type, _) in ERRORS.items() if name in finished}
        check(errors == expected, f"{ERROR_TYPE}: {errors or 'on no span'}", docs)
        suite = "unit" if at < 60 else "integration"
        check(docs["test"]["attributes"].get("test.suite.name") == suite, f"test: test.suite.name is {suite}", docs["test"])
    print_hits("the finished run", hits)


def check_story_end(name, doc):
    seconds = doc["durationInNanos"] / 1e9
    check(abs(seconds - DURATIONS_S[name]) < DURATION_TOLERANCE_S, f"{name}: took {seconds:.1f} s", doc)
    status = 2 if name in ERRORS else 1
    check(doc["status"]["code"] == status, f"{name}: status code is {status}", doc)
    if name in ERRORS:
        message = ERRORS[name][1]
        check(doc["status"].get("message") == message, f"{name}: status message is {message!r}", doc)


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--snapshots-only", action="store_true", help="leave the trace unfinished")
    mode.add_argument("--story", action="store_true", help="check the demo story, with collector.yaml")
    args = parser.parse_args()

    if args.story:
        wait_for_stack("logs", "collector.yaml")
        check_story()
    else:
        wait_for_stack("traces", "collector-passthrough.yaml")
        check_handmade_spans(args.snapshots_only)
        if args.snapshots_only:
            return
    print("all checks passed")


if __name__ == "__main__":
    main()
