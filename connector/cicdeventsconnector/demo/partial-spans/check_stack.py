#!/usr/bin/env python3
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""Checks how Data Prepper and OpenSearch store partial spans.

Sends handmade spans to the Collector (collector-passthrough.yaml): snapshots
without an end time first, then the finished spans under the same IDs. Exits
with an error on the first check that fails.

With --snapshots-only it sends one round of snapshots and stops, which leaves
an unfinished trace to look at in Dashboards.
"""

import argparse
import json
import secrets
import sys
import time
import urllib.error
import urllib.request

COLLECTOR = "http://127.0.0.1:4318"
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


def attribute(key, value):
    if isinstance(value, int):
        return {"key": key, "value": {"intValue": str(value)}}
    return {"key": key, "value": {"stringValue": value}}


def send(*spans):
    resource = {"attributes": [attribute("service.name", "partial-spans-check")]}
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
            "attributes": [
                attribute(LAST_SEEN, last_seen),
                attribute(ERROR_TYPE, "timeout"),
            ],
        }

    def final(self):
        return {
            **self.fixed,
            "endTimeUnixNano": str(time.time_ns()),
            "attributes": [attribute(ERROR_TYPE, "abandoned")],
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
    return int(doc["attributes"].get(LAST_SEEN, 0))


def check_snapshot(name, doc):
    check(doc["endTime"].startswith("1970-01-01T00:00:00"), f"{name}: endTime is in 1970", doc)
    check("durationInNanos" not in doc, f"{name}: no durationInNanos", doc)
    check("traceGroupFields" not in doc, f"{name}: no traceGroupFields", doc)
    for key in (LAST_SEEN, ERROR_TYPE):
        check(key in doc["attributes"], f"{name}: attributes holds {key}", doc)
        print(f"    {key} = {json.dumps(doc['attributes'][key])}")


def check_final(name, doc):
    check(not doc["endTime"].startswith("1970"), f"{name}: endTime is set", doc)
    check(doc.get("durationInNanos", 0) > 0, f"{name}: durationInNanos is positive", doc)
    check(LAST_SEEN not in doc["attributes"], f"{name}: no {LAST_SEEN}", doc)


def print_hits(title, hits):
    print(f"--- {title}\n{json.dumps(hits, indent=2)}\n---")


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--snapshots-only", action="store_true", help="leave the trace unfinished")
    args = parser.parse_args()

    trace_id = secrets.token_hex(16)
    print(f"trace {trace_id}")
    root = Span(trace_id, "deploy-prod", kind=2)
    child = Span(trace_id, "test", kind=1, parent=root)

    seen = time.time_ns()
    send(root.snapshot(seen), child.snapshot(seen))
    hits, docs = wait_for(trace_id, lambda d: root.id in d and child.id in d,
                          STORE_TIMEOUT_S, "the snapshots are stored")
    print_hits("snapshots", hits)
    check_snapshot("root", docs[root.id])
    check_snapshot("child", docs[child.id])
    if args.snapshots_only:
        return

    print(f"waiting {ROOT_CACHE_WAIT_S} s")
    time.sleep(ROOT_CACHE_WAIT_S)
    seen = time.time_ns()
    send(child.snapshot(seen))
    _, docs = wait_for(trace_id, lambda d: last_seen_of(d[child.id]) == seen,
                       SECOND_SNAPSHOT_TIMEOUT_S, "the child's second snapshot replaced the first")
    check_snapshot("child", docs[child.id])

    # As in a real run, the child ends before its root.
    send(child.final())
    send(root.final())
    hits, docs = wait_for(trace_id, lambda d: all(LAST_SEEN not in s["attributes"] for s in d.values()),
                          STORE_TIMEOUT_S, "the final spans replaced the snapshots")
    print_hits("final spans", hits)
    check_final("root", docs[root.id])
    check_final("child", docs[child.id])
    print("all checks passed")


if __name__ == "__main__":
    main()
