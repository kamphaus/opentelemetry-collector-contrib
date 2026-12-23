#!/usr/bin/env python3
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""Prepares OpenSearch Dashboards for the demo, and prints the address of the
traces list.

Creates an Observability workspace, and in it the dataset that tells Discover
Traces which index holds the spans and which fields it has. Waits for the first
spans, because their attributes are among those fields. Can be run again, which
updates the dataset.
"""

import json
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

DASHBOARDS = "http://127.0.0.1:5601"
WORKSPACE = "CI/CD"
DATASET_ID = "otel-traces"
INDEX_PATTERN = "otel-v1-apm-span*"
# On every span of the story, from its first event on.
SPAN_FIELD = "attributes.cicd.span.last_seen"
TIMEOUT_S = 180


def call(method, path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        DASHBOARDS + path, data, {"osd-xsrf": "true", "Content-Type": "application/json"}, method=method)
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def wait_for(message, attempt):
    """Repeats attempt until it returns something. Until then, the server may be
    unreachable or answer with an error, as it does while it starts."""
    deadline = time.monotonic() + TIMEOUT_S
    error = None
    announced = False
    while time.monotonic() < deadline:
        try:
            result = attempt()
            if result:
                return result
            error = None
        except OSError as e:  # Includes HTTP errors.
            error = e
        if not announced:
            print(f"waiting for {message}", flush=True)
            announced = True
        time.sleep(1)
    sys.exit(f"gave up waiting for {message} after {TIMEOUT_S} s" + (f": {error}" if error else ""))


def workspace_id():
    found = call("POST", "/api/workspaces/_list", {"perPage": 1000})["result"]["workspaces"]
    for workspace in found:
        if workspace["name"] == WORKSPACE:
            return workspace["id"]
    created = call("POST", "/api/workspaces", {
        "attributes": {"name": WORKSPACE, "features": ["use-case-observability"]}})
    if not created["success"]:
        sys.exit(f"Dashboards didn't create the workspace: {created}")
    return created["result"]["id"]


def span_fields(workspace):
    query = urllib.parse.urlencode(
        [("pattern", INDEX_PATTERN)]
        + [("meta_fields", field) for field in ("_source", "_id", "_type", "_index", "_score")])
    try:
        fields = call("GET", f"/w/{workspace}/api/index_patterns/_fields_for_wildcard?{query}")["fields"]
    except urllib.error.HTTPError as e:
        if e.code == 404:  # Data Prepper hasn't created the index yet.
            return None
        raise
    return fields if SPAN_FIELD in {field["name"] for field in fields} else None


def main():
    workspace = wait_for("Dashboards to start", workspace_id)
    fields = wait_for("the first spans; start the story now if it isn't running: python3 send_events.py",
                      lambda: span_fields(workspace))
    call("POST", f"/w/{workspace}/api/saved_objects/index-pattern/{DATASET_ID}?overwrite=true", {"attributes": {
        "title": INDEX_PATTERN,
        "displayName": "Traces",
        "timeFieldName": "startTime",
        "signalType": "traces",
        "fields": json.dumps(fields),
    }})
    print(f"traces list: {DASHBOARDS}/w/{workspace}/app/explore/traces")


if __name__ == "__main__":
    main()
