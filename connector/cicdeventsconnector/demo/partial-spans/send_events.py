#!/usr/bin/env python3
# Copyright The OpenTelemetry Authors
# SPDX-License-Identifier: Apache-2.0

"""Plays one CI/CD run as lifecycle events, in real time (about 2 minutes).

The events are the ones proposed in
https://github.com/open-telemetry/semantic-conventions/pull/4382, sent as
OTLP/JSON logs. Each run is a new trace.

  deploy-prod  0 s to 130 s, the pipeline run
    build      0 s to 40 s
    scan       starts at 10 s, sends a heartbeat at 20 s and is never heard of again
    test       20 s to 110 s, changes an attribute at 60 s
    lint       30 s to 50 s, fails, which doesn't fail the run
"""

import argparse
import collections
import json
import secrets
import sys
import time
import urllib.error
import urllib.request

ENDPOINT = "http://127.0.0.1:4318"

HEARTBEAT_S = 10
# The abandoned_timeout in collector.yaml.
ABANDONED_S = 60

PIPELINE_RUN = "cicd.server.pipeline.run"
TASK_RUN = "cicd.pipeline.task"

# error is the status description of a span that ends with an error.
Step = collections.namedtuple("Step", "at span phase attributes note error", defaults=[None])

# Every step is at a multiple of HEARTBEAT_S.
STEPS = [
    Step(0, "deploy-prod", "started", {}, ""),
    Step(0, "build", "started", {}, ""),
    Step(10, "scan", "started", {}, ""),
    Step(20, "test", "started", {"test.suite.name": "unit"}, "test.suite.name=unit"),
    Step(30, "lint", "started", {}, ""),
    Step(40, "build", "ended", {"cicd.pipeline.task.run.result": "success"}, "OK"),
    Step(50, "lint", "ended", {"cicd.pipeline.task.run.result": "failure", "error.type": "lint_failed"},
         "ERROR, but the run goes on", error="3 problems found"),
    Step(60, "test", "progress", {"test.suite.name": "integration"}, "test.suite.name=integration"),
    Step(110, "test", "ended", {"cicd.pipeline.task.run.result": "success"}, "OK"),
    Step(130, "deploy-prod", "ended", {"cicd.pipeline.result": "success"}, "OK"),
]
# The span that goes silent, and when it sends its last heartbeat.
SILENT = "scan"
SILENT_SINCE_S = 20
DURATION_S = STEPS[-1].at


def attributes(values):
    """Converts a dict to OTLP/JSON, in which an int is written as a string."""
    return [
        {"key": key, "value": {"intValue": str(value)} if isinstance(value, int) else {"stringValue": value}}
        for key, value in values.items()
    ]


class Span:
    """A span that is reported by its lifecycle events only."""

    def __init__(self, trace_id, name, span_type, parent=None, attributes=None):
        self.trace_id = trace_id
        self.id = secrets.token_hex(8)
        self.name = name
        self.type = span_type
        self.start = None
        self.attributes = dict(attributes or {})
        # What started and ended carry besides the span's own attributes.
        self.fixed = {"cicd.span.name": name, "otel.span.parent.origin": "none"}
        if parent is not None:
            self.fixed.update({"cicd.span.parent.id": parent.id, "otel.span.parent.origin": "local"})

    def event(self, phase, changes=None, error=None):
        """Returns the log record of an event that happens now. A progress
        event without changes is a heartbeat. An ended event with an error, the
        status description, gives the span an error status."""
        now = time.time_ns()
        changes = changes or {}
        self.attributes.update(changes)
        carried = changes
        if phase == "started":
            self.start = now
            carried = {**self.fixed, **self.attributes}
        elif phase == "ended":
            carried = {
                **self.fixed,
                **self.attributes,
                "cicd.span.start_time": self.start,
                "otel.status_code": "OK",
            }
            if error is not None:
                carried.update({"otel.status_code": "ERROR", "otel.status_description": error})
        return {
            "timeUnixNano": str(now),
            "observedTimeUnixNano": str(now),
            "severityNumber": 5,  # DEBUG
            "eventName": f"{self.type}.{phase}",
            "traceId": self.trace_id,
            "spanId": self.id,
            "flags": 1,
            "attributes": attributes(carried),
        }


class Story:
    """One run. play() can be called several times to stop in between."""

    def __init__(self, endpoint):
        self.endpoint = endpoint
        self.trace_id = secrets.token_hex(16)
        self.run_id = str(int(time.time()))
        run = Span(self.trace_id, "deploy-prod", PIPELINE_RUN)
        self.spans = {run.name: run}
        for name in ("build", "scan", "test", "lint"):
            self.spans[name] = Span(self.trace_id, name, TASK_RUN, parent=run, attributes={
                "cicd.pipeline.task.name": name,
                "cicd.pipeline.task.run.id": f"{self.run_id}-{name}",
                "cicd.pipeline.task.run.url.full": f"https://ci.example.com/deploy-prod/{self.run_id}/{name}",
            })
        self.sending = []  # The names of the spans that send heartbeats.
        self.began = None
        self.next_tick = 0

    def play(self, until=DURATION_S):
        """Sends what is due up to this many seconds into the run, and returns
        at that moment."""
        if self.began is None:
            self.began = time.monotonic()
        while self.next_tick <= min(until, DURATION_S):
            self._wait_until(self.next_tick)
            self._tick(self.next_tick)
            self.next_tick += HEARTBEAT_S
        self._wait_until(until)

    def _wait_until(self, second):
        time.sleep(max(0, self.began + second - time.monotonic()))

    def _tick(self, second):
        steps = [step for step in STEPS if step.at == second]
        events = []
        lines = []
        for step in steps:
            events.append(self.spans[step.span].event(step.phase, step.attributes, step.error))
            lines.append(f"{step.span:<12} {step.phase:<9} {step.note}".rstrip())
            if step.phase == "started":
                self.sending.append(step.span)
            elif step.phase == "ended":
                self.sending.remove(step.span)
        # A span that already sent an event needs no heartbeat.
        quiet = [name for name in self.sending if name not in {step.span for step in steps}]
        events += [self.spans[name].event("progress") for name in quiet]
        if quiet:
            lines.append(f"heartbeat    {', '.join(quiet)}")
        if second == SILENT_SINCE_S:
            self.sending.remove(SILENT)
            lines.append(f"({SILENT} goes silent from here on)")
        if second == SILENT_SINCE_S + ABANDONED_S:
            lines.append(f"({SILENT} was silent for {ABANDONED_S} s: the connector now declares it abandoned)")

        self._send(events)
        moment = f"{second} s"
        for line in lines:
            print(f"{moment:>5}  {line}", flush=True)
            moment = ""

    def _send(self, events):
        body = {"resourceLogs": [{
            "resource": {"attributes": attributes({
                "service.name": "ci-controller",
                "cicd.pipeline.name": "deploy-prod",
                "cicd.pipeline.run.id": self.run_id,
            })},
            "scopeLogs": [{"scope": {"name": "partial-spans-demo"}, "logRecords": events}],
        }]}
        request = urllib.request.Request(
            f"{self.endpoint}/v1/logs", json.dumps(body).encode(), {"Content-Type": "application/json"})
        try:
            with urllib.request.urlopen(request, timeout=10):
                pass
        except urllib.error.HTTPError as e:
            hint = " It takes no logs: is it running with collector.yaml?" if e.code == 404 else ""
            sys.exit(f"The Collector at {self.endpoint} refused the events: {e}.{hint}")
        except OSError as e:
            sys.exit(f"Can't reach the Collector at {self.endpoint}: {e}. Is the stack running?")


def main():
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--endpoint", default=ENDPOINT, help="OTLP/HTTP endpoint (default: %(default)s)")
    args = parser.parse_args()

    story = Story(args.endpoint.rstrip("/"))
    print(f"trace {story.trace_id}", flush=True)
    try:
        story.play()
    except KeyboardInterrupt:
        sys.exit(f"\nstopped: the connector declares the open spans abandoned in about {ABANDONED_S} s")
    print("done: the last span is final in about 3 s")


if __name__ == "__main__":
    main()
