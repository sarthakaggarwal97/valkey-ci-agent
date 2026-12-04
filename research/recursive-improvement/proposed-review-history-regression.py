#!/usr/bin/env python3
"""Prospective regression: current review history truncation can reset retries.

Run under Python >=3.11 from any directory. Uses the inspected repository
checkout and in-memory fake workflow responses. No network or GitHub writes.
An alternate checkout can be supplied with --source-root.

Expected on the current baseline: an assertion failure (exit 1). This script is
not part of the 489 passing existing tests and is not a production fix.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace

PINNED_SHA = "05a46f48a2a4c5e74fee1ba82b3f942e040332d5"
REVIEW_POLL_SHA256 = "ab2bfdcb71c8492b12795e0e8246a2e3b4169e2c6ea19bc43d4dcce86e93f625"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--source-root",
        type=Path,
        default=Path(__file__).resolve().parents[2],
        help="Repository checkout containing the inspected controller source (default: this checkout).",
    )
    source_root = parser.parse_args().source_root.resolve()
    source = source_root / "scripts/agent_fix/review_poll.py"
    if not source.is_file() or hashlib.sha256(source.read_bytes()).hexdigest() != REVIEW_POLL_SHA256:
        parser.error(
            f"Expected the inspected review_poll.py from {PINNED_SHA}; "
            "use --source-root to select a checkout with that source."
        )
    sys.path.insert(0, str(source_root))
    from scripts.agent_fix import review_poll
    from scripts.agent_fix.models import ReviewThread

    revision = subprocess.run(
        ["git", "-C", str(source_root), "rev-parse", "HEAD"],
        capture_output=True,
        text=True,
        check=False,
    )
    target_repo = "valkey-io/valkey"
    agent_repo = "valkey-io/valkey-ci-agent"
    pr_number = 5440
    asked = "2026-12-03T00:00:00+00:00"
    title = review_poll.run_title(target_repo, pr_number)
    newer = datetime(2026, 12, 3, 2, 0, tzinfo=timezone.utc)
    earlier = datetime(2026, 12, 3, 1, 0, tzinfo=timezone.utc)

    # GitHub workflow results are newest first. Every row is after the request
    # and inside _recent_runs' date window, so its date filter cannot remove
    # unrelated newer traffic. Distinct IDs avoid accidental fixture duplicates.
    runs = [
        SimpleNamespace(
            id=1000 + index,
            display_title=review_poll.run_title(target_repo, 6000 + index),
            status="completed", conclusion="success", created_at=newer,
        )
        for index in range(101)
    ]
    runs.extend(
        SimpleNamespace(
            id=2000 + index, display_title=title,
            status="completed", conclusion="failure", created_at=earlier,
        )
        for index in range(3)
    )
    read_calls: list[dict[str, str]] = []

    def get_runs(**query):
        read_calls.append(query)
        assert query == {"created": ">=2026-12-02"}
        return iter(runs)

    workflow = SimpleNamespace(get_runs=get_runs)
    repo = SimpleNamespace(get_workflow=lambda name: workflow if name == review_poll.REVIEW_WORKFLOW else None)
    client = SimpleNamespace(get_repo=lambda name: repo if name == agent_repo else None)
    recent = review_poll._recent_runs(client, agent_repo, since=asked)
    visible = [run for run in recent if run.display_title == title]
    complete = [run for run in runs if run.display_title == title]
    thread = ReviewThread(
        node_id="prospective-T1", comment_id=1, path="tests/example.tcl", line=1,
        diff_hunk="", comments=(), asked_at=asked,
    )
    observed = review_poll.why_not_started((thread,), visible)
    expected = review_poll.why_not_started((thread,), complete)
    print(json.dumps({
        "kind": "prospective_regression_baseline_expected_failure",
        "baseline_reference_sha": PINNED_SHA,
        "actual_checkout_sha": revision.stdout.strip() if revision.returncode == 0 else None,
        "source_sha256": hashlib.sha256(source.read_bytes()).hexdigest(),
        "network_calls": 0,
        "input_run_count": len(runs),
        "unrelated_newer_runs": 101,
        "relevant_failed_runs": len(complete),
        "history_returned": len(recent),
        "relevant_failed_runs_visible": len(visible),
        "query": read_calls,
        "observed_refusal_reason": observed,
        "observed_dispatch_allowed": observed == "",
        "expected_refusal_reason": expected,
        "expected_dispatch_allowed": expected == "",
    }, indent=2), flush=True)
    assert expected, "fixture error: complete history must exhaust the retry budget"
    assert observed == expected, (
        "Prospective regression reproduced: truncated global history omits this PR's "
        "three failures, so current code permits another retry. Expected a refusal."
    )


if __name__ == "__main__":
    main()
