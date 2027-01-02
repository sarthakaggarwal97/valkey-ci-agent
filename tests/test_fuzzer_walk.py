"""Tests for the fuzzer walk: its plan, its state, its filing rules, and the template that turns checks on."""
from __future__ import annotations

import dataclasses
import json
import os
import subprocess
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest
import yaml

import scripts.fuzzer.walk as walk
from scripts.ai.runtime import AgentRunResult
from scripts.fuzzer.propose import Change, ExperimentProposal, Proposal, ProposalRun, _render_scenario, check_scenario
from scripts.fuzzer.walk import (
    CHECKS,
    MAX_ATTEMPTS,
    cli_steps,
    dump_state,
    files,
    findings,
    initial_state,
    log_cause,
    merge_folder,
    no_code_change,
    plan,
    progress,
    record,
    render_issue,
    update,
    verdict,
    with_checks,
)

JSON = "valkey-io/valkey-json"
BLOOM = "valkey-io/valkey-bloom"
NOW = "2026-11-04T12:00:00+00:00"


def _git(repo: Path, *args: str) -> str:
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True, text=True).stdout.strip()


def _repo(tmp_path: Path, name: str, commits: list[tuple[str, str]]) -> Path:
    """A repository whose first-parent history is ``commits`` (subject, path it changes), oldest first."""
    repo = tmp_path / name
    repo.mkdir()
    _git(repo, "init", "-q", "-b", "main")
    _git(repo, "config", "user.email", "t@example.com")
    _git(repo, "config", "user.name", "t")
    for index, (subject, path) in enumerate(commits):
        _commit(repo, subject, path, index)
    return repo


def _commit(repo: Path, subject: str, path: str, index: int) -> None:
    file = repo / path
    file.parent.mkdir(parents=True, exist_ok=True)
    file.write_text(f"{index}\n")
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", subject)


def _shas(repo: Path) -> list[str]:
    """Newest first."""
    return _git(repo, "log", "--first-parent", "--format=%H").splitlines()


@pytest.fixture
def json_repo(tmp_path) -> Path:
    return _repo(tmp_path, "valkey-json", [("Initial commit", "README"), ("Add JSON.GET (#1)", "src/a.c"),
                                           ("Fix JSON.SET (#2)", "src/b.c"), ("Document it (#3)", "docs/x.md"),
                                           ("Fix JSON.DEL (#4)", "src/c.c"), ("Fix JSON.ARR (#5)", "src/d.c")])


def _jobs(planned: dict) -> list[int | None]:
    return [m["pr"] for m in planned["merges"]]


UNSTABLE = "c" * 40


def test_the_first_run_starts_at_the_head_and_walks_back_to_the_first_commit(json_repo):
    planned = plan(json_repo, JSON, initial_state(JSON), 2, UNSTABLE, now=NOW)
    shas = _shas(json_repo)
    assert _jobs(planned) == [5, 4] and planned["repo"] == JSON
    assert planned["merges"][0] == {"repo": JSON, "sha": shas[0], "parent": shas[1], "pr": 5, "pr_repo": JSON,
                                    "subject": "Fix JSON.ARR (#5)", "date": planned["merges"][0]["date"],
                                    "name": "valkey-json", "deps": ""}
    pointer = planned["pointer"]
    assert (pointer["head"], pointer["cursor"], pointer["end"]) == (shas[0], shas[2], shas[-1])
    assert (pointer["remaining"], pointer["cursor_pr"]) == (3, 3)
    # A module's merges load into Valkey unstable: the run builds both heads.
    assert planned["heads"] == {walk.VALKEY_REPO: UNSTABLE, JSON: shas[0]}

    # The docs-only merge is done without a job; the backlog stops before the first commit.
    state = update(initial_state(JSON), planned, [], now=NOW)
    state["done"].update({m["sha"]: {"repo": JSON} for m in planned["merges"]})
    state["failed"].clear()
    rest = plan(json_repo, JSON, state, 10, UNSTABLE, now=NOW)
    assert _jobs(rest) == [2, 1]
    assert [m["pr"] for m in rest["skipped"]] == [3]
    assert rest["pointer"]["cursor"] == shas[-1] and rest["pointer"]["remaining"] == 0
    assert _jobs(plan(json_repo, JSON, {**state, "pointer": rest["pointer"]}, 10, UNSTABLE, now=NOW)) == []


def test_new_merges_come_first_oldest_first_then_retries_then_the_backlog(json_repo):
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[2], "end": shas[-1]}
    retry = {"repo": JSON, "sha": "f" * 40, "parent": "e" * 40, "pr": 9, "pr_repo": JSON, "subject": "s", "date": "d",
             "attempts": 1, "error": "x"}
    state["failed"]["f" * 40] = retry
    state["done"][shas[3]] = {"repo": JSON}
    _commit(json_repo, "Fix JSON.MSET (#6)", "src/e.c", 6)
    _commit(json_repo, "Fix JSON.TYPE (#7)", "src/f.c", 7)
    planned = plan(json_repo, JSON, state, 4, UNSTABLE, now=NOW)
    # In the backlog, the docs-only #3 is skipped and the done #2 passed over.
    assert _jobs(planned) == [6, 7, 9, 1]
    assert [m["pr"] for m in planned["skipped"]] == [3]
    # The retry keeps only the merge's own fields.
    assert planned["merges"][2] == {**{k: retry[k] for k in walk.MERGE_KEYS}, "name": "valkey-json", "deps": ""}
    assert planned["pointer"]["head"] == _shas(json_repo)[0]
    # --max bounds the run: the head moves only past the new merges taken.
    first = plan(json_repo, JSON, state, 1, UNSTABLE, now=NOW)
    assert _jobs(first) == [6] and first["pointer"]["head"] == _shas(json_repo)[1]
    assert first["pointer"]["cursor"] == shas[2]


def test_a_valkey_run_builds_only_valkeys_head(tmp_path):
    repo = _repo(tmp_path, "valkey", [("Base", "src/a.c"), ("Fix (#1)", "src/b.c")])
    planned = _with_base(_shas(repo)[-1], lambda: plan(repo, walk.VALKEY_REPO, initial_state(walk.VALKEY_REPO), 5, "", now=NOW))
    assert planned["heads"] == {walk.VALKEY_REPO: _shas(repo)[0]}
    assert _jobs(planned) == [1] and planned["merges"][0]["name"] == "valkey"


def _with_base(base, call):
    saved = walk.VALKEY_BASE
    walk.VALKEY_BASE = base
    try:
        return call()
    finally:
        walk.VALKEY_BASE = saved


def test_a_modules_first_code_drop_on_a_readme_stub_is_skipped(tmp_path):
    # valkey-bloom 5237a100 ("Initial commit") and valkey-json #1: the parent is a README-only stub, so there is
    # nothing to build or compare with; the merge is done without a job, as no-parent-code.
    repo = _repo(tmp_path, "valkey-bloom", [("Initial stub", "README.md"), ("Initial commit", "src/lib.rs"),
                                            ("Fix BF.ADD (#2)", "src/lib.rs")])
    planned = plan(repo, BLOOM, initial_state(BLOOM), 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [2]
    assert [m["subject"] for m in planned["skipped"]] == ["Initial commit"]
    assert planned["skipped"][0]["skip_outcome"] == "no-parent-code"
    state = update(initial_state(BLOOM), planned, [], now=NOW)
    assert state["done"][planned["skipped"][0]["sha"]]["outcome"] == "no-parent-code"


def test_a_merge_predating_the_build_recipe_is_skipped(tmp_path, monkeypatch):
    # valkey-search before #33 (0805ebc) builds only with Bazel: the recipe needs build.sh, so those merges (and
    # #33 itself, whose parent lacks it) are done without a job instead of failing the build until given up.
    search = "valkey-io/valkey-search"
    repo = _repo(tmp_path, "valkey-search", [("Initial commit", "src/a.cc"), ("Bazel fix (#2)", "src/b.cc"),
                                             ("CMake support (#3)", "build.sh"), ("Fix FT.SEARCH (#4)", "src/c.cc")])
    monkeypatch.setitem(walk.MODULES, "valkey-search",
                        dataclasses.replace(walk.MODULES["valkey-search"], buildable="build.sh"))
    planned = plan(repo, search, initial_state(search), 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4]
    assert [(m["pr"], m["skip_outcome"]) for m in planned["skipped"] if m.get("skip_outcome")] == [
        (3, "predates-build-recipe"), (2, "predates-build-recipe")]
    state = update(initial_state(search), planned, [], now=NOW)
    assert state["done"][planned["skipped"][0]["sha"]]["outcome"] == "predates-build-recipe"

    # A merge already waiting to be retried (its builds failed before the recipe learnt this) is skipped too,
    # and leaves the retries.
    shas = _shas(repo)
    state = initial_state(search)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["failed"][shas[2]] = {**{k: None for k in walk.MERGE_KEYS}, "repo": search, "sha": shas[2],
                                "parent": shas[3], "attempts": 2, "error": "build.sh: No such file or directory"}
    planned = plan(repo, search, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == []
    assert [m["skip_outcome"] for m in planned["skipped"]] == ["predates-build-recipe"]
    state = update(state, planned, [], now=NOW)
    assert shas[2] not in state["failed"]
    assert state["done"][shas[2]]["outcome"] == "predates-build-recipe"


def test_a_merge_given_up_before_the_skip_rule_landed_is_redone_as_skipped(tmp_path, monkeypatch):
    # valkey-search's pre-CMake window ran out of attempts before ``buildable`` landed, so 26 merges sit in the
    # state as errors forever, listed under "Given up" though a rule now explains them; the stub-parent drops of
    # valkey-bloom and valkey-json likewise. The plan re-does them without a job.
    search = "valkey-io/valkey-search"
    repo = _repo(tmp_path, "valkey-search", [("Initial stub", "README.md"), ("Bazel only (#2)", "src/b.cc"),
                                             ("CMake support (#3)", "build.sh"), ("Fix FT.SEARCH (#4)", "src/c.cc")])
    monkeypatch.setitem(walk.MODULES, "valkey-search",
                        dataclasses.replace(walk.MODULES["valkey-search"], buildable="build.sh"))
    shas = _shas(repo)
    state = initial_state(search)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": search, "pr": 3, "outcome": "error",
                              "reason": "building valkey-search left no .build-release/libsearch.so"}
    state["done"][shas[2]] = {"repo": search, "pr": 2, "outcome": "error",
                              "reason": "build.sh: No such file or directory"}
    planned = plan(repo, search, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == []
    # #3's parent lacks build.sh; #2's parent is the README-only stub.
    assert [(m["pr"], m["skip_outcome"]) for m in planned["skipped"]] == [
        (3, "predates-build-recipe"), (2, "no-parent-code")]
    state = update(state, planned, [], now=NOW)
    assert state["done"][shas[1]]["outcome"] == "predates-build-recipe"
    assert state["done"][shas[2]]["outcome"] == "no-parent-code"
    # Once re-done, the next plan leaves them alone.
    assert plan(repo, search, state, 5, UNSTABLE, now=NOW)["skipped"] == []


def test_a_merge_given_up_on_an_error_since_fixed_gets_one_more_walk(json_repo):
    # valkey #3374 and #3578 ran out of attempts while a run that could not start still counted one, and
    # valkey-search #80 before the recipe learnt the libsearch rename: those merges sit as errors though the
    # walk now survives their cause. They are walked once more, after the run's own merges; one that is given
    # up again carries ``gave_up``, so it is never re-queued.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "error",
                              "reason": "2 of 2 run(s) could not start: environment acquisition failed"}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "error",
                              "reason": "building valkey-json left no build/src/libjson.so"}
    state["done"][shas[4]] = {"repo": JSON, "pr": 1, "outcome": "error", "reason": "the build failed"}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4, 3]
    assert planned["merges"][0]["parent"] == shas[2]

    # Given up again on the same error, the merge is marked and the next plan leaves it alone.
    redone = planned["merges"][0]
    failing = {**state, "failed": {redone["sha"]: {**redone, "attempts": 0, "misses": walk.MAX_MISSES - 1,
                                                   "error": "x"}}}
    error = "2 of 2 run(s) could not start: environment acquisition failed"
    after = update(failing, {**planned, "merges": [redone], "skipped": []}, [_result(redone, error=error)], now=NOW)
    assert after["done"][redone["sha"]]["gave_up"] is True
    assert _jobs(plan(json_repo, JSON, after, 5, UNSTABLE, now=NOW)) == [3]


def test_a_merge_given_up_on_an_api_5xx_counts_misses_and_gets_one_more_walk(json_repo):
    # valkey-search #1787: Bedrock answered 503 on every try, a server-side blip that judged nothing, yet each
    # counted an attempt and the merge was given up after MAX_ATTEMPTS. A 5xx is a miss now, and a merge given
    # up on one before this rule — even marked gave_up — is walked once more; one given up since fails again
    # honestly, over MAX_MISSES runs, and stays done.
    error = ("Claude Code failed (rc=1): API Error: 503 Bedrock is unable to process your request. "
             "This is a server-side issue, usually temporary.")
    merge = _merge(sha="c" * 40, pr=1787)
    planned = {"repo": walk.VALKEY_REPO, "merges": [merge], "skipped": [], "pointer": {"head": "h"}}
    state = initial_state(walk.VALKEY_REPO)
    for misses in range(1, MAX_ATTEMPTS + 2):
        state = update(state, planned, [_result(merge, error=error, cost_usd=0.4)], now=NOW)
        entry = state["failed"][merge["sha"]]
        assert (entry["attempts"], entry["misses"]) == (0, misses)

    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "error", "gave_up": True,
                              "at": "2026-12-02T23:49:28+00:00", "reason": error}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "error", "gave_up": True,
                              "at": "2026-12-04T00:00:00+00:00", "reason": error}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4]


GH_403_ERROR = ('`valkey-io` requires everyone in the organization to enable two-factor authentication: 403 '
                '{"message": "`valkey-io` requires everyone in the organization to enable two-factor '
                'authentication", "status": "403"}')


def test_a_merge_refused_by_github_with_a_403_counts_a_miss_and_waits(json_repo):
    # valkey-io's two-factor enforcement: GitHub answered every fetch_change with a 403 until the account
    # complied, a refusal of the walk's token that judged nothing of the merge. Like a 5xx, it is a miss, so
    # a compliance window does not give merges up after MAX_ATTEMPTS. The refusal is the account's and lasts
    # until it complies, so the merge also waits REFUSAL_WAIT before its next try: ten runs in one night
    # burned MAX_MISSES and gave four merges up unwalked (valkey #5839, #5976, #6031, #6034).
    merge = _merge(sha="c" * 40, pr=5976)
    planned = {"repo": walk.VALKEY_REPO, "merges": [merge], "skipped": [], "pointer": {"head": "h"}}
    state = initial_state(walk.VALKEY_REPO)
    for misses in range(1, MAX_ATTEMPTS + 2):
        state = update(state, planned, [_result(merge, error=GH_403_ERROR, cost_usd=0.0)], now=NOW)
        entry = state["failed"][merge["sha"]]
        assert (entry["attempts"], entry["misses"]) == (0, misses)
        assert entry["retry_after"] == "2026-11-05T12:00:00+00:00"
    # Waiting, the merge takes no run's place; once the wait is out, it is retried.
    shas = _shas(json_repo)
    waiting = initial_state(JSON)
    waiting["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    waiting["failed"][shas[1]] = {**{k: None for k in walk.MERGE_KEYS}, "repo": JSON, "sha": shas[1],
                                  "parent": shas[2], "pr": 4, "misses": 1, "attempts": 0, "error": GH_403_ERROR,
                                  "retry_after": "2026-11-05T12:00:00+00:00"}
    assert _jobs(plan(json_repo, JSON, waiting, 5, UNSTABLE, now=NOW)) == []
    assert _jobs(plan(json_repo, JSON, waiting, 5, UNSTABLE, now="2026-11-05T12:00:01+00:00")) == [4]


def test_a_failed_merge_that_changes_no_code_is_done_not_retried(json_repo):
    # valkey-json 17eb897f licensed docs/ under REUSE (LICENSES/, REUSE.toml), paths _code did not know, so the
    # 403 that refused its first run left it retrying a merge with nothing to test. A retry whose diff changes
    # no code is done as no-code-change instead.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["failed"][shas[2]] = {**{k: None for k in walk.MERGE_KEYS}, "repo": JSON, "sha": shas[2],
                                "parent": shas[3], "pr": 3, "misses": 1, "attempts": 0, "error": GH_403_ERROR}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == []
    assert [m["pr"] for m in planned["skipped"]] == [3]
    state = update(state, planned, [], now=NOW)
    assert shas[2] not in state["failed"]
    assert state["done"][shas[2]]["outcome"] == "no-code-change"


def test_a_merge_given_up_on_the_403_before_the_wait_gets_one_more_walk(json_repo):
    # valkey #5839, #5976, #6031 and #6034 ran out of MAX_MISSES in one night of runs before the 403 waited
    # REFUSAL_WAIT between tries: each is walked once more, by its date; one given up since waited between
    # misses and stays done.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "error", "gave_up": True,
                              "at": "2026-12-17T01:18:07+00:00", "reason": GH_403_ERROR}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "error", "gave_up": True,
                              "at": "2026-12-18T00:00:00+00:00", "reason": GH_403_ERROR}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4]


def test_a_merge_whose_jobs_vanished_before_the_payload_cap_gets_one_more_walk(json_repo):
    # valkey #5122: every proposal built a >2 GB payload that exhausted the runner, so every job died with no
    # result and the merge was given up after MAX_MISSES. The proposal prompt caps payload sizes since: a merge
    # given up on vanished jobs before the cap is walked once more, by its date; one given up since fails again
    # honestly and stays done.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "error", "gave_up": True,
                              "at": "2026-12-07T00:32:59+00:00", "reason": walk.NO_RESULT}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "error", "gave_up": True,
                              "at": "2026-12-08T00:00:00+00:00", "reason": walk.NO_RESULT}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4]


def test_a_merge_given_up_on_a_proposal_timeout_before_the_model_upgrade_gets_one_more_walk(json_repo):
    # valkey #3362 and valkey-search #68: every attempt's proposal read the whole window and the time-up
    # answer timed out too, so the merges were given up with nothing judged. Every agent runs a newer model
    # since: a merge given up on a timeout before the upgrade is walked once more, by its date; one given up
    # since fails again honestly and stays done.
    reason = "Claude Code failed (rc=1): timeout after 600s"
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "error",
                              "at": "2026-11-09T02:28:34+00:00", "reason": reason}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "error", "gave_up": True,
                              "at": "2026-11-12T00:00:00+00:00", "reason": reason}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4]


def test_a_merge_given_up_on_an_output_overflow_before_the_recovery_gets_one_more_walk(json_repo):
    # valkey #2146: every run's answer was cut off at the output token maximum the same way, so the merge was
    # done with its error at once and nothing of it was judged — the capped prompt's one more walk too. An
    # overflown answer is asked again smaller in the same session since: a merge given up on the overflow
    # before the recovery is walked once more, by its date; one whose smaller answer overflows too stays done.
    reason = ("Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token "
              "maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.")
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "error", "gave_up": True,
                              "at": "2026-12-18T03:56:29+00:00", "reason": reason}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "error", "gave_up": True,
                              "at": "2026-12-18T07:00:00+00:00", "reason": reason}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4]


def test_a_merge_declined_on_the_validator_bug_gets_one_more_walk(json_repo):
    # valkey-search #1766 was declined because validation refused expect.not_equals with a list, and #1778
    # expect.contains with one, fuzzer bugs since fixed: nothing of the merges was tested. Each is walked once
    # more; a fixed validator never says that reason again, so a later decline of the same merge stays done.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "declined",
                              "reason": "no proposed test validated: Error: scenario validation failed: component "
                                        "'valkey.action.commands' rejected 'cursorcap': "
                                        "components.cursorcap.config.commands[9].expect.not_equals must be a string "
                                        "or an integer or a number or a boolean, got list"}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "declined", "reason": "a comment-only change"}
    state["done"][shas[3]] = {"repo": JSON, "pr": 2, "outcome": "declined",
                              "reason": "no proposed test validated: Error: scenario validation failed: component "
                                        "'valkey.action.commands' rejected 'hybrid': "
                                        "components.hybrid.config.commands[4].expect.contains must be a string "
                                        "or an integer or a number or a boolean, got list"}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4, 2]

    # Declined again, without the bugs' reasons (a decline since the detail always carries an error, Claude's
    # reason, or the no-proposal note), the merges are done and the next plan leaves them alone.
    redone = planned["merges"]
    results = [{**{k: merge.get(k) for k in walk.MERGE_KEYS}, "outcome": "declined", "proposed": 0, "proven": 0,
                "hunted": 0, "recall": False, "cost_usd": 0.1,
                "reason": "no proposed test validated: Claude proposed no scenario and gave no reason"}
               for merge in redone]
    after = update(state, {**planned, "merges": redone, "skipped": []}, results, now="2026-12-05T12:00:00+00:00")
    assert all(after["done"][merge["sha"]]["outcome"] == "declined" for merge in redone)
    assert _jobs(plan(json_repo, JSON, after, 5, UNSTABLE, now=NOW)) == []


def test_a_merge_declined_on_the_benchmark_command_bug_gets_one_more_walk(json_repo):
    # valkey-search #1029 was declined because the benchmark workload refused a numeric command argument
    # (command[5] must be a string, got int), a fuzzer bug since fixed: nothing of the merge was tested.
    # It is walked once more; a fixed validator never says that reason again.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "declined",
                              "reason": "no proposed test validated: Error: scenario validation failed: component "
                                        "'valkey.workload.benchmark' rejected 'hset-load': "
                                        "components.hset-load.config.command[5] must be a string, got int"}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4]


def test_a_merge_declined_on_the_reference_marker_bug_gets_one_more_walk(json_repo):
    # valkey-search #1062 and #941 were declined because the compiler serialized a deployment's loadmodule
    # reference into the planned instances as its reserved marker, a fuzzer bug since fixed: nothing of the
    # merge was tested. It is walked once more; a fixed compiler never says that reason again.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "declined",
                              "reason": "no proposed test validated: Error: scenario validation failed: "
                                        "instances.valkey-0.server_config.loadmodule contains the reserved "
                                        "'$valkey_fuzzer_ref' serialization marker"}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4]


def test_a_merge_declined_before_a_prompt_rule_gets_one_more_walk(json_repo):
    # valkey #5360 and #5690 were declined because every proposal broke a rule the prompt did not state (a
    # cluster deployment on an experiment whose modes lack it, a sleep step in a sequence), #2846 on a
    # CONFIG SET of a harness-managed option the prompt named only a few of, #1265 and #759 on a bare
    # UNSUBSCRIBE, and #2872 on `primaries` in a standalone deployment: nothing of the merge was tested.
    # Each is walked once more, by the rules' date; one declined again carries a later ``at``, so it is
    # never re-queued.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "declined", "at": "2026-12-02T01:35:56+00:00",
                              "reason": "no proposed test validated: Error: scenario validation failed: deployment "
                                        "mode 'cluster' is not supported by experiment 'proposed.numkeys-strict-getkeys'"}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "declined", "at": "2026-12-05T02:22:55+00:00",
                              "reason": "no proposed test validated: Error: scenario validation failed: component "
                                        "'valkey.action.commands' rejected 'announce': commands[4]: CONFIG SET is "
                                        "refused: replica-announce-ip is an option the harness manages"}
    state["done"][shas[3]] = {"repo": JSON, "pr": 2, "outcome": "declined", "at": "2026-12-07T07:53:33+00:00",
                              "reason": "no proposed test validated: Error: scenario validation failed: deployment: "
                                        "deployment.primaries is only valid in cluster mode; a standalone deployment "
                                        "has one primary and replicas_per_primary replicas"}
    state["done"][shas[4]] = {"repo": JSON, "pr": 1, "outcome": "declined", "at": "2026-12-02T01:35:56+00:00",
                              "reason": "a comment-only change"}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4, 3, 2]

    # Declined again, after the rules' date, the merge is done and the next plan leaves it alone.
    redone = planned["merges"][0]
    result = {**{k: redone.get(k) for k in walk.MERGE_KEYS}, "outcome": "declined", "proposed": 0, "proven": 0,
              "hunted": 0, "recall": False, "cost_usd": 0.1,
              "reason": state["done"][shas[1]]["reason"]}
    after = update(state, {**planned, "merges": [redone], "skipped": []}, [result], now="2026-12-07T10:00:00+00:00")
    assert after["done"][redone["sha"]]["outcome"] == "declined"
    assert _jobs(plan(json_repo, JSON, after, 5, UNSTABLE, now=NOW)) == [3, 2]


def test_a_merge_declined_on_a_missing_or_mistyped_experiment_input_gets_one_more_walk(json_repo):
    # valkey #2661 and #1140 were declined because every proposal left a required experiment input unset or
    # gave a path string where the input's schema takes an environment reference, rules the prompt now
    # states: nothing of the merge was tested. Each is walked once more, by the rules' date; one declined
    # again carries a later ``at``, so it is never re-queued.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "declined", "at": "2026-12-05T15:13:00+00:00",
                              "reason": "no proposed test validated: Error: scenario validation failed: "
                                        "experiment.inputs is missing required field 'module'"}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "declined", "at": "2026-12-05T16:58:44+00:00",
                              "reason": "no proposed test validated: Error: scenario validation failed: "
                                        "experiment.inputs.module must be an environment reference, got str"}
    # Declined again after the prompt's rule, on an input the schema lacks: the walk offered no test module
    # for a change whose tests are tests/unit/moduleapi/, which touches_module_api now counts, so it too gets
    # one more walk, by the fix's timestamp.
    state["done"][shas[3]] = {"repo": JSON, "pr": 2, "outcome": "declined", "at": "2026-12-05T22:54:33+00:00",
                              "reason": "no proposed test validated: Error: scenario validation failed: "
                                        "experiment.inputs contains unknown fields: ['parent']; valid fields: "
                                        "['module', 'resp']"}
    state["done"][shas[4]] = {"repo": JSON, "pr": 1, "outcome": "declined", "at": "2026-12-05T15:13:00+00:00",
                              "reason": "a comment-only change"}
    assert _jobs(plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)) == [4, 3, 2]


def test_a_merge_declined_bare_before_the_detail_gets_one_more_walk(json_repo):
    # 76 merges declined as "no proposed test validated" alone before the decline named the first validation
    # error, and valkey #5810 declined bare again when Claude proposed nothing and gave no reason: the redo
    # rules keyed on reasons cannot tell whether a since-fixed bug refused every proposal, so each sits
    # untested forever. Each is walked once more, by the later detail's date; a later decline carries the
    # error, Claude's reason, or the no-proposal note, so it is never re-queued.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "declined", "at": "2026-11-10T09:03:08+00:00",
                              "reason": "no proposed test validated"}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "declined", "at": "2026-12-08T22:33:53+00:00",
                              "reason": "no proposed test validated"}
    state["done"][shas[3]] = {"repo": JSON, "pr": 2, "outcome": "declined", "at": "2026-11-10T09:03:08+00:00",
                              "reason": "no proposed test validated: scenario references artifacts.module.path "
                                        "but no module is built"}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4, 3]

    # Declined again, now with the first validation error or the no-proposal note, each merge is done and the
    # next plan leaves it alone.
    results = [{**{k: redone.get(k) for k in walk.MERGE_KEYS}, "outcome": "declined", "proposed": 0, "proven": 0,
                "hunted": 0, "recall": False, "cost_usd": 0.1, "reason": reason}
               for redone, reason in zip(planned["merges"], (
                   "no proposed test validated: Error: scenario validation failed: unknown component",
                   "no proposed test validated: Claude proposed no scenario and gave no reason"))]
    after = update(state, {**planned, "skipped": []}, results, now=NOW)
    assert all(after["done"][result["sha"]]["outcome"] == "declined" for result in results)
    assert _jobs(plan(json_repo, JSON, after, 5, UNSTABLE, now=NOW)) == []


def test_a_merge_whose_coverage_failed_on_a_bug_since_fixed_gets_one_more_walk(json_repo):
    # valkey #4526's coverage failed while deps/lua linked uninstrumented, and #2309's on a file without
    # functions, bugs since fixed: tested, but their changed lines sit unmeasured in the state forever. Each
    # is walked once more, by the last fix's date; one whose measurement fails again carries a later ``at``,
    # so it is never re-queued.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "tested", "coverage": None,
                              "at": "2026-11-10T09:03:08+00:00",
                              "coverage_reason": "`make gcov` failed in coverage (exit 2): undefined reference"}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "tested", "coverage": None,
                              "at": "2026-11-20T00:00:00+00:00", "coverage_reason": "gcov: exit 1"}
    state["done"][shas[4]] = {"repo": JSON, "pr": 1, "outcome": "tested", "coverage": 80,
                              "at": "2026-11-10T09:03:08+00:00"}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4]

    # Measured this time, the merge is done and the next plan leaves it alone; a measurement that fails again
    # is recorded after the fix's date, so it too stays done.
    redone = planned["merges"][0]
    result = {**_result(redone), "coverage": {"percent": 75}}
    after = update(state, {**planned, "merges": [redone], "skipped": []}, [result], now="2026-11-20T12:00:00+00:00")
    assert after["done"][redone["sha"]]["coverage"] == 75
    assert _jobs(plan(json_repo, JSON, after, 5, UNSTABLE, now=NOW)) == []


def test_a_valkey_merge_tested_before_coverage_was_recorded_gets_one_more_walk(tmp_path, json_repo):
    # valkey #5122 and #5170 were tested on the first day, before the walk recorded coverage: they carry no
    # ``coverage`` key at all, so the reason rule cannot see them and their changed lines sit unmeasured in
    # the state forever. Each is walked once more, by the recording's date; a later walk always writes the
    # key, so none is re-queued. A module's entry without the key is left alone: its coverage is not measured.
    repo = _repo(tmp_path, "valkey", [("Base", "src/a.c"), ("Fix one (#1)", "src/b.c"), ("Fix two (#2)", "src/c.c"),
                                      ("Fix three (#3)", "src/d.c")])
    shas = _shas(repo)
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[0]] = {"repo": walk.VALKEY_REPO, "pr": 3, "outcome": "tested",
                              "at": "2026-11-04T23:33:34+00:00"}
    state["done"][shas[1]] = {"repo": walk.VALKEY_REPO, "pr": 2, "outcome": "tested", "coverage": None,
                              "at": "2026-12-23T00:00:00+00:00"}
    planned = _with_base(shas[-1], lambda: plan(repo, walk.VALKEY_REPO, state, 5, "", now=NOW))
    assert _jobs(planned) == [3]

    # Measured this time, the merge is done and the next plan leaves it alone.
    redone = planned["merges"][0]
    result = {**_result(redone), "coverage": {"percent": 75}}
    after = update(state, {**planned, "merges": [redone], "skipped": []}, [result], now="2026-12-16T12:00:00+00:00")
    assert after["done"][redone["sha"]]["coverage"] == 75
    assert _with_base(shas[-1], lambda: _jobs(plan(repo, walk.VALKEY_REPO, after, 5, "", now=NOW))) == []

    # A module merge without the key is not re-walked: its coverage is not measured yet.
    jshas = _shas(json_repo)
    jstate = initial_state(JSON)
    jstate["pointer"] = {"head": jshas[0], "cursor": jshas[-1], "end": jshas[-1]}
    jstate["done"][jshas[1]] = {"repo": JSON, "pr": 4, "outcome": "tested", "at": "2026-11-04T23:15:05+00:00"}
    assert _jobs(plan(json_repo, JSON, jstate, 5, UNSTABLE, now=NOW)) == []


def test_a_valkey_merge_unmeasured_silently_before_the_null_said_why_gets_one_more_walk(tmp_path):
    # Valkey merges whose diffs add lines to C files under src/ were tested with ``coverage: null`` and no
    # reason at all — a measurement that failed before it said why (#5118, redis/redis #12892), then gcov's
    # no-code verdict kept as no reason at all (#4099 and #1723, re-walked on 2026-12-13 by the earlier
    # cutoff only to come back silent again): recorded exactly like a merge with nothing to measure, so no
    # reason rule saw them and their changed lines sat unmeasured forever. One whose diff adds such lines is
    # walked once more, by the last fix's date; one whose diff adds none (a header-only change) had nothing
    # to measure and is left alone, and so are one recorded since and one whose null keeps its reason.
    repo = _repo(tmp_path, "valkey", [("Base", "src/a.c"), ("Fix one (#1)", "src/b.c"), ("Fix two (#2)", "src/h.h"),
                                      ("Fix three (#3)", "src/lua/c.c"), ("Fix four (#4)", "src/d.c"),
                                      ("Fix five (#5)", "src/e.c")])
    shas = _shas(repo)
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    unmeasured = {"repo": walk.VALKEY_REPO, "outcome": "tested", "coverage": None,
                  "at": "2026-11-05T05:58:54+00:00"}
    state["done"][shas[0]] = {**unmeasured, "pr": 5, "at": "2026-12-23T00:00:00+00:00"}
    state["done"][shas[1]] = {**unmeasured, "pr": 4}
    # A sub-directory file's silent null (the src/lua notes, valkey #2229) re-walked once in vain: still
    # before the verdict was kept, so it gets the one more walk the kept reason now ends.
    state["done"][shas[2]] = {**unmeasured, "pr": 3, "at": "2026-12-13T14:26:42+00:00"}
    state["done"][shas[3]] = {**unmeasured, "pr": 2}
    state["done"][shas[4]] = {**unmeasured, "pr": 1, "coverage_reason": "gcov: exit 1",
                              "at": "2026-12-23T00:00:00+00:00"}
    planned = _with_base(shas[-1], lambda: plan(repo, walk.VALKEY_REPO, state, 5, "", now=NOW))
    assert _jobs(planned) == [4, 3]

    # Measured this time, the merges are done and the next plan leaves them alone.
    redone = planned["merges"]
    results = [{**_result(merge), "coverage": {"percent": 75}} for merge in redone]
    after = update(state, {**planned, "merges": redone, "skipped": []}, results, now="2026-12-16T12:00:00+00:00")
    assert all(after["done"][merge["sha"]]["coverage"] == 75 for merge in redone)
    assert _with_base(shas[-1], lambda: _jobs(plan(repo, walk.VALKEY_REPO, after, 5, "", now=NOW))) == []


def test_a_valkey_merge_unmeasured_on_a_cut_diff_gets_one_more_walk(tmp_path):
    # valkey #2032 was tested with the cut-short reason: the API's diff ended before its first changed C file
    # under src/, so nothing was measured. The walk re-diffs the merge's fetched tree since: one more walk, by
    # the fix's date; one recorded since, and one whose null keeps another reason, are left alone.
    repo = _repo(tmp_path, "valkey", [("Base", "src/a.c"), ("Fix one (#1)", "src/b.c"), ("Fix two (#2)", "src/c.c"),
                                      ("Fix three (#3)", "src/d.c")])
    shas = _shas(repo)
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    cut = {"repo": walk.VALKEY_REPO, "outcome": "tested", "coverage": None,
           "coverage_reason": walk.CUT_DIFF_REASON, "at": "2026-12-21T20:20:07+00:00"}
    state["done"][shas[0]] = {**cut, "pr": 3, "at": "2027-01-03T00:00:00+00:00"}
    state["done"][shas[1]] = {**cut, "pr": 2}
    state["done"][shas[2]] = {**cut, "pr": 1, "coverage_reason": "gcov: exit 1"}
    planned = _with_base(shas[-1], lambda: plan(repo, walk.VALKEY_REPO, state, 5, "", now=NOW))
    assert _jobs(planned) == [2]

    # Measured this time, the merge is done and the next plan leaves it alone.
    redone = planned["merges"][0]
    result = {**_result(redone), "coverage": {"percent": 75}}
    after = update(state, {**planned, "merges": [redone], "skipped": []}, [result], now="2027-01-03T12:00:00+00:00")
    assert after["done"][redone["sha"]]["coverage"] == 75
    assert _with_base(shas[-1], lambda: _jobs(plan(repo, walk.VALKEY_REPO, after, 5, "", now=NOW))) == []


def test_a_merge_skipped_whole_before_the_config_gate_gets_one_more_walk(json_repo):
    # valkey #2852 and #2753 were recorded "tested" with hunted 0: every test died at startup on a config the
    # builds predate (SKIP_UNSUPPORTED), so nothing of the merge ran. Proposals set only configs the checkout's
    # src/config.c has since the gate: each is walked once more, by its date; one skipped whole again carries a
    # later ``at``, so it is never re-queued.
    skipped = {"count": 4, "reason": "required capability 'build' is unsupported: default: build rejects startup "
                                     "configuration: *** FATAL CONFIG FILE ERROR (Version 255.255.255) ***"}
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "tested", "hunted": 0,
                              "at": "2026-11-08T08:08:13+00:00", "skipped": skipped}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "tested", "hunted": 2,
                              "at": "2026-11-08T08:08:13+00:00", "skipped": skipped}
    state["done"][shas[4]] = {"repo": JSON, "pr": 1, "outcome": "tested", "hunted": 0, "skipped": skipped,
                              "at": "2026-11-20T00:00:00+00:00"}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4]

    # Hunted this time, the merge is done and the next plan leaves it alone; one skipped whole again is
    # recorded after the gate's date, so it too stays done.
    redone = planned["merges"][0]
    after = update(state, {**planned, "merges": [redone], "skipped": []}, [_result(redone)],
                   now="2026-11-20T12:00:00+00:00")
    assert after["done"][redone["sha"]]["outcome"] == "tested"
    assert _jobs(plan(json_repo, JSON, after, 5, UNSTABLE, now=NOW)) == []


def test_a_merge_dropped_whole_before_the_drop_fixes_gets_one_more_walk(json_repo):
    # redis/redis #12958 and #12986 were recorded "tested" with hunted 0 and no skip: every test was dropped
    # (the redis-era builds ship redis-cli, and every tool run errored with "has no valkey-cli"; later,
    # changed_write's IndexError on a marked read, raw, or restart step dropped 70 more, and the probe's
    # "Unused Module Configuration" exit dropped six valkey-search merges whole), so nothing of the merge
    # ran. Each is walked once more, by the latest fix's timestamp; one dropped whole again carries a later
    # ``at``, so it is never re-queued (a cutoff of "2026-12-08", a day yet to come, re-queued six
    # valkey-search merges dropped whole again on an unfixed cause three times in one day). The cutoff sits
    # just after the fix's own record, not the fix: ``at`` is when the run was recorded, and a job checks the
    # fuzzer out when it starts, so a re-walk that ran the pre-fix fuzzer for hours was recorded at 17:24:35,
    # past a cutoff of 16:30 — done forever without one walk on the fixed probe.
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[-1], "end": shas[-1]}
    state["done"][shas[1]] = {"repo": JSON, "pr": 4, "outcome": "tested", "hunted": 0,
                              "at": "2026-12-07T14:36:12+00:00"}
    state["done"][shas[2]] = {"repo": JSON, "pr": 3, "outcome": "tested", "hunted": 2,
                              "at": "2026-11-14T06:53:57+00:00"}
    state["done"][shas[4]] = {"repo": JSON, "pr": 1, "outcome": "tested", "hunted": 0,
                              "at": "2026-12-07T17:24:35+00:00"}
    # An entry without a hunted count (walked before the count existed) is left alone.
    state["done"][shas[5]] = {"repo": JSON, "outcome": "tested", "at": "2026-11-08T08:08:13+00:00"}
    planned = plan(json_repo, JSON, state, 5, UNSTABLE, now=NOW)
    assert _jobs(planned) == [4, 1]

    # Hunted this time, the merges are done and the next plan leaves them alone; one dropped whole again is
    # recorded after the fix's date, so it too stays done.
    redone = planned["merges"]
    after = update(state, {**planned, "skipped": []}, [_result(merge) for merge in redone],
                   now="2026-12-08T12:00:00+00:00")
    assert all(after["done"][merge["sha"]]["outcome"] == "tested" for merge in redone)
    assert _jobs(plan(json_repo, JSON, after, 5, UNSTABLE, now=NOW)) == []


def test_a_git_command_that_fails_is_tried_again_and_raises_with_gits_message(tmp_path, monkeypatch):
    # A plan's diff on a blobless clone fetches blobs over the network, and one blip ended the whole run
    # (50400427809; publish's state-branch fetch too, 50381569853): a failing git command is tried again,
    # and the error that remains carries git's own message, not "exit status 128" alone.
    monkeypatch.setattr(walk, "GIT_RETRY_WAIT_S", 0)
    repo = _repo(tmp_path, "flaky", [("Base", "a.txt")])
    marker, bin_dir = tmp_path / "failed-once", tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "git"
    fake.write_text(f"#!/bin/sh\n[ -e {marker} ] || {{ touch {marker}; echo 'fatal: early EOF' >&2; exit 128; }}\n"
                    f"exec /usr/bin/git \"$@\"\n")
    fake.chmod(0o755)
    monkeypatch.setenv("PATH", f"{bin_dir}:{os.environ['PATH']}")
    assert walk._git(repo, "log", "--format=%s").strip() == "Base"
    assert marker.exists()

    monkeypatch.setattr(walk, "GIT_TRIES", 1)
    marker.unlink()
    with pytest.raises(RuntimeError, match=r"git log in .* failed \(exit 128\): fatal: early EOF"):
        walk._git(repo, "log", "--format=%s")


def test_a_clone_that_fails_is_tried_again_over_its_leftovers(tmp_path, monkeypatch):
    # clone() and remote_head() open every plan over the network, so one blip there still ended the whole
    # run with a bare CalledProcessError; a clone that failed partway also leaves its destination behind,
    # which a plain retry would refuse with "already exists".
    monkeypatch.setattr(walk, "GIT_RETRY_WAIT_S", 0)
    dest = tmp_path / "clones" / "valkey-json"
    (dest / "partial").mkdir(parents=True)
    tries = []

    def fake_run(argv, capture_output, text):
        tries.append(list(argv))
        assert not dest.exists() or not (dest / "partial").exists()
        if len(tries) == 1:
            return SimpleNamespace(returncode=128, stdout="", stderr="fatal: early EOF")
        dest.mkdir(parents=True, exist_ok=True)
        return SimpleNamespace(returncode=0, stdout="", stderr="")

    monkeypatch.setattr(walk.subprocess, "run", fake_run)
    assert walk.clone(JSON, dest) == dest
    assert len(tries) == 2 and all(argv[:2] == ["git", "clone"] for argv in tries)

    monkeypatch.setattr(walk, "GIT_TRIES", 1)
    monkeypatch.setattr(walk.subprocess, "run",
                        lambda *a, **k: SimpleNamespace(returncode=128, stdout="", stderr="fatal: early EOF"))
    with pytest.raises(RuntimeError, match=r"git ls-remote of valkey-io/valkey-json failed \(exit 128\)"):
        walk.remote_head(JSON)


def test_a_pointer_off_the_history_stops_the_plan(json_repo):
    state = initial_state(JSON)
    state["pointer"] = {"head": "0" * 40, "cursor": _shas(json_repo)[0], "end": _shas(json_repo)[-1]}
    with pytest.raises(ValueError, match="head of valkey-io/valkey-json"):
        plan(json_repo, JSON, state, 1, UNSTABLE, now=NOW)


@pytest.mark.parametrize(("paths", "repo", "expected"), [
    (["README.md", "docs/a.txt", ".github/workflows/ci.yml"], JSON, True),
    (["LICENSE"], JSON, True),
    # valkey-json 17eb897f: REUSE licensing of docs/ (a license text and REUSE.toml), no code at all.
    (["LICENSES/CC-BY-SA-4.0.txt", "REUSE.toml"], JSON, True),
    (["tests/unit/a.tcl", "integration/test.py"], JSON, True),
    (["tests/modules/datatype.c"], walk.VALKEY_REPO, False),
    (["tests/modules/datatype.c"], JSON, True),
    (["src/server.c", "README.md"], walk.VALKEY_REPO, False),
    (["CMakeLists.txt"], JSON, False),
])
def test_a_merge_of_docs_ci_or_tests_changes_no_code(paths, repo, expected):
    assert no_code_change(paths, repo) is expected


def _merge(**fields) -> dict:
    repo = fields.get("repo", walk.VALKEY_REPO)
    return {"repo": repo, "sha": "b" * 40, "parent": "a" * 40, "pr": 4716, "pr_repo": repo,
            "subject": "Fix LSET (#4716)", "date": "2026-11-01", **fields}


def test_tests_are_kept_by_repository_pr_and_short_sha():
    assert merge_folder(_merge()) == "tests/valkey/4716-bbbbbbbbb"
    assert merge_folder(_merge(repo=BLOOM, pr=None)) == "tests/valkey-bloom/bbbbbbbbb"


def _result(merge: dict, **fields) -> dict:
    return {**merge, "outcome": "tested", "proposed": 3, "proven": 2, "hunted": 2, "recall": True, "cost_usd": 1.5,
            "findings": [{"rule": "crash", "verdict": "introduced by #4716", "issue": "https://x/issues/1"}], **fields}


def test_the_state_marks_done_retries_and_gives_up():
    ok, failed, died = _merge(), _merge(sha="c" * 40, pr=5), _merge(sha="d" * 40, pr=6)
    skipped = _merge(sha="e" * 40, pr=7)
    planned = {"repo": walk.VALKEY_REPO, "merges": [ok, failed, died], "skipped": [skipped], "pointer": {"head": "h"}}
    results = [_result(ok), _result(failed, error="the build failed", cost_usd=0.5)]
    state = update(initial_state(walk.VALKEY_REPO), planned, results, now=NOW, run_url="u")

    assert state["repo"] == walk.VALKEY_REPO and state["pointer"] == {"head": "h"}
    assert state["done"][ok["sha"]]["outcome"] == "tested" and state["done"][ok["sha"]]["folder"] == merge_folder(ok)
    assert state["done"][skipped["sha"]] == {"repo": walk.VALKEY_REPO, "pr": 7, "pr_repo": walk.VALKEY_REPO,
                                             "subject": "Fix LSET (#4716)",
                                             "at": NOW, "outcome": "no-code-change"}
    # A run that failed counts an attempt; a job that left nothing does not.
    assert (state["failed"][failed["sha"]]["attempts"], state["failed"][died["sha"]]["attempts"]) == (1, 0)
    assert state["failed"][died["sha"]]["error"] == "the job left no result"
    assert state["last_run"] == {"at": NOW, "url": "u", "merges": [ok["sha"], failed["sha"], died["sha"]],
                                 "skipped": 1, "cost_usd": 2.0}

    for _ in range(MAX_ATTEMPTS - 1):
        state = update(state, {**planned, "merges": [failed], "skipped": []}, results, now=NOW)
    assert failed["sha"] not in state["failed"]
    assert state["done"][failed["sha"]]["outcome"] == "error"
    assert state["done"][failed["sha"]]["reason"] == "the build failed"
    assert state["done"][failed["sha"]]["cost_usd"] == 1.5
    # A merge whose job never leaves a result is given up too, later.
    for _ in range(walk.MAX_MISSES - 1):
        assert died["sha"] in state["failed"]
        state = update(state, {**planned, "merges": [died], "skipped": []}, [], now=NOW)
    assert died["sha"] not in state["failed"]
    assert (state["done"][died["sha"]]["outcome"], state["done"][died["sha"]]["reason"]) == (
        "error", "the job left no result")

    # One line per merge, and it reads back.
    text = dump_state(state)
    assert json.loads(text) == state
    assert sum(1 for line in text.splitlines() if line.startswith('  "')) == len(state["done"]) + len(state["failed"])


def test_gcovs_no_code_verdict_is_kept_in_the_state_a_diffs_is_not():
    # 17 merges re-walked in vain on 2026-12-13: gcov counted their changed lines as non-code (a table, a
    # string, a src/lua file misread, valkey #2229), the reason was dropped as "nothing to measure", and the
    # reasonless null read exactly like a measurement that never ran. gcov's verdict is kept, so it shows in
    # PROGRESS.md and no redo rule needs a diff heuristic to find it; the diff's own verdicts keep no reason.
    merges = [_merge(sha=c * 40, pr=i) for i, c in enumerate("bcd", 1)]
    reasons = [walk.COVERAGE_NO_CODE, "the merge adds no line to a C file under src/", "not measured for modules yet"]
    planned = {"repo": walk.VALKEY_REPO, "merges": merges, "skipped": [], "pointer": {}}
    state = update(initial_state(walk.VALKEY_REPO), planned,
                   [_result(m, coverage=None, coverage_reason=r) for m, r in zip(merges, reasons)], now=NOW)
    assert state["done"][merges[0]["sha"]]["coverage_reason"] == walk.COVERAGE_NO_CODE
    assert "coverage_reason" not in state["done"][merges[1]["sha"]]
    assert "coverage_reason" not in state["done"][merges[2]["sha"]]


REFUSED = "Claude Code failed (rc=1): API Error: ... appears to violate our Usage Policy"


def test_a_refused_merge_is_retried_a_day_later_without_counting_an_attempt():
    # valkey #4214: the API refused the request; the same request may be answered another time.
    refused = _merge(sha="c" * 40, pr=4214)
    planned = {"repo": walk.VALKEY_REPO, "merges": [refused], "skipped": [], "pointer": {"head": "h"}}
    state = initial_state(walk.VALKEY_REPO)
    for refusals in range(1, walk.MAX_REFUSALS):
        state = update(state, planned, [_result(refused, error=REFUSED, cost_usd=4.0)], now=NOW)
        entry = state["failed"][refused["sha"]]
        assert (entry["attempts"], entry["refusals"]) == (0, refusals)
        assert entry["retry_after"] == "2026-11-05T12:00:00+00:00"
    state = update(state, planned, [_result(refused, error=REFUSED, cost_usd=4.0)], now=NOW)
    assert refused["sha"] not in state["failed"]
    assert state["done"][refused["sha"]]["reason"] == REFUSED


def test_progress_shows_a_refused_merge_as_waiting_not_a_stuck_attempt():
    # valkey #3245: PROGRESS.md said "attempt 0 of 3" of a refused merge, which read as a retry stuck at zero
    # when the walk was waiting out retry_after on purpose.
    refused = _merge(sha="c" * 40, pr=3245)
    planned = {"repo": walk.VALKEY_REPO, "merges": [refused], "skipped": [], "pointer": {"head": "h"}}
    state = update(initial_state(walk.VALKEY_REPO), planned, [_result(refused, error=REFUSED)], now=NOW)
    text = progress([state], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))
    assert f"refusal 1 of {walk.MAX_REFUSALS}, next try after 2026-11-05T12:00:00+00:00" in text
    assert "attempt 0" not in text


def test_an_output_token_overflow_gives_the_merge_up_at_once():
    # valkey #2146 and #1115: an answer past the output token maximum overflows the same way every retry (#2146
    # burned $52 over three runs), so the merge is done with its error on the first one.
    overflowed = _merge(sha="c" * 40, pr=2146)
    planned = {"repo": walk.VALKEY_REPO, "merges": [overflowed], "skipped": [], "pointer": {"head": "h"}}
    error = ("Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. "
             "To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.")
    state = update(initial_state(walk.VALKEY_REPO), planned, [_result(overflowed, error=error, cost_usd=4.0)],
                   now=NOW)
    assert overflowed["sha"] not in state["failed"]
    assert state["done"][overflowed["sha"]]["outcome"] == "error"
    assert state["done"][overflowed["sha"]]["reason"] == error


def test_a_run_that_could_not_start_counts_a_miss_not_an_attempt():
    # valkey #4425, #3374, #3438: a deployment or an artifact failed before the test, so nothing was learned;
    # a transient infra blip must not give the merge up after MAX_ATTEMPTS like a build or test failure.
    unstarted = _merge(sha="c" * 40, pr=4425)
    planned = {"repo": walk.VALKEY_REPO, "merges": [unstarted], "skipped": [], "pointer": {"head": "h"}}
    error = "2 of 25 run(s) could not start: the run could not start: environment acquisition failed"
    state = initial_state(walk.VALKEY_REPO)
    for _ in range(MAX_ATTEMPTS + 1):
        state = update(state, planned, [_result(unstarted, error=error, cost_usd=1.0)], now=NOW)
    entry = state["failed"][unstarted["sha"]]
    assert (entry["attempts"], entry["misses"]) == (0, MAX_ATTEMPTS + 1)
    assert "retry_after" not in entry
    for _ in range(walk.MAX_MISSES - MAX_ATTEMPTS - 1):
        assert unstarted["sha"] in state["failed"]
        state = update(state, planned, [_result(unstarted, error=error, cost_usd=1.0)], now=NOW)
    assert unstarted["sha"] not in state["failed"]
    assert state["done"][unstarted["sha"]]["outcome"] == "error"


def test_a_merge_waiting_to_be_retried_leaves_the_run_to_others(json_repo):
    shas = _shas(json_repo)
    state = initial_state(JSON)
    state["pointer"] = {"head": shas[0], "cursor": shas[0], "end": shas[-1]}
    fields = {"repo": JSON, "parent": "e" * 40, "pr_repo": JSON, "subject": "s", "date": "d", "attempts": 0}
    state["failed"]["f" * 40] = {**fields, "sha": "f" * 40, "pr": 9, "retry_after": "2026-11-05T12:00:00+00:00"}
    state["failed"]["9" * 40] = {**fields, "sha": "9" * 40, "pr": 8, "retry_after": "2026-11-04T11:00:00+00:00"}

    assert _jobs(plan(json_repo, JSON, state, 2, UNSTABLE, now=NOW)) == [8, 5]
    assert _jobs(plan(json_repo, JSON, state, 2, UNSTABLE, now="2026-11-05T12:00:00+00:00")) == [9, 8]


def _results(tmp_path: Path, *pairs: tuple[dict, dict]) -> Path:
    """The jobs' uploads, merged: each merge's tests folder with a scenario and its result.json."""
    results = tmp_path / "results"
    for merge, result in pairs:
        folder = results / merge_folder(merge)
        (folder / "scenarios").mkdir(parents=True)
        (folder / "scenarios" / "ai-1.yaml").write_text("seed: 1\n")
        (folder / "result.json").write_text(json.dumps(result))
    return results


def test_record_keeps_one_state_per_repository_and_the_tests_of_the_merges_done(tmp_path):
    ok, failed = _merge(), _merge(sha="c" * 40, pr=5)
    results = _results(tmp_path, (ok, _result(ok)), (failed, _result(failed, error="boom")))
    branch = tmp_path / "branch"
    # Another repository's run recorded first.
    json_state = update(initial_state(JSON), {"repo": JSON, "merges": [], "skipped": [_merge(repo=JSON, pr=3)],
                                              "pointer": {"cursor": "f" * 40}}, [], now=NOW)
    (branch / "state").mkdir(parents=True)
    (branch / "state" / "valkey-json.json").write_text(dump_state(json_state))
    planned = {"repo": walk.VALKEY_REPO, "merges": [ok, failed], "skipped": [], "pointer": {"cursor": "f" * 40}}
    record(branch, planned, results, now=datetime(2026, 11, 4, tzinfo=timezone.utc), run_url="u")

    assert (branch / "tests/valkey/4716-bbbbbbbbb/scenarios/ai-1.yaml").read_text() == "seed: 1\n"
    assert json.loads((branch / "tests/valkey/4716-bbbbbbbbb/result.json").read_text())["proven"] == 2
    assert not (branch / merge_folder(failed)).exists()
    state = json.loads((branch / "state/valkey.json").read_text())
    assert state["repo"] == walk.VALKEY_REPO
    assert ok["sha"] in state["done"] and failed["sha"] in state["failed"]
    # The other repository's state is untouched, and PROGRESS.md covers both.
    assert json.loads((branch / "state/valkey-json.json").read_text()) == json_state
    text = (branch / "PROGRESS.md").read_text()
    assert ("[valkey-io/valkey#4716](https://github.com/valkey-io/valkey/pull/4716) "
            "([tests](tests/valkey/4716-bbbbbbbbb/))") in text
    assert "| valkey-io/valkey | 1 |" in text and "| valkey-io/valkey-json | 1 |" in text


def test_progress_shows_each_repository_the_last_runs_totals_and_retries():
    ok, other, failed = _merge(), _merge(sha="c" * 40, pr=5, subject="Add a command (#5)"), _merge(sha="d" * 40, pr=6)
    planned = {"repo": walk.VALKEY_REPO, "merges": [ok, other, failed], "skipped": [],
               "pointer": {"head": "h", "cursor": "f" * 40, "end": "0" * 40, "remaining": 40, "cursor_pr": 1200,
                           "cursor_date": "2025-01-02"}}
    results = [_result(ok), _result(other, proven=0, recall=False, findings=[], cost_usd=0.25)]
    state = update(initial_state(walk.VALKEY_REPO), planned, results, now=NOW, run_url="https://run")
    bloom_merge = _merge(repo=BLOOM, sha="e" * 40, pr=11, subject="Fix BF.ADD (#11)")
    bloom = update(initial_state(BLOOM), {"repo": BLOOM, "merges": [bloom_merge], "skipped": [],
                                          "pointer": {"cursor": "a" * 40, "remaining": 0}},
                   [_result(bloom_merge, cost_usd=0.5)], now=NOW, run_url="https://bloom-run")
    text = progress([state, bloom], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))

    assert "| valkey-io/valkey | 2 | 41 | #1200 (2025-01-02) | 2 | 0.3 |" in text
    assert "| valkey-io/valkey-bloom | 1 | 0 | aaaaaaaaaaaa (?) | 1 | 0.1 |" in text
    # Each repository's last run under its own heading, in repository order.
    assert text.index("### valkey-io/valkey\n") < text.index("### valkey-io/valkey-bloom\n")
    assert "[2026-11-04T12:00:00+00:00](https://run): 3 merge(s) tested" in text
    assert "[2026-11-04T12:00:00+00:00](https://bloom-run): 1 merge(s) tested" in text
    assert "- Merges whose tests reached the change: 2 of 3 tested (67%)" in text
    assert "- Claude: $2.25 in the last 24 hours, $2.25 in the last 7 days, $2.25 in all" in text
    assert ("- [valkey-io/valkey#4716](https://github.com/valkey-io/valkey/pull/4716) "
            "([tests](tests/valkey/4716-bbbbbbbbb/)): Fix LSET (#4716): 2 of 3 test(s) reached the "
            "change; [crash, introduced by #4716](https://x/issues/1)") in text
    assert "- [valkey-io/valkey#6](https://github.com/valkey-io/valkey/pull/6): to retry, the job left no result" in text
    assert "- Recall: 2 parents flagged of 2 fix merges" in text
    assert "- Issues filed: 1\n  - https://x/issues/1" in text
    assert f"miss 1 of {walk.MAX_MISSES}, the job left no result" in text
    assert "## Given up\n\nNone." in text


def test_progress_shows_a_missed_merge_as_counting_misses_not_a_stuck_attempt():
    # valkey #5122: a merge whose job left no result (three runner shutdowns) counts misses, not attempts, and
    # is given up after MAX_MISSES; PROGRESS.md said "attempt 0 of 3", which read as a retry stuck at zero when
    # the walk kept re-queueing it on purpose.
    missed = _merge(sha="c" * 40, pr=5122)
    planned = {"repo": walk.VALKEY_REPO, "merges": [missed], "skipped": [], "pointer": {"head": "h"}}
    state = initial_state(walk.VALKEY_REPO)
    for _ in range(3):
        state = update(state, planned, [], now=NOW)
    assert state["failed"][missed["sha"]]["misses"] == 3
    text = progress([state], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))
    assert f"miss 3 of {walk.MAX_MISSES}, the job left no result" in text
    assert "attempt 0" not in text


def test_progress_lists_the_merges_given_up_with_an_error():
    # 36 merges sat done with outcome error (26 of them a valkey-search build window fixed only after they ran
    # out of attempts), and once the retries emptied, PROGRESS.md no longer showed they were never tested.
    given_up = _merge(sha="c" * 40, pr=29)
    planned = {"repo": walk.VALKEY_REPO, "merges": [given_up], "skipped": [], "pointer": {"head": "h"}}
    results = [_result(given_up, error="the build failed", findings=[])]
    state = update(initial_state(walk.VALKEY_REPO), planned, results, now=NOW)
    for _ in range(MAX_ATTEMPTS - 1):
        state = update(state, planned, results, now=NOW)
    assert given_up["sha"] not in state["failed"]
    text = progress([state], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))
    assert ("## Given up\n\n- [valkey-io/valkey#29](https://github.com/valkey-io/valkey/pull/29): "
            "the build failed") in text


def test_progress_lists_a_given_up_merge_a_redo_requeued_only_as_retrying():
    # valkey #5839, #5976, #6031 and #6034: given up on the 403, then re-queued by plan's redo rule, each sat
    # in done (the give-up) and in failed (the retry) at once and PROGRESS.md listed it under "Retries" and
    # "Given up" both. A merge that is retrying is not given up: one heading, the live one.
    requeued = _merge(sha="c" * 40, pr=5976)
    planned = {"repo": walk.VALKEY_REPO, "merges": [requeued], "skipped": [], "pointer": {"head": "h"}}
    state = initial_state(walk.VALKEY_REPO)
    state["done"][requeued["sha"]] = {"repo": walk.VALKEY_REPO, "pr": 5976, "outcome": "error", "gave_up": True,
                                      "at": NOW, "reason": GH_403_ERROR}
    state = update(state, planned, [_result(requeued, error=GH_403_ERROR, cost_usd=0.0)], now=NOW)
    assert requeued["sha"] in state["done"] and requeued["sha"] in state["failed"]
    text = progress([state], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))
    assert f"miss 1 of {walk.MAX_MISSES}" in text
    assert "## Given up\n\nNone." in text


def _write(name: str, text: str):
    def apply(branch: Path) -> None:
        (branch / "state").mkdir(exist_ok=True)
        (branch / "state" / name).write_text(text)
    return apply


def _branch_files(remote: Path) -> list[str]:
    return _git(remote, "ls-tree", "-r", "--name-only", walk.STATE_BRANCH).splitlines()


def test_publish_creates_the_branch_and_starts_again_when_another_run_got_there_first(tmp_path):
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "-q", "--bare", str(remote)], check=True)
    walk.publish(str(remote), tmp_path / "first", _write("valkey.json", "{}"), "first")
    assert _branch_files(remote) == ["state/valkey.json"]

    seen = []

    def racing(branch: Path) -> None:
        seen.append(sorted(p.name for p in (branch / "state").iterdir()))
        if len(seen) == 1:
            # Another repository's run pushes between this one's fetch and its push.
            walk.publish(str(remote), tmp_path / "other", _write("valkey-json.json", "{}"), "other")
        _write("valkey-bloom.json", "{}")(branch)

    walk.publish(str(remote), tmp_path / "bloom", racing, "bloom")
    # Applied again on the new fetch, so nothing the other run pushed is lost.
    assert seen == [["valkey.json"], ["valkey-json.json", "valkey.json"]]
    assert _branch_files(remote) == ["state/valkey-bloom.json", "state/valkey-json.json", "state/valkey.json"]
    assert _git(remote, "log", "--format=%s", walk.STATE_BRANCH).splitlines() == ["bloom", "other", "first"]


def test_publish_gives_up_after_its_retries(tmp_path, monkeypatch):
    remote = tmp_path / "remote.git"
    subprocess.run(["git", "init", "-q", "--bare", str(remote)], check=True)
    walk.publish(str(remote), tmp_path / "first", _write("valkey.json", "{}"), "first")
    monkeypatch.setattr(walk, "MAX_PUSHES", 2)
    count = []

    def always_beaten(branch: Path) -> None:
        count.append(1)
        walk.publish(str(remote), tmp_path / f"other{len(count)}", _write(f"x{len(count)}.json", "{}"), "other")
        _write("valkey-bloom.json", "{}")(branch)

    with pytest.raises(RuntimeError, match="rejected 2 pushes"):
        walk.publish(str(remote), tmp_path / "bloom", always_beaten, "bloom")
    assert len(count) == 2 and "state/valkey-bloom.json" not in _branch_files(remote)


@pytest.mark.parametrize(("parent", "merge", "unstable", "expected", "filed"), [
    (False, True, True, "introduced by #4716", True),
    (True, True, True, "predates #4716", True),
    (False, False, True, "appeared after #4716", True),
    (False, True, False, "introduced and since fixed", False),
    (True, True, False, "predates #4716, since fixed", False),
    (True, False, False, "fixed by #4716", False),
])
def test_only_what_unstable_shows_is_filed_and_each_build_names_the_verdict(parent, merge, unstable, expected, filed):
    builds = {"parent": parent, "merge": merge, "unstable": unstable}
    assert verdict(builds, "#4716") == expected
    assert files({"builds": builds}) is filed


def test_a_sanitizer_finding_on_unstable_alone_names_no_merge():
    # Only unstable is built with ASan: fuzzer#55 read "appeared after #5153" for a bug older than 7.2.
    builds = {"parent": False, "merge": False, "unstable": True}
    assert verdict(builds, "#5153", sanitizer=True) == "shown by ASan on unstable, the one build with it"
    assert verdict({**builds, "merge": True}, "#5153", sanitizer=True) == "introduced by #5153"


def _report(*results: dict) -> dict:
    return {"outcome": {"component_results": list(results)}}


def test_findings_are_the_candidates_crashes_and_failed_checks(tmp_path):
    report = _report(
        {"component_id": "seq", "status": "FAIL", "summary": "the replica's digest differs after 12 commands",
         "diagnostics": {"reason": "replica-diverged"}},
        {"component_id": "seq2", "status": "FAIL", "summary": "crashed",
         "diagnostics": {"crashes": {"candidate": "signal 11 in lsetCommand", "parent": "signal 6 in other"}}},
        {"component_id": "seq3", "status": "ERROR", "diagnostics": {"reason": "unexplained-difference"}},
    )
    found = findings(report, tmp_path)
    assert sorted((f["rule"], f["detail"]) for f in found.values()) == [
        ("check", "replica-diverged: the replica's digest differs after 12 commands"),
        ("crash", "crash: signal 11 in lsetCommand"),
    ]
    # Numbers and addresses do not change a signature.
    again = findings(_report({"component_id": "seq", "status": "FAIL", "diagnostics": {"reason": "replica-diverged"},
                              "summary": "the replica's digest differs after 13 commands"}), tmp_path)
    assert set(again) < set(found)


def test_without_a_named_crash_the_candidates_logs_are_scanned(tmp_path):
    (tmp_path / "data").mkdir()
    (tmp_path / "data" / "7-valkey-0.log").write_text(
        "==9==ERROR: AddressSanitizer: heap-use-after-free on address 0x6020\n"
        "    #0 0x55d in lsetCommand t_list.c:10\n"
        "SUMMARY: AddressSanitizer: heap-use-after-free t_list.c:10 in lsetCommand\n")
    (tmp_path / "parent.server.log").write_text("crashed by signal: 11\n")
    found = list(findings(_report(), tmp_path).values())
    assert [f["detail"] for f in found] == [
        "Sanitizer failure: SUMMARY: AddressSanitizer: heap-use-after-free t_list.c:10 in lsetCommand"]
    assert found[0]["lines"][0].startswith("==9==ERROR: AddressSanitizer")


def test_the_watchdogs_stack_trace_is_no_crash(tmp_path):
    # fuzzer-walk #153: CONFIG SET watchdog-period makes the server log every thread's stack and carry on.
    watchdog = ("signal-handler (1794568388) \n--- WATCHDOG TIMER EXPIRED ---\n\n------ STACK TRACE ------\nEIP:\n"
                "/usr/lib/libc.so.6(+0xb4792) [0x7aa258ab4792]\n\n26222 io_thd_3\n"
                "/usr/lib/libc.so.6(pthread_mutex_lock+0xb4) [0x7aa258aaf6f4]\n\n"
                "------ STACK TRACE DONE ------\nsignal-handler (1794568388) --------\n")
    (tmp_path / "candidate.server.log").write_text(watchdog)
    assert findings(_report(), tmp_path) == {}
    # A real crash around the watchdog's section is still caught.
    (tmp_path / "candidate.server.log").write_text(watchdog + "=== VALKEY BUG REPORT START: Cut & paste ===\n")
    (finding,) = findings(_report(), tmp_path).values()
    assert finding["rule"] == "crash"


def test_a_log_excerpt_cut_inside_the_watchdogs_section_is_no_crash(tmp_path):
    # fuzzer-walk #164: valkey.observer.log keeps only a log's last lines, so its excerpt can open inside a
    # watchdog section, past the header the section regex needs.
    remnant = ("/usr/lib/libc.so.6(pthread_cond_wait+0x197) [0x79588d6ab147]\n\n7/7 expected stacktraces.\n\n"
               "------ STACK TRACE DONE ------\n3800:signal-handler (1794691385) --------\n")
    (tmp_path / "trace-log.valkey-0.log").write_text(remnant)
    assert findings(_report(), tmp_path) == {}
    # A crash report's own trace, cut the same way, stays a crash.
    (tmp_path / "trace-log.valkey-0.log").write_text(
        "Valkey crashed by signal: 11\n------ STACK TRACE ------\nEIP:\n./valkey-server *:7000(lsetCommand+0x1a)[0x5]\n"
        "------ STACK TRACE DONE ------\n")
    (finding,) = findings(_report(), tmp_path).values()
    assert finding["detail"] == "Node crash or assertion: crashed by signal: 11 in lsetCommand"


def test_a_log_names_its_crash_by_summary_assertion_or_signal():
    leak = ("SUMMARY: AddressSanitizer: 64 byte(s) leaked in 1 allocation(s).\n"
            "Direct leak of 64 byte(s)\n    #0 0x1 in malloc\n    #1 0x2 in ztrymalloc_usable\n    #2 0x3 in sdsnew\n")
    assert log_cause(leak) == "SUMMARY: AddressSanitizer: leak from sdsnew"
    # As in valkey-json's: past the library frames to the module's own, and the same however much leaked.
    json = ("SUMMARY: AddressSanitizer: 4797 byte(s) leaked in 36 allocation(s).\n    #0 0x1 in malloc\n"
            "    #1 0x2 in dom_alloc(unsigned long)\n    #2 0x3 in rapidjson::GenericMember<X>* rapidjson::Realloc<Y>\n"
            "    #3 0x4 in merge_values(rapidjson::GenericValue<X> const&)\n")
    assert log_cause(json) == "SUMMARY: AddressSanitizer: leak from merge_values"
    assert log_cause(json.replace("4797", "404")) == log_cause(json)
    assert log_cause("=== ASSERTION FAILED ===\n==> t_list.c:10 'x' is not true\n") == \
        "assertion failed: ==> t_list.c:10 'x' is not true"
    assert log_cause("valkey crashed by signal: 11, si_code: 1\nEIP:\n./valkey-server *:7000(lsetCommand+0x1a)[0x5]\n") \
        == "crashed by signal: 11 in lsetCommand"
    # An abort's EIP is pthread_kill (or raise/abort) on every build: the frame past the machinery names it,
    # so two aborts elsewhere are two findings (fuzzer-walk #87).
    abort = ("valkey crashed by signal: 6, si_code: -6\nEIP:\nlibc.so.6(pthread_kill+0x11c) [0x7f1]\n\n"
             "libc.so.6(raise+0x16) [0x7f2]\nlibc.so.6(abort+0xd3) [0x7f3]\n"
             "libsearch.so(FTDebugCmd+0x34) [0x7f4]\n")
    assert log_cause(abort) == "crashed by signal: 6 in FTDebugCmd"
    machinery = "valkey crashed by signal: 6, si_code: -6\nEIP:\nlibc.so.6(pthread_kill+0x11c) [0x7f1]\n"
    assert log_cause(machinery) == "crashed by signal: 6 in pthread_kill"
    assert log_cause("nothing\n") is None


EXPERIMENT = """\
id: proposed.lset
deployment: {modes: [standalone]}
components:
  - use: valkey.action.commands
    id: compared
    config:
      compare_with: {$ref: artifacts.parent.binary}
      server_config: {list-max-listpack-size: 4}
      commands:
        - {command: [RPUSH, l, a], expect: {equals: 1}}
        - {command: [LSET, l, 9223372036854775807, x], expect_difference: true, expect: {error: "out of range"}}
  - use: valkey.action.commands
    id: plain
    config:
      commands: [{command: [PING]}]
  - use: valkey.action.commands
    id: module
    config:
      modules: [{$ref: artifacts.module.path}]
      modules_parent: [{$ref: artifacts.module_parent.path}]
      commands: [{command: [PING]}]
required_evidence: [{evidence_id: valkey.command.sequence, source: compared}]
"""


def test_the_template_turns_every_check_on_where_a_sequence_compares_two_builds():
    doc = yaml.safe_load(with_checks(EXPERIMENT))
    assert CHECKS == {
        "variants": True, "replica": True, "acl": True, "concurrency": 4, "compat": True, "faults": True}
    # A module's two builds load into one Valkey: every check but compat, which compares two Valkey builds.
    module_checks = {"variants": True, "replica": True, "acl": True, "concurrency": 4, "faults": True}
    assert [c["config"].get("checks") for c in doc["components"]] == [CHECKS, None, module_checks]
    assert doc["components"][0]["config"]["compare_with"] == {"$ref": "artifacts.parent.binary"}


def test_a_valkey_test_module_runs_no_concurrency_or_replica_check():
    # valkey #5159: blockedclient's postponed_unmatched_free frees its one global context; four clients freed it twice.
    # valkey #3911: basics' test.call_argv_s writes without replicating, and the replica diverged (fuzzer#60).
    doc = yaml.safe_load(with_checks(EXPERIMENT, test_module=True))
    checks = [c["config"].get("checks") for c in doc["components"]]
    assert [c is None or "concurrency" in c or "replica" in c or "faults" in c for c in checks] == [False, True, False]
    assert checks[0] == {key: value for key, value in CHECKS.items() if key not in ("concurrency", "replica", "faults")}


def test_a_plain_sequence_replays_as_valkey_cli_steps():
    single = EXPERIMENT.split("  - use: valkey.action.commands\n    id: plain")[0]
    doc = {"experiment": {"id": "proposed.lset"}}
    assert cli_steps(doc, {"proposed.lset.yaml": single}, "") == [
        "valkey-server --port 6379 --list-max-listpack-size 4 &",
        "valkey-cli -p 6379 RPUSH l a",
        "valkey-cli -p 6379 LSET l 9223372036854775807 x",
    ]
    assert cli_steps(doc, {"proposed.lset.yaml": EXPERIMENT}, "") is None  # three sequences
    raw = single.replace("{command: [RPUSH, l, a], expect: {equals: 1}}", "{raw: \"PING\\r\\n\", connection: r}")
    assert cli_steps(doc, {"proposed.lset.yaml": raw}, "") is None
    assert cli_steps({"experiment": {"id": "valkey.forkless-save"}}, {}, "") is None


def test_an_issue_shows_each_build_the_scenario_and_an_upstream_draft():
    finding = {"rule": "crash", "detail": "crash: signal 11 in lsetCommand", "lines": ["crashed by signal: 11"],
               "builds": {"parent": False, "merge": True, "unstable": True}, "verdict": "introduced by #4716"}
    single = EXPERIMENT.split("  - use: valkey.action.commands\n    id: plain")[0]
    scenario = "seed: 1\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n"
    context = {"doc": yaml.safe_load(scenario), "scenario": scenario, "experiment": single,
               "experiments": {"proposed.lset.yaml": single}, "module": None, "unstable": "c" * 40,
               "module_head": "", "tests_url": "https://github.com/o/a/tree/walk-state/tests/valkey/4716-bbbbbbbbb"}
    content = render_issue(finding, _merge(), context)("<!-- m -->", 1)
    assert content.title == "[fuzzer-walk] crash: signal 11 in lsetCommand"
    body = content.body
    assert body.startswith("<!-- m -->\n<!-- valkey-ci-agent:fuzzer-walk:occurrences:1 -->")
    assert "| parent | `aaaaaaaaaaaa` | no |" in body and "| merge, valkey-io/valkey#4716 | `bbbbbbbbbbbb` | yes |" in body
    assert "| latest unstable (on Valkey unstable with ASan) | `cccccccccccc` | yes |" in body
    assert ("Introduced by #4716: [valkey-io/valkey#4716](https://github.com/valkey-io/valkey/pull/4716) Fix LSET "
            "(#4716) (commit [`bbbbbbbbbbbb`](https://github.com/valkey-io/valkey/commit/" + "b" * 40 + "))") in body
    assert scenario in body and "crashed by signal: 11" in body
    draft = body.split("### Upstream report (draft)")[1]
    assert "**Title:** crash: signal 11 in lsetCommand" in draft
    assert "**Affected builds:** merge, valkey-io/valkey#4716 `bbbbbbbbbbbb`, latest unstable" in draft
    assert "**Since:** introduced by #4716" in draft
    assert "valkey-cli -p 6379 LSET l 9223372036854775807 x" in draft
    assert "4716-bbbbbbbbb" in render_issue(finding, _merge(), context)("<!-- m -->", 2).comment


def test_a_reply_the_client_cannot_parse_is_filed_by_the_rule_with_its_raw_bytes(tmp_path):
    report = _report({"component_id": "seq", "status": "FAIL", "summary": "command 3 (GET k): unparsable reply",
                      "diagnostics": {"reason": "protocol-error", "command": 3, "raw": "$5\\r\\nab\\r\\n"}})
    (fingerprint, finding), = findings(report, tmp_path).items()
    assert (finding["rule"], finding["detail"]) == ("check", "protocol-error: command 3 (GET k): unparsable reply")
    finding.update(builds={"parent": False, "merge": True, "unstable": True}, verdict="introduced by #4716")
    assert files(finding)
    scenario = "seed: 1\nexperiment: {id: valkey.forkless-save}\ndeployment: {mode: standalone}\n"
    context = {"doc": yaml.safe_load(scenario), "scenario": scenario, "experiment": "", "experiments": {},
               "module": None, "unstable": "c" * 40, "module_head": "", "tests_url": "https://t"}
    body = render_issue(finding, _merge(), context)("<!-- m -->", 1).body
    assert '"raw": "$5\\\\r\\\\nab\\\\r\\\\n"' in body.split("Key log lines:")[1]


def test_claudes_cost_is_read_from_its_stream():
    stream = "\n".join([json.dumps({"type": "system"}), json.dumps({"type": "result", "total_cost_usd": 1.25}),
                        "not json", json.dumps({"type": "result", "total_cost_usd": 0.5})])
    assert walk.claude_cost(stream) == 1.75


SINGLE = EXPERIMENT.split("  - use: valkey.action.commands\n    id: plain")[0]


def _scenario(text: str) -> dict:
    doc, _ = check_scenario(text)
    assert doc is not None
    return doc


def _walk_merge(monkeypatch, tmp_path, fuzz, *rounds, merge=None, diff="diff", diff_truncated=False, extras=None,
                counts=None, build=None, runner=None):
    """walk.run on one merge with fakes: Claude proposes each round's docs (using proposed.lset), the last again when
    asked more often, and ``fuzz`` runs them. ``extras`` collects the extra section of each round's prompt."""
    merge = merge or _merge()
    change = Change(repo=merge["repo"], pr_number=None, title="", base_sha=merge["parent"], head_sha=merge["sha"],
                    diff=diff, diff_truncated=diff_truncated)
    asked = [] if extras is None else extras

    def propose(change_, *, out_dir, runner, count, extra="", **kw):
        runner("propose", tmp_path)
        asked.append(extra)
        docs = rounds[min(len(asked), len(rounds)) - 1]
        run = ProposalRun(change=change_)
        for directory in ("scenarios", "experiments"):
            (out_dir / directory).mkdir(parents=True)
        for index, doc in enumerate(docs, 1):
            (out_dir / "scenarios" / f"{doc['scenario_id']}.yaml").write_text(_render_scenario(doc, change_))
            run.proposals.append(Proposal(index=index, rationale="", text="", scenario_id=doc["scenario_id"],
                                          file=f"scenarios/{doc['scenario_id']}.yaml",
                                          experiment=doc["experiment"]["id"]))
        (out_dir / "experiments" / "proposed.lset.yaml").write_text(SINGLE)
        run.experiments.append(ExperimentProposal(index=1, text=SINGLE, experiment_id="proposed.lset",
                                                  file="experiments/proposed.lset.yaml"))
        return run

    monkeypatch.setattr(walk, "fetch", lambda repo, sha, dest: dest)
    monkeypatch.setattr(walk, "build_valkey", build or (lambda src, asan=False, coverage=False: src / "src" / "valkey-server"))
    monkeypatch.setattr(walk, "gcov", counts or (lambda tree, path: None))
    monkeypatch.setattr(walk, "fetch_change", lambda gh, token, request: change)
    monkeypatch.setattr(walk, "load_catalog", lambda fuzzer_bin: {})
    monkeypatch.setattr(walk, "propose", propose)
    monkeypatch.setattr(walk, "fuzz", fuzz)
    publisher = MagicMock()
    publisher.upsert.side_effect = lambda repo, **kw: ("created", f"https://x/issues/{publisher.upsert.call_count}")
    cost = json.dumps({"type": "result", "total_cost_usd": 0.75})
    answer = AgentRunResult(profile="fuzzer_proposal_readonly", stdout=cost, stderr="", returncode=0,
                            prompt_sha256="", cwd="", allowed_tools="", model="", started_at="", finished_at="")
    result = walk.run(merge, gh=MagicMock(), token="t", publisher=publisher, fuzzer_repo="o/valkey-fuzzer",
                      fuzzer_dir=tmp_path, fuzzer_bin="valkey-fuzzer", heads={walk.VALKEY_REPO: "c" * 40},
                      unstable=tmp_path / "unstable", module_head=None, out=tmp_path / "out", work=tmp_path / "work",
                      tests_url="https://t",
                      runner=(lambda prompt, workdir: answer) if runner is None else runner)
    return result, publisher


def _build(run_dir: Path) -> str:
    return run_dir.name.removesuffix("-again").rsplit("-", 2)[1]


def test_a_merge_is_proven_hunted_rerun_and_filed_by_the_rule(monkeypatch, tmp_path):
    merge = _merge()
    reached = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    missed = _scenario("seed: 20\nexperiment: {id: valkey.forkless-save}\ndeployment: {mode: standalone}\n")
    crash = {"rule": "crash", "detail": "crash: signal 11 in lsetCommand", "lines": []}
    flaky = {"rule": "crash", "detail": "crash: signal 6 in other", "lines": []}
    fixed = {"rule": "check", "detail": "replica-diverged: x", "lines": []}
    # fuzzer#94: a tool's crash names ASan without the log's SUMMARY line.
    asan = {"rule": "crash", "detail": "crash: AddressSanitizer: SEGV", "lines": []}
    calls, dirs = [], []

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        again = run_dir.name.endswith("-again")
        build = _build(run_dir)
        calls.append((doc["scenario_id"], build, seed, again, Path(candidate["server"]).parts[-3]))
        dirs.append((seed == doc["seed"], experiment_dir.name))
        if doc["scenario_id"] == missed["scenario_id"]:
            return {"status": "ERROR", "reason": "unreached-change", "reached": False, "parent_exited": False,
                    "reached_commands": set(), "found": {}}
        found = {}
        if build in ("merge", "unstable") and seed == 11:
            found["c"] = crash
        if build == "unstable" and seed == 12 and not again:
            found["f"] = flaky
        if build == "parent" and seed == 10:
            found["p"] = fixed
        if build == "unstable" and seed == 12:
            found["a"] = asan
        return {"status": "PASS" if build != "unstable" else "ERROR", "reached": build == "merge",
                "reason": "unreached-change" if build == "unstable" and seed == 10 else None,
                "reached_commands": {("lset", 1), ("lset", 2)} if build == "merge" else {("lset", 2)},
                "parent_exited": False, "found": found}

    result, publisher = _walk_merge(monkeypatch, tmp_path, fuzz, (reached, missed), merge=merge)

    assert "error" not in result
    assert (result["proposed"], result["proven"], result["hunted"], result["dropped"]) == (2, 1, 2, 0)
    assert result["recall"] is True and result["cost_usd"] == 0.75 and result["unstable"] == "c" * 40
    by_detail = {f["detail"]: f for f in result["findings"]}
    assert by_detail[crash["detail"]]["verdict"] == "introduced by #4716"
    assert by_detail[crash["detail"]]["builds"] == {"parent": False, "merge": True, "unstable": True}
    assert by_detail[crash["detail"]]["issue"] == "https://x/issues/1"
    # Not on the rerun: recorded, not filed. On the parent only: the merge fixed it.
    assert by_detail[flaky["detail"]]["verdict"] == "not reproduced" and by_detail[flaky["detail"]]["issue"] is None
    assert by_detail[fixed["detail"]]["verdict"] == "fixed by #4716" and by_detail[fixed["detail"]]["issue"] is None
    # On unstable alone, the one build with ASan: not when it appeared.
    assert by_detail[asan["detail"]]["verdict"] == "shown by ASan on unstable, the one build with it"
    assert by_detail[asan["detail"]]["issue"] == "https://x/issues/2"
    # Command 1 reached the change at the merge and no longer does on unstable.
    regressed = next(f for f in result["findings"] if f["rule"] == "regressed-fix")
    assert regressed["verdict"] == "the fix of #4716 regressed" and regressed["issue"] == "https://x/issues/3"
    assert regressed["detail"].endswith("(commands lset 1)")
    assert [c.kwargs["idempotency_key"] for c in publisher.upsert.call_args_list] == [merge["sha"]] * 3
    # Each build runs against its own: the merge against the parent, unstable from the run's build.
    test = reached["scenario_id"]
    assert (test, "merge", 10, False, "merge") in calls and (test, "unstable", 12, False, "unstable") in calls
    # The checks run at the test's own seed; the hunt's further seeds run without them.
    assert set(dirs) == {(True, "experiments"), (False, "experiments-plain")}
    assert (test, "unstable", 11, True, "unstable") in calls and (test, "merge", 11, False, "merge") in calls
    folder = tmp_path / "out" / merge_folder(merge)
    # The missed test ran to its end, so it hunts and is kept, though it proves nothing.
    assert sorted(p.relative_to(folder).as_posix() for p in folder.rglob("*") if p.is_file()) == sorted([
        "experiments/proposed.lset.yaml", "result.json", f"scenarios/{test}.yaml",
        f"scenarios/{missed['scenario_id']}.yaml"])
    assert json.loads((folder / "result.json").read_text()) == result


def test_a_signal_crash_whose_symbol_drifts_across_builds_is_one_crash(monkeypatch, tmp_path):
    # fuzzer#162: the same NULL free crashed every build, but the EIP named callReplyGetPrivateData on unstable
    # and RM_FreeCallReply on 2023's builds, so it fingerprinted apart and read as "appeared after" the merge.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    new_name = {"rule": "crash", "detail": "crash: crashed by signal: 11 in callReplyGetPrivateData", "lines": []}
    old_name = {"rule": "crash", "detail": "crash: crashed by signal: 11 in RM_FreeCallReply", "lines": []}

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        build = _build(run_dir)
        found = {"new": new_name} if build == "unstable" else {"old": old_name}
        return {"status": "PASS", "reason": None, "reached": build == "merge", "parent_exited": False,
                "reached_commands": set(), "found": found}

    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    crashes = [f for f in result["findings"] if f["rule"] == "crash"]
    assert [f["builds"] for f in crashes] == [{"parent": True, "merge": True, "unstable": True}]
    assert crashes[0]["verdict"] == "predates #4716"


def test_a_finding_is_filed_under_its_own_repositorys_fingerprint(monkeypatch, tmp_path):
    # fuzzer-walk #61, #72, #87: "crashed by signal: 11" names no function, so a core Valkey crash
    # fingerprinted the same as a valkey-search one and commented on its issue instead of filing its own.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    crash = {"rule": "crash", "detail": "crash: crashed by signal: 11", "lines": []}

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": _build(run_dir) == "merge", "parent_exited": False,
                "reached_commands": set(), "found": {"raw": crash} if _build(run_dir) == "unstable" else {}}

    result, publisher = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    (call,) = publisher.upsert.call_args_list
    assert call.kwargs["fingerprint"] == walk.filed_fingerprint("valkey-io/valkey", "raw")
    assert call.kwargs["fingerprint"] != walk.filed_fingerprint("valkey-io/valkey-search", "raw")
    # The finding keeps its raw fingerprint: crash_matches and the state's dedup read it across builds.
    assert [f["fingerprint"] for f in result["findings"]] == ["raw"]

    # An issue filed before the salting is adopted only when its merge is in the same repository.
    search = SimpleNamespace(number=61, body="<!-- valkey-ci-agent:fuzzer-walk:raw -->\n"
                             "[valkey-io/valkey-search#1394](https://github.com/valkey-io/valkey-search/pull/1394)")
    core = SimpleNamespace(number=90, body="<!-- valkey-ci-agent:fuzzer-walk:raw -->\n"
                           "[valkey-io/valkey#4574](https://github.com/valkey-io/valkey/pull/4574)")
    assert walk.adopt_unsalted("valkey-io/valkey", "raw")([search, core]) == 90
    assert walk.adopt_unsalted("valkey-io/valkey-search", "raw")([search, core]) == 61
    assert walk.adopt_unsalted("valkey-io/valkey", "other")([search, core]) is None


def test_claude_cut_off_by_its_timeout_answers_in_the_same_session(monkeypatch, tmp_path):
    # valkey-search #1650: Claude read the change for 50 minutes, timed out, and everything it read was lost.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    prompts = []

    def runner(prompt, workdir):
        prompts.append(prompt)
        cut = len(prompts) == 1
        stream = [json.dumps({"type": "system", "subtype": "init", "session_id": "s-1"})]
        if not cut:
            stream.append(json.dumps({"type": "result", "total_cost_usd": 0.5}))
        return AgentRunResult(profile="fuzzer_proposal_readonly", stdout="\n".join(stream),
                              stderr="timeout after 3000s" if cut else "", returncode=int(cut), prompt_sha256="",
                              cwd="", allowed_tools="", model="", started_at="", finished_at="")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": set(), "found": {}}

    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,), runner=runner)
    assert prompts[:2] == ["propose", walk.TIME_UP_PROMPT]
    assert result["cost_usd"] >= 0.5


def test_claude_cut_off_at_the_output_token_maximum_answers_smaller_in_the_same_session(monkeypatch, tmp_path):
    # valkey #2146: the answer ran past the API's output token maximum on every walk, even on the prompt that
    # bounds the answer, and everything Claude read was lost each time.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    prompts = []

    def runner(prompt, workdir):
        prompts.append(prompt)
        cut = len(prompts) == 1
        stream = [json.dumps({"type": "system", "subtype": "init", "session_id": "s-1"})]
        if cut:
            stream.append(json.dumps({"type": "result", "subtype": "error",
                                      "result": "API Error: Claude's response exceeded the 64000 output token "
                                                "maximum.", "total_cost_usd": 0.25}))
        else:
            stream.append(json.dumps({"type": "result", "total_cost_usd": 0.5}))
        return AgentRunResult(profile="fuzzer_proposal_readonly", stdout="\n".join(stream),
                              stderr="", returncode=int(cut), prompt_sha256="",
                              cwd="", allowed_tools="", model="", started_at="", finished_at="")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": set(), "found": {}}

    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,), runner=runner)
    assert prompts[:2] == ["propose", walk.OVERFLOW_PROMPT]
    assert result["cost_usd"] >= 0.75


def test_the_smaller_answer_an_overflow_asks_for_gets_time_to_write(monkeypatch, tmp_path):
    # valkey #2146 once more: writing the answer is what overflowed, so the time-up's 600s cut the smaller
    # answer off too. The re-ask gets OVERFLOW_TIMEOUT_S, time to write anew, not TIME_UP_TIMEOUT_S.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    asks = []

    def run_agent(profile, prompt, *, cwd=None, timeout=None, resume=None, **kw):
        asks.append((prompt, timeout, resume))
        cut = len(asks) == 1
        stream = [json.dumps({"type": "system", "subtype": "init", "session_id": "s-1"})]
        if cut:
            stream.append(json.dumps({"type": "result", "subtype": "error",
                                      "result": "API Error: Claude's response exceeded the 64000 output token "
                                                "maximum.", "total_cost_usd": 0.25}))
        else:
            stream.append(json.dumps({"type": "result", "total_cost_usd": 0.5}))
        return AgentRunResult(profile=profile, stdout="\n".join(stream), stderr="", returncode=int(cut),
                              prompt_sha256="", cwd="", allowed_tools="", model="", started_at="", finished_at="")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": set(), "found": {}}

    monkeypatch.setattr(walk, "run_agent", run_agent)
    _walk_merge(monkeypatch, tmp_path, fuzz, (test,), runner=False)
    assert [(prompt, timeout, bool(resume)) for prompt, timeout, resume in asks[:2]] == [
        ("propose", None, False), (walk.OVERFLOW_PROMPT, walk.OVERFLOW_TIMEOUT_S, True)]


def test_a_decline_without_claudes_reason_says_why_nothing_validated(monkeypatch, tmp_path):
    # 76 merges declined as "no proposed test validated" alone: the validator's errors stayed in
    # proposals.json, so a check misfiring on every proposal would never show in PROGRESS.md.
    merge = _merge()
    change = Change(repo=merge["repo"], pr_number=None, title="", base_sha=merge["parent"], head_sha=merge["sha"],
                    diff="diff")

    def propose(change_, *, out_dir, runner, count, extra="", **kw):
        run = ProposalRun(change=change_)
        for directory in ("scenarios", "experiments"):
            (out_dir / directory).mkdir(parents=True)
        run.proposals.append(Proposal(index=1, rationale="", text="", scenario_id="ai-1",
                                      error="scenario references artifacts.module.path but no module is built"))
        return run

    monkeypatch.setattr(walk, "fetch", lambda repo, sha, dest: dest)
    monkeypatch.setattr(walk, "build_valkey", lambda src, asan=False, coverage=False: src / "src" / "valkey-server")
    monkeypatch.setattr(walk, "fetch_change", lambda gh, token, request: change)
    monkeypatch.setattr(walk, "load_catalog", lambda fuzzer_bin: {})
    monkeypatch.setattr(walk, "propose", propose)
    answer = AgentRunResult(profile="fuzzer_proposal_readonly", stdout="", stderr="", returncode=0,
                            prompt_sha256="", cwd="", allowed_tools="", model="", started_at="", finished_at="")
    result = walk.run(merge, gh=MagicMock(), token="t", publisher=MagicMock(), fuzzer_repo="o/valkey-fuzzer",
                      fuzzer_dir=tmp_path, fuzzer_bin="valkey-fuzzer", heads={walk.VALKEY_REPO: "c" * 40},
                      unstable=tmp_path / "unstable", module_head=None, out=tmp_path / "out", work=tmp_path / "work",
                      tests_url="https://t", runner=lambda prompt, workdir: answer)
    assert result["outcome"] == "declined"
    assert result["reason"] == ("no proposed test validated: scenario references artifacts.module.path "
                                "but no module is built")


def test_a_decline_with_nothing_proposed_and_no_reason_says_so(monkeypatch, tmp_path):
    # valkey #5810: Claude answered an empty scenarios list with no reason, so there was no dropped proposal's
    # error to name and the decline was bare again, indistinguishable from a validator misfiring.
    merge = _merge()
    change = Change(repo=merge["repo"], pr_number=None, title="", base_sha=merge["parent"], head_sha=merge["sha"],
                    diff="diff")

    def propose(change_, *, out_dir, runner, count, extra="", **kw):
        for directory in ("scenarios", "experiments"):
            (out_dir / directory).mkdir(parents=True)
        return ProposalRun(change=change_)

    monkeypatch.setattr(walk, "fetch", lambda repo, sha, dest: dest)
    monkeypatch.setattr(walk, "build_valkey", lambda src, asan=False, coverage=False: src / "src" / "valkey-server")
    monkeypatch.setattr(walk, "fetch_change", lambda gh, token, request: change)
    monkeypatch.setattr(walk, "load_catalog", lambda fuzzer_bin: {})
    monkeypatch.setattr(walk, "propose", propose)
    answer = AgentRunResult(profile="fuzzer_proposal_readonly", stdout="", stderr="", returncode=0,
                            prompt_sha256="", cwd="", allowed_tools="", model="", started_at="", finished_at="")
    result = walk.run(merge, gh=MagicMock(), token="t", publisher=MagicMock(), fuzzer_repo="o/valkey-fuzzer",
                      fuzzer_dir=tmp_path, fuzzer_bin="valkey-fuzzer", heads={walk.VALKEY_REPO: "c" * 40},
                      unstable=tmp_path / "unstable", module_head=None, out=tmp_path / "out", work=tmp_path / "work",
                      tests_url="https://t", runner=lambda prompt, workdir: answer)
    assert result["outcome"] == "declined"
    assert result["reason"] == "no proposed test validated: Claude proposed no scenario and gave no reason"


def test_a_test_whose_expectation_both_builds_violate_hunts_and_keeps_what_it_expected(monkeypatch, tmp_path):
    # valkey-bloom #110 (fuzzer#69): both builds broke a correct expectation, BF.CARD at least 140, a bug older
    # than the merge; the test was dropped unseen, and never ran on unstable.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    summary = "expectations both builds violate alike, so they are not about the change: 34 (BF.CARD k9)"
    ran = []

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        ran.append(_build(run_dir))
        return {"status": "ERROR", "reason": "expect-disputed", "reached": False, "parent_exited": False,
                "reached_commands": set(), "found": {}, "summary": summary}

    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    assert (result["hunted"], result["dropped"]) == (1, 0) and "unstable" in ran
    assert {"scenario": test["scenario_id"], "build": "merge", "reason": "expect-disputed",
            "summary": summary} in result["recorded"]


def test_a_test_skipped_as_unsupported_is_dropped_and_its_reason_shown(monkeypatch, tmp_path):
    # valkey #5110: the forkless experiments set a config current Valkey renamed, and every test skipped unseen.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    summary = "required capability 'build' is unsupported"

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "SKIP_UNSUPPORTED", "reason": None, "reached": False, "parent_exited": False,
                "reached_commands": set(), "found": {}, "summary": summary}

    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    assert (result["hunted"], result["dropped"]) == (0, 1)
    assert walk._summary(_merge(), result, "now")["skipped"] == {"count": 1, "reason": summary}


def test_a_merge_whose_every_test_dropped_on_an_error_is_an_error_not_tested(monkeypatch, tmp_path):
    # valkey-search #49, #57, #63, #64, 1d8e30e25: every test errored at the probe ("Server aborting", the
    # ASan build cannot load the old module), none skipped as unsupported, and each merge was recorded
    # "tested" with hunted 0 — done forever with nothing run, until a redo rule named the day's cause. An
    # error instead: the merge is retried, and one that keeps dropping is given up under "Given up".
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    reason = ("runner execution failed during action.run: RunnerError: action 'acl' returned ERROR: the "
              "candidate build (...) does not start with {...}: probe server exited: Can't load module from "
              "/w/merge/libsearch.so: module initialization failed. Server aborting.")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "ERROR", "reason": None, "reached": False, "parent_exited": False,
                "reached_commands": set(), "found": {}, "summary": reason}

    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    assert (result["hunted"], result["dropped"]) == (0, 1)
    assert result["error"].startswith("every test was dropped: ") and "Server aborting" in result["error"]


def test_a_skip_reasons_rejected_directive_survives_in_the_summary():
    # valkey #2777/#2986: the rejected config sits at the tail of the FATAL CONFIG error, past the capability
    # prefix, so a 200-char cut dropped the ">>> 'name'" and PROGRESS.md read uselessly "...at line ".
    reason = (
        "required capability 'save-behavior-support' is unsupported: default: build rejects startup "
        "configuration: *** FATAL CONFIG FILE ERROR (Version 255.255.255) *** Reading the configuration file, "
        "at line 11 >>> 'cluster-config-save-behavior sync' Bad directive or wrong number of arguments"
    )
    result = {"recorded": [{"scenario": "s", "status": "SKIP_UNSUPPORTED", "reason": reason}]}
    assert "cluster-config-save-behavior" in walk._summary(_merge(), result, "now")["skipped"]["reason"]


def test_a_skip_reason_led_by_a_long_log_path_keeps_its_directive():
    # valkey #1252: a provision error leads with the instance's log path, so a plain [:300] stopped inside it
    # and the rejected directive at the tail was lost; the head and the tail are both kept.
    reason = (
        "the run could not start: runner execution failed during deployment.provision: LocalDeploymentError: "
        "Instance valkey-0 failed to start within 60s (process output from /home/runner/work/valkey-ci-agent/"
        "valkey-ci-agent/walk-work/runs/ai-d5812612ef67-merge-7101/artifacts/data/logs/7101-dae728eb-valkey-0"
        ".stdio.log: | *** FATAL CONFIG FILE ERROR (Version 255.255.255) *** | Reading the configuration file, "
        "at line 18 | >>> 'cluster-replica-no-failover \"if-empty\"' | argument must be 'yes' or 'no')"
    )
    result = {"recorded": [{"scenario": "s", "status": "SKIP_UNSUPPORTED", "reason": reason}]}
    kept = walk._summary(_merge(), result, "now")["skipped"]["reason"]
    assert "cluster-replica-no-failover" in kept and len(kept) <= 300


def test_the_same_commands_unreached_on_both_builds_is_no_regressed_fix(monkeypatch, tmp_path):
    # valkey-json #123: its test reached the change on 24 commands at the merge and on unstable, with the same few
    # marked commands unreached on both, and was filed as a regressed fix.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "ERROR", "reason": "unreached-change", "reached": True, "parent_exited": False,
                "reached_commands": {("compared", index) for index in range(24)}, "found": {}}

    result, publisher = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    assert result["proven"] == 1 and result["findings"] == []
    publisher.upsert.assert_not_called()


def test_a_change_that_still_replies_as_at_the_merge_is_no_regressed_fix(monkeypatch, tmp_path):
    # valkey-search #1287 (fuzzer#68): unstable replied to the marked FT.SEARCH as the merge did; the parent, whose
    # order is no order, happened to reply alike on unstable's run, so the change looked lost.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    scored = {("search", 23): {"reply": [3, "p:1", "p:3", "p:2"]}}

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        merge = _build(run_dir) == "merge"
        return {"status": "PASS" if merge else "ERROR", "reason": None if merge else "unreached-change",
                "reached": merge, "parent_exited": False, "found": {},
                "reached_commands": {("search", 23)} if merge else set(), "replies": scored}

    result, publisher = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    assert result["proven"] == 1 and result["findings"] == []
    publisher.upsert.assert_not_called()


def test_a_change_the_merge_got_wrong_is_no_regressed_fix(monkeypatch, tmp_path):
    # valkey-search #872 (fuzzer#82): the merge broke a suffix search the parent got right, its replies violating
    # their expect, and unstable fixed it again: the change is gone from unstable, but it was no fix.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        merge = _build(run_dir) == "merge"
        return {"status": "FAIL" if merge else "ERROR", "reason": None if merge else "unreached-change",
                "reached": merge, "parent_exited": False, "found": {},
                "reached_commands": {("suffix", 5), ("suffix", 6)} if merge else set(),
                "violating_commands": {("suffix", 5), ("suffix", 6)} if merge else set(),
                "replies": {("suffix", 5): {"reply": [0]}} if merge else {("suffix", 5): {"reply": [1, "doc:2"]}}}

    result, publisher = _walk_merge(monkeypatch, tmp_path, fuzz, (test,))
    assert result["proven"] == 1 and result["findings"] == []
    publisher.upsert.assert_not_called()


def test_the_commands_violating_their_expect_are_known_by_component_and_index():
    # Tool runs count too (fuzzer#113): at valkey#2177's merge the marked cli runs differed only by crashing
    # against their expect, and without their violating list the lost difference read as a regressed fix.
    report = {"outcome": {"component_results": [
        {"component_id": "seq", "evidence": [{"evidence_id": walk.SEQUENCE_EVIDENCE, "value": {"violating": [5, 27]}}]},
        {"component_id": "old", "evidence": [{"evidence_id": walk.SEQUENCE_EVIDENCE, "value": {"reached": [1]}}]},
        {"component_id": "cli", "evidence": [{"evidence_id": walk.TOOL_RUNS_EVIDENCE, "value": {"violating": [0]}}]},
    ]}}
    assert walk.violating_commands(report) == {("seq", 5), ("seq", 27), ("cli", 0)}


def test_the_replies_of_a_runs_sequence_are_known_by_component_and_index():
    report = {"outcome": {"component_results": [
        {"component_id": "seq", "evidence": [{"evidence_id": walk.SEQUENCE_EVIDENCE, "value": {"candidate": {
            "replies": [{"index": 0, "reply": "OK"}, {"index": 1, "error": "WRONGTYPE x"}]}}}]},
        {"component_id": "tools", "evidence": [{"evidence_id": walk.TOOL_RUNS_EVIDENCE, "value": {}}]},
    ]}}
    assert walk.sequence_replies(report) == {("seq", 0): {"reply": "OK"}, ("seq", 1): {"error": "WRONGTYPE x"}}


def test_a_finding_of_several_tests_is_one_line_per_merge():
    merge = _merge()
    same = {"rule": "regressed-fix", "verdict": "the fix of #4716 regressed", "issue": "https://x/issues/40",
            "fingerprint": "f1"}
    other = {"rule": "crash", "verdict": "introduced by #4716", "issue": None, "fingerprint": "f2"}
    planned = {"repo": walk.VALKEY_REPO, "merges": [merge], "skipped": [], "pointer": {}}
    state = update(initial_state(walk.VALKEY_REPO), planned, [_result(merge, findings=[same, other, same, same])],
                   now=NOW)
    assert state["done"][merge["sha"]]["findings"] == [
        {key: f[key] for key in ("rule", "verdict", "issue")} for f in (same, other)]


def _workflow() -> dict:
    # BaseLoader keeps the literal `on` key and every scalar as a string.
    return yaml.load(Path(".github/workflows/fuzzer-walk.yml").read_text(encoding="utf-8"), Loader=yaml.BaseLoader)


def test_the_workflow_is_dispatched_per_repository_by_name_and_never_overlaps_itself():
    workflow = _workflow()
    # The fork's main dispatches it, once per repository; it has no schedule of its own.
    assert list(workflow["on"]) == ["workflow_dispatch"]
    inputs = workflow["on"]["workflow_dispatch"]["inputs"]
    assert list(inputs) == ["repository", "max"] and inputs["max"]["default"] == "20"
    assert inputs["repository"]["options"] == list(walk.NAMES) and inputs["repository"]["default"] == "valkey"
    assert workflow["concurrency"] == {"group": "fuzzer-walk-${{ inputs.repository || 'valkey' }}",
                                       "cancel-in-progress": "false"}
    assert workflow["env"]["NAME"] == "${{ inputs.repository || 'valkey' }}"
    assert workflow["permissions"] == {}
    assert workflow["jobs"]["plan"]["if"] == "github.repository_owner != 'valkey-io'"
    planning = next(s for s in workflow["jobs"]["plan"]["steps"] if s.get("name") == "Plan the run")["run"]
    assert '--repo "${NAME}" --state "walk-state/state/${NAME}.json"' in planning


def test_the_workflow_walks_each_merge_in_its_own_job_and_records_the_run():
    jobs = _workflow()["jobs"]
    assert list(jobs) == ["plan", "heads", "walk", "model", "record"]
    matrix = jobs["walk"]["strategy"]
    assert (matrix["fail-fast"], matrix["max-parallel"]) == ("false", "16")
    assert jobs["walk"]["permissions"] == {"contents": "read", "id-token": "write"}
    step = next(s for s in jobs["walk"]["steps"] if s.get("name") == "Walk the merge")
    # The uploads after it still run when it times out, so the run counts an attempt.
    assert int(step["timeout-minutes"]) < int(jobs["walk"]["timeout-minutes"]) <= 360
    assert "allocator_may_return_null=1:quarantine_size_mb=16" == step["env"]["ASAN_OPTIONS"]
    uploads = {s["with"]["name"] for s in jobs["walk"]["steps"] if "upload-artifact" in s.get("uses", "")}
    assert "walk-test-${{ matrix.merge.sha }}" in uploads
    download = next(s for s in jobs["record"]["steps"] if s.get("name") == "Download the merges' tests and results")
    assert (download["with"]["pattern"], download["with"]["merge-multiple"]) == ("walk-test-*", "true")
    # Only the record job writes: this repository's walk-state branch, and the next run's dispatch.
    assert jobs["record"]["permissions"] == {"contents": "write", "actions": "write"}
    following = next(s for s in jobs["record"]["steps"] if s.get("name") == "Start the next run")
    assert "!cancelled()" in following["if"] and "vars.WALK_PAUSED != 'true'" in following["if"]
    assert 'gh workflow run fuzzer-walk.yml -R "${GITHUB_REPOSITORY}"' in following["run"]
    assert '"${GITHUB_REPOSITORY}" != valkey-io/*' in following["run"]
    # A 5xx from the dispatch is retried, so one bad answer from GitHub does not stall the chain.
    assert "for attempt in" in following["run"] and "&& exit 0" in following["run"]
    assert following["run"].rstrip().endswith("exit 1")
    assert all(job["permissions"].get("contents") == "read" for name, job in jobs.items() if name != "record")
    recording = next(s for s in jobs["record"]["steps"] if s.get("name") == "Record the run")["run"]
    assert '"${GITHUB_REPOSITORY}" != valkey-io/*' in recording
    assert 'walk update --remote "https://github.com/${GITHUB_REPOSITORY}.git"' in recording



def test_each_walk_run_starts_the_walks_maintenance():
    record = _workflow()["jobs"]["record"]
    names = [s.get("name") for s in record["steps"]]
    # Before the next run's dispatch, which may wait half an hour.
    assert names.index("Start the walk's maintenance") < names.index("Start the next run")
    step = record["steps"][names.index("Start the walk's maintenance")]
    following = record["steps"][names.index("Start the next run")]
    assert step["if"] == following["if"] == "${{ !cancelled() && vars.WALK_PAUSED != 'true' }}"
    # A dispatch that fails does not fail the walk.
    assert step["continue-on-error"] == "true" and step["env"] == {"GH_TOKEN": "${{ github.token }}"}
    assert '"${GITHUB_REPOSITORY}" != valkey-io/*' in step["run"]
    assert 'gh workflow run fuzzer-walk-maintain.yml -R "${GITHUB_REPOSITORY}" --ref "${GITHUB_REF_NAME}"' in step["run"]

def test_merges_before_the_fork_name_their_redis_pull_requests(tmp_path):
    repo = _repo(tmp_path, "valkey", [("Base (#12477)", "src/a.c"), ("Redis fix (#13154)", "src/b.c")])
    _commit(repo, "A single commit to get stuff building", "src/c.c", 2)
    fork = _shas(repo)[0]
    _commit(repo, "Fix LSET (#4716)", "src/d.c", 3)
    history = {m["pr"] or m["subject"]: m for m in _with_fork(fork, lambda: walk.first_parent(repo, walk.VALKEY_REPO))}
    assert history[4716]["pr_repo"] == walk.VALKEY_REPO
    assert history["A single commit to get stuff building"]["pr_repo"] == walk.VALKEY_REPO
    assert (history[13154]["pr_repo"], history[12477]["pr_repo"]) == ("redis/redis", "redis/redis")

    redis = _merge(pr=13154, pr_repo="redis/redis", subject="Redis fix (#13154)")
    assert walk._short(redis) == "redis/redis#13154" and walk._short(_merge()) == "#4716"
    finding = {"rule": "crash", "detail": "crash: x", "lines": [], "verdict": "predates redis/redis#13154",
               "builds": {"parent": True, "merge": True, "unstable": True}}
    scenario = "seed: 1\nexperiment: {id: valkey.forkless-save}\ndeployment: {mode: standalone}\n"
    context = {"doc": yaml.safe_load(scenario), "scenario": scenario, "experiment": "", "experiments": {},
               "module": None, "unstable": "c" * 40, "module_head": "", "tests_url": "u"}
    body = render_issue(finding, redis, context)("<!-- m -->", 1).body
    assert "Predates redis/redis#13154: [redis/redis#13154](https://github.com/redis/redis/pull/13154)" in body
    assert "| merge, redis/redis#13154 |" in body
    state = update(initial_state(walk.VALKEY_REPO), {"repo": walk.VALKEY_REPO, "merges": [redis], "skipped": [],
                                                     "pointer": {}}, [_result(redis)], now=NOW)
    assert "- [redis/redis#13154](https://github.com/redis/redis/pull/13154) ([tests](tests/valkey/13154-bbbbbbbbb/))" \
        in progress([state], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))


def _with_fork(fork, call):
    saved = walk.VALKEY_FORK
    walk.VALKEY_FORK = fork
    try:
        return call()
    finally:
        walk.VALKEY_FORK = saved


def test_a_run_that_could_not_start_tested_nothing(monkeypatch, tmp_path):
    # The first walk's valkey-json runs: the servers never started, and the merge read as tested.
    summary = "runner execution failed during deployment.provision: LocalDeploymentError: valkey-0 failed to start"

    def run(command, **kw):
        report = {key: None for key in ("generated_at", "scenario", "coverage", "reproducer", "provenance")}
        report.update(status="ERROR", summary=summary, outcome={"status": "ERROR", "component_results": []})
        Path(command[command.index("--output") + 1]).write_text(json.dumps(report))

    monkeypatch.setattr(walk.subprocess, "run", run)
    doc = {"scenario_id": "s", "experiment": {"id": "proposed.x"}, "deployment": {"mode": "standalone"}}
    done = walk.fuzz("valkey-fuzzer", doc, 1, candidate={"server": "/m"}, compare={"server": "/p"}, core=True,
                     experiment_dir=tmp_path / "e", run_dir=tmp_path / "r")
    assert done["unstarted"] is True and done["status"] is None
    assert done["error"] == f"the run could not start: {summary}"


def test_a_build_that_rejects_the_server_config_is_unsupported_not_unstarted(monkeypatch, tmp_path):
    # valkey #4005, #4076, #4425: an old build died on a config it does not know ('priority-subnets ...' | Bad
    # directive), and the merge erred as "could not start" on every attempt instead of skipping the test.
    summary = ("runner execution failed during deployment.provision: LocalDeploymentError: Instance valkey-0 "
               "failed to start within 30s (process output: | *** FATAL CONFIG FILE ERROR (Version 255.255.255) "
               "*** | Reading the configuration file, at line 18 | >>> 'priority-subnets \"127.0.0.0/8\"' | "
               "Bad directive or wrong number of arguments)")

    def run(command, **kw):
        report = {key: None for key in ("generated_at", "scenario", "coverage", "reproducer", "provenance")}
        report.update(status="ERROR", summary=summary, outcome={"status": "ERROR", "component_results": []})
        Path(command[command.index("--output") + 1]).write_text(json.dumps(report))

    monkeypatch.setattr(walk.subprocess, "run", run)
    doc = {"scenario_id": "s", "experiment": {"id": "proposed.x"}, "deployment": {"mode": "standalone"}}
    done = walk.fuzz("valkey-fuzzer", doc, 1, candidate={"server": "/m"}, compare={"server": "/p"}, core=True,
                     experiment_dir=tmp_path / "e", run_dir=tmp_path / "r")
    assert done["status"] == "SKIP_UNSUPPORTED" and "unstarted" not in done and "error" not in done
    assert done["found"] == {} and done["reached"] is False


def test_an_unused_module_config_exit_is_unsupported_not_unstarted(monkeypatch, tmp_path):
    # valkey-search #1778: the scenario set a search.* config the merge's module does not register, the
    # instance exited at provision with "Unused Module Configuration", and the merge erred as "could not
    # start" on every walk instead of skipping the test, as the build probe does on the same exit.
    summary = ("runner execution failed during deployment.provision: LocalDeploymentError: Instance valkey-0 "
               "exited with code 1 after 0.1s, before answering a PING (process output: | Module 'search' "
               "loaded from /w/merge/.build-release/libsearch.so | # Unused Module Configuration: search.use-"
               "coordinator | # Module Configuration detected without loadmodule directive or no ApplyConfig "
               "call: aborting)")

    def run(command, **kw):
        report = {key: None for key in ("generated_at", "scenario", "coverage", "reproducer", "provenance")}
        report.update(status="ERROR", summary=summary, outcome={"status": "ERROR", "component_results": []})
        Path(command[command.index("--output") + 1]).write_text(json.dumps(report))

    monkeypatch.setattr(walk.subprocess, "run", run)
    doc = {"scenario_id": "s", "experiment": {"id": "proposed.x"}, "deployment": {"mode": "standalone"}}
    done = walk.fuzz("valkey-fuzzer", doc, 1, candidate={"server": "/m"}, compare={"server": "/p"}, core=True,
                     experiment_dir=tmp_path / "e", run_dir=tmp_path / "r")
    assert done["status"] == "SKIP_UNSUPPORTED" and "unstarted" not in done and "error" not in done
    assert done["found"] == {} and done["reached"] is False


def test_a_dropped_tests_summary_names_where_the_runners_error_was_raised(monkeypatch, tmp_path):
    # 19 tests dropped on one day with "IndexError: list index out of range" and nothing said which index: the
    # report's error record carries the deepest frame (``at``), so the drop's reason keeps it.
    summary = "runner execution failed during action.run: IndexError: list index out of range"

    def run(command, **kw):
        report = {key: None for key in ("generated_at", "scenario", "coverage", "reproducer", "provenance")}
        report.update(status="ERROR", summary=summary, outcome={
            "status": "ERROR", "component_results": [{"component_id": "seq", "status": "ERROR"}],
            "diagnostics": {"error": {"type": "IndexError", "phase": "action.run",
                                      "at": "components/tools.py:123 in run"}}})
        Path(command[command.index("--output") + 1]).write_text(json.dumps(report))

    monkeypatch.setattr(walk.subprocess, "run", run)
    doc = {"scenario_id": "s", "experiment": {"id": "proposed.x"}, "deployment": {"mode": "standalone"}}
    done = walk.fuzz("valkey-fuzzer", doc, 1, candidate={"server": "/m"}, compare={"server": "/p"}, core=True,
                     experiment_dir=tmp_path / "e", run_dir=tmp_path / "r")
    assert done["summary"] == f"{summary} (at components/tools.py:123 in run)"


def test_a_long_summarys_head_and_tail_both_survive(monkeypatch, tmp_path):
    # Six valkey-search merges dropped whole on "the parent build (...) does not start with {...} and modules
    # ['/home/runner/wor": a plain [:300] stopped inside the module's path, losing the probe's detail at the
    # tail, which says why the server did not start.
    summary = ("runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: "
               "the parent build (/home/runner/work/valkey-ci-agent/valkey-ci-agent/unstable/src/valkey-server) "
               "does not start with {'sanitize-dump-payload': 'yes', 'enable-debug-command': 'yes'} and modules "
               "['/home/runner/work/valkey-ci-agent/valkey-ci-agent/parent/libsearch.so']: "
               "probe server exited: Module /parent/libsearch.so failed to load")

    def run(command, **kw):
        report = {key: None for key in ("generated_at", "scenario", "coverage", "reproducer", "provenance")}
        report.update(status="ERROR", summary=summary, outcome={
            "status": "ERROR", "component_results": [{"component_id": "seq", "status": "ERROR"}]})
        Path(command[command.index("--output") + 1]).write_text(json.dumps(report))

    monkeypatch.setattr(walk.subprocess, "run", run)
    doc = {"scenario_id": "s", "experiment": {"id": "proposed.x"}, "deployment": {"mode": "standalone"}}
    done = walk.fuzz("valkey-fuzzer", doc, 1, candidate={"server": "/m"}, compare={"server": "/p"}, core=True,
                     experiment_dir=tmp_path / "e", run_dir=tmp_path / "r")
    assert len(done["summary"]) <= 300 and " […] " in done["summary"]
    assert done["summary"].endswith("failed to load") and done["summary"].startswith("runner execution failed")


def test_the_walk_builds_porcupine_for_the_history_oracle(monkeypatch, tmp_path):
    # valkey 54980ece3's ai-f1548181d555: the history oracle errored every run with "porcupine is not on PATH".
    (tmp_path / "fuzzer" / "porcupine").mkdir(parents=True)
    commands = []

    def sh(command, cwd, log, env=None):
        commands.append(command)
        (tmp_path / "work" / "bin").mkdir(parents=True, exist_ok=True)

    monkeypatch.setattr(walk, "_sh", sh)
    monkeypatch.setattr(walk.shutil, "which", lambda name: "/usr/bin/go" if name == "go" else None)
    monkeypatch.setenv("PATH", "/usr/bin")
    walk.ensure_porcupine(tmp_path / "fuzzer", tmp_path / "work")
    (command,) = commands
    assert command.startswith("go -C ") and command.endswith(f"build -o {tmp_path / 'work' / 'bin' / 'porcupine'}")
    assert walk.os.environ["PATH"] == f"{tmp_path / 'work' / 'bin'}:/usr/bin"


def test_the_walk_builds_porcupine_with_absolute_paths_from_a_relative_work_dir(monkeypatch, tmp_path):
    # The walk's work dir is relative (walk-work); go -C refused it: "GOPATH entry is relative".
    (tmp_path / "fuzzer" / "porcupine").mkdir(parents=True)
    calls = []
    monkeypatch.setattr(walk, "_sh", lambda command, cwd, log, env=None: calls.append((command, env)))
    monkeypatch.setattr(walk.shutil, "which", lambda name: "/usr/bin/go" if name == "go" else None)
    monkeypatch.setenv("PATH", "/usr/bin")
    monkeypatch.chdir(tmp_path)
    walk.ensure_porcupine(Path("fuzzer"), Path("work"))
    ((command, env),) = calls
    work = (tmp_path / "work").resolve()
    assert command.endswith(f"build -o {work / 'bin' / 'porcupine'}")
    assert env == {"GOPATH": str(work / "go"), "GOCACHE": str(work / "go" / "cache")}
    assert walk.os.environ["PATH"] == f"{work / 'bin'}:/usr/bin"


def test_porcupine_already_on_path_or_without_go_is_left_alone(monkeypatch, tmp_path):
    (tmp_path / "fuzzer" / "porcupine").mkdir(parents=True)
    monkeypatch.setattr(walk, "_sh", lambda *a, **kw: pytest.fail("built anyway"))
    monkeypatch.setattr(walk.shutil, "which", lambda name: "/usr/bin/porcupine" if name == "porcupine" else None)
    walk.ensure_porcupine(tmp_path / "fuzzer", tmp_path / "work")
    monkeypatch.setattr(walk.shutil, "which", lambda name: None)
    walk.ensure_porcupine(tmp_path / "fuzzer", tmp_path / "work")
    walk.ensure_porcupine(tmp_path / "no-such-fuzzer", tmp_path / "work")


def test_a_run_suppresses_the_leaks_leaksanitizer_cannot_follow_in_valkey_json(monkeypatch, tmp_path):
    envs = []

    def run(command, **kw):
        envs.append(kw["env"])
        raise walk.subprocess.TimeoutExpired(command, 1)

    monkeypatch.setattr(walk.subprocess, "run", run)
    doc = {"scenario_id": "s", "experiment": {"id": "proposed.x"}, "deployment": {"mode": "standalone"}}
    walk.fuzz("valkey-fuzzer", doc, 1, candidate={"server": "/m"}, compare={"server": "/p"}, core=True,
              experiment_dir=tmp_path / "e", run_dir=tmp_path / "r")
    (env,) = envs
    path = env["LSAN_OPTIONS"].removeprefix("suppressions=")
    assert "leak:libjson.so" in Path(path).read_text().splitlines()


def test_the_commands_that_reached_the_change_are_read_from_the_sequence_and_tool_evidence():
    report = _report(
        {"component_id": "seq", "evidence": [{"evidence_id": "valkey.command.sequence", "value": {"reached": [3, 5]}}]},
        {"component_id": "cli", "evidence": [{"evidence_id": "valkey.tool.runs", "value": {"reached": [0]}}]},
        {"component_id": "other", "evidence": [{"evidence_id": "valkey.ledger", "value": {"reached": [9]}}]})
    assert walk.reached_commands(report) == {("seq", 3), ("seq", 5), ("cli", 0)}


# --- Coverage -------------------------------------------------------------------

DIFF = """\
diff --git a/src/t_list.c b/src/t_list.c
index 1..2 100644
--- a/src/t_list.c
+++ b/src/t_list.c
@@ -10,4 +10,5 @@ void lsetCommand(client *c) {
     long index;
-    if (getLongFromObject(c->argv[2], &index) != C_OK) return;
+    if (getRangeLongFromObjectOrReply(c, c->argv[2], LONG_MIN, LONG_MAX, &index, NULL) != C_OK)
+        return;
     robj *o = lookupKeyWrite(c->db, c->argv[1]);
@@ -40,2 +41,3 @@ void lsetCommand(client *c) {
 }
+-- not a header
\\ No newline at end of file
diff --git a/src/gone.c b/src/gone.c
deleted file mode 100644
--- a/src/gone.c
+++ /dev/null
@@ -1,2 +0,0 @@
-int gone;
---x;
diff --git a/tests/unit/type/list.tcl b/tests/unit/type/list.tcl
--- a/tests/unit/type/list.tcl
+++ b/tests/unit/type/list.tcl
@@ -1 +1,2 @@
 start_server {
+    test {LSET out of range} {}
"""


def test_a_diff_gives_each_files_added_lines_and_its_removed_count():
    added, removed = walk.diff_lines(DIFF)
    assert added == {"src/t_list.c": [11, 12, 42], "src/gone.c": [], "tests/unit/type/list.tcl": [2]}
    assert removed == {"src/t_list.c": 1, "src/gone.c": 2, "tests/unit/type/list.tcl": 0}
    # Coverage measures the added lines of C files under src/ only.
    assert walk.coverage_lines(DIFF) == {"src/t_list.c": [11, 12, 42]}


def _diff(files: int, lines: int, path: str = "src/f{}.c") -> str:
    return "".join(f"diff --git a/{path.format(i)} b/{path.format(i)}\n@@ -1 +1,{lines} @@\n" + "+x\n" * lines
                   for i in range(files))


@pytest.mark.parametrize("diff, expected", [
    (_diff(1, 4), 3),  # a few lines: the minimum
    (DIFF, 4),  # 6 changed lines in 2 files of code; the test file does not count
    (_diff(1, 4) + _diff(5, 400, "tests/unit/t{}.tcl") + _diff(2, 9, "docs/d{}.md"), 3),
    (_diff(3, 40), 3 + 120 // 50 + 2),  # more lines, more files
    (_diff(1, 249), 3 + 4),
    (_diff(20, 300), walk.MAX_TESTS),  # capped
])
def test_the_tests_asked_for_grow_with_the_changed_code(diff, expected):
    assert walk.budget(diff, walk.VALKEY_REPO) == expected


def test_coverage_counts_the_changed_lines_gcov_marks_as_code():
    counts = walk.gcov_counts((Path(__file__).parent / "fixtures" / "hyperloglog.c.gcov").read_text())
    # Lines of no code are left out; ##### never ran; 100* ran (some of its blocks did not).
    assert (counts[856], counts[864], counts[888], counts[891]) == (84, 0, 100, 100)
    assert 0 not in counts and 857 not in counts and 880 not in counts
    found = walk.coverage({"src/hyperloglog.c": [857, 864, 865, 888, 891, 999], "src/other.c": [5]},
                          {"src/hyperloglog.c": counts, "src/other.c": None})
    assert found == {"lines": 3, "executed": 2, "percent": 66, "uncovered": ["src/hyperloglog.c:864"],
                     "unnoted": ["src/other.c"]}
    assert walk.coverage({"src/a.c": [1]}, {"src/a.c": {}})["percent"] is None


def test_gcov_of_a_file_without_functions_is_measured_as_no_executable_lines(monkeypatch, tmp_path):
    # valkey #2309 touched cli_commands.c, tables from commands.def with no functions: gcov exits 0 with "No
    # executable lines" and writes no .gcov report, and the merge's coverage went unmeasured on the missing file.
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "cli_commands.c").write_text("int table[1] = {0};\n")
    (tmp_path / "src" / "cli_commands.gcno").write_bytes(b"")

    def run(command, **kw):
        return subprocess.CompletedProcess(command, 0, stdout="No executable lines\n", stderr="")

    monkeypatch.setattr(walk.subprocess, "run", run)
    assert walk.gcov(tmp_path, "src/cli_commands.c") == {}


def test_gcov_of_a_file_compiled_from_its_parent_is_run_where_the_notes_path_resolves(monkeypatch, tmp_path):
    # valkey #2229 touched src/lua/script_lua.c, which src/Makefile compiles from src/ as lua/script_lua.o:
    # its notes record the source as "lua/script_lua.c", so gcov in src/lua cannot open it and writes a
    # preamble-only report, read as no executable lines — the merge's coverage went silently null. gcov is
    # re-run from the directory the recorded path resolves in, where the full report lands.
    (tmp_path / "src" / "lua").mkdir(parents=True)
    (tmp_path / "src" / "lua" / "script_lua.c").write_text("int f(void) { return 0; }\n")
    (tmp_path / "src" / "lua" / "script_lua.gcno").write_bytes(b"")

    def run(command, cwd, **kw):
        if command == ["gcov", "-o", ".", "script_lua.c"]:
            (Path(cwd) / "script_lua.c.gcov").write_text("        -:    0:Source:lua/script_lua.c\n"
                                                         "        -:    0:Graph:./script_lua.gcno\n")
        else:
            assert command == ["gcov", "-o", "lua", "lua/script_lua.c"] and Path(cwd) == tmp_path / "src"
            (Path(cwd) / "script_lua.c.gcov").write_text("        -:    0:Source:lua/script_lua.c\n"
                                                         "        5:    1:int f(void) { return 0; }\n")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setattr(walk.subprocess, "run", run)
    assert walk.gcov(tmp_path, "src/lua/script_lua.c") == {1: 5}


def test_gcov_of_a_file_another_compiles_is_read_from_the_directorys_notes(monkeypatch, tmp_path):
    # valkey #740 touched src/ae_epoll.c, which ae.c #includes: it has no .gcno of its own, and the merge's
    # coverage was reported as "the build left no gcov notes" of it. gcov over the directory's notes writes the
    # included files' reports too; a file still without one (ae_select.c under epoll, the never-built
    # src/modules examples) is compiled nowhere, so it has no executable lines, not a failed measurement.
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "ae_epoll.c").write_text("static int aeApiCreate(void) { return 0; }\n")
    (tmp_path / "src" / "ae_select.c").write_text("static int aeApiCreate(void) { return 1; }\n")
    (tmp_path / "src" / "ae.gcno").write_bytes(b"")

    def run(command, cwd, **kw):
        assert command == ["gcov", "-o", ".", "ae.gcno"]
        (Path(cwd) / "ae_epoll.c.gcov").write_text("        7:    1:static int aeApiCreate(void) { return 0; }\n")
        return subprocess.CompletedProcess(command, 0, stdout="", stderr="")

    monkeypatch.setattr(walk.subprocess, "run", run)
    assert walk.gcov(tmp_path, "src/ae_epoll.c") == {1: 7}
    assert walk.gcov(tmp_path, "src/ae_select.c") == {}
    # The build never compiles src/modules' examples: no notes, no objects, nothing to measure.
    (tmp_path / "src" / "modules").mkdir()
    (tmp_path / "src" / "modules" / "helloworld.c").write_text("int x;\n")
    assert walk.gcov(tmp_path, "src/modules/helloworld.c") == {}
    # A directory of objects without notes compiled uninstrumented: still a measurement that failed.
    (tmp_path / "src" / "modules" / "helloworld.o").write_bytes(b"")
    assert walk.gcov(tmp_path, "src/modules/helloworld.c") is None


def _rounds(executed: list[int], lines: int = 10, tests: list[list[str]] | None = None, started: float | None = None):
    """cover() with fakes: each measure reports the next of ``executed``; each round walks the next of ``tests``."""
    measured: list[list[str]] = []
    walked: list[dict] = []
    more_tests = iter(tests if tests is not None else [["t"]] * 10)

    def measure(tests):
        measured.append(tests)
        return {"lines": lines, "executed": executed[len(measured) - 1], "uncovered": []}

    def more(found):
        walked.append(found)
        return next(more_tests)

    found = walk.cover(measure, more, ["first"], walk.time.monotonic() if started is None else started)
    return found, measured, walked


def test_more_rounds_run_while_the_coverage_is_low_and_growing():
    # At the target: no round.
    found, measured, walked = _rounds([8])
    assert (found["executed"], found["rounds"], len(walked)) == (8, 0, 0)
    # Under it and growing: rounds until the target...
    found, measured, walked = _rounds([2, 5, 8, 9])
    assert (found["executed"], found["rounds"], measured) == (8, 2, [["first"], ["t"], ["t"]])
    # ...or COVERAGE_ROUNDS of them.
    found, measured, walked = _rounds([1, 2, 3, 4, 5, 6])
    assert (found["executed"], found["rounds"], len(walked)) == (4, walk.COVERAGE_ROUNDS, walk.COVERAGE_ROUNDS)
    # A round that covers no new line ends them, and one with no test is not measured.
    found, measured, walked = _rounds([2, 4, 4, 9])
    assert (found["executed"], found["rounds"]) == (4, 2)
    found, measured, walked = _rounds([2, 9], tests=[[]])
    assert (found["executed"], found["rounds"], len(measured)) == (2, 1, 1)
    # No changed line of code: nothing to ask for.
    found, measured, walked = _rounds([0], lines=0)
    assert (found["rounds"], walked) == (0, [])
    # A walk that has run long starts no round.
    found, measured, walked = _rounds([2], started=walk.time.monotonic() - walk.ROUNDS_WITHIN_S)
    assert walked == []


def test_a_merge_gets_rounds_aimed_at_its_unrun_lines_until_one_covers_nothing_new(monkeypatch, tmp_path):
    first, second, third = (_scenario(f"seed: {seed}\nexperiment: {{id: proposed.lset}}\n"
                                      "deployment: {mode: standalone}\n") for seed in (10, 20, 30))
    on_coverage: set[int] = set()

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        if run_dir.name.endswith("-coverage"):
            # Checks off, against the parent, on the coverage build.
            assert experiment_dir.name == "experiments-plain" and "checks" not in (experiment_dir / "proposed.lset.yaml").read_text()
            assert Path(candidate["server"]).parts[-3] == "coverage" and Path(compare["server"]).parts[-3] == "parent"
            on_coverage.add(seed)
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": {("lset", 1)}, "found": {}}

    def built(src, asan=False, coverage=False):
        if coverage:
            (src / "src").mkdir(parents=True)
            (src / "src" / "t_list.c").write_text("".join(f"line {n}\n" for n in range(1, 50)))
        return src / "src" / "valkey-server"

    def counts(tree, path):
        # The first test runs line 11, the second 12, the third nothing more; 42 never runs.
        assert tree.name == "coverage" and path == "src/t_list.c"
        return {11: int(10 in on_coverage), 12: int(20 in on_coverage), 42: 0}

    extras: list[str] = []
    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (first,), (second,), (third,), diff=DIFF, extras=extras,
                            counts=counts, build=built)
    assert "error" not in result
    assert result["coverage"] == {"lines": 3, "executed": 2, "percent": 66, "uncovered": ["src/t_list.c:42"],
                                  "unnoted": [], "rounds": 2}
    assert on_coverage == {10, 20, 30}
    assert (result["proposed"], result["hunted"]) == (3, 3)
    # The first round asks plainly; the next show the lines no test ran, with code around them.
    assert extras[0] == "" and len(extras) == 3
    assert "ran 1 of the change's 3 changed lines of code (33%)" in extras[1]
    assert ">    12 | line 12" in extras[1] and "     13 | line 13" in extras[1] and "...\n     39 | line 39" in extras[1]
    assert "Experiment ids already used: proposed.lset" in extras[1]
    assert ">    12 | line 12" not in extras[2] and ">    42 | line 42" in extras[2]
    # Every round's tests were walked like the first's.
    folder = tmp_path / "out" / merge_folder(_merge())
    assert sorted(p.name for p in (folder / "scenarios").iterdir()) == sorted(
        f"{doc['scenario_id']}.yaml" for doc in (first, second, third))


def test_a_coverage_of_no_measured_line_says_why(monkeypatch, tmp_path):
    # 66 valkey merges had coverage None with no reason: the gcov build left no notes of the changed file
    # (modules/lua before the CFLAGS fix), so percent was None and nothing showed in PROGRESS.md.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": {("lset", 1)}, "found": {}}

    result, _ = _walk_merge(monkeypatch, tmp_path / "unnoted", fuzz, (test,), diff=DIFF,
                            counts=lambda tree, path: None)
    assert result["coverage"]["percent"] is None
    assert result["coverage_reason"] == "the build left no gcov notes of src/t_list.c"

    # All changed lines non-code (a table, a declaration): nothing to measure, not a failure.
    result, _ = _walk_merge(monkeypatch, tmp_path / "no-code", fuzz, (test,), diff=DIFF,
                            counts=lambda tree, path: {})
    assert result["coverage"]["percent"] is None
    assert result["coverage_reason"] == walk.COVERAGE_NO_CODE


def test_a_diff_cut_short_before_any_changed_c_file_is_rediffed_from_the_tree(monkeypatch, tmp_path):
    # valkey #2032 (1.8 MB, the vendored deps/ churn ahead of src/): the diff was cut at _MAX_DIFF_BYTES before
    # its first changed C file under src/, so "nothing to measure" was the cut's verdict, not the merge's, and
    # the state kept a reasonless null forever. The merge's tree is already fetched: the whole diff comes from
    # git, and the changed lines are measured after all.
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")
    cut = "diff --git a/deps/x.c b/deps/x.c\n@@ -1 +1,2 @@\n+x\n"

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": {("lset", 1)}, "found": {}}

    monkeypatch.setattr(walk, "whole_diff", lambda repo, merge, tree: DIFF)
    result, _ = _walk_merge(monkeypatch, tmp_path / "cut", fuzz, (test,), diff=cut, diff_truncated=True,
                            counts=lambda tree, path: {11: 1, 12: 0, 42: 1})
    assert result["coverage"]["percent"] == 66 and "coverage_reason" not in result

    # The re-diff failed (the parent's fetch): the cut's verdict is kept, never a reasonless null.
    def failed(repo, merge, tree):
        raise RuntimeError("git fetch failed")

    monkeypatch.setattr(walk, "whole_diff", failed)
    result, _ = _walk_merge(monkeypatch, tmp_path / "failed", fuzz, (test,), diff=cut, diff_truncated=True)
    assert result["coverage"] is None
    assert result["coverage_reason"] == walk.CUT_DIFF_REASON

    # A whole diff without such a file really has nothing to measure.
    result, _ = _walk_merge(monkeypatch, tmp_path / "whole", fuzz, (test,), diff=cut)
    assert result["coverage"] is None
    assert result["coverage_reason"] == "the merge adds no line to a C file under src/"


def test_a_coverage_build_that_fails_leaves_the_coverage_unknown_and_the_merge_tested(monkeypatch, tmp_path):
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": {("lset", 1)}, "found": {}}

    def built(src, asan=False, coverage=False):
        if coverage:
            raise RuntimeError("`make gcov` failed in coverage (exit 2)")
        return src / "src" / "valkey-server"

    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,), diff=DIFF, build=built)
    assert "error" not in result and result["outcome"] == "tested" and result["proven"] == 1
    assert result["coverage"] is None and result["coverage_reason"] == "`make gcov` failed in coverage (exit 2)"


def test_the_coverage_build_carries_the_gcov_flags_to_sub_makes(monkeypatch, tmp_path):
    # valkey #5117 (src/modules/lua/debug_lua.c): `make gcov` puts its flags in SERVER_CFLAGS, which the
    # modules/lua sub-make does not read, so the Lua engine had no .gcno and its coverage was silently None:
    # the environment carries them where SERVER_CFLAGS does not reach. LDFLAGS too: deps/lua links its own
    # binary from the instrumented objects, and without them the link fails on __gcov_init (the walk's #4526
    # and #5183: `make gcov` failed in coverage, exit 2).
    calls = []
    monkeypatch.setattr(walk, "_sh", lambda command, cwd, log, env=None: calls.append((command, env)))
    (tmp_path / "src" / "valkey-server").parent.mkdir(parents=True)
    (tmp_path / "src" / "valkey-server").touch()
    walk.build_valkey(tmp_path, coverage=True)
    walk.build_valkey(tmp_path)
    walk.build_valkey(tmp_path, asan=True)
    gcov_flags = "-fprofile-arcs -ftest-coverage"
    assert "gcov" in calls[0][0] and calls[0][1] == {"CFLAGS": gcov_flags, "LDFLAGS": gcov_flags}
    assert calls[1][1] is None and calls[2][1] is None


def test_the_built_server_is_found_by_each_name_valkey_gave_it(tmp_path):
    # The walk's #35 (3782446a): from the fork's first commit until #62 the build made placeholderkv-server, and a
    # path to valkey-server or redis-server failed every run's artifacts.parent acquire with FileNotFoundError.
    (tmp_path / "src").mkdir()
    assert walk.built_server(tmp_path) == tmp_path / "src" / "redis-server"
    (tmp_path / "src" / "placeholderkv-server").touch()
    assert walk.built_server(tmp_path) == tmp_path / "src" / "placeholderkv-server"
    (tmp_path / "src" / "valkey-server").touch()
    assert walk.built_server(tmp_path) == tmp_path / "src" / "valkey-server"


def test_a_failed_walks_error_keeps_the_head_and_the_tail(monkeypatch, tmp_path):
    # The valkey-search builds of 2026-11-08: _sh raises with the build log's last 30 lines, over 1000
    # characters of ninja progress, and a plain [:1000] cut off the compiler's error at the end.
    tail = " ".join(f"[{step}/206] Building CXX object step{step}.o" for step in range(1, 40))
    error = f"`export NINJA_TOOL=ninja` failed in merge (exit 1): {tail} " \
            "FAILED: fatal error: src/coordinator/coordinator.grpc.pb.h: No such file or directory"

    def built(src, asan=False, coverage=False):
        raise RuntimeError(error)

    result, _ = _walk_merge(monkeypatch, tmp_path, None, (), build=built)
    assert len(result["error"]) <= 1000
    assert result["error"].startswith("`export NINJA_TOOL=ninja` failed in merge (exit 1):")
    assert result["error"].endswith("fatal error: src/coordinator/coordinator.grpc.pb.h: No such file or directory")


def test_progress_shows_each_merges_coverage_and_the_median():
    merges = [_merge(sha=c * 40, pr=i) for i, c in enumerate("bcdef", 1)]
    covered = [{"lines": 10, "executed": e, "percent": e * 10, "uncovered": []} for e in (9, 4, 7)] + [None, None]
    reasons = [None, None, None, "the merge adds no line to a C file under src/",
               "`make gcov` failed in coverage (exit 2)"]
    planned = {"repo": walk.VALKEY_REPO, "merges": merges, "skipped": [], "pointer": {}}
    state = update(initial_state(walk.VALKEY_REPO), planned,
                   [_result(m, coverage=c, coverage_reason=r, findings=[])
                    for m, c, r in zip(merges, covered, reasons)], now=NOW)
    text = progress([state], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))
    assert "2 of 3 test(s) reached the change, coverage 90%" in text
    assert "2 of 3 test(s) reached the change\n" in text  # nothing to measure: no coverage shown
    # A measurement that failed is not silent: the merge's line says why (fuzzer-walk maintenance, 2026-11-07).
    assert "2 of 3 test(s) reached the change, coverage not measured (`make gcov` failed in coverage (exit 2))" in text
    assert "- Changed-line coverage: median 70% of 3 merge(s) measured, 1 under 50%" in text


def test_checks_leave_every_scalar_as_written():
    # As in the walk's test of valkey-io/valkey-bloom#110: PyYAML reads `no` as false, which the fuzzer refuses.
    text = EXPERIMENT.replace("{command: [RPUSH, l, a]", "{command: [CONFIG, SET, bf.bloom-use-random-seed, no]")
    assert "bf.bloom-use-random-seed, no]" in text
    out = walk.with_checks(text)
    assert yaml.safe_load(out)["components"][0]["config"]["checks"] == CHECKS
    assert "bf.bloom-use-random-seed, no]" in out and "false" not in out


def test_checks_leave_an_empty_experiment_as_written():
    # A comment-only experiment composes to no node, and serializing None is an EmitterError.
    assert walk.with_checks("# nothing yet\n") == "# nothing yet\n"


def test_a_panic_the_change_adds_is_intended_not_filed():
    # valkey-io/valkey#5155 panics on purpose when ValkeyModule_Calloc's nmemb * size overflows.
    diff = ('+    if (nmemb && size > SIZE_MAX / nmemb)\n'
            '+        serverPanic("ValkeyModule_Calloc(%zu, %zu) overflows", nmemb, size);\n')
    cause = "crash: ValkeyModule_Calloc(9223372036854775809, 2) overflows #module.c:590"
    assert walk.intended_crash(diff, cause)
    assert not walk.intended_crash(diff.replace("+  ", "   "), cause)  # a line the change keeps, not adds
    assert not walk.intended_crash('+    serverAssert(x > 0);\n', "crash: assertion failed: 'x > 0' is not true")
    finding = {"builds": {"parent": False, "merge": True, "unstable": True}, "verdict": "intended by #5155: a panic"}
    assert not walk.files(finding) and walk.files({**finding, "verdict": "introduced by #5155"})


def test_the_marked_commands_are_those_an_experiment_expects_to_differ():
    assert walk.marked_commands(EXPERIMENT) == [("compared", 1, ["LSET", "l", 9223372036854775807, "x"])]
    assert walk.marked_commands("not: [yaml") == [] and walk.marked_commands("") == []


def test_the_recall_section_shows_each_tests_marked_commands_and_both_builds_replies():
    tests = [{"scenario": "ai-1", "experiment": "proposed.lset", "summary": "unreached-change",
              "commands": [{"command": ["LSET", "l", 1, "x"], "merge": {"error": "ERR index out of range"},
                            "parent": {"error": "ERR index out of range"}}]},
             {"scenario": "ai-2", "experiment": "valkey.forkless-save", "summary": "PASS", "commands": []}]
    text = walk.unreached_section(tests, ["proposed.lset"])
    assert text.startswith("## The tests never showed the fix")
    assert '- `["LSET", "l", 1, "x"]`: the merge replied `{"error": "ERR index out of range"}`, the parent ' in text
    assert "marks no command with `expect_difference`" in text.split("### ai-2")[1]
    assert "Experiment ids already used: proposed.lset" in text
    long = [{**tests[0], "commands": [{"command": "x" * 500, "merge": None, "parent": None}] * 30}]
    assert walk.unreached_section(long, []).count("- `") == walk.MARKED_KEPT
    assert "x" * walk.REPLY_CHARS + "..." in walk.unreached_section(long, [])


@pytest.mark.parametrize("subject, shown", [
    ("Fix LSET (#4716)", True), ("Avoid double close on repl_transfer_fd (#1349)", True),
    ("Reject integer overflow of length fields (#3920)", True), ("Optimize LSET (#4716)", False),
    ("Add a prefix option (#1)", False)])
def test_a_fix_merge_whose_tests_never_showed_the_change_gets_one_more_round_shown_their_replies(
        monkeypatch, tmp_path, subject, shown):
    first, second = (_scenario(f"seed: {seed}\nexperiment: {{id: proposed.lset}}\ndeployment: {{mode: standalone}}\n")
                     for seed in (10, 20))

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        # The first test's marked LSET replies alike on both builds; the second round's test reaches the change.
        reached = doc["seed"] == 20 and _build(run_dir) == "merge"
        return {"status": "PASS" if reached else "ERROR", "reason": None if reached else "unreached-change",
                "reached": reached, "parent_exited": False, "reached_commands": {("compared", 1)} if reached else set(),
                "replies": {("compared", 1): {"error": "ERR index out of range"}}, "found": {},
                "summary": "ok" if reached else "command 1 replied alike"}

    extras: list[str] = []
    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (first,), (second,), merge=_merge(subject=subject),
                            extras=extras)
    assert "error" not in result
    if not shown:
        # Not a fix: no round for its unshown change.
        assert extras == [""] and "recall_round" not in result and result["recall"] is False
        return
    assert len(extras) == 2 and extras[1].startswith("## The tests never showed the fix")
    assert '`["LSET", "l", 9223372036854775807, "x"]`: the merge replied `{"error": "ERR index out of range"}`' in extras[1]
    assert "Its run on the merge: command 1 replied alike" in extras[1]
    assert result["recall"] is True and result["recall_round"] == {"tests": 1, "recall": True}
    assert (result["proposed"], result["proven"]) == (2, 1)
    assert walk._summary(_merge(subject=subject), result, "now")["recall_round"] == {"tests": 1, "recall": True}


def test_a_fix_merge_already_shown_gets_no_recall_round(monkeypatch, tmp_path):
    test = _scenario("seed: 10\nexperiment: {id: proposed.lset}\ndeployment: {mode: standalone}\n")

    def fuzz(fuzzer_bin, doc, seed, *, candidate, compare, core, experiment_dir, run_dir):
        return {"status": "PASS", "reason": None, "reached": True, "parent_exited": False,
                "reached_commands": {("compared", 1)}, "found": {}}

    extras: list[str] = []
    result, _ = _walk_merge(monkeypatch, tmp_path, fuzz, (test,), extras=extras)
    assert extras == [""] and result["recall"] is True and "recall_round" not in result


# --- Model jobs ---------------------------------------------------------------------


REGISTER_C = "int registerWrite(int v) {\n    return v;\n}\n\nint other(void) {\n    return 0;\n}\n"
SCOPES = {"register": [{"file": "src/register.c", "functions": ["registerWrite"]}]}


def _commit_files(repo: Path, subject: str, files: dict[str, str]) -> str:
    for path, text in files.items():
        (repo / path).parent.mkdir(parents=True, exist_ok=True)
        (repo / path).write_text(text)
    _git(repo, "add", "-A")
    _git(repo, "commit", "-q", "-m", subject)
    return _git(repo, "rev-parse", "HEAD")


def test_new_valkey_merges_get_a_model_job_per_bundle_they_touch(tmp_path):
    repo = _repo(tmp_path, "valkey", [])
    base = _commit_files(repo, "Base", {"src/register.c": REGISTER_C})
    head = _commit_files(repo, "Old fix (#1)", {"src/register.c": REGISTER_C.replace("return v;", "return v + 1;")})
    _commit_files(repo, "Fix the write (#2)", {"src/register.c": REGISTER_C.replace("return v;", "return v + 2;")})
    _commit_files(repo, "Change other (#3)", {"src/register.c": REGISTER_C.replace("return v;", "return v + 2;")
                                       .replace("return 0;", "return 1;")})
    _commit_files(repo, "Call it (#4)", {"src/server.c": "void cron(void) {\n    registerWrite(1);\n}\n"})
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": head, "cursor": head, "end": base}
    planned = plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW, scopes=SCOPES)
    assert _jobs(planned) == [2, 3, 4, 1]
    # Only new merges: the backlog's #1 changes registerWrite too, but the bundles model the code as it is now.
    assert [(m["pr"], m["protocol"], m["touched"]) for m in planned["models"]] == [
        (2, "register", ["src/register.c:registerWrite"]), (4, "register", ["src/register.c:registerWrite"])]
    assert set(planned["models"][0]) == {*walk.MERGE_KEYS, "protocol", "touched"}
    assert plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW)["models"] == []


def test_a_model_job_lost_to_a_harness_fault_is_asked_once_more(tmp_path):
    # valkey #5452's model job erred in preflight (the skip-gate bug, c13f8fef) before Claude ran: the merge is
    # walked and never new again, so without a re-ask the cluster-election bundle misses its update forever.
    repo = _repo(tmp_path, "valkey", [])
    base = _commit_files(repo, "Base", {"src/register.c": REGISTER_C})
    head = _commit_files(repo, "Fix the write (#2)", {"src/register.c": REGISTER_C.replace("return v;",
                                                                                           "return v + 2;")})
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": head, "cursor": base, "end": base}
    reason = walk.PREFLIGHT_FAILED + ': approved_claim: {"status": "skip"}'
    state["models"] = {head: {"register": {"repo": walk.VALKEY_REPO, "pr": 2, "verdict": "error",
                                           "reason": reason}}}
    planned = plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW, scopes=SCOPES)
    assert [(m["pr"], m["protocol"]) for m in planned["models"]] == [(2, "register")]

    # Erring again, the job is marked and the next plan leaves it alone; other errors are never re-asked.
    after = update(state, {**planned, "merges": [], "skipped": []}, [], now=NOW,
                   models=[{"sha": head, "protocol": "register", "verdict": "error", "reason": reason}])
    assert after["models"][head]["register"]["gave_up"] is True
    assert plan(repo, walk.VALKEY_REPO, after, 10, "", now=NOW, scopes=SCOPES)["models"] == []


def test_a_model_job_refused_by_github_with_a_403_is_asked_again_with_the_merges_retries(tmp_path):
    # valkey #5976's persistence update: GitHub's 403 refused the walk's token before Claude ran, so the
    # account's refusal judged nothing of the change, and the record's reason, cut to 300 characters, loses
    # the 403's JSON tail. The merge keeps its full error in the failed state: the job is re-asked beside the
    # merge's waited retries, and stops once the merge leaves the failed state.
    repo = _repo(tmp_path, "valkey", [])
    base = _commit_files(repo, "Base", {"src/register.c": REGISTER_C})
    head = _commit_files(repo, "Fix the write (#2)", {"src/register.c": REGISTER_C.replace("return v;",
                                                                                           "return v + 2;")})
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": head, "cursor": base, "end": base}
    state["models"] = {head: {"register": {"repo": walk.VALKEY_REPO, "pr": 2, "verdict": "error",
                                           "gave_up": True, "reason": GH_403_ERROR[:300]}}}
    state["failed"][head] = {**{k: None for k in walk.MERGE_KEYS}, "repo": walk.VALKEY_REPO, "sha": head,
                             "parent": base, "pr": 2, "misses": 1, "attempts": 0, "error": GH_403_ERROR,
                             "retry_after": "2026-11-05T12:00:00+00:00"}
    # Waiting, the job takes no run's place; once the wait is out, it is asked beside the merge's retry.
    assert plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW, scopes=SCOPES)["models"] == []
    planned = plan(repo, walk.VALKEY_REPO, state, 10, "", now="2026-11-05T12:00:01+00:00", scopes=SCOPES)
    assert [(m["pr"], m["protocol"]) for m in planned["models"]] == [(2, "register")]
    # The merge done (or given up), the account's refusal is over (or moot): the job is never re-asked.
    del state["failed"][head]
    state["done"][head] = {"repo": walk.VALKEY_REPO, "pr": 2, "outcome": "tested", "at": NOW}
    assert plan(repo, walk.VALKEY_REPO, state, 10, "", now="2026-11-05T12:00:01+00:00",
                scopes=SCOPES)["models"] == []


def test_a_modules_merges_get_no_model_job(json_repo):
    state = initial_state(JSON)
    shas = _shas(json_repo)
    state["pointer"] = {"head": shas[1], "cursor": shas[1], "end": shas[-1]}
    # #5 changes src/d.c, which the bundle names whole; the bundles model Valkey, not a module.
    planned = plan(json_repo, JSON, state, 10, UNSTABLE, now=NOW, scopes={"x": [{"file": "src/d.c"}]})
    assert _jobs(planned)[0] == 5 and planned["models"] == []


def _models(*jobs: tuple[dict, str]) -> list[dict]:
    return [{**merge, "protocol": protocol, "touched": []} for merge, protocol in jobs]


def test_the_state_keeps_each_model_jobs_outcome_and_progress_shows_it():
    merge, other = _merge(), _merge(sha="c" * 40, pr=5, subject="Add a command (#5)")
    pull = "https://github.com/me/valkey-fuzzer/pull/7"
    planned = {"repo": walk.VALKEY_REPO, "merges": [merge], "skipped": [], "pointer": {},
               "models": _models((merge, "replication"), (merge, "persistence"), (other, "replication"))}
    records = [{**merge, "protocol": "replication", "verdict": "passed", "reason": "", "cost_usd": 2.0,
                "pull_request": pull},
               {**merge, "protocol": "persistence", "verdict": "no_model_change", "reason": "only a log line",
                "cost_usd": 0.5}]
    state = update(initial_state(walk.VALKEY_REPO), planned, [_result(merge)], now=NOW, run_url="u", models=records)
    common = {"repo": walk.VALKEY_REPO, "pr": 4716, "pr_repo": walk.VALKEY_REPO, "subject": "Fix LSET (#4716)",
              "at": NOW}
    assert state["models"][merge["sha"]] == {
        "replication": {**common, "verdict": "passed", "cost_usd": 2.0, "pull_request": pull},
        "persistence": {**common, "verdict": "no_model_change", "cost_usd": 0.5, "reason": "only a log line"}}
    # A job that left no record is not retried: it says so.
    assert state["models"][other["sha"]]["replication"]["verdict"] == "error"
    assert state["models"][other["sha"]]["replication"]["reason"] == "the job left no result"
    assert state["last_run"]["cost_usd"] == 4.0
    assert state["last_run"]["models"] == [[merge["sha"], "replication"], [merge["sha"], "persistence"],
                                           [other["sha"], "replication"]]
    # One line per merge in the state file.
    assert f'  "{merge["sha"]}": {{"persistence": ' in dump_state(state)

    text = progress([state], datetime(2026, 11, 4, 18, tzinfo=timezone.utc))
    where = "[valkey-io/valkey#4716](https://github.com/valkey-io/valkey/pull/4716)"
    assert f"- model `replication` for {where}: the update passed every gate, [pull request]({pull})" in text
    assert f"- model `persistence` for {where}: no model change: only a log line" in text
    assert ("- model `replication` for [valkey-io/valkey#5](https://github.com/valkey-io/valkey/pull/5): "
            "error: the job left no result") in text
    assert ("- Model updates: 3 asked for, 1 with no model change, 0 rejected, 1 failed; 1 pull request(s)\n"
            f"  - {pull}") in text
    # Claude's spend counts the model jobs too.
    assert "- Claude: $4.00 in the last 24 hours" in text


def test_record_takes_each_model_jobs_record_and_its_pull_request(tmp_path):
    merge = _merge()
    planned = {"repo": walk.VALKEY_REPO, "merges": [], "skipped": [], "pointer": {},
               "models": _models((merge, "replication"), (merge, "persistence"))}
    models = tmp_path / "models"
    for protocol, outcome in (("replication", "passed"), ("persistence", "rejected")):
        folder = models / f"walk-model-{merge['sha']}-{protocol}"
        folder.mkdir(parents=True)
        (folder / "model.json").write_text(json.dumps({**merge, "protocol": protocol, "verdict": outcome,
                                                       "reason": "", "cost_usd": 1.0}))
        (folder / "spec-draft.json").write_text(json.dumps(
            {"verdict": outcome, **({"pull_request": "https://p/1"} if outcome == "passed" else {})}))
    branch = tmp_path / "branch"
    record(branch, planned, tmp_path / "results", now=datetime(2026, 11, 4, tzinfo=timezone.utc), run_url="u",
           models_dir=models)
    state = json.loads((branch / "state/valkey.json").read_text())
    assert state["models"][merge["sha"]]["replication"]["pull_request"] == "https://p/1"
    assert state["models"][merge["sha"]]["persistence"]["verdict"] == "rejected"


def _cost(dollars: float) -> AgentRunResult:
    return AgentRunResult(profile="p", stdout=json.dumps({"type": "result", "total_cost_usd": dollars}), stderr="",
                          returncode=0, prompt_sha256="x", cwd="", allowed_tools="", model="", started_at="",
                          finished_at="")


def test_a_model_job_asks_for_an_update_of_its_bundle_and_records_the_verdict(tmp_path, monkeypatch):
    asked = {}

    def fake_draft(change, **kw):
        asked.update(change=change, **kw)
        kw["runner"]("prompt", tmp_path)
        return dataclasses.make_dataclass("Run", ["verdict", "reason"])("no_model_change", "the guard is unchanged")

    def fetch(gh, token, request):
        return Change(repo=request.repo, pr_number=None, title="2 commit(s)", base_sha=request.base,
                      head_sha=request.head, diff="")

    monkeypatch.setattr(walk, "fetch_change", fetch)
    monkeypatch.setattr(walk, "load_catalog", lambda fuzzer_bin: {"experiments": [], "components": []})
    monkeypatch.setattr(walk.SpecTools, "preflight", lambda self, fuzzer_dir: None)
    monkeypatch.setattr(walk, "draft_spec", fake_draft)
    job = {**_merge(), "protocol": "replication", "touched": ["src/replication.c:syncCommand"]}
    out = tmp_path / "out"
    done = walk.model(job, gh=None, token="t", fuzzer_dir=tmp_path, fuzzer_bin="vf", tla2tools="jar", out=out,
                      runner=lambda prompt, workdir: _cost(0.75))
    assert asked["update"] == "replication" and asked["out_dir"] == out and asked["fuzzer_dir"] == tmp_path
    # The merge against its first parent, named by its pull request.
    change = asked["change"]
    assert (change.base_sha, change.head_sha, change.pr_number, change.title) == (
        "a" * 40, "b" * 40, 4716, "Fix LSET (#4716)")
    assert done == json.loads((out / "model.json").read_text())
    assert (done["protocol"], done["verdict"], done["reason"], done["cost_usd"]) == (
        "replication", "no_model_change", "the guard is unchanged", 0.75)

    # A job that fails records why, as its verdict.
    def broken(change, **kw):
        raise RuntimeError("spec check fails on the fuzzer's own register bundle")

    monkeypatch.setattr(walk, "draft_spec", broken)
    done = walk.model(job, gh=None, token="t", fuzzer_dir=tmp_path, fuzzer_bin="vf", tla2tools="jar", out=out)
    assert (done["verdict"], done["reason"]) == ("error", "spec check fails on the fuzzer's own register bundle")


def test_a_model_job_cut_off_by_its_timeout_answers_in_the_same_session(tmp_path, monkeypatch):
    # valkey #5811: the persistence update read the change for an hour, timed out, and everything it read
    # was lost; the retry read the same hour again.
    prompts = []

    def runner(prompt, workdir):
        prompts.append(prompt)
        cut = len(prompts) == 1
        stream = [json.dumps({"type": "system", "subtype": "init", "session_id": "s-1"})]
        if not cut:
            stream.append(json.dumps({"type": "result", "total_cost_usd": 0.5}))
        return AgentRunResult(profile="fuzzer_spec_draft_readonly", stdout="\n".join(stream),
                              stderr="timeout after 3600s" if cut else "", returncode=int(cut), prompt_sha256="",
                              cwd="", allowed_tools="", model="", started_at="", finished_at="")

    def fake_draft(change, **kw):
        answer = kw["runner"]("update", tmp_path)
        assert answer.returncode == 0
        return dataclasses.make_dataclass("Run", ["verdict", "reason"])("no_model_change", "unchanged")

    monkeypatch.setattr(walk, "fetch_change", lambda gh, token, request: Change(
        repo=request.repo, pr_number=None, title="", base_sha=request.base, head_sha=request.head, diff=""))
    monkeypatch.setattr(walk, "load_catalog", lambda fuzzer_bin: {"experiments": [], "components": []})
    monkeypatch.setattr(walk.SpecTools, "preflight", lambda self, fuzzer_dir: None)
    monkeypatch.setattr(walk, "draft_spec", fake_draft)
    job = {**_merge(), "protocol": "persistence", "touched": ["src/aof.c:loadAppendOnlyFiles"]}
    done = walk.model(job, gh=None, token="t", fuzzer_dir=tmp_path, fuzzer_bin="vf", tla2tools="jar",
                      out=tmp_path / "out", runner=runner)
    assert prompts == ["update", walk.MODEL_TIME_UP_PROMPT]
    assert done["verdict"] == "no_model_change" and done["cost_usd"] == 0.5


def test_a_model_jobs_time_up_answer_gets_time_to_write_blocks(tmp_path, monkeypatch):
    # valkey #5811 once more: the resumed answer ran under TIME_UP_TIMEOUT_S, 600s meant for a proposal's one
    # JSON object; the blocks a model update writes took longer, so the resume timed out too and the bundle
    # missed the merge's update forever. The re-ask gets MODEL_TIME_UP_TIMEOUT_S, time to write.
    asks = []

    def run_agent(profile, prompt, *, cwd=None, timeout=None, resume=None, **kw):
        asks.append((prompt, timeout, resume))
        cut = len(asks) == 1
        stream = [json.dumps({"type": "system", "subtype": "init", "session_id": "s-1"})]
        if not cut:
            stream.append(json.dumps({"type": "result", "total_cost_usd": 0.5}))
        return AgentRunResult(profile=profile, stdout="\n".join(stream),
                              stderr="timeout after 3600s" if cut else "", returncode=int(cut), prompt_sha256="",
                              cwd="", allowed_tools="", model="", started_at="", finished_at="")

    def fake_draft(change, **kw):
        answer = kw["runner"]("update", tmp_path)
        assert answer.returncode == 0
        return dataclasses.make_dataclass("Run", ["verdict", "reason"])("no_model_change", "unchanged")

    monkeypatch.setattr(walk, "run_agent", run_agent)
    monkeypatch.setattr(walk, "fetch_change", lambda gh, token, request: Change(
        repo=request.repo, pr_number=None, title="", base_sha=request.base, head_sha=request.head, diff=""))
    monkeypatch.setattr(walk, "load_catalog", lambda fuzzer_bin: {"experiments": [], "components": []})
    monkeypatch.setattr(walk.SpecTools, "preflight", lambda self, fuzzer_dir: None)
    monkeypatch.setattr(walk, "draft_spec", fake_draft)
    job = {**_merge(), "protocol": "persistence", "touched": ["src/aof.c:loadAppendOnlyFiles"]}
    done = walk.model(job, gh=None, token="t", fuzzer_dir=tmp_path, fuzzer_bin="vf", tla2tools="jar",
                      out=tmp_path / "out")
    assert [(prompt, timeout, bool(resume)) for prompt, timeout, resume in asks] == [
        ("update", None, False), (walk.MODEL_TIME_UP_PROMPT, walk.MODEL_TIME_UP_TIMEOUT_S, True)]
    assert done["verdict"] == "no_model_change"


def test_a_model_job_whose_time_up_answer_ran_under_the_proposals_clock_is_asked_once_more(tmp_path):
    # valkey #5811's resume timed out after the proposal's 600s, so the job was given up again and the bundle
    # missed the merge's update forever. Its reason names that clock exactly: one more ask, whatever the date;
    # the re-ask runs under MODEL_TIME_UP_TIMEOUT_S, so a job that times out again never says 600s again.
    repo = _repo(tmp_path, "valkey", [])
    base = _commit_files(repo, "Base", {"src/register.c": REGISTER_C})
    head = _commit_files(repo, "Fix the write (#2)", {"src/register.c": REGISTER_C.replace("return v;",
                                                                                           "return v + 2;")})
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": head, "cursor": base, "end": base}
    before = {"repo": walk.VALKEY_REPO, "pr": 2, "verdict": "error", "gave_up": True,
              "reason": "Claude Code failed (rc=1): timeout after 600s", "at": walk.MODEL_TIME_UP_SINCE}
    state["models"] = {head: {"register": before}}
    planned = plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW, scopes=SCOPES)
    assert [(m["pr"], m["protocol"]) for m in planned["models"]] == [(2, "register")]

    # Timing out again on the longer clock, the reason never says 600s: the next plan leaves it alone.
    state["models"] = {head: {"register": {**before, "reason": "Claude Code failed (rc=1): timeout after 1800s"}}}
    assert plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW, scopes=SCOPES)["models"] == []


def test_a_model_job_given_up_on_a_timeout_before_the_resume_is_asked_once_more(tmp_path):
    # valkey #5811's persistence job was given up on "timeout after 3600s" before model jobs learnt to
    # answer in the same session: without a re-ask the bundle misses the merge's update forever.
    repo = _repo(tmp_path, "valkey", [])
    base = _commit_files(repo, "Base", {"src/register.c": REGISTER_C})
    head = _commit_files(repo, "Fix the write (#2)", {"src/register.c": REGISTER_C.replace("return v;",
                                                                                           "return v + 2;")})
    state = initial_state(walk.VALKEY_REPO)
    state["pointer"] = {"head": head, "cursor": base, "end": base}
    reason = "Claude Code failed (rc=1): timeout after 3600s"
    before = {"repo": walk.VALKEY_REPO, "pr": 2, "verdict": "error", "reason": reason, "gave_up": True,
              "at": "2026-12-09T00:35:30+00:00"}
    state["models"] = {head: {"register": before}}
    planned = plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW, scopes=SCOPES)
    assert [(m["pr"], m["protocol"]) for m in planned["models"]] == [(2, "register")]

    # Timing out again, after the resume, the job is marked and the next plan leaves it alone.
    state["models"] = {head: {"register": {**before, "at": walk.MODEL_TIME_UP_SINCE}}}
    assert plan(repo, walk.VALKEY_REPO, state, 10, "", now=NOW, scopes=SCOPES)["models"] == []


def test_the_model_jobs_run_beside_the_walk_and_get_a_write_token_only_after_claude():
    workflow = _workflow()
    jobs = workflow["jobs"]
    planning = next(s for s in jobs["plan"]["steps"] if s.get("name") == "Plan the run")["run"]
    assert "--fuzzer-dir valkey-fuzzer" in planning and '("models", plan["models"])' in planning
    bundles = next(s for s in jobs["plan"]["steps"] if s.get("name") == "Check out valkey-fuzzer's bundles")
    assert bundles["with"]["sparse-checkout"] == "formal" and bundles["with"]["ref"] == "${{ env.FUZZER_REF }}"
    job = jobs["model"]
    assert (job["needs"], job["if"]) == ("plan", "needs.plan.outputs.models != '[]'")
    assert job["permissions"] == {"contents": "read", "id-token": "write"}
    assert job["strategy"]["matrix"]["model"] == "${{ fromJSON(needs.plan.outputs.models) }}"
    steps = {s.get("name"): s for s in job["steps"]}
    names = list(steps)
    claude = steps["Update the model"]
    assert int(claude["timeout-minutes"]) < int(job["timeout-minutes"]) <= 360
    assert 'walk model --model "${MODEL}"' in claude["run"] and '--tla2tools "${TLA2TOOLS_JAR}"' in claude["run"]
    # The token Claude's step holds reads; the one that pushes is made after it, for an update that passed.
    assert steps["Generate GitHub App token"]["with"]["permission-contents"] == "read"
    assert "pull-token" not in claude["env"]["TARGET_TOKEN"]
    assert names.index("Update the model") < names.index("Generate pull request token") < names.index(
        "Open the pull request")
    token = steps["Generate pull request token"]
    assert token["if"] == "steps.update.outputs.verdict == 'passed' && env.HAS_APP == 'true'"
    assert {key: token["with"][key] for key in ("repositories", "permission-contents", "permission-pull-requests")} \
        == {"repositories": "valkey-fuzzer", "permission-contents": "write", "permission-pull-requests": "write"}
    opening = steps["Open the pull request"]
    assert opening["if"] == "steps.update.outputs.verdict == 'passed'"
    assert '--fuzzer-repo "${FUZZER_REPOSITORY}"' in opening["run"] and '--base "${FUZZER_REF}"' in opening["run"]
    assert "sha256sum -c" in steps["Download tla2tools.jar"]["run"]
    assert workflow["env"]["TLA_TOOLS_VERSION"] == "v1.7.4"
    assert steps["Upload the model update"]["with"]["name"] == \
        "walk-model-${{ matrix.model.sha }}-${{ matrix.model.protocol }}"
    # The record job waits for them and folds each one's folder in.
    assert jobs["record"]["needs"] == ["plan", "walk", "model"]
    download = next(s for s in jobs["record"]["steps"] if s.get("name") == "Download the model updates")
    assert download["with"] == {"pattern": "walk-model-*", "path": "models"}
    recording = next(s for s in jobs["record"]["steps"] if s.get("name") == "Record the run")["run"]
    assert "--models models" in recording


def test_deliberate_debug_crash_is_not_a_finding():
    experiment = "- {command: [DEBUG, {$ref: inputs.crash_sub}]}\ninputs: {crash_sub: {enum: [SEGFAULT, PANIC, ASSERT]}}"
    for cause in ("crash: crashed by signal: 11 in debugCommand", "crash: DEBUG PANIC called at Unix time 1794709793 #debug.c:571",
                  "crash: debug.c:588 '1 == 2' is not true"):
        assert walk.deliberate_crash(cause, "scenario", experiment)
        assert not walk.deliberate_crash(cause, "scenario", "- {command: [DEBUG, OBJECT, k]}")  # the test did not ask
    assert not walk.deliberate_crash("crash: crashed by signal: 11 in dictFind", "scenario", experiment)


def test_deliberate_aof_short_write_exit_is_not_a_finding():
    # fuzzer-walk #277: DEBUG AOF-OFFLOAD-SHORT-WRITE fails the next offloaded AOF write; under
    # appendfsync=always the server exits on purpose with "Can't persist AOF" (aof.c's exit(1)).
    experiment = "- {command: [DEBUG, aof-offload-short-write, 10], expect: {equals: OK}}"
    cause = ("crash: 16923:M 23 Dec 2026 21:19:06.851 # Can't persist AOF for fsync policy 'always': "
             "No space left on device. Exiting...")
    assert walk.deliberate_crash(cause, "scenario", experiment)
    assert not walk.deliberate_crash(cause, "scenario", "- {command: [SET, k, v]}")  # the test did not ask
    assert not walk.deliberate_crash("crash: crashed by signal: 11 in dictFind", "scenario", experiment)
