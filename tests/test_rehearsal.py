"""Fork rehearsal only, do not merge: the rules every run on the fork keeps (scripts/common/rehearsal.py)."""

from __future__ import annotations

import inspect
import os
import re
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.backport import ci_followup
from scripts.backport.registry import load_registry
from scripts.common import rehearsal

API = "https://api.github.com"
# The target of the rehearsals before this one, in two parts so that this file passes its own search.
_OLD = "sarthakaggarwal97/" + "valkey"
_ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize("method, path, payload", [
    ("POST", "/repos/sa97-labs-c/valkey/issues/1/comments", '{"body": "x"}'),
    ("PATCH", "/repos/sa97-labs-c/valkey/pulls/2", '{"title": "x"}'),
    ("POST", "/repos/sarthakaggarwal97/valkey-ci-agent/actions/workflows/agent-fix.yml/dispatches", "{}"),
    ("GET", "/repos/valkey-io/valkey/actions/jobs/7/logs", None),
    ("POST", "/graphql", '{"query": "query($q: String!) { search(query: $q) { nodes { id } } }"}'),
])
def test_a_read_anywhere_and_a_write_to_the_fork_pass(method, path, payload):
    rehearsal.refuse_write(method, API + path, payload)


@pytest.mark.parametrize("method, path, payload", [
    ("POST", "/repos/valkey-io/valkey/issues/1/comments", '{"body": "x"}'),
    ("PATCH", "/repos/valkey-io/valkey/pulls/2", b'{"title": "x"}'),
    ("DELETE", "/repos/valkey-io/valkey/git/refs/heads/x", None),
    ("PUT", "/repos/someone-else/valkey/contents/a", "{}"),
    ("POST", "/user/repos", "{}"),
    ("POST", "/graphql", '{"query": "mutation { markPullRequestReadyForReview(input: {}) { clientMutationId } }"}'),
])
def test_a_write_that_leaves_the_fork_stops_the_run(method, path, payload):
    with pytest.raises(rehearsal.ForkOnly):
        rehearsal.refuse_write(method, API + path, payload)


def test_only_a_run_a_job_or_an_artifact_by_its_id_is_read_from_upstream():
    fork = f"{API}/repos/sa97-labs-c/valkey"
    assert rehearsal.upstream_url(f"{fork}/actions/runs/7") == f"{API}/repos/valkey-io/valkey/actions/runs/7"
    assert rehearsal.upstream_url(f"{fork}/actions/runs/7/attempts/1/jobs?per_page=100") == (
        f"{API}/repos/valkey-io/valkey/actions/runs/7/attempts/1/jobs?per_page=100"
    )
    assert rehearsal.upstream_url(f"{fork}/actions/jobs/9/logs") == f"{API}/repos/valkey-io/valkey/actions/jobs/9/logs"
    assert rehearsal.upstream_url(f"{fork}/actions/artifacts/9/zip") == f"{API}/repos/valkey-io/valkey/actions/artifacts/9/zip"
    for other in ("/actions/runs?branch=x", "/pulls/7", "/issues/7", "/actions/artifacts", "/branches/unstable"):
        assert rehearsal.upstream_url(fork + other) == ""
    assert rehearsal.upstream_url(f"{API}/repos/sarthakaggarwal97/valkey-ci-agent/actions/runs/7") == ""


def test_an_upstream_run_is_handed_on_as_the_forks_own():
    body = (b'{"id":7,"head_branch":"unstable","repository":{"full_name":"valkey-io/valkey"},'
            b'"jobs_url":"https://api.github.com/repos/valkey-io/valkey/actions/runs/7/jobs"}')
    assert rehearsal.as_fork(body) == (
        b'{"id":7,"head_branch":"rehearsal-t5-unstable","repository":{"full_name":"sa97-labs-c/valkey"},'
        b'"jobs_url":"https://api.github.com/repos/sa97-labs-c/valkey/actions/runs/7/jobs"}'
    )
    assert b'"head_branch":"agent/backport/sweep/9.2"' in rehearsal.as_fork(b'{"head_branch":"agent/backport/sweep/9.2"}')


def test_what_the_bot_writes_names_no_upstream_item_and_nobody():
    text = (
        "Introduced by valkey-io/valkey#5476 (see https://github.com/valkey-io/valkey/pull/5702#discussion_r1 and "
        "[run](https://github.com/valkey-io/valkey/actions/runs/50018745842/job/154186464822)), like #5505.\n"
        "@madolson asked for it. Fixes #912\n"
        "```diff\n+@pytest.mark.skip  # valkey-io/valkey#1 stays in code\n```\n"
        "Mail a@b.c, run `git log @{u}`, and keep https://github.com/valkey-io/valkey/commit/abc.\n"
        "<!-- valkey-ci-agent:review-summary answered=12 -->"
    )
    assert rehearsal.scrub(text) == (
        "Introduced by upstream valkey number 5476 (see upstream valkey pull request 5702 and "
        "[run](upstream valkey run 50018745842)), like upstream number 5505.\n"
        "madolson asked for it. Fixes #912\n"
        "```diff\n+@pytest.mark.skip  # valkey-io/valkey#1 stays in code\n```\n"
        "Mail a@b.c, run `git log @{u}`, and keep https://github.com/valkey-io/valkey/commit/abc.\n"
        "<!-- valkey-ci-agent:review-summary answered=12 -->"
    )
    assert rehearsal.scrub("Fix it (#5476)\n\n`@x` valkey-io/valkey#7", markdown=False) == (
        "Fix it (upstream number 5476)\n\n`x` upstream valkey number 7"
    )


def test_only_what_people_read_in_a_write_is_scrubbed():
    payload = '{"title": "Port #5476", "body": "@a", "head": "agent/fix/upstream/t5/abc", "labels": ["@x"]}'
    assert rehearsal.scrubbed(payload) == (
        '{"title": "Port upstream number 5476", "body": "a", "head": "agent/fix/upstream/t5/abc", "labels": ["@x"]}'
    )
    assert rehearsal.scrubbed(b'{"body": "@a"}') == b'{"body": "a"}'
    assert rehearsal.scrubbed({"message": "see valkey-io/valkey#1", "sha": "#5476"}) == {
        "message": "see upstream valkey number 1", "sha": "#5476",
    }
    assert rehearsal.scrubbed("not json") == "not json"


def test_a_push_goes_to_the_target_or_nowhere(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    for name, url in (("origin", "https://github.com/sa97-labs-c/valkey.git"),
                      ("upstream", "https://github.com/valkey-io/valkey.git")):
        subprocess.run(["git", "-C", str(tmp_path), "remote", "add", name, url], check=True)

    rehearsal.refuse_push(["--force-with-lease=refs/heads/a:", "origin", "HEAD:refs/heads/a"], str(tmp_path))
    rehearsal.refuse_push(["git@github.com:sa97-labs-c/valkey.git", "a"], None)
    for args in (["upstream", "a"], ["https://github.com/valkey-io/valkey.git", "a"], ["missing", "a"], []):
        with pytest.raises(rehearsal.ForkOnly):
            rehearsal.refuse_push(args, str(tmp_path))
    assert rehearsal.git_command(["git", "-c", "core.hooksPath=/dev/null", "-C", "x", "push", "origin"]) == ("push", 6)
    assert rehearsal.git_command(["git", "--version"]) == ("", 2)


def test_the_rules_are_installed_only_inside_the_forks_own_runs(monkeypatch):
    import requests

    before = requests.Session.request
    for repository in ("", "valkey-io/valkey-ci-agent", _OLD, "sarthakaggarwal97/valkey-search", *rehearsal.LANES):
        monkeypatch.setenv("GITHUB_REPOSITORY", repository)
        rehearsal.install()
        assert requests.Session.request is before and subprocess.run.__module__ == "subprocess"


def test_a_run_of_a_case_has_a_fix_branch_of_its_own():
    assert rehearsal.tagged("agent/fix/upstream/0123456789abcdef", "t5/6071-t1/9.0") == (
        "agent/fix/upstream/6071-t1/0123456789abcdef"
    )
    assert rehearsal.tagged("agent/fix/upstream/0123456789abcdef", "9.0") == "agent/fix/upstream/0123456789abcdef"


def test_the_registry_answers_for_a_stand_in_by_its_release_branch():
    registry = load_registry("repos.yml")
    entry, branch = registry.get_branch("sa97-labs-c/valkey", "t5/6071-t1/9.0")
    assert (entry.repo, branch.branch) == ("sa97-labs-c/valkey", "9.0")
    with pytest.raises(KeyError):
        registry.get_branch("sa97-labs-c/valkey", "t5/6071-t1/1.0")
    with pytest.raises(KeyError):
        registry.get_branch("valkey-io/valkey", "t5/6071-t1/9.0")


def test_a_request_that_names_a_job_is_that_job_on_the_stand_ins_sweep_pull_request(monkeypatch):
    entry = load_registry("repos.yml").get_repo("sa97-labs-c/valkey")
    assert ci_followup._named_target(None, entry, "t5/6071-t1/9.0", {"repo": entry.repo, "branch": "x"}) is None

    pull = SimpleNamespace(number=5, head=SimpleNamespace(sha="a" * 40, ref="agent/backport/sweep/t5/6071-t1/9.0"))
    run = SimpleNamespace(id=7, run_attempt=2, event="schedule")
    gh = SimpleNamespace(get_repo=lambda name: SimpleNamespace(get_workflow_run=lambda number: run))
    asked: list[tuple] = []
    monkeypatch.setattr(ci_followup, "find_existing_pr", lambda _gh, repo, push, branch: asked.append((repo, branch)) or pull)
    monkeypatch.setattr(ci_followup, "failed_jobs_for_run", lambda _gh, repo, number, run_attempt: [
        ci_followup.FailedJob("run-daily-for-release-branches (9.0) / test-a", 8),
        ci_followup.FailedJob("run-daily-for-release-branches (9.0) / test-b", 9, "test"),
    ])
    request = {"repo": entry.repo, "branch": "t5/6071-t1/9.0", "run_id": "7", "job_id": "9"}

    target = ci_followup._named_target(gh, entry, "t5/6071-t1/9.0", request)

    assert asked == [("sa97-labs-c/valkey", "agent/backport/sweep/t5/6071-t1/9.0")]
    assert (target.pr, target.run, target.head_sha, target.head_branch) == (pull, run, "a" * 40, pull.head.ref)
    assert target.job.id == 9 and target.release_run
    assert ci_followup.release_job_name(target.job.name, "t5/6071-t1/9.0".rsplit("/", 1)[-1]) == "test-b"
    with pytest.raises(ValueError, match="not a failed job"):
        ci_followup._named_target(gh, entry, "t5/6071-t1/9.0", {**request, "job_id": "10"})
    monkeypatch.setattr(ci_followup, "find_existing_pr", lambda *_: None)
    with pytest.raises(ValueError, match="no open pull request"):
        ci_followup._named_target(gh, entry, "t5/6071-t1/9.0", request)


def test_installed_a_missing_run_is_read_upstream_and_a_write_stays_on_the_fork(monkeypatch):
    import io
    import urllib.request
    from urllib.error import HTTPError

    import requests

    sent: list[tuple] = []

    def session_request(self, method, url, **options):
        sent.append((method, url, options.get("data")))
        missing = "/repos/sa97-labs-c/valkey/actions/" in url
        response = requests.Response()
        response.status_code = 404 if missing else 200
        response.headers["Content-Type"] = "application/json; charset=utf-8"
        response._content = (
            b'{"head_branch":"unstable","url":"https://api.github.com/repos/valkey-io/valkey/actions/runs/7"}'
        )
        return response

    def urlopen(target, *args, **options):
        sent.append(("GET", target.full_url, dict(target.unredirected_hdrs)))
        if "/repos/sa97-labs-c/valkey/" in target.full_url:
            raise HTTPError(target.full_url, 404, "Not Found", None, None)  # type: ignore[arg-type]
        return io.BytesIO(b"the log")

    def run(command, *args, **options):
        sent.append(("run", tuple(command), None))
        return SimpleNamespace(stdout="https://github.com/valkey-io/valkey.git\n", returncode=0)

    # Set through monkeypatch first, so that what install() puts in their place is taken out again.
    monkeypatch.setattr(requests.Session, "request", session_request)
    monkeypatch.setattr(urllib.request, "urlopen", urlopen)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setenv("GITHUB_REPOSITORY", "sarthakaggarwal97/valkey-ci-agent")
    rehearsal.install()
    session = requests.Session()

    found = session.get(f"{API}/repos/sa97-labs-c/valkey/actions/runs/7")
    assert [url for _method, url, _data in sent] == [
        f"{API}/repos/sa97-labs-c/valkey/actions/runs/7", f"{API}/repos/valkey-io/valkey/actions/runs/7",
    ]
    assert found.content == (
        b'{"head_branch":"rehearsal-t5-unstable",'
        b'"url":"https://api.github.com/repos/sa97-labs-c/valkey/actions/runs/7"}'
    )

    sent.clear()
    session.post(f"{API}/repos/sa97-labs-c/valkey/issues/3/comments", data='{"body": "@a on valkey-io/valkey#9"}')
    assert sent == [("POST", f"{API}/repos/sa97-labs-c/valkey/issues/3/comments",
                     '{"body": "a on upstream valkey number 9"}')]
    with pytest.raises(rehearsal.ForkOnly):
        session.post(f"{API}/repos/valkey-io/valkey/issues/3/comments", data='{"body": "x"}')
    assert len(sent) == 1

    sent.clear()
    asked = urllib.request.Request(f"{API}/repos/sa97-labs-c/valkey/actions/jobs/9/logs")
    asked.add_unredirected_header("Authorization", "Bearer t")
    assert urllib.request.urlopen(asked, timeout=1).read() == b"the log"
    assert sent[-1] == ("GET", f"{API}/repos/valkey-io/valkey/actions/jobs/9/logs", {"Authorization": "Bearer t"})
    with pytest.raises(HTTPError):
        urllib.request.urlopen(urllib.request.Request(f"{API}/repos/sa97-labs-c/valkey/contents/a"))

    sent.clear()
    subprocess.run(["git", "-c", "a=b", "commit", "-m", "Fix it (#5476)\n\nBy @a"], cwd="x")
    assert sent == [("run", ("git", "-c", "a=b", "commit", "-m", "Fix it (upstream number 5476)\n\nBy a"), None)]
    with pytest.raises(rehearsal.ForkOnly):
        subprocess.run(["git", "push", "origin", "HEAD:refs/heads/a"], cwd="x")
    assert sent[-1][1] == ("git", "remote", "get-url", "--push", "origin")


def test_the_detector_files_only_the_failure_asked_for(monkeypatch):
    tests = [SimpleNamespace(display_name="Export in failover-granted in tests/unit/cluster/a.tcl"),
             SimpleNamespace(display_name="Busy script in tests/unit/pause.tcl")]
    jobs = [SimpleNamespace(job="test-valgrind-test (unit)", jobs=[
                SimpleNamespace(job="test-valgrind-test (unit)"), SimpleNamespace(job="test-valgrind-no-malloc (unit)")]),
            SimpleNamespace(job="test-macos-latest", jobs=[])]
    assert rehearsal.only_asked(tests, jobs) == (tests, jobs)

    monkeypatch.setenv("E2E_ONLY", "test-valgrind-no-malloc (unit)")
    assert rehearsal.only_asked(tests, jobs) == ([], jobs[:1])
    monkeypatch.setenv("E2E_ONLY", "Busy script")
    assert rehearsal.only_asked(tests, jobs) == (tests[1:], [])


_WRITES = ("POST", "PATCH", "PUT", "DELETE")
_PATHS = (
    "/issues", "/issues/1/comments", "/pulls", "/pulls/2", "/pulls/2/reviews", "/git/refs", "/git/refs/heads/x",
    "/contents/a", "/labels", "/issues/1/labels", "/actions/workflows/daily.yml/dispatches", "/merges",
)
_OTHER_LANES = tuple(lane for lane in rehearsal.LANES if lane != rehearsal.TARGET)


@pytest.mark.parametrize("method", _WRITES)
@pytest.mark.parametrize("path", _PATHS)
def test_no_write_reaches_the_target_of_the_earlier_rehearsals(method, path):
    assert rehearsal.TARGET != _OLD == rehearsal.OLD_TARGET
    with pytest.raises(rehearsal.ForkOnly, match="earlier rehearsals"):
        rehearsal.refuse_write(method, f"{API}/repos/{_OLD}{path}", "{}")
    with pytest.raises(rehearsal.ForkOnly, match="earlier rehearsals"):
        rehearsal.refuse_write(method, f"{API}/repos/{_OLD.upper()}{path}", "{}")
    rehearsal.refuse_write(method, f"{API}/repos/{rehearsal.TARGET}{path}", "{}")


@pytest.mark.parametrize("method", _WRITES)
@pytest.mark.parametrize("path", _PATHS)
def test_no_write_reaches_another_lanes_fork(method, path):
    assert len(rehearsal.LANES) == 3 and len(_OTHER_LANES) == 2 and rehearsal.NOT_OURS == (_OLD, *_OTHER_LANES)
    for other in _OTHER_LANES:
        with pytest.raises(rehearsal.ForkOnly, match="another lane"):
            rehearsal.refuse_write(method, f"{API}/repos/{other}{path}", "{}")
        with pytest.raises(rehearsal.ForkOnly, match="another lane"):
            rehearsal.refuse_write(method, f"{API}/repos/{other.upper()}", "{}")


def test_a_write_passes_to_the_target_and_to_where_the_run_is_and_to_nothing_else():
    owner, runs_under = rehearsal.TARGET.split("/")[0], rehearsal.RUNS_IN.split("/")[0]
    others = (
        f"{runs_under}/valkey-search", f"{owner}/another", f"{rehearsal.TARGET}-2", f"{_OLD}-rehearsal-2",
        f"{rehearsal.RUNS_IN}-2", "valkey-io/valkey", "valkey-io/valkey-ci-agent",
    )
    for repository in others:
        for method in _WRITES:
            with pytest.raises(rehearsal.ForkOnly):
                rehearsal.refuse_write(method, f"{API}/repos/{repository}/issues", "{}")
    for method in _WRITES:
        with pytest.raises(rehearsal.ForkOnly):
            rehearsal.refuse_write(method, f"{API}/repos/{_OLD}", "{}")
        rehearsal.refuse_write(method, f"{API}/repos/{rehearsal.RUNS_IN}/actions/workflows/agent-fix.yml/dispatches", "{}")


def test_no_push_reaches_the_old_target_or_another_lanes_fork(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    subprocess.run(["git", "-C", str(tmp_path), "remote", "add", "old", f"https://github.com/{_OLD}.git"], check=True)
    subprocess.run(
        ["git", "-C", str(tmp_path), "remote", "add", "lane", f"https://github.com/{_OTHER_LANES[0]}.git"], check=True,
    )
    old = (
        ["old", "a"], [f"https://github.com/{_OLD}.git", "a"], [f"https://github.com/{_OLD}", "a"],
        [f"git@github.com:{_OLD}.git", "a"], [f"https://x-access-token:t@github.com/{_OLD}.git", "HEAD:refs/heads/a"],
        [f"https://github.com/{_OLD.upper()}.git", "a"],
    )
    for args in old:
        with pytest.raises(rehearsal.ForkOnly, match="earlier rehearsals"):
            rehearsal.refuse_push(args, str(tmp_path))
    lanes = [["lane", "a"]] + [
        [url, "HEAD:refs/heads/a"] for other in _OTHER_LANES
        for url in (f"https://github.com/{other}.git", f"git@github.com:{other}.git",
                    f"https://x-access-token:t@github.com/{other}", f"https://github.com/{other.upper()}.git")
    ]
    for args in lanes:
        with pytest.raises(rehearsal.ForkOnly, match="another lane"):
            rehearsal.refuse_push(args, str(tmp_path))
    for url in (f"https://github.com/{rehearsal.TARGET}-2.git", "https://github.com/sarthakaggarwal97/valkey-search.git",
                f"https://github.com/{rehearsal.TARGET.split('/')[0]}/another.git"):
        with pytest.raises(rehearsal.ForkOnly):
            rehearsal.refuse_push([url, "a"], None)
    for url in (f"https://x-access-token:t@github.com/{rehearsal.TARGET}.git", f"https://github.com/{rehearsal.TARGET}",
                f"git@github.com:{rehearsal.TARGET}.git", f"https://github.com/{rehearsal.RUNS_IN}.git"):
        rehearsal.refuse_push([url, "a"], None)


def test_the_rules_are_installed_where_the_run_is_whoever_owns_the_target(monkeypatch):
    import urllib.request

    import requests

    kept = (requests.Session.request, urllib.request.urlopen, subprocess.run)
    # Set through monkeypatch first, so that what install() puts in their place is taken out again.
    monkeypatch.setattr(requests.Session, "request", kept[0])
    monkeypatch.setattr(urllib.request, "urlopen", kept[1])
    monkeypatch.setattr(subprocess, "run", kept[2])
    assert rehearsal.RUNS_IN == "sarthakaggarwal97/valkey-ci-agent" and not rehearsal.TARGET.startswith("sarthakaggarwal97/")
    monkeypatch.setenv("GITHUB_REPOSITORY", rehearsal.RUNS_IN)
    rehearsal.install()
    assert requests.Session.request is not kept[0] and urllib.request.urlopen is not kept[1] and subprocess.run is not kept[2]
    for other in (_OLD, "valkey-io/valkey", *_OTHER_LANES):
        with pytest.raises(rehearsal.ForkOnly):
            requests.Session().post(f"{API}/repos/{other}/issues/3/comments", data='{"body": "x"}')


def test_a_bare_number_in_a_commit_message_is_plain_words_unless_it_is_the_runs_own(monkeypatch):
    monkeypatch.setattr(rehearsal, "_own_items", set())
    message = "Fix node #3 (#150)\n\nSee #912 and #5476, valkey-io/valkey#7. Fixes #150"
    assert rehearsal.scrub(message, markdown=False) == (
        "Fix node number 3 (number 150)\n\nSee number 912 and upstream number 5476, upstream valkey number 7. "
        "Fixes number 150"
    )
    for url in (f"{API}/repos/{rehearsal.TARGET}/issues/150", f"{API}/repos/{rehearsal.TARGET}/pulls/912/comments?per_page=5",
                f"{API}/repos/{_OLD}/issues/3", f"{API}/repos/valkey-io/valkey/issues/3", f"{API}/repos/{rehearsal.TARGET}/issues",
                f"{API}/repos/{_OTHER_LANES[0]}/issues/3", f"{API}/repos/{rehearsal.TARGET}/actions/runs/5476"):
        rehearsal.note_own(url)
    assert rehearsal._own_items == {150, 912}
    assert rehearsal.scrub(message, markdown=False) == (
        "Fix node number 3 (#150)\n\nSee #912 and upstream number 5476, upstream valkey number 7. Fixes #150"
    )
    # What people read on the site keeps its numbers below the line, as before: there the number is the fork's item.
    assert rehearsal.scrub("Fix node #3, like #5476") == "Fix node #3, like upstream number 5476"


def test_installed_an_item_the_run_read_by_number_is_its_own_in_a_commit_message(monkeypatch):
    import urllib.request

    import requests

    sent: list[tuple] = []

    def session_request(self, method, url, **options):
        response = requests.Response()
        response.status_code = 200
        response.headers["Content-Type"] = "application/json; charset=utf-8"
        response._content = b"{}"
        return response

    def run(command, *args, **options):
        sent.append(tuple(command))
        return SimpleNamespace(stdout="", returncode=0)

    monkeypatch.setattr(requests.Session, "request", session_request)
    monkeypatch.setattr(urllib.request, "urlopen", urllib.request.urlopen)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setattr(rehearsal, "_own_items", set())
    monkeypatch.setenv("GITHUB_REPOSITORY", rehearsal.RUNS_IN)
    rehearsal.install()

    requests.Session().get(f"{API}/repos/{rehearsal.TARGET}/issues/104")
    subprocess.run(["git", "commit", "-m", "Fix it for #104\n\nNode #1 of #205 failed"], cwd="x")
    assert sent == [("git", "commit", "-m", "Fix it for #104\n\nNode number 1 of number 205 failed")]


def _tree_files():
    for folder in (".github", "scripts", "tests", "docs"):
        yield from (path for path in sorted((_ROOT / folder).rglob("*")) if path.is_file() and path.suffix != ".pyc")
    yield from (path for path in sorted(_ROOT.iterdir()) if path.is_file())


def _naming(name: str) -> list[str]:
    """The files of the tree that name the repository ``name``, and not a longer name that starts with it."""
    named = re.compile("(?:" + re.escape(name) + "|" + re.escape(name.replace("/", "__")) + r")(?![\w-])")
    return [
        path.relative_to(_ROOT).as_posix() for path in _tree_files()
        if named.search(path.read_text(encoding="utf-8", errors="replace"))
    ]


def test_no_file_of_the_tree_names_the_target_of_the_earlier_rehearsals():
    assert _naming(_OLD) == []


def test_only_the_rules_name_the_other_lanes():
    for other in _OTHER_LANES:
        assert _naming(other) == ["scripts/common/rehearsal.py"]


def test_every_place_that_names_a_target_names_this_one():
    from scripts.common import rehearsal_lane

    fork = re.compile(re.escape(rehearsal.TARGET) + r"(?![\w-])")
    owner = rehearsal.TARGET.split("/")[0]
    workflows = {
        "agent-fix-ci-issue-dispatch.yml": 1, "agent-fix-ci-issues.yml": 1, "agent-fix-comment-poll.yml": 1,
        "agent-fix-labelled-dispatch.yml": 2, "agent-fix-labelled.yml": 1, "agent-fix-review.yml": 1,
        "rehearsal-failed-job.yml": 1, "test-failure-detector-sweep.yml": 2,
    }
    for name, times in workflows.items():
        text = (_ROOT / ".github" / "workflows" / name).read_text(encoding="utf-8")
        assert len(fork.findall(text)) == times, name
    code = {
        "scripts/agent_fix/main.py": f'_SCOPE = "{rehearsal.TARGET}" if',
        "scripts/agent_fix/review.py": f'_SCOPE = "{rehearsal.TARGET}" if',
        "scripts/agent_fix/upkeep.py": f'if repo_full_name == "{rehearsal.TARGET}":',
        "scripts/backport/registry.py": f'if repo_full_name == "{rehearsal.TARGET}"',
        "scripts/agent_fix/engine.py": f'if name == "{rehearsal.TARGET.replace("/", "__")}":',
        "scripts/agent_fix/policy.py": f'ORG = "{owner}" if os.environ.get("E2E_BOT_LOGIN") else "valkey-io"',
    }
    for name, line in code.items():
        assert line in (_ROOT / name).read_text(encoding="utf-8"), name
    assert rehearsal_lane.TARGET == rehearsal.TARGET and rehearsal_lane.API == f"{API}/repos/{rehearsal.TARGET}"
    assert (rehearsal_lane.DEFAULT_BRANCH, rehearsal.DEFAULT_BRANCH) == ("rehearsal-t5-unstable",) * 2


def test_the_target_gets_valkeys_guide_and_valkeys_registry_entry():
    from scripts.agent_fix import engine

    asked = {"failed_job": True} if "failed_job" in inspect.signature(engine.guide_for).parameters else {}
    guide = engine.guide_for(rehearsal.TARGET, **asked)
    assert guide and guide == engine.guide_for("valkey-io/valkey", **asked)
    assert engine.guide_for(rehearsal.TARGET) == engine.guide_for("valkey-io/valkey")
    registry = load_registry(str(_ROOT / "repos.yml"))
    entry, valkey = registry.get_repo(rehearsal.TARGET), registry.get_repo("valkey-io/valkey")
    assert entry.repo == rehearsal.TARGET and entry.build_commands == valkey.build_commands and entry.branches == valkey.branches
    for other in (_OLD, *_OTHER_LANES):
        assert engine.guide_for(other, **asked) == ""
        with pytest.raises(KeyError):
            registry.get_repo(other)
        with pytest.raises(KeyError):
            registry.get_branch(other, "t5/6071-t1/9.0")


_FRONT_DOORS = """
from scripts.agent_fix import issue_dispatch, labelled, main, policy, review
from scripts.common import rehearsal

old = "sarthakaggarwal97/" + "valkey"
others = [lane for lane in rehearsal.LANES if lane != rehearsal.TARGET]
owner = rehearsal.TARGET.split("/")[0]
assert policy.ORG == labelled.ORG == issue_dispatch.ORG == owner, policy.ORG
assert main._SCOPE == review._SCOPE == rehearsal.TARGET, main._SCOPE
assert policy.is_bot_author("sarthakaggarwal97") and not policy.is_bot_author(owner)
asked = [({"repo": name, "issue": 1}, "only") for name in (old, *others)] + [({"repo": rehearsal.TARGET, "issue": 0}, "positive")]
for request, word in asked:
    try:
        labelled.plan_request(None, None, request, bot_login="sarthakaggarwal97")
    except ValueError as exc:
        assert word in str(exc), exc
    else:
        raise AssertionError(request)
for name in (old, *others):
    try:
        issue_dispatch.main(["--repo", name])
    except SystemExit as exc:
        assert exc.code == 2
    else:
        raise AssertionError(name)
"""


def test_with_the_bots_login_set_the_front_doors_take_the_target_and_refuse_the_others():
    env = {key: value for key, value in os.environ.items() if key != "GITHUB_REPOSITORY"}
    done = subprocess.run(
        [sys.executable, "-c", _FRONT_DOORS], cwd=_ROOT, env={**env, "E2E_BOT_LOGIN": "sarthakaggarwal97"},
        capture_output=True, text=True, check=False,
    )
    assert done.returncode == 0, done.stderr


def test_each_workflow_reads_this_lanes_secret_and_only_the_dispatch_token_reads_the_old_one():
    lane = f"REHEARSAL_PAT_L{rehearsal.LANES.index(rehearsal.TARGET) + 1}"
    used: dict[str, list[str]] = {}
    for path in sorted((_ROOT / ".github" / "workflows").glob("*.yml")):
        for name in re.findall(r"secrets\.(REHEARSAL_PAT\w*)", path.read_text(encoding="utf-8")):
            used.setdefault(name, []).append(path.name)
    assert set(used) == {lane, "REHEARSAL_PAT"}
    assert used["REHEARSAL_PAT"] == ["agent-fix-comment-poll.yml"]
    assert len(used[lane]) == 11 and used[lane].count("rehearsal-seed.yml") == 1
    poll = (_ROOT / ".github" / "workflows" / "agent-fix-comment-poll.yml").read_text(encoding="utf-8")
    assert re.search(r"id: dispatch-token\n(?:(?!id: ).*\n){1,6}?\s+PAT: \$\{\{ secrets\.REHEARSAL_PAT \}\}", poll)


def test_the_lane_tool_writes_to_this_lane_only_and_posts_nothing_that_links(monkeypatch):
    from scripts.common import rehearsal_lane as lane

    for text in ("ask @someone", "see #12", "valkey-io/valkey", "https://github.com/valkey-io/valkey/pull/1"):
        with pytest.raises(lane.Refused):
            lane.posted(text)
    assert lane.posted("Placeholder") == "Placeholder"
    for path in ("../../other/repo/issues", "issues", "https://api.github.com/repos/x/y", "/../../x/y"):
        with pytest.raises(lane.Refused):
            lane.call("GET", path)
    sent: list[tuple] = []

    def call(method, path, fields=None):
        sent.append((method, path, fields))
        if path.startswith("/commits/"):
            return 200, {"parents": [{"sha": "b" * 40}]}
        if path == "/pulls":
            return 201, {"number": 104, "html_url": "u"}
        return 201, {"object": {"sha": (fields or {}).get("sha", "")}}

    monkeypatch.setattr(lane, "call", call)
    made = lane.standin({"case": "6071", "run": "k1", "release": "9.0", "failing": "a" * 40})
    assert not made["failed"] and made["pull"]["number"] == 104 and made["branch"] == "t5/6071-k1/9.0"
    assert [(method, path) for method, path, _fields in sent] == [
        ("GET", f"/commits/{'a' * 40}"), ("POST", "/git/refs"), ("POST", "/git/refs"), ("POST", "/pulls"),
    ]
    assert sent[1][2] == {"ref": "refs/heads/t5/6071-k1/9.0", "sha": "b" * 40}
    assert sent[2][2] == {"ref": "refs/heads/agent/backport/sweep/t5/6071-k1/9.0", "sha": "a" * 40}
    assert (sent[3][2]["base"], sent[3][2]["head"]) == ("t5/6071-k1/9.0", "agent/backport/sweep/t5/6071-k1/9.0")
    assert "Trial 5 stand-in: release branch 9.0 for case 6071, run k1" == sent[3][2]["title"]
    with pytest.raises(lane.Refused):
        lane.standin({"case": "6071", "run": "K1!", "release": "9.0", "failing": "a" * 40})
    with pytest.raises(lane.Refused):
        lane.issue({"title": "x", "body": "by @a"})
    assert lane.close({"numbers": [104]})["closed"][0]["number"] == 104 and sent[-1][:2] == ("PATCH", "/issues/104")


def test_the_placeholders_stop_at_the_number_asked_for(monkeypatch):
    from scripts.common import rehearsal_lane as lane

    state = {"newest": 97, "posts": 0}

    def call(method, path, fields=None):
        if method == "GET":
            return 200, ([{"number": state["newest"]}] if "state=all" in path and state["newest"] else [])
        if method == "POST":
            state["posts"] += 1
            if state["posts"] == 1:
                return 403, {"message": "You have exceeded a secondary rate limit."}
            assert fields == {"title": "Placeholder"}
            state["newest"] += 1
            return 201, {"number": state["newest"]}
        return 200, {"state": "closed"}

    monkeypatch.setattr(lane, "call", call)
    done = lane.placeholders({"upto": 99}, sleep=lambda _seconds: None)
    assert (done["before"], done["newest"], done["waits"], done["failed"]) == (97, 99, 1, False)
    assert lane.placeholders({"upto": 99}, sleep=lambda _seconds: None)["newest"] == 99 and state["posts"] == 3
