"""Fork rehearsal only, do not merge: the rules every run on the fork keeps (scripts/common/rehearsal.py)."""

from __future__ import annotations

import subprocess
from types import SimpleNamespace

import pytest

from scripts.backport import ci_followup
from scripts.backport.registry import load_registry
from scripts.common import rehearsal

API = "https://api.github.com"


@pytest.mark.parametrize("method, path, payload", [
    ("POST", "/repos/sarthakaggarwal97/valkey/issues/1/comments", '{"body": "x"}'),
    ("PATCH", "/repos/sarthakaggarwal97/valkey/pulls/2", '{"title": "x"}'),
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
    fork = f"{API}/repos/sarthakaggarwal97/valkey"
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
        b'{"id":7,"head_branch":"rehearsal-t5-unstable","repository":{"full_name":"sarthakaggarwal97/valkey"},'
        b'"jobs_url":"https://api.github.com/repos/sarthakaggarwal97/valkey/actions/runs/7/jobs"}'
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


def test_a_push_goes_to_the_fork_owner_or_nowhere(tmp_path):
    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    for name, url in (("origin", "https://github.com/sarthakaggarwal97/valkey.git"),
                      ("upstream", "https://github.com/valkey-io/valkey.git")):
        subprocess.run(["git", "-C", str(tmp_path), "remote", "add", name, url], check=True)

    rehearsal.refuse_push(["--force-with-lease=refs/heads/a:", "origin", "HEAD:refs/heads/a"], str(tmp_path))
    rehearsal.refuse_push(["git@github.com:sarthakaggarwal97/valkey.git", "a"], None)
    for args in (["upstream", "a"], ["https://github.com/valkey-io/valkey.git", "a"], ["missing", "a"], []):
        with pytest.raises(rehearsal.ForkOnly):
            rehearsal.refuse_push(args, str(tmp_path))
    assert rehearsal.git_command(["git", "-c", "core.hooksPath=/dev/null", "-C", "x", "push", "origin"]) == ("push", 6)
    assert rehearsal.git_command(["git", "--version"]) == ("", 2)


def test_the_rules_are_installed_only_inside_the_forks_own_runs(monkeypatch):
    import requests

    before = requests.Session.request
    for repository in ("", "valkey-io/valkey-ci-agent"):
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
    entry, branch = registry.get_branch("sarthakaggarwal97/valkey", "t5/6071-t1/9.0")
    assert (entry.repo, branch.branch) == ("sarthakaggarwal97/valkey", "9.0")
    with pytest.raises(KeyError):
        registry.get_branch("sarthakaggarwal97/valkey", "t5/6071-t1/1.0")
    with pytest.raises(KeyError):
        registry.get_branch("valkey-io/valkey", "t5/6071-t1/9.0")


def test_a_request_that_names_a_job_is_that_job_on_the_stand_ins_sweep_pull_request(monkeypatch):
    entry = load_registry("repos.yml").get_repo("sarthakaggarwal97/valkey")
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

    assert asked == [("sarthakaggarwal97/valkey", "agent/backport/sweep/t5/6071-t1/9.0")]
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
        missing = "/repos/sarthakaggarwal97/valkey/actions/" in url
        response = requests.Response()
        response.status_code = 404 if missing else 200
        response.headers["Content-Type"] = "application/json; charset=utf-8"
        response._content = (
            b'{"head_branch":"unstable","url":"https://api.github.com/repos/valkey-io/valkey/actions/runs/7"}'
        )
        return response

    def urlopen(target, *args, **options):
        sent.append(("GET", target.full_url, dict(target.unredirected_hdrs)))
        if "/repos/sarthakaggarwal97/valkey/" in target.full_url:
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

    found = session.get(f"{API}/repos/sarthakaggarwal97/valkey/actions/runs/7")
    assert [url for _method, url, _data in sent] == [
        f"{API}/repos/sarthakaggarwal97/valkey/actions/runs/7", f"{API}/repos/valkey-io/valkey/actions/runs/7",
    ]
    assert found.content == (
        b'{"head_branch":"rehearsal-t5-unstable",'
        b'"url":"https://api.github.com/repos/sarthakaggarwal97/valkey/actions/runs/7"}'
    )

    sent.clear()
    session.post(f"{API}/repos/sarthakaggarwal97/valkey/issues/3/comments", data='{"body": "@a on valkey-io/valkey#9"}')
    assert sent == [("POST", f"{API}/repos/sarthakaggarwal97/valkey/issues/3/comments",
                     '{"body": "a on upstream valkey number 9"}')]
    with pytest.raises(rehearsal.ForkOnly):
        session.post(f"{API}/repos/valkey-io/valkey/issues/3/comments", data='{"body": "x"}')
    assert len(sent) == 1

    sent.clear()
    asked = urllib.request.Request(f"{API}/repos/sarthakaggarwal97/valkey/actions/jobs/9/logs")
    asked.add_unredirected_header("Authorization", "Bearer t")
    assert urllib.request.urlopen(asked, timeout=1).read() == b"the log"
    assert sent[-1] == ("GET", f"{API}/repos/valkey-io/valkey/actions/jobs/9/logs", {"Authorization": "Bearer t"})
    with pytest.raises(HTTPError):
        urllib.request.urlopen(urllib.request.Request(f"{API}/repos/sarthakaggarwal97/valkey/contents/a"))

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
