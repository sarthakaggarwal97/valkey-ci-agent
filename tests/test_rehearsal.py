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


# --- The fork's own numbers past 2000 (the fork's newest item passed the line the scrub reads as upstream's) ---

_FORK = "sarthakaggarwal97/valkey"


def _own(monkeypatch, *numbers: int) -> None:
    monkeypatch.setattr(rehearsal, "_own_items", set(numbers))


@pytest.mark.parametrize("markdown", [True, False])
def test_at_the_line_a_number_that_is_not_the_forks_own_is_upstreams(monkeypatch, markdown):
    _own(monkeypatch)
    assert rehearsal.scrub("See #1999, #2000 and #2001.", markdown=markdown) == (
        "See #1999, upstream number 2000 and upstream number 2001."
    )


@pytest.mark.parametrize("markdown", [True, False])
def test_an_item_the_fork_showed_as_its_own_is_kept_whatever_its_size(monkeypatch, markdown):
    _own(monkeypatch, 2000, 2050, 31234)
    text = "Fixes #2050. Opened #2000 for #31234, like #2051 and #5476 (#2050)."
    assert rehearsal.scrub(text, markdown=markdown) == (
        "Fixes #2050. Opened #2000 for #31234, like upstream number 2051 and upstream number 5476 (#2050)."
    )
    _own(monkeypatch)
    assert rehearsal.scrub(text, markdown=markdown) == (
        "Fixes upstream number 2050. Opened upstream number 2000 for upstream number 31234, like upstream number 2051 "
        "and upstream number 5476 (upstream number 2050)."
    )


def test_an_own_item_in_a_commit_message_is_kept_and_no_other_number_is(monkeypatch):
    _own(monkeypatch, 2050)
    message = "Wait for the replica (#2050)\n\nNode #1 of #2051 failed; see `#2052` and #912.\n\nFixes #2050"
    assert rehearsal.scrub(message, markdown=False) == (
        "Wait for the replica (#2050)\n\nNode #1 of upstream number 2051 failed; see `upstream number 2052` and #912."
        "\n\nFixes #2050"
    )


@pytest.mark.parametrize("own", [(), (7, 912, 1999), (2050, 2100)])
def test_below_the_line_nothing_changed(monkeypatch, own):
    # What the scrub gave before the fork's numbers passed the line, written out: the same, whatever is the fork's own.
    _own(monkeypatch, *own)
    text = (
        "Introduced by valkey-io/valkey#476 (see https://github.com/valkey-io/valkey/pull/702#discussion_r1), like #505.\n"
        "@madolson asked for it. Fixes #912, node #1, (#1999)\n```diff\n+# valkey-io/valkey#1 and #7 stay in code\n```\n"
    )
    assert rehearsal.scrub(text) == (
        "Introduced by upstream valkey number 476 (see upstream valkey pull request 702), like #505.\n"
        "madolson asked for it. Fixes #912, node #1, (#1999)\n```diff\n+# valkey-io/valkey#1 and #7 stay in code\n```\n"
    )
    assert rehearsal.scrub("Fix it (#912)\n\n`@x` valkey-io/valkey#7 #1999", markdown=False) == (
        "Fix it (#912)\n\n`x` upstream valkey number 7 #1999"
    )


def test_an_upstream_address_or_a_full_reference_is_plain_words_even_when_the_number_is_the_forks_own(monkeypatch):
    _own(monkeypatch, 2050)
    assert rehearsal.scrub(
        "https://github.com/valkey-io/valkey/pull/2050, github.com/valkey-io/valkey/issues/2050 and valkey-io/valkey#2050"
    ) == "upstream valkey pull request 2050, upstream valkey issue 2050 and upstream valkey number 2050"
    # The fork's own address is the fork's: it is left, as it always was.
    assert rehearsal.scrub(f"https://github.com/{_FORK}/pull/2050") == f"https://github.com/{_FORK}/pull/2050"


def test_a_number_in_code_is_left_in_markdown_and_scrubbed_in_a_commit_message(monkeypatch):
    _own(monkeypatch, 2050)
    text = "Run `x #2051` then:\n```\n#2052 #2050\n```\n#2053"
    assert rehearsal.scrub(text) == "Run `x #2051` then:\n```\n#2052 #2050\n```\nupstream number 2053"
    assert rehearsal.scrub(text, markdown=False) == (
        "Run `x upstream number 2051` then:\n```\nupstream number 2052 #2050\n```\nupstream number 2053"
    )


def test_an_upstream_number_that_is_also_the_forks_own_item_reads_as_the_forks(monkeypatch):
    # The collision: the run's own pull request is 2050, and the case's text names upstream's change 2050 by a bare
    # number. The two cannot be told apart, and the number stays. On the fork it is the fork's item: it links the
    # run's own pull request, and names no upstream item by an address or a full reference.
    _own(monkeypatch, 2050)
    assert rehearsal.scrub("Since the change of (#2050) the default branch bumps the epoch.") == (
        "Since the change of (#2050) the default branch bumps the epoch."
    )
    assert rehearsal.scrub("Since valkey-io/valkey#2050 the default branch bumps the epoch.") == (
        "Since upstream valkey number 2050 the default branch bumps the epoch."
    )


def test_only_what_the_fork_answers_for_its_own_issues_and_pull_requests_is_its_own(monkeypatch):
    _own(monkeypatch)
    fork = f"{API}/repos/{_FORK}"

    def item(repo: str, kind: str, number: int) -> bytes:
        return b'{"url": "%s/repos/%s/%s/%d", "number": %d}' % (API.encode(), repo.encode(), kind.encode(), number, number)

    not_own = [
        (f"{fork}/issues/2060", 404, b'{"message": "Not Found"}'),
        (f"{fork}/pulls/2061", 500, item(_FORK, "pulls", 2061)),
        # The fork answers a commit with upstream's pull request: not under the fork.
        (f"{fork}/commits/{'a' * 40}/pulls", 200, b"[" + item("valkey-io/valkey", "pulls", 2062) + b"]"),
        # A run read from upstream, handed on as the fork's own, names upstream's pull requests under the fork's name.
        (f"{fork}/actions/runs/7", 200, rehearsal.as_fork(b'{"pull_requests": [' + item("valkey-io/valkey", "pulls", 2063) + b"]}")),
        (f"{API}/repos/valkey-io/valkey/issues/2064", 200, item("valkey-io/valkey", "issues", 2064)),
        (f"{API}/repos/sarthakaggarwal97/valkey-ci-agent/issues/2065", 200, item("sarthakaggarwal97/valkey-ci-agent", "issues", 2065)),
        (f"{API}/repos/sarthakaggarwal97/valkey-search/pulls/2066", 200, item("sarthakaggarwal97/valkey-search", "pulls", 2066)),
        (f"https://example.com/repos/{_FORK}/issues/2067", 200, item(_FORK, "issues", 2067)),
        # A comment's own address ends in the comment's id, not in an item's number.
        (f"{fork}/issues/comments/2068", 200, b'{"url": "%s/issues/comments/2068"}' % fork.encode()),
    ]
    for url, status, body in not_own:
        rehearsal.note_own(url, status, body)
    assert rehearsal._own_items == set()

    rehearsal.note_own(f"{fork}/issues/2050", 200, item(_FORK, "issues", 2050))
    rehearsal.note_own(f"{fork}/issues/2051/comments", 201, b'{"issue_url": "x"}')
    rehearsal.note_own(f"{fork}/pulls", 201, item(_FORK, "pulls", 2052))
    rehearsal.note_own(f"{fork}/issues?labels=test-failure&state=open", 200, b"[" + item(_FORK, "issues", 2053) + b", "
                       + item(_FORK, "issues", 2054) + b"]")
    rehearsal.note_own(f"{fork}/pulls/2055/reviews", 200)
    assert rehearsal._own_items == {2050, 2051, 2052, 2053, 2054, 2055}


def test_installed_the_runs_own_items_past_the_line_stay_the_forks_in_what_it_writes(monkeypatch):
    import urllib.request

    import requests

    sent: list[tuple] = []
    fork = f"{API}/repos/{_FORK}"

    def session_request(self, method, url, **options):
        sent.append((method, url, options.get("data")))
        response = requests.Response()
        response.status_code = 201 if method == "POST" else 200
        response.headers["Content-Type"] = "application/json; charset=utf-8"
        if method == "POST" and url == f"{fork}/pulls":
            response._content = b'{"url": "%s/pulls/2052", "number": 2052}' % fork.encode()
        elif url.endswith("/pulls"):
            response._content = b'[{"url": "https://api.github.com/repos/valkey-io/valkey/pulls/4092", "number": 4092}]'
        else:
            response._content = b"{}"
        return response

    def run(command, *args, **options):
        sent.append(("run", tuple(command), None))
        return SimpleNamespace(stdout="", returncode=0)

    monkeypatch.setattr(requests.Session, "request", session_request)
    monkeypatch.setattr(urllib.request, "urlopen", urllib.request.urlopen)
    monkeypatch.setattr(subprocess, "run", run)
    monkeypatch.setenv("GITHUB_REPOSITORY", "sarthakaggarwal97/valkey-ci-agent")
    _own(monkeypatch)
    rehearsal.install()
    session = requests.Session()

    # Nothing shown yet: every number from the line on is upstream's.
    session.post(f"{fork}/issues/2050/comments", data='{"body": "Opened #2052 for #2050, since #4092"}')
    assert sent[-1][2] == '{"body": "Opened upstream number 2052 for upstream number 2050, since upstream number 4092"}'
    # The comment itself reached issue 2050, so 2050 is the fork's from here on. The fork then answers a commit with
    # upstream's pull request 4092, which stays upstream's, and opens the run's own pull request 2052.
    session.get(f"{fork}/commits/{'a' * 40}/pulls")
    session.post(f"{fork}/pulls", data='{"title": "Fix it (#2050)", "body": "Fixes #2050, as #4092 does on #2051"}')
    assert sent[-1][2] == (
        '{"title": "Fix it (#2050)", "body": "Fixes #2050, as upstream number 4092 does on upstream number 2051"}'
    )
    session.post(f"{fork}/issues/2050/comments", data='{"body": "Opened #2052 for #2050, since #4092"}')
    assert sent[-1][2] == '{"body": "Opened #2052 for #2050, since upstream number 4092"}'
    subprocess.run(["git", "commit", "-m", "Fix it (#2050)\n\nSee #2052, #2051 and #912"], cwd="x")
    assert sent[-1][1] == ("git", "commit", "-m", "Fix it (#2050)\n\nSee #2052, upstream number 2051 and #912")
    assert rehearsal._own_items == {2050, 2052}
