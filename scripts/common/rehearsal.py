"""Fork rehearsal only, do not merge: the rules every run on the fork keeps, in one place.

The rehearsal runs the fix bot in ``sarthakaggarwal97/valkey-ci-agent`` against
``sa97-labs-c/valkey``. Three rules hold for every process of such a
run, whatever front door started it, so they are kept here, under the bot's
code, and not in it:

* **A failed job is read from upstream, and nothing else is.** Most of the
  failures the rehearsal fixes are a flaky test that failed once in an
  upstream run. A run, a job or a run's artifact the fork does not have
  (GitHub answers 404 for its id) is read from ``valkey-io/valkey`` by that
  id, with a GET, and its JSON is handed on as the fork's own: the repository
  is named as the fork, and upstream's default branch as the fork's.
* **Every write is to the fork.** A request that is not a GET, and a
  ``git push``, to anything but the target and the repository the run is in
  stops the run. A GraphQL mutation names no repository, so it stops the run too.
* **Nothing written names an upstream issue, pull request or person.** The
  title, body and message of every write, and the message of every commit the
  bot makes, have such references rewritten as plain words (:func:`scrub`).
  In a commit's message a bare number is one too, unless it is the run's own.

:func:`install` puts them in place where a process starts
(``scripts/__init__.py``), inside the fork's own Actions runs only.
"""

from __future__ import annotations

import json
import os
import re
import subprocess
import urllib.request
from typing import Any
from urllib.error import HTTPError
from urllib.parse import urlsplit

import requests

# Where the run is: the repository whose Actions run the rehearsal, and whose workflows a poller starts.
RUNS_IN = "sarthakaggarwal97/valkey-ci-agent"
# The three lanes of the round, one fork each, so that runs of one case go side by side.
LANES = ("sa97-labs/valkey", "sa97-labs-b/valkey", "sa97-labs-c/valkey")
# The target: this branch's lane, the one repository a run reads its work from and writes it to.
TARGET = LANES[2]
FORK = TARGET
# The target of the rehearsals before this one. In two parts: no line names it whole.
OLD_TARGET = "/".join(("sarthakaggarwal97", "valkey"))
# What no run on this branch writes to, by name: the old target and the other two lanes.
NOT_OURS = (OLD_TARGET, *(lane for lane in LANES if lane != TARGET))
UPSTREAM = "valkey-io/valkey"
# The fork's default branch for the trial is upstream's default branch at a pinned commit.
DEFAULT_BRANCH = "rehearsal-t5-unstable"
UPSTREAM_DEFAULT_BRANCH = "unstable"

_GITHUB_HOSTS = frozenset({"api.github.com", "github.com", "uploads.github.com"})
_WRITES = frozenset({"POST", "PATCH", "PUT", "DELETE"})
# A run, a job or a run's artifact by its id, and what hangs under it: its jobs, its attempts, its log, its zip.
_RUN_OR_JOB_RE = re.compile(rf"^/repos/{re.escape(FORK)}(/actions/(?:runs|jobs|artifacts)/\d+(?:/.*)?)$")
_UPSTREAM_RUN_OR_JOB_RE = re.compile(r"^/repos(?:itories)?/[^?]*/actions/(?:runs|jobs|artifacts)/\d+")
_HEAD_BRANCH_RE = re.compile(rb'("head_branch":\s*)"' + UPSTREAM_DEFAULT_BRANCH.encode() + rb'"')
# The fields of a write that people read.
_WRITTEN = ("title", "body", "message")

_URL_RE = re.compile(
    r"(?:https?://)?(?:www\.)?github\.com/valkey-io/(?P<repo>[\w.-]+)/(?P<kind>issues|pull|actions/runs)/(?P<number>\d+)"
    r"[\w/#?=&.%-]*"
)
_KINDS = {"issues": "issue", "pull": "pull request", "actions/runs": "run"}
_SHORT_RE = re.compile(r"\bvalkey-io/(?P<repo>[\w.-]+)#(?P<number>\d+)")
# A bare number is the fork's own item while it is below this, and an upstream one the agent read in a
# commit subject from it on: the fork's highest number is under 1,000, the ones upstream now gets are over 6,000.
_UPSTREAM_NUMBERS_FROM = 2000
_BARE_RE = re.compile(r"(?<![\w&/])#(?P<number>\d+)\b")
# The items of the target this process read or wrote by their number: the run's own issue and pull requests.
# In the message of a commit the bot makes, a bare number stays a reference only when it is one of them: on a
# fork whose numbers start again, any other is a count from a log or an item of someone else's.
_OWN_ITEM_RE = re.compile(rf"^/repos/{re.escape(TARGET)}/(?:issues|pulls)/(\d+)(?:/|$)")
_own_items: set[int] = set()
_MENTION_RE = re.compile(r"(?<![\w./@-])@(?=[A-Za-z0-9])")
# Fenced blocks and inline code: GitHub links nothing inside them, and a patch there must stay a patch.
_CODE_RE = re.compile(r"(```.*?```|~~~.*?~~~|`[^`\n]+`)", re.DOTALL)


class ForkOnly(RuntimeError):
    """A write that would have left the fork."""


def _whose(other: str) -> str:
    """What a repository of ``NOT_OURS`` is, for the refusal."""
    return "the target of the earlier rehearsals" if other == OLD_TARGET else f"another lane's fork, {other}"


def scrub(text: str, *, markdown: bool = True) -> str:
    """``text`` with every upstream issue, pull request and run reference as plain words, and no mention.

    In Markdown, code is left as it is. A commit message has no code to GitHub, and is scrubbed whole:
    there a bare number that is not the run's own item is plain words too.
    """
    if not markdown:
        return _plain(text, commit=True)
    return "".join(part if index % 2 else _plain(part) for index, part in enumerate(_CODE_RE.split(text)))


def _plain(text: str, commit: bool = False) -> str:
    text = _URL_RE.sub(lambda found: f"upstream {found['repo']} {_KINDS[found['kind']]} {found['number']}", text)
    text = _SHORT_RE.sub(lambda found: f"upstream {found['repo']} number {found['number']}", text)
    text = _BARE_RE.sub(
        lambda found: f"upstream number {found['number']}"
        if int(found["number"]) >= _UPSTREAM_NUMBERS_FROM
        else f"number {found['number']}" if commit and int(found["number"]) not in _own_items else found.group(0),
        text,
    )
    return _MENTION_RE.sub("", text)


def scrubbed(payload: Any) -> Any:
    """A write's JSON payload, as it was given (text, bytes or a mapping), with what people read scrubbed."""
    if isinstance(payload, dict):
        return {
            key: scrub(value) if key in _WRITTEN and isinstance(value, str) else value for key, value in payload.items()
        }
    if isinstance(payload, (str, bytes)):
        try:
            fields = json.loads(payload)
        except ValueError:
            return payload
        if not isinstance(fields, dict):
            return payload
        text = json.dumps(scrubbed(fields))
        return text.encode() if isinstance(payload, bytes) else text
    return payload


def refuse_write(method: str, url: str, payload: Any = None) -> None:
    """Raise :class:`ForkOnly` for a request to GitHub that writes anywhere but the target or where the run is."""
    parts = urlsplit(url)
    if method.upper() not in _WRITES or (parts.hostname or "").lower() not in _GITHUB_HOSTS:
        return
    asked = parts.path.lower().rstrip("/")
    for other in NOT_OURS:
        if asked == f"/repos/{other}" or asked.startswith(f"/repos/{other}/"):
            raise ForkOnly(f"Fork rehearsal: {method.upper()} {parts.path} is a write to {_whose(other)}.")
    if parts.path.startswith((f"/repos/{TARGET}/", f"/repos/{RUNS_IN}/")):
        return
    if parts.path == "/graphql":
        text = payload.decode("utf-8", "replace") if isinstance(payload, bytes) else json.dumps(payload) if isinstance(
            payload, dict) else str(payload or "")
        if "mutation" not in text:
            return
        raise ForkOnly("Fork rehearsal: a GraphQL mutation names no repository, so it is not sent.")
    raise ForkOnly(f"Fork rehearsal: {method.upper()} {parts.path} is not a write to {TARGET} or {RUNS_IN}.")


def note_own(url: str) -> None:
    """Keep the number of an issue or pull request of the target that ``url`` reads or writes."""
    found = _OWN_ITEM_RE.match(urlsplit(url).path)
    if found is not None:
        _own_items.add(int(found.group(1)))


def upstream_url(url: str) -> str:
    """Where upstream keeps the run, job or artifact ``url`` asks the fork for; "" for any other URL."""
    parts = urlsplit(url)
    found = _RUN_OR_JOB_RE.match(parts.path)
    if (parts.hostname or "").lower() != "api.github.com" or found is None:
        return ""
    return parts._replace(path=f"/repos/{UPSTREAM}{found.group(1)}").geturl()


def as_fork(body: bytes) -> bytes:
    """An upstream run's or job's JSON as the fork's own: its repository, and its default branch."""
    return _HEAD_BRANCH_RE.sub(rb'\1"' + DEFAULT_BRANCH.encode() + rb'"', body.replace(UPSTREAM.encode(), FORK.encode()))


def refuse_push(args: list[str], cwd: str | None, run: Any = subprocess.run) -> None:
    """Raise :class:`ForkOnly` for a ``git push`` to anything but the target or where the run is."""
    remote = next((word for word in args if not word.startswith("-")), "")
    url = remote
    if remote and "://" not in remote and not remote.startswith("git@"):
        url = run(
            ["git", "remote", "get-url", "--push", remote], cwd=cwd, capture_output=True, text=True, check=False,
        ).stdout.strip()
    where = url or remote or "an unnamed remote"
    for other in NOT_OURS:
        if re.search(rf"github\.com[:/]{re.escape(other)}(?:\.git)?/?$", url, re.IGNORECASE):
            raise ForkOnly(f"Fork rehearsal: git push to {where} is a push to {_whose(other)}.")
    if not re.search(rf"github\.com[:/](?:{re.escape(TARGET)}|{re.escape(RUNS_IN)})(?:\.git)?/?$", url):
        raise ForkOnly(f"Fork rehearsal: git push to {where} is not a push to {TARGET} or {RUNS_IN}.")


def git_command(argv: list[str]) -> tuple[str, int]:
    """The git subcommand in ``argv`` (``git -c a=b -C dir push ...``) and where its own arguments start."""
    index = 1
    while index < len(argv):
        word = argv[index]
        if word in ("-c", "-C"):
            index += 2
        elif word.startswith("-"):
            index += 1
        else:
            return word, index + 1
    return "", len(argv)


def tagged(branch: str, release: str) -> str:
    """The fix branch of one run: ``agent/fix/upstream/<digest>`` with the run's name before the digest.

    A release branch's stand-in is ``t5/<case>-<arm><n>/<release>``, one a
    run, and its middle part names the run. The bot's one branch a test
    would stop a second run of a case at the first run's pull request.
    """
    parts = release.split("/")
    if len(parts) != 3 or parts[0] != "t5":
        return branch
    prefix, digest = branch.rsplit("/", 1)
    return f"{prefix}/{parts[1]}/{digest}"


def only_asked(tests: list[Any], jobs: list[Any]) -> tuple[list[Any], list[Any]]:
    """The detector's failures that ``E2E_ONLY`` names, or all of them when it names none.

    A run the detector reads from upstream has the failures of other cases
    too, each of which another owner files. A test's failure is kept when the
    text is in its name (``<test> in <file>``), a job's when the text is the
    name of one of its jobs.
    """
    only = os.environ.get("E2E_ONLY", "").strip()
    if not only:
        return tests, jobs
    return (
        [failure for failure in tests if only in failure.display_name],
        [failure for failure in jobs if only in (failure.job, *(ref.job for ref in failure.jobs))],
    )


def install() -> None:
    """Keep the three rules in this process, when it is one of the fork's own Actions runs."""
    if os.environ.get("GITHUB_REPOSITORY", "") != RUNS_IN:
        return
    session_request = requests.Session.request
    urlopen = urllib.request.urlopen
    run = subprocess.run

    def request(self: requests.Session, method: str, url: str, **options: Any) -> requests.Response:
        method = str(method).upper()
        refuse_write(method, url, options.get("data") or options.get("json"))
        note_own(url)
        if method in _WRITES:
            for name in ("data", "json"):
                if options.get(name):
                    options[name] = scrubbed(options[name])
        response = session_request(self, method, url, **options)
        other = upstream_url(url) if method == "GET" and response.status_code == 404 else ""
        if other:
            response = session_request(self, method, other, **options)
        if method == "GET" and (other or _UPSTREAM_RUN_OR_JOB_RE.match(urlsplit(url).path)):
            if "json" in response.headers.get("Content-Type", "") and not options.get("stream"):
                response._content = as_fork(response.content)
        return response

    def opened(target: Any, *args: Any, **options: Any) -> Any:
        asked = isinstance(target, urllib.request.Request)
        url = target.full_url if asked else str(target)
        payload = target.data if asked else options.get("data", args[0] if args else None)
        method = target.get_method() if asked else "POST" if payload is not None else "GET"
        refuse_write(method, url, payload)
        note_own(url)
        try:
            return urlopen(target, *args, **options)
        except HTTPError as exc:
            other = upstream_url(url) if method == "GET" and exc.code == 404 else ""
            if not other:
                raise
        again = urllib.request.Request(other, headers=dict(target.headers) if asked else {})
        for name, value in (target.unredirected_hdrs.items() if asked else ()):
            again.add_unredirected_header(name, value)
        return urlopen(again, *args, **options)

    def ran(command: Any, *args: Any, **options: Any) -> Any:
        if isinstance(command, (list, tuple)) and command and os.path.basename(str(command[0])) == "git":
            argv = [str(word) for word in command]
            subcommand, start = git_command(argv)
            if subcommand == "push":
                refuse_push(argv[start:], options.get("cwd"), run)
            if subcommand == "commit":
                for index in range(start, len(argv) - 1):
                    if argv[index] == "-m":
                        argv[index + 1] = scrub(argv[index + 1], markdown=False)
                command = argv
        return run(command, *args, **options)

    setattr(requests.Session, "request", request)
    setattr(urllib.request, "urlopen", opened)
    setattr(subprocess, "run", ran)
