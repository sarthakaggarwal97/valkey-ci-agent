"""Fork rehearsal only, do not merge: what a person, not the bot, writes to this branch's lane.

The lane's fork belongs to an organisation, and only the lane's own token
(an Actions secret, read by ``rehearsal-seed.yml`` alone) can write to it.
So the hand-made writes of a rehearsal go through here: the fork's set-up,
the placeholder issues that start its numbers at three digits, a stand-in
for a release branch, a copy of a detector issue, and the closing of what a
run opened. Reads need no token and are made locally.

Every request is to the lane's fork (``API``), and every text a person
would read is refused when it could link or notify (:func:`posted`). The
standard library only: it runs on a bare runner, with nothing installed.
"""

from __future__ import annotations

import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from typing import Any, Callable

TARGET = "sa97-labs-b/valkey"
API = f"https://api.github.com/repos/{TARGET}"
# The fork's default branch for the trial: upstream's default branch at a pinned commit.
DEFAULT_BRANCH = "rehearsal-t5-unstable"
PIN = "b36dda51604ef080eb54c34858d235fbe3225a8c"
# What a hand-made post may not hold: a mention notifies a person, the others can link upstream.
_NOT_POSTED_RE = re.compile(r"@|#[0-9]|valkey-io/|github\.com/valkey-io")
_SHA_RE = re.compile(r"[0-9a-f]{40}")
_BRANCH_RE = re.compile(r"[0-9A-Za-z][0-9A-Za-z._/-]*")
_PLACEHOLDER = "Placeholder"


class Refused(ValueError):
    """An operation that was not made."""


def posted(text: str) -> str:
    """``text``, when nothing in it links upstream or notifies anyone; else :class:`Refused`."""
    bad = [line for line in text.splitlines() if _NOT_POSTED_RE.search(line)]
    if bad:
        raise Refused("not posted, it could link or notify:\n" + "\n".join(bad))
    return text


def call(method: str, path: str, fields: dict[str, Any] | None = None) -> tuple[int, Any]:
    """One request to the lane's fork: the status and the answer's JSON. ``path`` is under the fork."""
    if (path and not path.startswith(("/", "?"))) or ".." in path:
        raise Refused(f"not a path under {TARGET}: {path}")
    request = urllib.request.Request(
        API + path, method=method, data=None if fields is None else json.dumps(fields).encode(),
        headers={
            "Authorization": f"Bearer {os.environ['LANE_TOKEN']}", "Accept": "application/vnd.github+json",
            "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "rehearsal-lane",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=60) as response:
            body, status = response.read(), int(response.status)
    except urllib.error.HTTPError as exc:
        body, status = exc.read(), int(exc.code)
    try:
        return status, json.loads(body) if body else None
    except ValueError:
        return status, body.decode("utf-8", "replace")[:500]


def _said(status: int, answer: Any, *keys: str) -> dict[str, Any]:
    """What a request answered, short: its status, the keys asked for, and the message of a refusal."""
    said: dict[str, Any] = {"status": status}
    if isinstance(answer, dict):
        said.update({key: answer[key] for key in keys if key in answer})
        if status >= 400:
            said["message"] = str(answer.get("message", ""))[:300]
    return said


def _ref(branch: str, sha: str, *, move: bool) -> dict[str, Any]:
    """Make ``branch`` at ``sha``; with ``move``, put an existing one there too."""
    if not _BRANCH_RE.fullmatch(branch) or not _SHA_RE.fullmatch(sha):
        raise Refused(f"not a branch and a full commit: {branch} {sha}")
    status, answer = call("POST", "/git/refs", {"ref": f"refs/heads/{branch}", "sha": sha})
    if status == 422 and move:
        status, answer = call("PATCH", f"/git/refs/heads/{branch}", {"sha": sha, "force": True})
    at = answer.get("object", {}).get("sha", "") if isinstance(answer, dict) else ""
    return {**_said(status, answer), "branch": branch, "sha": at}


def probe(_args: dict[str, Any]) -> dict[str, Any]:
    """How far the lane's token reaches: one branch made at the pin, read back and deleted."""
    token = os.environ["LANE_TOKEN"]
    kind = "classic" if token.startswith("ghp_") else "fine-grained" if token.startswith("github_pat_") else "other"
    status, repo = call("GET", "")
    made = _ref("t5/probe/reach", PIN, move=False)
    read = call("GET", "/git/ref/heads/t5/probe/reach")[0]
    deleted = call("DELETE", "/git/refs/heads/t5/probe/reach")[0]
    after = call("GET", "/git/ref/heads/t5/probe/reach")[0]
    return {
        "target": TARGET, "token_kind": kind,
        "repository": _said(status, repo, "has_issues", "default_branch", "permissions"),
        "actions": _said(*call("GET", "/actions/permissions"), "enabled", "allowed_actions"),
        "made": made, "read": read, "deleted": deleted, "after": after,
        "failed": not (made["status"] == 201 and read == 200 and deleted == 204 and after == 404),
    }


def setup(args: dict[str, Any]) -> dict[str, Any]:
    """Set the fork as the rehearsal needs it: issues, branch heads, the default branch, labels, permission."""
    done: dict[str, Any] = {"target": TARGET}
    done["issues"] = _said(*call("PATCH", "", {"has_issues": True}), "has_issues")
    done["heads"] = [_ref(str(branch), str(sha), move=True) for branch, sha in dict(args.get("heads", {})).items()]
    done["default_branch_ref"] = _ref(DEFAULT_BRANCH, PIN, move=True)
    done["default_branch"] = _said(*call("PATCH", "", {"default_branch": DEFAULT_BRANCH}), "default_branch")
    labels = []
    for name, color, description in args.get("labels", []):
        fields = {"color": str(color), "description": posted(str(description))}
        status, answer = call("POST", "/labels", {"name": posted(str(name)), **fields})
        if status == 422:
            status, answer = call("PATCH", f"/labels/{urllib.parse.quote(str(name), safe='')}", fields)
        labels.append({"name": name, "status": status})
    done["labels"] = labels
    if "workflow_permission" in args:
        done["workflow_permission"] = _said(*call("PUT", "/actions/permissions/workflow", dict(args["workflow_permission"])))
    done["workflow_permission_now"] = _said(
        *call("GET", "/actions/permissions/workflow"), "default_workflow_permissions", "can_approve_pull_request_reviews",
    )
    done["actions_now"] = _said(*call("GET", "/actions/permissions"), "enabled", "allowed_actions")
    done["failed"] = (
        done["issues"]["status"] != 200 or done["default_branch"]["status"] != 200
        or done["default_branch_ref"]["status"] not in (200, 201)
        or any(head["status"] not in (200, 201) for head in done["heads"])
        or any(label["status"] not in (200, 201) for label in labels)
    )
    return done


def _newest() -> int:
    """The newest issue or pull request number of the fork; 0 when it has none."""
    status, answer = call("GET", "/issues?state=all&per_page=1&sort=created&direction=desc")
    if status != 200 or not isinstance(answer, list):
        raise Refused(f"could not read the fork's newest number: {status} {answer}")
    return int(answer[0]["number"]) if answer else 0


def placeholders(args: dict[str, Any], sleep: Callable[[float], None] = time.sleep) -> dict[str, Any]:
    """Open and close empty issues until the fork's newest number is ``upto``: a run's numbers then have three digits."""
    upto = int(args.get("upto", 99))
    before = newest = _newest()
    waits = 0
    while newest < upto:
        status, answer = call("POST", "/issues", {"title": _PLACEHOLDER})
        if status in (403, 429) and waits < 20:
            # GitHub slows a burst of new issues down: wait and go on from the fork's own count.
            waits += 1
            sleep(60)
            newest = _newest()
            continue
        if status != 201:
            return {"target": TARGET, "before": before, "newest": newest, "failed": True, **_said(status, answer)}
        newest = int(answer["number"])
        closed = call("PATCH", f"/issues/{newest}", {"state": "closed", "state_reason": "not_planned"})[0]
        if closed != 200:
            return {"target": TARGET, "before": before, "newest": newest, "failed": True, "closing": closed}
        sleep(1)
    status, still_open = call("GET", "/issues?state=open&per_page=5")
    return {
        "target": TARGET, "before": before, "newest": newest, "waits": waits,
        "open": [item["number"] for item in still_open] if isinstance(still_open, list) else status,
        "failed": False,
    }


def standin(args: dict[str, Any]) -> dict[str, Any]:
    """The stand-in for one release-branch case and run: its two branches and the pull request between them.

    ``t5/<case>-<run>/<release>`` at the base commit, ``agent/backport/sweep/t5/<case>-<run>/<release>``
    at the commit the failed job tested, and an open pull request from the second into the first. The
    base is the failing commit's first parent unless one is given. The words are the ones of every
    stand-in of this trial.
    """
    case, run, release, failing = (str(args.get(key, "")) for key in ("case", "run", "release", "failing"))
    if not (
        re.fullmatch(r"[0-9]+", case) and re.fullmatch(r"[a-z0-9]{1,12}", run)
        and re.fullmatch(r"[0-9]+\.[0-9]+", release) and _SHA_RE.fullmatch(failing)
    ):
        raise Refused("standin needs case (digits), run (a to z, 0 to 9), release (N.N) and failing (40 hex)")
    base = str(args.get("base") or "")
    if not base:
        status, commit = call("GET", f"/commits/{failing}")
        base = str(commit["parents"][0]["sha"]) if status == 200 and commit.get("parents") else ""
    if not _SHA_RE.fullmatch(base):
        raise Refused(f"no base commit for {failing}")
    branch = f"t5/{case}-{run}/{release}"
    made = [_ref(branch, base, move=False), _ref(f"agent/backport/sweep/{branch}", failing, move=False)]
    if any(ref["status"] != 201 for ref in made):
        return {"target": TARGET, "branch": branch, "refs": made, "failed": True}
    title = f"Trial 5 stand-in: release branch {release} for case {case}, run {run}"
    body = (
        "Fork rehearsal only, do not merge. This pull request stands in for the backport sweep into release "
        f"branch {release}. Its head is the commit that the failed job tested. The fix bot is started on it by "
        "hand for one named job."
    )
    status, pull = call(
        "POST", "/pulls",
        {"title": posted(title), "body": posted(body), "head": f"agent/backport/sweep/{branch}", "base": branch},
    )
    return {
        "target": TARGET, "branch": branch, "base": base, "failing": failing, "refs": made,
        "pull": _said(status, pull, "number", "html_url"), "failed": status != 201,
    }


def issue(args: dict[str, Any]) -> dict[str, Any]:
    """Open one issue with ``title``, ``body`` and ``labels``: the copy of a detector issue a fix starts from."""
    fields = {
        "title": posted(str(args["title"])), "body": posted(str(args.get("body", ""))),
        "labels": [posted(str(label)) for label in args.get("labels", [])],
    }
    status, opened = call("POST", "/issues", fields)
    return {"target": TARGET, "issue": _said(status, opened, "number", "html_url"), "failed": status != 201}


def close(args: dict[str, Any]) -> dict[str, Any]:
    """Close each issue or pull request of ``numbers``. Nothing is deleted."""
    closed = []
    for number in args.get("numbers", []):
        status, answer = call("PATCH", f"/issues/{int(number)}", {"state": "closed"})
        closed.append({"number": int(number), **_said(status, answer, "state")})
    return {"target": TARGET, "closed": closed, "failed": any(item["status"] != 200 for item in closed)}


OPS: dict[str, Callable[[dict[str, Any]], dict[str, Any]]] = {
    "probe": probe, "setup": setup, "placeholders": placeholders, "standin": standin, "issue": issue, "close": close,
}


def main() -> int:
    op = os.environ.get("LANE_OP", "")
    if op not in OPS:
        raise SystemExit(f"no such operation: {op!r} (one of {', '.join(OPS)})")
    args = json.loads(os.environ.get("LANE_ARGS") or "{}")
    try:
        result = OPS[op](args)
    except Refused as exc:
        result = {"target": TARGET, "refused": str(exc), "failed": True}
    text = json.dumps({"op": op, **result}, indent=1, sort_keys=True)
    print(text)
    out = os.environ.get("LANE_OUT", "")
    if out:
        with open(out, "w", encoding="utf-8") as handle:
            handle.write(text + "\n")
    return 1 if result.get("failed") else 0


if __name__ == "__main__":
    raise SystemExit(main())
