#!/usr/bin/env python3
"""Turn an upstream valkey-ci-agent tree into a fork rehearsal harness.

Only identity substitutions: valkey-io -> sarthakaggarwal97, the App token
steps -> the rehearsal PAT (recording the permissions production requests),
and the bot/team identity checks -> the fork owner. Everything else runs as
merged upstream.
"""
from __future__ import annotations

import pathlib
import re
import sys

ROOT = pathlib.Path(sys.argv[1])
OWNER = "sarthakaggarwal97"
USER_ID = "25262500"
changes: list[str] = []


def edit(path: str, old: str, new: str, *, count: int | None = None, regex: bool = False) -> None:
    p = ROOT / path
    text = p.read_text()
    if regex:
        updated, n = re.subn(old, new, text)
    else:
        n = text.count(old)
        updated = text.replace(old, new)
    if n == 0 or (count is not None and n != count):
        raise SystemExit(f"{path}: expected {count or '>=1'} of {old!r}, found {n}")
    p.write_text(updated)
    changes.append(f"{path}: {n}x {old[:60]!r}")


def append(path: str, text: str) -> None:
    p = ROOT / path
    p.write_text(p.read_text() + text)
    changes.append(f"{path}: appended {text.count(chr(10))} lines")


TOKEN_STEP = re.compile(
    r"(?P<indent>[ ]+)uses: actions/create-github-app-token@[0-9a-f]+ # v[\d.]+\n"
    r"(?P=indent)with:\n(?P<with>(?:(?P=indent)  .*\n)+)"
)


def pat_steps(text: str) -> tuple[str, int]:
    def repl(m: re.Match[str]) -> str:
        ind = m.group("indent")
        lines = [ln.strip() for ln in m.group("with").splitlines()]
        requested = [ln for ln in lines if ln.startswith(("permission-", "repositories:", "owner:"))]
        # repositories may be a block list; collect continuation entries too
        record = "; ".join(ln for ln in lines if not ln.startswith(("app-id", "private-key", "#")))
        out = [
            f"{ind}# REHEARSAL: the PAT stands in for the App token. Production requests:",
            f"{ind}#   {record}",
            f"{ind}shell: bash",
            f"{ind}env:",
            f"{ind}  PAT: ${{{{ secrets.REHEARSAL_PAT }}}}",
            f"{ind}run: |",
            f"{ind}  echo '::notice title=App token scope (production)::{record}'",
            f'{ind}  echo "token=${{PAT}}" >> "$GITHUB_OUTPUT"',
            f'{ind}  echo "app-slug={OWNER}" >> "$GITHUB_OUTPUT"',
        ]
        del requested
        return "\n".join(out) + "\n"

    return TOKEN_STEP.subn(repl, text)


def release_notes() -> None:
    """The release automation on the fork (the first rehearsal, 2026-10)."""
    wf = ROOT / ".github/workflows"
    for path in sorted(wf.glob("release*.yml")):
        rel = str(path.relative_to(ROOT))
        text = path.read_text()
        text, n = pat_steps(text)
        if n:
            changes.append(f"{rel}: {n} App token step(s) -> PAT")
        n2 = text.count("github.repository == 'valkey-io/valkey-ci-agent'")
        text = text.replace(
            "github.repository == 'valkey-io/valkey-ci-agent'",
            f"github.repository == '{OWNER}/valkey-ci-agent'",
        )
        if n2:
            changes.append(f"{rel}: {n2} repository gate(s)")
        path.write_text(text)

    edit(".github/workflows/release-notes-cut.yml",
         'export RELEASE_NOTES_REPO="valkey-io/${RELEASE_NOTES_TARGET_REPO_NAME}"',
         f'export RELEASE_NOTES_REPO="{OWNER}/${{RELEASE_NOTES_TARGET_REPO_NAME}}"', count=1)
    edit(".github/workflows/release-notes-cut.yml",
         "HAS_APP_CREDS: ${{ secrets.VALKEYRIE_BOT_APP_ID != '' && secrets.VALKEYRIE_BOT_PRIVATE_KEY != '' }}",
         "HAS_APP_CREDS: ${{ secrets.REHEARSAL_PAT != '' }}", count=1)
    edit(".github/workflows/release-prepare.yml", "--repo valkey-io/valkey ", f"--repo {OWNER}/valkey ", count=1)
    edit(".github/workflows/release-publish.yml",
         "uses: valkey-io/valkey-release-automation/.github/workflows/qualify-release.yml@main",
         f"uses: {OWNER}/valkey-release-automation/.github/workflows/qualify-release.yml@main", count=1)
    edit(".github/workflows/release-notes-review.yml",
         "github.event.sender.id == 284117741", f"github.event.sender.id == {USER_ID}", count=1)
    # The team lookups cannot run against a personal account: authorize the fork
    # owner through the gate's existing allowlist, which production leaves empty.
    for name in ("release-notes-review.yml", "release-notes-review-watch.yml"):
        edit(f".github/workflows/{name}",
             "          RELEASE_NOTES_REVIEW_TOKEN:",
             f"          CI_FIX_AUTH_ALLOWLIST: {OWNER}\n          RELEASE_NOTES_REVIEW_TOKEN:")

    edit("release_policy.yml", "repo: valkey-io/valkey\n", f"repo: {OWNER}/valkey\n", count=1)
    edit("scripts/release/authorize.py",
         '    lookup_failures: list[str] = []\n',
         f'    # REHEARSAL: a personal account has no teams; only the fork owner may act.\n'
         f'    if policy.repo == "{OWNER}/valkey":\n'
         f'        if actor.casefold() != "{OWNER}":\n'
         f'            raise NotAuthorizedError(f"@{{actor}} is not the rehearsal fork owner")\n'
         f'        return\n\n'
         '    lookup_failures: list[str] = []\n', count=1)
    edit("scripts/release/tracker.py", '    return login.endswith("[bot]")',
         f'    return login.endswith("[bot]") or login == "{OWNER}"  # REHEARSAL', count=1)
    for name in ("valkey", "valkey-ci-agent", "valkey-release-automation"):
        edit("scripts/release/tracker.py", f'default="valkey-io/{name}"', f'default="{OWNER}/{name}"', count=1)

    edit("scripts/release_notes/review.py",
         'REPOSITORIES = tuple(f"valkey-io/{name}"', f'REPOSITORIES = tuple(f"{OWNER}/{{name}}"', count=1)
    edit("scripts/release_notes/review.py",
         'repo_full_name=f"valkey-io/{repo_name}"', f'repo_full_name=f"{OWNER}/{{repo_name}}"', count=1)
    edit("scripts/release_notes/review.py",
         '!= f"{APP_LOGIN}[bot]":', f'!= "{OWNER}":  # REHEARSAL', count=1)
    # The PAT posts the bot's "Addressed in" replies as the same user who
    # reviews; keep those replies out of the human comments, as [bot] does.
    edit("scripts/release_notes/review.py",
         '            and not self.author_login.endswith("[bot]")\n        )',
         '            and not self.author_login.endswith("[bot]")\n'
         f'            and not (self.author_login == "{OWNER}" and self.body.startswith("Addressed in ["))  # REHEARSAL\n'
         '        )', count=1)
    edit("scripts/release_notes/review_poll.py",
         'AGENT_REPO = "valkey-io/valkey-ci-agent"', f'AGENT_REPO = "{OWNER}/valkey-ci-agent"', count=1)
    edit("scripts/release_notes/review_poll.py",
         'else f"valkey-io/{args.repo}"', f'else f"{OWNER}/{{args.repo}}"', count=1)
    for path in ("scripts/release_notes/review_poll.py", "scripts/release_notes/review_handler.py"):
        edit(path, "f\"{os.environ['RELEASE_NOTES_REVIEW_APP_SLUG']}[bot]\"",
             "os.environ['RELEASE_NOTES_REVIEW_APP_SLUG']  # REHEARSAL: PAT user, no [bot]")

    leftover = [
        f"{p.relative_to(ROOT)}:{i}: {ln.strip()}"
        for p in wf.glob("release*.yml")
        for i, ln in enumerate(p.read_text().splitlines(), 1)
        if not ln.strip().startswith("#") and ("uses: actions/create-github-app-token" in ln) or "valkey-io/valkey-ci-agent'" in ln
    ]
    if leftover:
        raise SystemExit("leftover:\n" + "\n".join(leftover))


def gate(path: str) -> None:
    """The repository gate(s) of one workflow -> the fork."""
    edit(path, "github.repository == 'valkey-io/valkey-ci-agent'", f"github.repository == '{OWNER}/valkey-ci-agent'")


def pat(path: str, count: int) -> None:
    """Every App token step of one workflow -> the PAT (``pat_steps``)."""
    p = ROOT / path
    text, n = pat_steps(p.read_text())
    if n != count:
        raise SystemExit(f"{path}: expected {count} App token step(s), found {n}")
    p.write_text(text)
    changes.append(f"{path}: {n} App token step(s) -> PAT")



def classic_pat(path: str, count: int) -> None:
    """The PAT steps of one workflow -> VALKEY_GITHUB_TOKEN, the classic PAT: REHEARSAL_PAT (fine-grained) sees
    neither the private stand-in repository nor the owner's project boards (fork runs 47466026674, 47466235924)."""
    edit(path, "PAT: ${{ secrets.REHEARSAL_PAT }}\n",
         "PAT: ${{ secrets.VALKEY_GITHUB_TOKEN }}  # Fork rehearsal only: the classic PAT reads private repos and boards\n",
         count=count)


E2E = f"E2E_BOT_LOGIN: {OWNER}  # Fork rehearsal only: the PAT's user stands in for the bot"


def trial4() -> None:
    """Factory trial 4: PRs 183 (promote), 184 (review poll), 185 (sweep), 189 (learning) on the fork.

    The agent-fix flows themselves are the trial-3 harness commits, cherry-picked
    ahead of this; this covers what the four pull requests add, and the one
    guard main grew since trial 3 (``policy.ORG``, #182).
    """
    # policy.ORG guards the labelled plan (#182) and the dispatcher: on the fork the organisation is the PAT's user,
    # which every plan/publish/dispatch/poll job already names in E2E_BOT_LOGIN.
    edit("scripts/agent_fix/policy.py", 'ORG = "valkey-io"',
         'ORG = os.environ.get("E2E_BOT_LOGIN") or "valkey-io"  # Fork rehearsal only, do not merge: the fork owner', count=1)
    # gate._auth_allowlist() (knob row 7) is empty under f"{ORG}/": with ORG the fork owner, the fork's own Actions
    # runs are "under ORG", AGENT_FIX_AUTH_ALLOWLIST is empty there, and is_authorized asks the fork owner's
    # (non-existent) organization for team membership, 404, fail closed (poll run 47525103174). The guard names the
    # production organization here, so the allowlist still dies under valkey-io/* and lives on the fork.
    edit("scripts/agent_fix/gate.py",
         '    if os.environ.get("GITHUB_REPOSITORY", "").startswith(f"{ORG}/"):\n',
         '    # Fork rehearsal only, do not merge: ORG is the fork owner here, so the guard must name the production\n'
         '    # organization or the allowlist is empty inside the fork\'s own Actions runs.\n'
         '    if os.environ.get("GITHUB_REPOSITORY", "").startswith("valkey-io/"):\n', count=1)

    # (a) PR 183, promote: private reports in the fork owner's private repository, issues in the fork owner's
    # repositories, a 30-minute wait instead of seven days, the PAT's user as the bot that claims and counts; a hand-started run
    # publishes with dry_run off and does not need AGENT_FIX_DISPATCH.
    wf = ".github/workflows/agent-fix-promote.yml"
    gate(wf)
    pat(wf, 1)
    classic_pat(wf, 1)
    edit(wf, "args=(--source valkey-io/valkey-security --labelled valkey-io/valkey)",
         f"args=(--source {OWNER}/valkey-security-rehearsal --labelled {OWNER}/valkey)", count=1)
    edit(wf, "          DRY_RUN: ${{ github.event_name == 'workflow_dispatch' && (inputs.dry_run || vars.AGENT_FIX_DISPATCH != 'true') }}\n",
         "          # Fork rehearsal only, do not merge: a hand-started run publishes with dry_run off, without the switch.\n"
         "          DRY_RUN: ${{ github.event_name == 'workflow_dispatch' && inputs.dry_run }}\n"
         f"          {E2E}\n", count=1)
    edit("scripts/agent_fix/promote.py", 'ORG = "valkey-io"',
         'ORG = os.environ.get("E2E_BOT_LOGIN") or "valkey-io"  # Fork rehearsal only, do not merge: the fork owner', count=1)
    # 30 minutes, not 0: the hold is under test, and a label event cannot be backdated. (The message then says
    # "less than 0 days ago": _WAIT.days of 30 minutes.)
    edit("scripts/agent_fix/promote.py", "_WAIT = timedelta(days=7)\n",
         "_WAIT = timedelta(minutes=30) if os.environ.get(\"E2E_BOT_LOGIN\") else timedelta(days=7)  # Fork rehearsal only, do not merge\n",
         count=1)
    edit("scripts/agent_fix/promote.py", 'labelled=args.labelled, bot_login=f"{APP_LOGIN}[bot]",',
         'labelled=args.labelled, bot_login=os.environ.get("E2E_BOT_LOGIN") or f"{APP_LOGIN}[bot]",  # Fork rehearsal only', count=1)

    # (b) PR 189, learning: the collection searches the fork owner's repositories for the PAT user's work. One
    # account is bot and committer there: what the bot wrote carries a marker (every bot comment does, and the
    # trial-3 harness marks the bot's review replies); the person's words do not. The report files in
    # GITHUB_REPOSITORY, the fork, with the PAT; the model path is agent-fix-job.yml's (AWS_ROLE_ARN, Bedrock).
    wf = ".github/workflows/learning.yml"
    gate(wf)
    pat(wf, 2)
    classic_pat(wf, 2)
    edit(wf, "          TARGET_TOKEN: ${{ steps.org-token.outputs.token }}\n",
         f"          TARGET_TOKEN: ${{{{ steps.org-token.outputs.token }}}}\n          {E2E}\n", count=1)
    edit(wf, "          AGENT_TOKEN: ${{ steps.agent-token.outputs.token }}\n",
         f"          AGENT_TOKEN: ${{{{ steps.agent-token.outputs.token }}}}\n          {E2E}\n", count=1)
    # (PR 189 at 13feb273 had left the fix step an empty ``env:`` GitHub refused; 53a57d92 dropped it, so the
    # harness no longer touches that step.)
    c = "scripts/learning/collect.py"
    edit(c, "WEEKS = 12\n",
         "WEEKS = 12\n"
         "# Fork rehearsal only, do not merge: the PAT's user stands in for the bot, and is also the committer. What\n"
         "# the bot wrote carries a marker (every bot comment does; the trial-3 harness marks its review replies).\n"
         "_E2E_LOGIN = os.environ.get(\"E2E_BOT_LOGIN\", \"\")\n"
         "_E2E_REPLY_MARKER = \"<!-- fork rehearsal: the bot's own reply -->\"\n", count=1)
    edit(c, '    return frozenset({APP_LOGIN, f"{APP_LOGIN}[bot]"})\n',
         '    return frozenset({_E2E_LOGIN}) if _E2E_LOGIN else frozenset({APP_LOGIN, f"{APP_LOGIN}[bot]"})  # Fork rehearsal only\n'
         "\n\n"
         "def _by_bot(author: dict[str, Any] | None, text: str, bots: frozenset[str]) -> bool:\n"
         '    """Fork rehearsal only, do not merge: whether ``text`` by ``author`` is the bot\'s, which on the fork its marker says."""\n'
         "    return _login(author) in bots and (\n"
         "        not _E2E_LOGIN or bool(_MARKER_RE.search(text)) or text.startswith(_E2E_REPLY_MARKER)\n"
         "    )\n", count=1)
    edit(c, '    for query in (\n        f"org:{ORG} author:app/{APP_LOGIN} updated:>={since}",\n'
            '        f"org:{ORG} commenter:app/{APP_LOGIN} -author:app/{APP_LOGIN} updated:>={since}",\n    ):\n',
         '    queries = (\n        f"org:{ORG} author:app/{APP_LOGIN} updated:>={since}",\n'
         '        f"org:{ORG} commenter:app/{APP_LOGIN} -author:app/{APP_LOGIN} updated:>={since}",\n    )\n'
         "    if _E2E_LOGIN:  # Fork rehearsal only, do not merge: a user's repositories, the PAT's user's work\n"
         '        queries = (f"user:{ORG} author:{_E2E_LOGIN} updated:>={since}", f"user:{ORG} commenter:{_E2E_LOGIN} updated:>={since}")\n'
         "    for query in queries:\n", count=1)
    edit(c, '        lambda: list(repo.get_issues(state="all", creator=f"{APP_LOGIN}[bot]")), retries=3, description="list issues",\n',
         '        lambda: list(repo.get_issues(state="all", creator=_E2E_LOGIN or f"{APP_LOGIN}[bot]")), retries=3,  # Fork rehearsal only\n'
         '        description="list issues",\n', count=1)
    edit(c, '    ours = _login(node["author"]) in bots\n',
         '    ours = _login(node["author"]) in bots and (  # Fork rehearsal only, do not merge: the bot\'s by branch or marker\n'
         '        not _E2E_LOGIN or bool(workflow_of(str(node.get("headRefName") or ""), [body]))\n    )\n', count=1)
    edit(c, '            for comment in comments if _login(comment["author"]) in bots\n',
         '            for comment in comments if _by_bot(comment["author"], str(comment["body"] or ""), bots)  # Fork rehearsal only\n',
         count=1)
    edit(c, '             if _is_person(comment["author"], bots)]\n',
         '             if _is_person(comment["author"], bots, str(comment["body"] or ""))]\n', count=1)
    edit(c, '            if _is_person(review["author"], bots) and review["state"] != "PENDING"\n',
         '            if _is_person(review["author"], bots, str(review["body"] or "")) and review["state"] != "PENDING"\n', count=1)
    edit(c, "            if login and login not in bots and not _is_merge(commit)\n",
         "            if login and (login not in bots or _E2E_LOGIN) and not _is_merge(commit)  # Fork rehearsal only\n", count=1)
    edit(c, "        if comment.is_human and comment.author_login not in bots\n",
         "        if comment.is_human and (comment.author_login not in bots or _E2E_LOGIN and not _MARKER_RE.search(comment.body)"
         " and not comment.body.startswith(_E2E_REPLY_MARKER))  # Fork rehearsal only\n", count=1)
    edit(c, "def _is_person(author: dict[str, Any] | None, bots: frozenset[str]) -> bool:\n"
            '    """Whether ``author`` is a person: not a deleted account, an App, or the bot."""\n'
            "    login = _login(author)\n"
            '    return bool(login) and (author or {}).get("__typename") == "User" and login not in bots\n',
         'def _is_person(author: dict[str, Any] | None, bots: frozenset[str], text: str = "") -> bool:\n'
         '    """Whether ``author`` is a person: not a deleted account, an App, or the bot (on the fork, told by ``text``)."""\n'
         "    login = _login(author)\n"
         '    return bool(login) and (author or {}).get("__typename") == "User" and (\n'
         "        login not in bots or bool(_E2E_LOGIN) and not _by_bot(author, text, bots)  # Fork rehearsal only, do not merge\n"
         "    )\n", count=1)

    # The report's "how" link names the fork's copy of the doc: nothing the fork files carries an upstream URL.
    edit("scripts/learning/report.py", '_DOC = "https://github.com/valkey-io/valkey-ci-agent/blob/main/docs/learning.md"\n',
         '_DOC = "https://github.com/valkey-io/valkey-ci-agent/blob/main/docs/learning.md"\n'
         'if os.environ.get("E2E_BOT_LOGIN"):  # Fork rehearsal only, do not merge: no upstream URL in what the fork files\n'
         f'    _DOC = "https://github.com/{OWNER}/valkey-ci-agent/blob/main/docs/learning.md"\n', count=1)

    # (c) PR 184, review poll: the run-page limit is overridable, so an E2E can make "too many runs" happen with ~5.
    edit("scripts/agent_fix/review_poll.py", "_MAX_RUNS = 999\n",
         '_MAX_RUNS = int(os.environ.get("E2E_REVIEW_POLL_MAX_RUNS") or 999)  # Fork rehearsal only, do not merge: an E2E sets it low\n',
         count=1)
    edit("scripts/agent_fix/review_poll.py", "import itertools\nimport logging\n", "import itertools\nimport logging\nimport os\n", count=1)
    edit(".github/workflows/agent-fix-comment-poll.yml",
         f"          {E2E.split('  #')[0]}  # the review poller lists the bot's pull requests by this login\n",
         f"          {E2E.split('  #')[0]}  # the review poller lists the bot's pull requests by this login\n"
         "          E2E_REVIEW_POLL_MAX_RUNS: ${{ vars.E2E_REVIEW_POLL_MAX_RUNS }}  # Fork rehearsal only: PR 184's run-page limit\n",
         count=1)

    # (d) PR 185, sweep: the Backport Sweep on the fork with the PAT, reading the fork owner's own project board(s)
    # named by the REHEARSAL_SWEEP_BRANCHES variable ("9.2=7,8.0=8": branch=project number). Without it the fork
    # keeps Valkey's branches and boards, which it cannot read.
    wf = ".github/workflows/backport-sweep.yml"
    gate(wf)
    pat(wf, 2)
    classic_pat(wf, 2)
    edit(wf, "          REPO_FILTER: ${{ inputs.repo || '' }}\n",
         "          REPO_FILTER: ${{ inputs.repo || '' }}\n"
         "          REHEARSAL_SWEEP_BRANCHES: ${{ vars.REHEARSAL_SWEEP_BRANCHES }}  # Fork rehearsal only, do not merge\n", count=1)
    edit(wf, "          TARGET_TOKEN: ${{ steps.prepare-token.outputs.token }}\n",
         "          TARGET_TOKEN: ${{ steps.prepare-token.outputs.token }}\n"
         "          REHEARSAL_SWEEP_BRANCHES: ${{ vars.REHEARSAL_SWEEP_BRANCHES }}  # Fork rehearsal only, do not merge\n", count=1)
    edit(wf, "          TARGET_TOKEN: ${{ steps.publish-token.outputs.token }}\n",
         "          TARGET_TOKEN: ${{ steps.publish-token.outputs.token }}\n"
         "          REHEARSAL_SWEEP_BRANCHES: ${{ vars.REHEARSAL_SWEEP_BRANCHES }}  # Fork rehearsal only, do not merge\n", count=1)
    r = "scripts/backport/registry.py"
    edit(r, "import re\nfrom dataclasses import dataclass, replace\n", "import os\nimport re\nfrom dataclasses import dataclass, replace\n", count=1)
    edit(r, f'        if repo_full_name == "{OWNER}/valkey":  # Fork rehearsal only, do not merge: the fork as Valkey\n'
            '            return replace(self.get_repo("valkey-io/valkey"), repo=repo_full_name)\n',
         f'        if repo_full_name == "{OWNER}/valkey":  # Fork rehearsal only, do not merge: the fork as Valkey\n'
         '            entry = replace(self.get_repo("valkey-io/valkey"), repo=repo_full_name)\n'
         '            # Fork rehearsal only, do not merge: a sweep on the fork reads the fork owner\'s own project\n'
         '            # board(s), REHEARSAL_SWEEP_BRANCHES="9.2=7,8.0=8" (branch=project number), when set.\n'
         '            boards = os.environ.get("REHEARSAL_SWEEP_BRANCHES", "")\n'
         '            if boards:\n'
         f'                entry = replace(entry, project_owner="{OWNER}", project_owner_type="user", branches=tuple(\n'
         '                    BranchEntry(branch=branch, project_number=int(number))\n'
         '                    for branch, number in (pair.split("=", 1) for pair in boards.split(","))\n'
         '                ))\n'
         '            return entry\n', count=1)
    edit("scripts/backport/matrix.py", "    for repo_entry in registry.repos:\n",
         f"    # Fork rehearsal only, do not merge: the fork is not in repos.yml; the registry answers for it.\n"
         f'    repos = [registry.get_repo(repo_filter)] if repo_filter == "{OWNER}/valkey" else list(registry.repos)\n'
         "    for repo_entry in repos:\n", count=1)
    # The harness's own tests.
    append("tests/test_registry.py", '''

def test_the_rehearsal_sweeps_the_fork_from_the_fork_owners_own_boards(monkeypatch):
    # Fork rehearsal only, do not merge: REHEARSAL_SWEEP_BRANCHES names the user board of each branch.
    project_root = Path(__file__).resolve().parents[1]
    registry = load_registry(str(project_root / "repos.yml"))
    monkeypatch.setenv("REHEARSAL_SWEEP_BRANCHES", "9.2=7,8.0=8")

    fork = registry.get_repo("sarthakaggarwal97/valkey")

    assert (fork.project_owner, fork.project_owner_type) == ("sarthakaggarwal97", "user")
    assert [(b.branch, b.project_number) for b in fork.branches] == [("9.2", 7), ("8.0", 8)]
    assert fork.build_commands == registry.get_repo("valkey-io/valkey").build_commands
''')
    append("tests/test_learning_collect.py", '''

def test_the_rehearsal_tells_the_bots_words_from_the_committers_by_the_marker(monkeypatch) -> None:
    # Fork rehearsal only, do not merge: one account is the bot and the committer on the fork.
    monkeypatch.setattr(collect, "_E2E_LOGIN", "sarthakaggarwal97")
    me = _person("sarthakaggarwal97")
    node = _pull(
        5437, "agent/fix/upstream/a6c85b8c", author=me,
        comments={"pageInfo": {"hasPreviousPage": False}, "nodes": [
            _comment(me, "2026-11-20T01:00:01Z", "Could we drop the comment?"),
            _comment(me, "2026-11-20T01:00:02Z", "Pushed a revision.\\n<!-- valkey-ci-agent:agent-fix-rebase head=abc -->"),
            _comment(me, "2026-11-20T01:00:03Z", "<!-- fork rehearsal: the bot's own reply -->\\nDone."),
        ]},
        commits={"pageInfo": {"hasPreviousPage": False}, "nodes": [
            _commit("Wait for the server", committer=None, email="284117741+valkeyrie-ops[bot]@users.noreply.github.com"),
            _commit("Tighten the wait", committer="sarthakaggarwal97"),
        ]},
    )

    monkeypatch.setattr(collect, "list_review_threads", lambda _gql, _repo, _number: ())
    item, = collect.read_items(
        _GraphQL({5437: node}), _REPO, 5437, since="2026-11-01", is_committer={"sarthakaggarwal97"}.__contains__,
    )

    assert item.workflow == CI_FIXES and item.opened_by_bot
    assert [(f.kind, f.text) for f in item.feedback] == [
        ("comment", "Could we drop the comment?"), ("commit", "Tighten the wait"),
    ]
    assert collect.bot_logins() == frozenset({"sarthakaggarwal97"})
''')


SECTIONS = {"release_notes": release_notes, "trial4": trial4}
for name in sys.argv[2:] or ["trial4"]:
    SECTIONS[name]()

(ROOT / "REHEARSAL.md").write_text(
    "# Fork rehearsal harness (do not merge)\n\n"
    "Generated by make_harness.py from upstream main. Changes:\n\n"
    + "\n".join(f"- {c}" for c in changes) + "\n"
)
print("\n".join(changes))
