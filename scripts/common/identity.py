"""Canonical bot identity, shared by every workflow.

Two GitHub accounts drive the agent and both are defined here so no workflow
hardcodes its own copy:

- ``valkeyrie-bot``: the manual-dispatch bot.
- ``valkeyrie-ops``: the GitHub App that opens PRs (sweeps, release cuts) and
  drives the comment poller. Every commit the agent makes is its commit.

Neither signs the DCO: only a person can certify it. A commit whose content an
AI run wrote says so (``assisted_by``), and a committer takes ownership of the
pull request before it merges (``take_ownership``).
"""

from __future__ import annotations

import re

# Mention logins (what appears after ``@`` in comments).
BOT_LOGIN = "valkeyrie-bot"
APP_LOGIN = "valkeyrie-ops"

BOT_NAME = f"{BOT_LOGIN}[bot]"

# Commit identity (``proc.commit_env``): the App is the author of a
# commit the agent writes and the committer of one it cherry-picks, reverts
# or rebases.
COMMIT_NAME = f"{APP_LOGIN}[bot]"
COMMIT_EMAIL = f"284117741+{APP_LOGIN}[bot]@users.noreply.github.com"

# The committer of everything the agent pushed before #180: still the bot's own
# commits while those pull requests are open. Remove once none is, 2027-03-01 at the latest.
LEGACY_COMMIT_EMAIL = f"3692572+{BOT_NAME}@users.noreply.github.com"

_MODEL_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]*")


def assisted_by(model_id: str) -> str:
    """The trailer of a commit whose content an AI run wrote, naming the model that ran (``claude_code.model_id``).

    It goes last in the commit message, so the ``Signed-off-by`` of the person
    who takes the commit over (``git commit -s``) lands below it. A commit no
    AI run wrote (a clean cherry-pick, a rebase, a revert) has none.
    """
    if not _MODEL_ID.fullmatch(model_id):
        raise ValueError(f"an AI-written commit names the model that wrote it, not {model_id!r}")
    return f"Assisted-by: {APP_LOGIN}:{model_id}"


def take_ownership(*, keeps_authors: bool) -> str:
    """The end of a pull request's description: how a committer signs its commits, which the bot did not.

    A pull request of the bot's own commits makes the committer their author.
    One of cherry-picked commits (``keeps_authors``) leaves each with the
    author it has, signed by the committer who rewrote it. Either way every
    commit ends up with a person as its committer, which is how the bot knows
    the pull request is no longer its own (``upkeep.taken_over``).
    """
    amend = "git commit --amend --no-edit -s" if keeps_authors else "git commit --amend --no-edit --reset-author -s"
    outcome = "Each commit keeps its author" if keeps_authors else "You become the author of each commit"
    return "\n".join([
        "**Before merging:** the bot does not sign the DCO, because only a person can. A committer takes ownership "
        "of this pull request by signing its commits, from a checkout of it (`gh pr checkout <number>`):",
        "",
        "```sh",
        f"git rebase --exec '{amend}' HEAD~$(gh pr view --json commits --jq '.commits | length')",
        "git push --force-with-lease",
        "```",
        "",
        f"{outcome}, and your `Signed-off-by` is its last trailer.",
    ])
