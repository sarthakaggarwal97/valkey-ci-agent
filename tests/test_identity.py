"""Nobody but a person signs the bot's commits off (scripts/common/identity.py)."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path
from types import SimpleNamespace

import pytest

from scripts.agent_fix import upkeep
from scripts.backport import ci_sweep
from scripts.backport.models import BackportPRContext
from scripts.backport.onboarding import ProjectMatch, _pr_body
from scripts.backport.pr_creator import BackportPRCreator
from scripts.backport.sweep_models import BranchSweepResult
from scripts.backport.sweep_reporting import build_pr_body
from scripts.backport.utils import pr_numbers_from_commit_messages
from scripts.common.identity import COMMIT_EMAIL, COMMIT_NAME, assisted_by, take_ownership
from scripts.common.proc import commit_env

_MODEL = "claude-fable-5-2"
_PERSON = "Jane Doe <jane@example.com>"
_UPSTREAM = {"GIT_AUTHOR_NAME": "Up Stream", "GIT_AUTHOR_EMAIL": "up@example.com"}
_BACKPORT = BackportPRContext(1, "A fix", "https://x/1", "", "9.0", ["a" * 40])


def test_the_trailer_names_the_app_and_the_model_and_nothing_else() -> None:
    assert assisted_by(_MODEL) == "Assisted-by: valkeyrie-ops:claude-fable-5-2"
    # A Bedrock profile is still one word, should the CLI ever name one.
    profile = "us.anthropic.claude-opus-4-8-v1:0"
    assert assisted_by(profile) == f"Assisted-by: valkeyrie-ops:{profile}"


@pytest.mark.parametrize("model", [
    "", "<synthetic>", "claude fable", "fable\nSigned-off-by: A <a@x>", "-fable",
    "arn:aws:bedrock:us-east-1:111122223333:application-inference-profile/abc",
])
def test_a_commit_is_not_given_a_trailer_that_names_no_model(model: str) -> None:
    with pytest.raises(ValueError, match="names the model"):
        assisted_by(model)


@pytest.mark.parametrize(("keeps_authors", "amend"), [
    (False, "git commit --amend --no-edit --reset-author -s"),
    (True, "git commit --amend --no-edit -s"),
])
def test_the_footer_gives_the_commands_for_its_kind_of_pull_request(keeps_authors: bool, amend: str) -> None:
    footer = take_ownership(keeps_authors=keeps_authors)

    assert "the bot does not sign the DCO, because only a person can" in footer
    assert footer.count("```") == 2
    commands = footer.split("```sh\n")[1].split("\n```")[0].splitlines()
    assert commands == [
        f"git rebase --exec '{amend}' HEAD~$(gh pr view --json commits --jq '.commits | length')",
        "git push --force-with-lease",
    ]
    assert ("You become the author of each commit" in footer) is not keeps_authors
    assert ("Each commit keeps its author" in footer) is keeps_authors


@pytest.mark.parametrize(("body", "keeps_authors"), [
    (ci_sweep.body("9.0", 7, []), True),
    (build_pr_body(BranchSweepResult("9.0")), True),
    (BackportPRCreator.build_pr_body(_BACKPORT, False, None), True),
    (_pr_body("valkey-io/valkey", "9.2", ProjectMatch(23, "Valkey 9.2 backports", "https://x/23"), 17), False),
])
def test_a_pull_request_the_backports_open_says_how_to_take_it_over(body: str, keeps_authors: bool) -> None:
    assert take_ownership(keeps_authors=keeps_authors) in body
    assert take_ownership(keeps_authors=not keeps_authors) not in body
    assert "sign-off" not in body


def _git(repo: Path, *args: str, env: dict[str, str] | None = None) -> str:
    return subprocess.run(
        ["git", *args], cwd=repo, check=True, capture_output=True, text=True, env=env,
    ).stdout.strip()


def _commit(repo: Path, name: str, message: str, env: dict[str, str]) -> None:
    (repo / name).write_text(f"{name}\n", encoding="utf-8")
    _git(repo, "add", name)
    _git(repo, "commit", "-q", "-m", message, env=env)


def _as_github(repo: Path) -> SimpleNamespace:
    """The branch's commits as a pull request lists them: what ``upkeep.taken_over`` reads."""
    emails = _git(repo, "log", "--format=%ce", "base..HEAD").splitlines()
    commits = [SimpleNamespace(commit=SimpleNamespace(committer=SimpleNamespace(email=email))) for email in emails]
    return SimpleNamespace(number=77, get_commits=lambda: commits, get_reviews=lambda: [])


@pytest.mark.parametrize("keeps_authors", [False, True])
def test_a_person_who_runs_the_footers_commands_owns_every_commit(tmp_path: Path, keeps_authors: bool) -> None:
    """The shape Madelyn Olson gave valkey#5696 by hand: the model's line, then the person's sign-off, last."""
    person = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    _git(tmp_path, "init", "-q", "-b", "unstable")
    _git(tmp_path, "config", "user.name", "Jane Doe")
    _git(tmp_path, "config", "user.email", "jane@example.com")
    _git(tmp_path, "commit", "-q", "--allow-empty", "-m", "base")
    _git(tmp_path, "tag", "base")
    # What the bot pushes: a commit a session wrote, on top of its own fix or of a backport it cherry-picked.
    first = (
        "Backport a fix (#5)\n\nSigned-off-by: Up Stream <up@example.com>\nBackport-Source-PR: 5" if keeps_authors
        else f"Fix the test\n\nCI-Fix-Job: test-ubuntu\n{assisted_by(_MODEL)}"
    )
    # A cherry-pick keeps its author: only its committer is the App.
    _commit(tmp_path, "first.txt", first, {**commit_env(), **(_UPSTREAM if keeps_authors else {})})
    _commit(tmp_path, "second.txt", f"Repair it\n\n{assisted_by(_MODEL)}", commit_env())
    assert set(_git(tmp_path, "log", "--format=%ce", "base..HEAD").splitlines()) == {COMMIT_EMAIL}
    assert not upkeep.taken_over(None, _as_github(tmp_path))

    footer = take_ownership(keeps_authors=keeps_authors)
    rebase = next(line for line in footer.splitlines() if line.startswith("git rebase "))
    # Two commits, as `gh pr view` would count them. The push needs GitHub, and is not run.
    rebase = re.sub(r"\$\(gh [^)]*\)", "2", rebase)
    subprocess.run(rebase, shell=True, cwd=tmp_path, check=True, capture_output=True, env=person)

    messages = _git(tmp_path, "log", "--reverse", "--format=%B%x00", "base..HEAD").split("\0")[:2]
    authors = _git(tmp_path, "log", "--reverse", "--format=%an <%ae>", "base..HEAD").splitlines()
    for message in messages:
        # The person's sign-off is the last line, once, and the App never signed.
        assert message.rstrip().endswith(f"\nSigned-off-by: {_PERSON}")
        assert message.count(f"Signed-off-by: {_PERSON}") == 1
        assert COMMIT_NAME not in message
    assert messages[1].rstrip().endswith(f"\n\n{assisted_by(_MODEL)}\nSigned-off-by: {_PERSON}")
    if keeps_authors:
        assert authors == ["Up Stream <up@example.com>", f"{COMMIT_NAME} <{COMMIT_EMAIL}>"]
        assert pr_numbers_from_commit_messages(messages) == {5}
    else:
        assert authors == [_PERSON, _PERSON]
        fix = ci_sweep.as_fix("a" * 40, messages[0])
        assert fix is not None and fix.job == "test-ubuntu"
    # Every commit is now a person's: the bot leaves the pull request alone.
    assert set(_git(tmp_path, "log", "--format=%ce", "base..HEAD").splitlines()) == {"jane@example.com"}
    assert upkeep.taken_over(None, _as_github(tmp_path))
