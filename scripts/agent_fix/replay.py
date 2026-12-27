"""Replay past failures through the fix agent and its reviewer, and check what they hand back.

A change to the agent's prompts, its guide or the checks on its patch is a
guess until it is tried on failures whose answer is known. Each case in
``replay_cases.json`` is one: a failed job, the commit its fix was written
on, and what the maintainers did about it (a change to the server, an
existing helper in every test that has the fault, another pull request that
already fixes it, no change at all). Each case in ``replay_reviews.json`` is
a patch the bot proposed for such a job, and whether the maintainers merged
it as it was or asked for a change, and which.

``logs`` downloads the cases' job logs, and reads each failure's record in CI
as it was then (:func:`scripts.agent_fix.ci_history.find_ci_history`), the
only step that needs a GitHub token. ``run`` then gives the agent each failure as a fix job does, on a
clone at the case's commit with the log, the prompt and the guide, and takes
its answer as far as a fix job takes one before it loops a test: code checks
what it hands back (:func:`scripts.agent_fix.engine.agent_round`), the fix
job's reviewer reads it (:func:`scripts.agent_fix.agent.review_candidate`),
and what either sends back goes back, in the same conversation or in a new
one, for as many rounds as a fix job has. The answer the review approved is
the one held to the case: a first answer says what a session wrote, and not
what would have been published. With ``--built`` the fix is also built and
its test run once, for the session when it asks and before the review, as in
a fix job; without it nothing is built or run. A reviewed patch is given to
the same reviewer, and its verdict is held to the maintainers'. Nothing is
published. ``report`` counts the results of many runs, a case and a class at
a time, for one branch or for two side by side: one session a case says
little about a change that helps some of the time. ``missing`` lists the
bot's pull requests that a committer wrote on or closed and that no case is
named for yet, from what the learning review's collector gathered
(``scripts.learning.collect``): each correction a maintainer makes is a case
to add.
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import re
import time
from collections.abc import Iterable
from contextlib import ExitStack
from dataclasses import dataclass, replace
from pathlib import Path
from typing import Any

from github import Auth, Github

from scripts.agent_fix.agent import WRONG_DIAGNOSIS, review_candidate, run_fix_agent, writing_session
from scripts.agent_fix.ci_history import find_ci_history
from scripts.agent_fix.engine import (
    _KEPT_TREE,
    _LEAST_S,
    _MIN_HASH_CHARS,
    _RESET_TREE,
    MAX_REWORDINGS,
    MAX_ROUNDS,
    AgentFunc,
    ReviewFunc,
    RoundOutcome,
    TestFunc,
    _changed_since_head,
    _earlier_diagnosis,
    _establish,
    _established_checks,
    _in_tree,
    _noun,
    _passes,
    _rejected_diagnosis,
    _retried,
    agent_round,
    changed_text,
    checkout,
    failed_tests,
    locate_unit_tests,
    named_blocks,
    restore,
    run_test_command,
    tree_patch,
    upstream_task,
)
from scripts.agent_fix.engine import _shown as one_run
from scripts.agent_fix.models import (
    CandidateAction,
    CiHistory,
    FailedTest,
    Failure,
    FixCandidate,
    FixPolicy,
    FixTarget,
    FixTask,
    IssueFailure,
    OpenFix,
    TargetKind,
)
from scripts.agent_fix.prior_fixes import function_changes, paths_in_log, render_function_changes
from scripts.agent_fix.state import decode, load, save
from scripts.common.logging_utils import configure_logging
from scripts.common.proc import default_branch_ref, run_git, worktree_changed_paths
from scripts.common.valkey_ci import FILE_TIMEOUT_TEST_NAME, Source
from scripts.common.workflow_artifacts import ArtifactClient

logger = logging.getLogger(__name__)

CASES_FILE = Path(__file__).with_name("replay_cases.json")
REVIEWS_FILE = Path(__file__).with_name("replay_reviews.json")
# Beside the cases, as files: the open pull requests a session was shown at the time, which GitHub no longer
# shows as they were (``<case>-<number>.diff``), and the patches the reviewed cases are of (``<case>.diff``).
RECORDED = Path(__file__).with_name("replay_cases")

# A session or a review, with no build or test to wait for; and one that has the runs it asks for to wait for.
_SESSION_S = 40 * 60
_BUILT_SESSION_S = 60 * 60
# A case's rounds together, inside the time its job has on a runner.
_CASE_S = 270 * 60

# What a session that asks for a run of its change is answered where a replay runs nothing.
_NOTHING_RUN = (
    "Code runs nothing before your answer here: no build and no test. Give your final answer without a check, "
    "and code verifies it then."
)
# What the reviewer is told of a patch that a replay did not run.
_NOT_BUILT = "Code has not built or run this patch: it is reviewed from the log and the code."

# The class of a reviewed patch, by what the maintainers did with it.
MERGED, SENT_BACK = "review: merged", "review: sent back"
# Fewer runs of a case than this, on either branch, show no difference between two branches: three runs each
# of six cases once read 13 of 18 where 16 had been read before, and six more a case found no difference.
ENOUGH_RUNS = 6
# The chance, at most, that two branches that are the same differ by as much as a difference called real.
_REAL = 0.05


@dataclass(frozen=True)
class Expect:
    """What the maintainers' answer to the failure says the fix has to be."""

    action: str = "patch"
    # Path prefixes the patch has to change, and ones it may not.
    touches: tuple[str, ...] = ()
    leaves: tuple[str, ...] = ()
    # Text the lines it adds have to hold, and text they may not.
    adds: tuple[str, ...] = ()
    lacks: tuple[str, ...] = ()
    # Tests whose own blocks it has to change, in their code and not a comment, each to hold what ``adds``
    # names: a helper's name anywhere in it does not say where it went.
    changes_tests: tuple[FailedTest, ...] = ()
    # Text none of the files it changes may hold once it is applied: every copy of what is to go.
    drops: tuple[str, ...] = ()
    # For a refusal: the commit it has to give as why the default branch does not fail.
    unaffected_since: str = ""
    # For a refusal: the open pull request, of those the case shows, that it has to name as the fix.
    open_fix: int = 0


@dataclass(frozen=True)
class Past:
    """One past failure: the failed job whose log is the evidence, and the commit its fix is written on."""

    name: str
    why: str
    repo: str
    sha: str
    run_id: int
    job_id: int
    job_name: str
    # The branch that failed. A release branch's failure is fixed on ``onto``, the default branch.
    branch: str
    onto: str = ""
    # The commit the failed run tested, where the fix is written on a later one.
    tested: str = ""
    # The detector issue the failure was recorded in, where it was: ``tests`` is then the test the issue
    # records, the one a fix job is given to fix of all that the job's log shows failing.
    issue: int = 0
    # Otherwise the tests the release branch's fix was run with, for a log that names none.
    tests: tuple[FailedTest, ...] = ()


@dataclass(frozen=True)
class Case(Past):
    """A failure, and the fix the maintainers' answer to it asks for."""

    expect: Expect = Expect()
    # The class of failure it stands for: one of ``CLASSES``.
    kind: str = ""
    # For a release branch's failure: the fix made there, the evidence its fix on ``onto`` is written with.
    release_fix: str = ""
    # The open pull requests the session is shown, each with its diff in ``RECORDED``.
    open_fixes: tuple[OpenFix, ...] = ()
    # Not met yet by any instructions: reported, and no reason for the run to fail.
    open: bool = False


@dataclass(frozen=True)
class Reviewed(Past):
    """A patch the bot proposed for a failure, in ``RECORDED``, and what the maintainers did with it."""

    # ``approve`` where they merged or approved it as it was, ``reject`` where they asked for a change.
    verdict: str = "approve"
    # For a rejection: what they named, as patterns. The reviewer's grounds have to hold one of them.
    names: tuple[str, ...] = ()
    # What its author handed the reviewer with the patch, and what code had checked of it.
    title: str = ""
    summary: str = ""
    failing_check: str = ""
    root_cause: str = ""
    reasoning: str = ""
    validation: str = ""
    verification: str = ""

    @property
    def kind(self) -> str:
        return MERGED if self.verdict == "approve" else SENT_BACK


# What a case's fix has to be, by the ways fixes have gone wrong: a change to tests alone; a change to the
# server, where one to the test would hide its defect; the same change in each neighbouring test that has the
# fault; none, because an open pull request already makes it; a wait on state where the failure is one of
# timing; none, because there is nothing to fix.
CLASSES = ("test", "server", "neighbours", "duplicate", "wait", "none")


@dataclass(frozen=True)
class Cases:
    cases: tuple[Case, ...]


@dataclass(frozen=True)
class Reviews:
    cases: tuple[Reviewed, ...]


@dataclass(frozen=True)
class Replayed:
    """How one case went: ``met``, ``not met``, ``expired`` (its log is gone) or ``failed`` (no session finished).

    A failure's is that of the answer its review approved, or of a refusal,
    which is not reviewed: ``first`` and ``first_short`` are its first
    answer's, ``sent_back`` what code and the review then said, and
    ``reviews`` each review's verdict with its reasoning. A reviewed patch's
    is whether the review agrees with the maintainers, in its verdict and,
    for a rejection, in what it names; ``verdict`` is what the review
    decided. ``said`` is the session's own account: the summary of a fix or
    of a refusal, with the pull request a refusal names, or the review's
    reasoning.
    """

    name: str
    result: str
    short: tuple[str, ...] = ()
    title: str = ""
    changed_paths: tuple[str, ...] = ()
    patch: str = ""
    open: bool = False
    kind: str = ""
    first: str = ""
    first_short: tuple[str, ...] = ()
    first_patch: str = ""
    sent_back: tuple[str, ...] = ()
    verdict: str = ""
    said: str = ""
    reviews: tuple[str, ...] = ()


def task_for(case: Past, open_fixes: tuple[OpenFix, ...] = ()) -> FixTask:
    """The fix task a fix job would be given for ``case``, shown ``open_fixes``."""
    failure = Failure(
        repo_full_name=case.repo, run_id=case.run_id, head_sha=case.tested or case.sha, job_id=case.job_id,
        job_name=case.job_name, base_branch=case.branch, source=Source.DAILY, workflow="daily",
    )
    if case.issue:
        # As the detector issue's front door describes it (``issues.plan``).
        recorded_in = IssueFailure(
            number=case.issue, run_id=case.run_id, test_name=case.tests[0].name or FILE_TIMEOUT_TEST_NAME,
            test_file=case.tests[0].file,
        ) if case.tests else IssueFailure(number=case.issue, run_id=case.run_id, job_name=case.job_name)
        failure = replace(
            failure, issue_number=case.issue, failed_tests=recorded_in.failed_tests,
            description=recorded_in.describe(case.job_name, Source.DAILY),
        )
    target = FixTarget(
        kind=TargetKind.DRAFT_PR, repo_full_name=case.repo, base_repo_full_name=case.repo,
        branch=f"{case.branch}-fix", expected_sha=case.sha,
    )
    if not case.onto:
        return FixTask(failure=failure, target=target, policy=FixPolicy.GENERAL, open_fixes=open_fixes)
    release = FixTask(
        failure=failure, target=replace(target, kind=TargetKind.UPDATE_PR, upstream_branch=case.onto),
        policy=FixPolicy.BACKPORT,
    )
    # A fix job shows a release branch's own session the pull requests open into the default branch, and
    # that branch's session none: a case that records them shows them to the one session a replay has.
    return replace(upstream_task(release, case.sha), open_fixes=open_fixes)


def recorded(case: Case) -> tuple[OpenFix, ...]:
    """The open pull requests ``case``'s session was shown at the time, each with its diff as it is on file."""
    return tuple(
        replace(fix, diff=RECORDED.joinpath(f"{case.name}-{fix.number}.diff").read_text(encoding="utf-8"))
        for fix in case.open_fixes
    )


def _as_it_was(repo_dir: str, head: str) -> None:
    """Put the clone's default branch back at the case's commit.

    A fix job is run at the tip of the branch it fixes. A replay's clone has
    everything merged since, the maintainers' own fix of the failure too,
    and the search for an existing fix would show the session that.
    """
    ref = default_branch_ref(repo_dir)
    if ref:
        run_git(repo_dir, "update-ref", f"refs/remotes/{ref}", head)


def judge(expect: Expect, outcome: RoundOutcome, repo_dir: str = "") -> tuple[str, ...]:
    """Where what the agent handed back falls short of ``expect``; empty when it meets it.

    ``repo_dir`` is the checkout with the patch on, which says which test each changed line is in and what the
    changed files hold.
    """
    candidate = outcome.candidate
    if outcome.feedback:
        return (f"Code sent it back: {outcome.feedback.splitlines()[0]}",)
    if candidate.action.value != expect.action:
        return (f"It chose `{candidate.action.value}`, not `{expect.action}`.",)
    paths, added = candidate.changed_paths, "\n".join(changed_text(candidate.patch, "+"))
    # By their code: a test the patch gave only a comment is not changed.
    code = [
        test for test in expect.changes_tests
        if repo_dir and outcome.applied and _in_tree(repo_dir, test) and _changed_since_head(repo_dir, test)
    ]
    named = candidate.unaffected_since
    return (
        *(f"It does not change `{prefix}`." for prefix in expect.touches if not any(p.startswith(prefix) for p in paths)),
        *(f"It changes `{path}`." for prefix in expect.leaves for path in paths if path.startswith(prefix)),
        *(f"It does not add `{text}`." for text in expect.adds if text not in added),
        *(f"It adds `{text}`." for text in expect.lacks if text in added),
        *(f"It does not change the code of the test `{test.name}` in `{test.file}`." for test in expect.changes_tests
          if test not in code),
        *(f"The test `{test.name}` in `{test.file}` does not hold `{text}`." for test in expect.changes_tests
          if test in code for text in expect.adds if text not in _block(repo_dir, test)),
        *(f"`{path}` still holds `{text}`." for path in paths for text in expect.drops if text in _read(repo_dir, path)),
        *((f"It does not give `{expect.unaffected_since[:12]}` as why the default branch does not fail.",)
          if expect.unaffected_since and not (len(named) >= _MIN_HASH_CHARS and expect.unaffected_since.startswith(named))
          else ()),
        *((f"It does not name the open pull request {expect.open_fix} as the fix.",)
          if expect.open_fix and candidate.open_fix != expect.open_fix else ()),
    )


def _read(repo_dir: str, path: str) -> str:
    """``path`` as the patched checkout has it; "" when it has none."""
    try:
        return Path(repo_dir, path).read_text(encoding="utf-8", errors="replace") if repo_dir else ""
    except OSError:
        return ""


def _block(repo_dir: str, test: FailedTest) -> str:
    """``test``'s own blocks as the patched checkout has them."""
    source = _read(repo_dir, test.file).splitlines()
    return "\n".join("\n".join(source[start - 1:end]) for start, end in named_blocks(source, test.name))


def _as_written(outcome: RoundOutcome, repo_dir: str) -> RoundOutcome:
    """``outcome`` as the tree holds it, where code sent it back only for how it is written.

    Code builds a patch from the tree once it accepts an answer. An answer
    that is to be written again has none yet, and is judged as the patch it
    would have been.
    """
    if not outcome.reworded:
        return outcome
    patch = tree_patch(repo_dir)
    return RoundOutcome(
        replace(outcome.candidate, patch=patch, changed_paths=worktree_changed_paths(repo_dir, strict=True)),
        applied=patch,
    )


def replay(
    case: Case, job_log: str, agent_func: AgentFunc = run_fix_agent, review_func: ReviewFunc | None = None,
    run_test: TestFunc | None = None, history: CiHistory | None = None,
) -> Replayed:
    """``case``, given to the agent with ``job_log`` as a fix job gives it, and held to what its answer has to be.

    ``history`` is the failure's record in CI as a fix job's plan reads it, which a replay reads with the logs.

    As far as a fix job goes before it loops a test: each answer is checked
    by code and then read by the review, and what either sends back goes
    back as a fix job sends it, in the same conversation, or in a new one on
    a clean tree when the review turns the diagnosis down. What goes back
    only for how the patch is written costs no round (``MAX_REWORDINGS``).
    The answer the review approved is the one held to the case, and the
    first is kept beside it. With ``run_test`` the fix is built and its test
    run once, for the session when it asks and before each review; without,
    nothing is run, and the session and the review are told so.
    """
    if not job_log:
        return Replayed(case.name, "expired", open=case.open, kind=case.kind)
    task = replace(task_for(case, recorded(case)), ci_history=history)
    reviewer = review_func or review_candidate
    session_s = _SESSION_S if run_test is None else _BUILT_SESSION_S
    first: RoundOutcome | None = None
    first_short: tuple[str, ...] = ()
    short: tuple[str, ...] = ()
    sent_back: list[str] = []
    reviews: list[str] = []
    try:
        with ExitStack() as kept:
            repo_dir, head = kept.enter_context(checkout(task))
            _as_it_was(repo_dir, head)
            tests = locate_unit_tests(repo_dir, failed_tests(task, job_log)) or case.tests
            context, plan = _establish(
                task, repo_dir, tests, paths_in_log(repo_dir, job_log), runs_tests=True, job_log=job_log,
            )
            # What a fix job finds in the history of the functions the release branch's diagnosis names.
            diagnosis = case.release_fix.split("```diff", 1)[0]
            changes = function_changes(repo_dir, (f"origin/{case.branch}",), diagnosis) if case.onto else ()
            shown = replace(context, release_fix=case.release_fix, function_changes=render_function_changes(changes))
            # As in a fix job: one conversation for the fix where code has a command to run it with, in which
            # the session may ask for a run.
            session = kept.enter_context(writing_session(repo_dir)) if plan is not None else None
            deadline = time.monotonic() + _CASE_S

            def afresh() -> None:
                if session is not None:
                    session.id = ""

            def left(seconds: int) -> int:
                return max(_LEAST_S, min(seconds, int(deadline - time.monotonic())))

            def check(until: float) -> str:
                if run_test is None or plan is None:
                    return _NOTHING_RUN
                return one_run(task, plan, repo_dir, run_test, until, job=None)

            def answer(feedback: str, attempt: int) -> RoundOutcome:
                return _retried(
                    lambda feedback, timeout: agent_round(
                        task, repo_dir, head, job_log, shown, feedback, attempt=attempt, timeout=timeout,
                        agent_func=agent_func, check=check if session is not None else None, session=session,
                    ),
                    repo_dir, feedback, lambda: left(session_s), f"Case {case.name}, answer {attempt}", afresh,
                )

            feedback = ""
            attempt = reworded = 0
            approved = False
            while attempt - reworded < MAX_ROUNDS and deadline - time.monotonic() > _LEAST_S:
                attempt += 1
                outcome = answer(feedback, attempt)
                candidate = outcome.candidate
                # While the patched files are still there to say which test each changed line is in.
                short = judge(case.expect, outcome, repo_dir)
                if first is None:
                    first = _as_written(outcome, repo_dir)
                    first_short = judge(case.expect, first, repo_dir)
                if outcome.feedback:
                    # As in a fix job: what goes back only for how it is written is written again, and no round is spent.
                    if outcome.reworded and reworded < MAX_REWORDINGS:
                        reworded += 1
                    feedback = outcome.feedback
                    sent_back.append(feedback.partition("\n\n")[0])
                    continue
                if candidate.action is CandidateAction.REFUSE:
                    # A refusal is the fix job's result as it stands: no review reads it.
                    approved = True
                    break
                reviewed = replace(candidate, patch=outcome.applied)
                checks = [*_established_checks(shown), *([candidate.verification] if candidate.verification else [])]
                failed = ""
                if run_test is not None and plan is not None:
                    failed = _passes(
                        task, reviewed, repo_dir, plan, run_test, deadline, checks, job=None, min_loops=1,
                        unfixed=None, once=True,
                    )
                else:
                    checks.append(_NOT_BUILT)
                restart = False
                if not failed:
                    approved, reasoning, *grounds = reviewer(
                        replace(reviewed, verification="\n".join(checks)), repo_dir, job_log, context=shown,
                        timeout=left(_SESSION_S),
                    )
                    reviews.append(f"{' '.join(['approve' if approved else 'reject', *grounds])}: {reasoning}")
                    if approved:
                        break
                    restart = grounds == [WRONG_DIAGNOSIS]
                    failed = f"A reviewer rejected the {'diagnosis' if restart else _noun(candidate)}: {reasoning}"
                sent_back.append(failed.splitlines()[0])
                if restart:
                    # A patch that rests on a wrong diagnosis is not one to revise: the next round starts without it.
                    told, tree = _rejected_diagnosis(candidate), _RESET_TREE
                    afresh()
                else:
                    told = _earlier_diagnosis(candidate)
                    tree = _RESET_TREE if candidate.action is CandidateAction.PORT else _KEPT_TREE
                if restart or candidate.action is CandidateAction.PORT:
                    restore(repo_dir)
                feedback = "\n\n".join(part for part in (failed, told, tree) if part)
            if first is None:
                raise RuntimeError("no session answered in the time the case has")
            if not approved and not outcome.feedback:
                # Its last answer was run or read and turned down: whatever it holds, no fix was approved.
                short = (sent_back[-1], *short)
    except Exception as exc:  # noqa: BLE001 - a clone or a session that fails says nothing of the case
        logger.exception("Case %s did not finish", case.name)
        return Replayed(case.name, "failed", (str(exc),), open=case.open, kind=case.kind)
    return Replayed(
        case.name, "not met" if short else "met", short, candidate.title, candidate.changed_paths,
        outcome.applied or candidate.patch, case.open, kind=case.kind,
        first="not met" if first_short else "met", first_short=first_short,
        first_patch=first.applied if sent_back else "", sent_back=tuple(sent_back),
        said=" ".join(filter(None, (
            f"Open pull request {candidate.open_fix} fixes it." if candidate.open_fix else "", candidate.summary,
        ))),
        reviews=tuple(reviews),
    )


def agreement(case: Reviewed, approved: bool, reasoning: str) -> tuple[str, ...]:
    """Where a review's verdict on ``case``'s patch differs from the maintainers'; empty when it agrees.

    A rejection agrees when it is for what they named: one that turns the
    patch down for something else would have sent its author elsewhere.
    """
    if case.verdict == "approve":
        return () if approved else (f"It rejects what the maintainers took as it was: {reasoning}",)
    if approved:
        return ("It approves what the maintainers sent back.",)
    if any(re.search(pattern, reasoning, re.IGNORECASE) for pattern in case.names):
        return ()
    return (f"It rejects, and not for what the maintainers named: {reasoning}",)


def review(case: Reviewed, job_log: str, review_func: ReviewFunc = review_candidate) -> Replayed:
    """``case``'s patch, given to the fix job's reviewer with ``job_log``, and its verdict held to the maintainers'."""
    if not job_log:
        return Replayed(case.name, "expired", kind=case.kind)
    task = task_for(case)
    patch = RECORDED.joinpath(f"{case.name}.diff").read_text(encoding="utf-8")
    try:
        with checkout(task) as (repo_dir, head):
            _as_it_was(repo_dir, head)
            tests = locate_unit_tests(repo_dir, failed_tests(task, job_log)) or case.tests
            context, _plan = _establish(
                task, repo_dir, tests, paths_in_log(repo_dir, job_log), runs_tests=True, job_log=job_log,
            )
            # The reviewer reads the fix in the tree, as a fix job's does.
            run_git(repo_dir, "apply", "--whitespace=nowarn", "-", input=patch)
            candidate = FixCandidate(
                action=CandidateAction.PATCH, patch=tree_patch(repo_dir),
                changed_paths=worktree_changed_paths(repo_dir, strict=True), title=case.title, summary=case.summary,
                failing_check=case.failing_check or case.job_name, root_cause=case.root_cause,
                reasoning=case.reasoning, validation=case.validation, verification=case.verification,
            )
            approved, reasoning, *grounds = review_func(candidate, repo_dir, job_log, context=context, timeout=_SESSION_S)
    except Exception as exc:  # noqa: BLE001 - a clone or a review that fails says nothing of the case
        logger.exception("Case %s did not finish", case.name)
        return Replayed(case.name, "failed", (str(exc),), kind=case.kind)
    short = agreement(case, approved, reasoning)
    return Replayed(
        case.name, "not met" if short else "met", short, case.title, candidate.changed_paths, kind=case.kind,
        verdict="approve" if approved else " ".join(["reject", *grounds]), said=reasoning,
    )


def summary(cases: tuple[Past, ...], results: list[Replayed]) -> str:
    """The run's results as a table, for the workflow's summary."""
    why = {case.name: case.why for case in cases}
    lines = [
        "## Replayed failures", "",
        "A case's answers as far as its review, as a fix job takes them. An open case is one no instructions "
        "have met yet.", "",
        "| Case | Class | Result | First answer | Where it falls short | What the maintainers' answer was |",
        "|---|---|---|---|---|---|",
    ]
    for result in results:
        outcome = f"{result.result} (open)" if result.open and result.result != "met" else result.result
        lines.append(
            f"| {result.name} | {result.kind} | {outcome} | {result.first} | {_cell(' '.join(result.short))} "
            f"| {_cell(why[result.name])} |"
        )
    return "\n".join(lines) + "\n"


def _cell(text: str) -> str:
    """``text`` as one cell of a table: on one line, and not ending it."""
    return " ".join(text.split()).replace("|", "\\|")


# --- many runs, counted ------------------------------------------------------


def results_under(directory: Path) -> list[Replayed]:
    """Every result in the ``replay.json`` files under ``directory``: one file a run, as a workflow run's artifacts are."""
    found: list[Replayed] = []
    for path in sorted(directory.rglob("replay.json")):
        found += decode(tuple[Replayed, ...], json.loads(path.read_text(encoding="utf-8")))
    return found


@dataclass(frozen=True)
class Count:
    """Of one case's runs that finished: how many, and how many met the case, in its last answer and its first."""

    runs: int = 0
    met: int = 0
    first: int = 0
    # For a reviewed patch: the runs whose verdict was the maintainers', whatever it named.
    agreed: int = 0
    unfinished: int = 0

    def __add__(self, other: Count) -> Count:
        return Count(
            self.runs + other.runs, self.met + other.met, self.first + other.first, self.agreed + other.agreed,
            self.unfinished + other.unfinished,
        )


def counted(results: Iterable[Replayed], verdicts: dict[str, str]) -> dict[str, Count]:
    """``results`` by case. A run with no session's answer (its log gone, a session that died) is no run of the case."""
    counts: dict[str, Count] = {}
    for result in results:
        if result.result in ("met", "not met"):
            agreed = bool(result.verdict) and result.verdict.split(" ")[0] == verdicts.get(result.name)
            one = Count(1, int(result.result == "met"), int(result.first == "met"), int(agreed))
        else:
            one = Count(unfinished=1)
        counts[result.name] = counts.get(result.name, Count()) + one
    return counts


def chance(met_a: int, runs_a: int, met_b: int, runs_b: int) -> float:
    """How likely two branches that are the same are to differ by this much or more (Fisher's exact test, two-sided)."""
    met, runs = met_a + met_b, runs_a + runs_b
    if not runs_a or not runs_b:
        return 1.0

    def likelihood(count: int) -> float:
        return math.comb(runs_a, count) * math.comb(runs_b, met - count) / math.comb(runs, met)

    seen = likelihood(met_a)
    return min(1.0, sum(
        likelihood(count) for count in range(max(0, met - runs_b), min(met, runs_a) + 1)
        if likelihood(count) <= seen * (1 + 1e-9)
    ))


def _difference(ours: Count, theirs: Count, enough: bool) -> str:
    """The second branch's share of runs that met less the first's, in points, and whether it is more than chance."""
    if not ours.runs or not theirs.runs:
        return "| |"
    points = round(100 * (theirs.met / theirs.runs - ours.met / ours.runs))
    if not enough:
        return f"{points:+d} | too few runs |"
    odds = chance(ours.met, ours.runs, theirs.met, theirs.runs)
    return f"{points:+d} | {'real' if odds < _REAL else 'not shown'} (p={odds:.2f}) |"


def report(cases: tuple[Past, ...], first: list[Replayed], second: list[Replayed] | None = None,
           names: tuple[str, str] = ("", "")) -> str:
    """The results of many runs as tables: each case and class, for one branch or for two side by side.

    A difference between two branches is called real only where every case
    in the row was run ``ENOUGH_RUNS`` times on each, and the two would
    differ by as much by chance less than one time in twenty.
    """
    verdicts = {case.name: case.verdict for case in cases if isinstance(case, Reviewed)}
    ours, theirs = counted(first, verdicts), counted(second or [], verdicts)
    lines: list[str] = []
    for title, reviews in (("Fixes", False), ("Reviews", True)):
        chosen = [
            case for case in cases
            if isinstance(case, Reviewed) == reviews and (case.name in ours or case.name in theirs)
        ]
        if not chosen:
            continue
        fewest = min(count.runs for case in chosen for count in (
            (ours.get(case.name, Count()), theirs.get(case.name, Count())) if second is not None
            else (ours.get(case.name, Count()),)
        ))
        beside = (
            "the answer the review approved met the case; the first answer met it" if not reviews else
            "the review agreed with the maintainers, and a rejection named what they named; its verdict alone agreed"
        )
        lines += [
            f"## {title}", "",
            f"Runs that finished, a case: {fewest} at the fewest. Of them, how many times {beside}.", "",
        ]
        if second is not None and fewest < ENOUGH_RUNS:
            lines += [
                f"**No difference below is shown to be real: a case needs {ENOUGH_RUNS} runs on each branch, "
                f"and one has {fewest}.**", "",
            ]
        other = "Verdict" if reviews else "First"
        if second is None:
            lines += [f"| Case | Class | Runs | Met | {other} | What the maintainers' answer was |", "|---|---|---|---|---|---|"]
        else:
            a, b = names
            lines += [
                f"| Case | Class | {a} runs | {a} met | {a} {other.lower()} | {b} runs | {b} met | {b} {other.lower()} "
                "| Difference in met, points | Is it real |", "|---|---|---|---|---|---|---|---|---|---|",
            ]

        def row(label: str, kind: str, one: Count, two: Count, enough: bool, why: str = "") -> str:
            def cells(count: Count) -> str:
                return f"{count.runs} | {count.met} | {count.agreed if reviews else count.first}"

            if second is None:
                return f"| {label} | {kind} | {cells(one)} | {_cell(why)} |"
            return f"| {label} | {kind} | {cells(one)} | {cells(two)} | {_difference(one, two, enough)}"

        kinds = list(dict.fromkeys(_kind(case) for case in chosen))
        totals: list[tuple[str, Count, Count, bool]] = []
        for kind in kinds:
            one_kind, two_kind, enough_kind = Count(), Count(), True
            for case in (case for case in chosen if _kind(case) == kind):
                one, two = ours.get(case.name, Count()), theirs.get(case.name, Count())
                enough = min(one.runs, two.runs) >= ENOUGH_RUNS
                lines.append(row(case.name, kind, one, two, enough, case.why))
                one_kind, two_kind, enough_kind = one_kind + one, two_kind + two, enough_kind and enough
            totals.append((kind, one_kind, two_kind, enough_kind))
        for kind, one, two, enough in totals:
            lines.append(row(f"**every {kind} case**", "", one, two, enough))
        lines.append(row(
            f"**every case of {title.lower()}**", "", sum((one for _, one, _, _ in totals), Count()),
            sum((two for _, _, two, _ in totals), Count()), all(enough for *_, enough in totals),
        ))
        unfinished = sum(ours.get(case.name, Count()).unfinished + theirs.get(case.name, Count()).unfinished for case in chosen)
        if unfinished:
            lines += ["", f"{unfinished} run(s) did not finish (a log that is gone, a session that died) and are not counted."]
        lines.append("")
    return "\n".join(lines)


# The collector's groups whose pull requests are fixes the bot wrote: a case can be made of one.
_FIX_GROUPS = ("CI fixes", "software factory")


def without_a_case(collected: dict[str, Any], cases: tuple[Past, ...]) -> list[str]:
    """The bot's fixes that a committer wrote on, or closed unmerged, and that no case is named for.

    One a line, from the collector's output. Whether what was written is a
    correction, and what it asks for, takes reading it: this only says
    which have not been read into a case.
    """
    named = {case.name.removeprefix("review-") for case in cases}
    repos = {case.repo for case in cases}
    lines = []
    for item in collected["items"]:
        if not (item["is_pull_request"] and item["opened_by_bot"] and item["workflow"] in _FIX_GROUPS):
            continue
        said = sum(entry["kind"] != "commit" for entry in item["feedback"])
        if item["repo"] in repos and str(item["number"]) not in named and (said or item["outcome"] == "closed"):
            lines.append(f"{item['url']} ({item['outcome']}, {said} from committers): {item['title']}")
    return lines


def every_case() -> tuple[Past, ...]:
    return (*load(CASES_FILE, Cases).cases, *load(REVIEWS_FILE, Reviews).cases)


def _chosen(names: list[str], kinds: list[str] | None = None) -> tuple[Past, ...]:
    cases = every_case()
    unknown = sorted(set(names) - {case.name for case in cases})
    if unknown:
        raise SystemExit(f"no such case: {', '.join(unknown)}")
    return tuple(
        case for case in cases
        if (not names or case.name in names) and (not kinds or any(_kind(case).startswith(kind) for kind in kinds))
    )


def _kind(case: Past) -> str:
    """The class ``case`` is counted in."""
    return case.kind if isinstance(case, (Case, Reviewed)) else ""


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("step", choices=("logs", "run", "list", "report", "missing"))
    parser.add_argument("--logs", type=Path, help="for logs and run: the directory the cases' job logs are kept in")
    parser.add_argument("--out", type=Path, help="for run: where to write the results, as JSON")
    parser.add_argument(
        "--built", action="store_true",
        help="for run: build each fix and run its test once, for the session when it asks and before the review",
    )
    parser.add_argument("--case", action="append", default=[], help="a case, by name; all of them when omitted")
    parser.add_argument(
        "--kind", action="append", default=[],
        help=f"only the cases of a class: one of {', '.join(CLASSES)}, or review for the reviewed patches",
    )
    parser.add_argument("--runs", type=Path, help="for report: a directory of results, one replay.json a run")
    parser.add_argument("--against", type=Path, help="for report: a second branch's results, to set beside the first")
    parser.add_argument("--collected", type=Path, help="for missing: the output of scripts.learning.collect")
    args = parser.parse_args(argv)
    configure_logging()
    cases = _chosen(args.case, args.kind)
    if args.step == "list":
        print(json.dumps([case.name for case in cases]))
        return 0
    if args.step == "missing":
        if args.collected is None:
            parser.error("missing needs --collected")
        print("\n".join(without_a_case(json.loads(args.collected.read_text(encoding="utf-8")), every_case())))
        return 0
    if args.step == "report":
        if args.runs is None:
            parser.error("report needs --runs")
        table = report(
            cases, results_under(args.runs), results_under(args.against) if args.against else None,
            (args.runs.name, args.against.name if args.against else ""),
        )
        return _shown(table)
    if args.logs is None:
        parser.error(f"{args.step} needs --logs")
    if args.step == "logs":
        token = os.environ["TARGET_TOKEN"]
        gh = Github(auth=Auth.Token(token))
        client = ArtifactClient(gh, token=token)
        args.logs.mkdir(parents=True, exist_ok=True)
        for case in cases:
            # By its job: a failure and the patch reviewed for it share a log.
            log = args.logs / f"{case.job_id}.log"
            if not log.is_file():
                log.write_text(client.download_job_log(case.repo, case.job_id), encoding="utf-8")
            record = _record(args.logs, case)
            if isinstance(case, Case) and not record.is_file():
                # As a fix job's plan reads it: for the tests the log shows failing, as of the failed run.
                task = task_for(case)
                tests = failed_tests(task, log.read_text(encoding="utf-8", errors="replace")) or case.tests
                found = find_ci_history(gh, client, task.failure, tests)
                if found is not None:
                    save(record, found)
        return 0
    if args.out is None:
        parser.error("run needs --out")
    results: list[Replayed] = []
    for case in cases:
        log = args.logs / f"{case.job_id}.log"
        job_log = log.read_text(encoding="utf-8", errors="replace") if log.is_file() else ""
        if isinstance(case, Reviewed):
            results.append(review(case, job_log))
        elif isinstance(case, Case):
            record = _record(args.logs, case)
            results.append(replay(
                case, job_log, run_test=run_test_command if args.built else None,
                history=load(record, CiHistory) if record.is_file() else None,
            ))
        logger.info("Case %s: %s %s", case.name, results[-1].result, " ".join(results[-1].short))
        save(args.out, tuple(results))
    _shown(summary(cases, results))
    # A case with no log was not tried: the run is incomplete, whatever the others showed.
    turned = [
        result.name for result in results
        if result.result in ("failed", "expired") or (result.result == "not met" and not result.open)
    ]
    return 1 if turned else 0


def _record(logs: Path, case: Past) -> Path:
    """Where ``case``'s record in CI is kept: with the cases once it was saved there, else beside its job's log.

    A record is kept with the cases because it cannot be read again later as
    it was: GitHub drops a run's logs after ninety days, and a rehearsal reads
    upstream's runs as the fork's, under the fork's branch name.
    """
    kept = RECORDED / f"{case.job_id}.history.json"
    return kept if kept.is_file() else logs / f"{case.job_id}.history.json"


def _shown(table: str) -> int:
    """Print ``table``, and add it to the workflow's summary where there is one."""
    print(table)
    step_summary = os.environ.get("GITHUB_STEP_SUMMARY", "")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as out:
            out.write(table)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
