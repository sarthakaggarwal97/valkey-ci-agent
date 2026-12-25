"""Fix one current-head CI failure on an open bot-owned PR into a release branch.

It follows every open bot-owned PR into one registered release branch, the
sweep PR first. For a PR whose current head's CI has finished, it selects one
unhandled actionable failure, plans its fix, which runs like every other
(:mod:`scripts.agent_fix.run`), and reports the result.

When the sweep PR's own CI has nothing left to fix, the release branch's
failures in the newest scheduled run of every release branch (Valkey's
weekly.yml) are fixed on the sweep PR the same way: its backports are what
the branch will be.

A sweep PR's fixes are not pushed to it. A fix for a test the default branch
shares is made there too and opened as a pull request into it, which the
sweep backports once it merges (:mod:`scripts.agent_fix.upstream`). Any other is
run on its head and then added to its CI-sweep PR (:mod:`scripts.backport.ci_sweep`),
so that it is reviewed apart from the backports. A job with a fix there is not
fixed again. Nor is a job whose log shows the same tests failing as another of
the sweep's jobs, once the sweep was told which pull request to backport for
that: the job is added to the same note, and no session reads it while that
pull request is still awaited.

The engine owns diagnosis, editing, and publication. The target PR's normal CI
remains the final verifier. Published fixes and reasoned refusals are
commented on the target PR. Failed attempts are counted from plan artifacts in
the agent repository, so they remain bounded without adding error or
infrastructure comments to the PR.
"""

from __future__ import annotations

import hashlib
import logging
import re
from collections import Counter
from dataclasses import dataclass, field, replace
from itertools import islice
from typing import Any, Callable, Mapping

from scripts.agent_fix.comment import read_not_run, render_ci_sweep_fix, render_result
from scripts.agent_fix.github_runs import (
    FailedJob,
    most_actionable_failure,
    newest_runs_for_head,
    workflow_file,
    workflow_identity,
)
from scripts.agent_fix.models import (
    MAX_FAILED_ATTEMPTS,
    CandidateAction,
    Failure,
    FixPlan,
    FixPolicy,
    FixResult,
    FixTarget,
    FixTask,
    FrontDoor,
    ResultKind,
    TargetKind,
)
from scripts.agent_fix.policy import is_backport_branch, is_bot_author, is_own_repo, is_writable_branch
from scripts.backport import ci_sweep
from scripts.backport.registry import RepoEntry, load_registry
from scripts.backport.sweep_git import BRANCH_PREFIX
from scripts.backport.sweep_prs import find_existing_pr
from scripts.backport.sweep_reporting import parse_previous_applied
from scripts.common.github_client import retry_github_call
from scripts.common.valkey_ci import Source
from scripts.common.workflow_jobs import job_is_ignored
from scripts.test_failure_detector.job_failures import failed_tests_alone

logger = logging.getLogger(__name__)

_MARKER_RE = re.compile(
    r"<!-- valkey-ci-agent:auto-ci-followup "
    r"head=(?P<head>[0-9a-f]{40}) run=(?P<run>\d+)"
    r"(?: attempt=(?P<attempt>\d+))? job=(?P<job>\d+)"
    r"(?: key=(?P<key>[0-9a-f]{64}))?(?: failure=(?P<failure>[0-9a-f]{16}))?(?: outcome=(?P<outcome>[a-z]+))?"
    r"(?: reason=(?P<reason>[a-z]+))? -->"
)
# On a refusal's marker when the fixer itself declined the job, rather than a
# prepared fix being refused at publication (the head moved, the PR closed).
_DECLINED = "declined"
# On the marker of a failure an upstream pull request fixes, which the sweep
# PR was told to backport: the job is left alone until it is.
_BACKPORT = "backport"
# On the marker of a job added to another job's backport note, because its log shows the same tests
# failing: no session read it. It is no attempt and no answer, and the job waits only while the note's
# pull request is awaited (``_awaited``).
_SHARED = "shared"
_SUGGESTION = "<!-- valkey-ci-agent:backport-suggestion pr={number} -->"
_SUGGESTION_RE = re.compile(_SUGGESTION.format(number=r"(?P<number>\d+)"))
_FIXED_KINDS = frozenset({ResultKind.PUSHED, ResultKind.OPENED})
_MAX_ATTEMPTS_PER_HEAD = 7
# An attempt whose fix job failed before the engine started (a runner that
# could not install or build) says nothing about the job and is not one of
# those. It has this bound of its own, so that a runner or a setup that stays
# broken is not retried every hour for as long as the head stands.
MAX_UNSTARTED_PER_HEAD = 7
# A job the fixer declined this many times on one PR is left alone on later
# heads too: a new head rarely changes why it could not be fixed, and each
# time costs a session and a comment on the PR.
_MAX_REFUSALS_PER_JOB = 2


@dataclass(frozen=True)
class FollowupTarget:
    """One failed job selected from the current sweep PR head."""

    pr: Any
    run: Any
    head_sha: str
    head_branch: str
    job: FailedJob
    # The failure is the release branch's own, in the scheduled run that
    # tests every release branch, not one of the pull request's CI.
    release_run: bool = False
    # The failures the pull request was told to backport a fix for (``_HandledFailures.backports``).
    backports: Mapping[str, int] = field(default_factory=dict)


@dataclass(frozen=True)
class _HandledFailures:
    job_ids: frozenset[int]
    job_keys: frozenset[str]
    # Jobs a fix or a refusal was reported for on any head of the PR. A
    # release branch's run is not run again when the head moves, so its job
    # is done with once, not once a head.
    reported_job_ids: frozenset[int]
    attempt_count: int
    unstarted_count: int
    # Jobs whose upstream fix the sweep PR was told to backport, on any head.
    backport_keys: frozenset[str] = frozenset()
    # Jobs, by name, with a fix in the open CI-sweep PR.
    fixed_jobs: frozenset[str] = frozenset()
    # What those jobs' logs showed failing (``_failure_key``), each with the pull request to backport for it.
    backports: Mapping[str, int] = field(default_factory=dict)
    # Jobs that were only added to such a note (``_SHARED``), on any head, each with the note's pull request.
    shared_keys: Mapping[str, int] = field(default_factory=dict)


def find_followup_target(
    gh: Any,
    *,
    repo_entry: RepoEntry,
    target_branch: str,
    bot_login: str,
    prior_plans: tuple[FixPlan, ...] = (),
) -> tuple[FollowupTarget | None, str]:
    """Return one safe, unhandled current-head failure or a skip reason.

    Every open bot-owned PR into ``target_branch`` is considered, not only the
    sweep PR: a pushed CI fix and a PR opened for a detector issue start
    the repository's own CI, and nothing else watches whether it goes red.
    """
    if not repo_entry.automatic_ci_followup:
        return None, "disabled"
    if repo_entry.effective_push_repo != repo_entry.repo:
        return None, "fork-head-unsupported"

    prs = _bot_prs_into(gh, repo_entry, target_branch=target_branch, bot_login=bot_login)
    if not prs:
        return None, "no-open-bot-pr"
    reasons: list[str] = []
    for pr in prs:
        target, reason = followup_for_pr(
            gh,
            pr,
            repo_entry=repo_entry,
            target_branch=target_branch,
            bot_login=bot_login,
            prior_plans=prior_plans,
        )
        if target is not None:
            return target, reason
        reasons.append(reason)
    # The sweep PR's reason first: it is the one a maintainer expects.
    return None, reasons[0]


def _bot_prs_into(
    gh: Any, repo_entry: RepoEntry, *, target_branch: str, bot_login: str,
) -> list[Any]:
    """Open bot-owned PRs into ``target_branch`` from a namespace this engine writes.

    The deterministic sweep PR comes first, then any other, newest first, so a
    sweep failure is still handled before a fix PR's.
    """
    sweep_branch = f"{BRANCH_PREFIX}/{target_branch}"
    sweep = find_existing_pr(gh, repo_entry.repo, repo_entry.effective_push_repo, sweep_branch)
    found = [sweep] if sweep is not None else []
    try:
        others = retry_github_call(
            lambda: list(islice(gh.get_repo(repo_entry.repo).get_pulls(
                state="open", base=target_branch, sort="created", direction="desc",
            ), _MAX_SCANNED_PRS)),
            description=f"list open PRs into {target_branch}",
        )
    except Exception as exc:  # noqa: BLE001 - the sweep PR is still followed up
        logger.warning("Could not list open PRs into %s: %s", target_branch, exc)
        return found
    for pr in others:
        head = str(getattr(getattr(pr, "head", None), "ref", "") or "")
        if head == sweep_branch or not is_writable_branch(head):
            continue
        if str(getattr(getattr(pr, "user", None), "login", "") or "") != bot_login:
            continue
        found.append(pr)
    return found


def followup_for_pr(
    gh: Any,
    pr: Any,
    *,
    repo_entry: RepoEntry,
    target_branch: str,
    bot_login: str,
    prior_plans: tuple[FixPlan, ...] = (),
    left_alone: frozenset[str] = frozenset(),
) -> tuple[FollowupTarget | None, str]:
    """One unhandled failure on ``pr``'s exact current head, or why there is none.

    A job named in ``left_alone`` is not the pull request's to fix.
    """
    head_branch = str(getattr(getattr(pr, "head", None), "ref", "") or "")
    if not is_writable_branch(head_branch):
        return None, "head-branch-not-writable"
    rejection = _validate_bot_pr(
        pr,
        repo_full_name=repo_entry.repo,
        target_branch=target_branch,
        bot_login=bot_login,
    )
    if rejection:
        return None, rejection

    head_sha = str(getattr(pr.head, "sha", "") or "")
    is_sweep = head_branch == f"{BRANCH_PREFIX}/{target_branch}"
    handled = _handled_failures(
        pr,
        head_sha,
        bot_login,
        prior_plans=prior_plans,
    )
    if is_sweep:
        handled = replace(handled, fixed_jobs=_ci_sweep_jobs(gh, repo_entry, target_branch))
    if handled.attempt_count >= _MAX_ATTEMPTS_PER_HEAD or handled.unstarted_count >= MAX_UNSTARTED_PER_HEAD:
        return None, "attempt-budget-exhausted"

    current_runs = newest_runs_for_head(
        gh,
        repo_entry.repo,
        branch=head_branch,
        head_sha=head_sha,
    )

    if not current_runs:
        return None, "no-current-head-runs"
    if any(
        str(getattr(run, "status", "") or "") != "completed"
        for run in current_runs
    ):
        return None, "current-head-ci-running"

    awaited: dict[tuple[int, bool], bool] = {}

    def waits(run: Any, job: FailedJob, release_run: bool = False) -> bool:
        """Whether ``job`` was added to a backport note whose pull request is still awaited."""
        number = handled.shared_keys.get(_job_key(run, job.name), 0)
        if number and (number, release_run) not in awaited:
            awaited[number, release_run] = _awaited(gh, repo_entry.repo, pr, number, release_run=release_run)
        return bool(number) and awaited[number, release_run]

    picked = most_actionable_failure(
        gh, repo_entry.repo, current_runs,
        keep=lambda run, job: bool(job.id)
        and job.id not in handled.job_ids
        and _job_key(run, job.name) not in handled.job_keys | handled.backport_keys
        and job.name not in handled.fixed_jobs | left_alone
        and not job_is_ignored(job.name, repo_entry.ci_followup_ignored_jobs)
        and not waits(run, job),
    )
    release_run = False
    if picked is None and is_sweep:
        # The pull request's own CI has nothing left to fix: the release
        # branch's failures are fixed on its sweep PR too.
        picked = _release_run_failure(gh, repo_entry, target_branch, handled, waits)
        release_run = picked is not None
    if picked is None:
        return None, "no-unhandled-actionable-failures"
    run, job, _failed = picked
    return FollowupTarget(
        pr=pr, run=run, head_sha=head_sha, head_branch=head_branch, job=job, release_run=release_run,
        backports=handled.backports,
    ), "actionable"


def _ci_sweep_jobs(gh: Any, repo_entry: RepoEntry, target_branch: str) -> frozenset[str]:
    """The jobs with a fix in the open CI-sweep PR, by its commits' trailers.

    A fix the sweep's rebase dropped is no longer there, and its job is fixed
    again if it still fails.
    """
    branch = ci_sweep.ci_sweep_branch(target_branch)
    pull = find_existing_pr(gh, repo_entry.repo, repo_entry.effective_push_repo, branch)
    if pull is None:
        return frozenset()
    return frozenset(fix.job for fix in retry_github_call(
        lambda: ci_sweep.pr_fixes(pull), description=f"list the fixes on #{pull.number}",
    ))


def release_job_name(job_name: str, branch: str) -> str:
    """The job's own name when ``job_name`` is ``branch``'s in a run of every release branch, else "".

    Valkey's weekly.yml calls daily.yml once a branch, so its jobs are named
    ``run-daily-for-release-branches (8.0) / test-ubuntu-jemalloc``.
    """
    caller, separator, name = job_name.partition(" / ")
    return name.strip() if separator and caller.rstrip().endswith(f"({branch})") else ""


def _release_run_failure(
    gh: Any, repo_entry: RepoEntry, target_branch: str, handled: _HandledFailures,
    waits: Callable[[Any, FailedJob, bool], bool],
) -> tuple[Any, FailedJob, list[FailedJob]] | None:
    """One unhandled failure of ``target_branch`` in the newest scheduled run of every release branch.

    Only the newest run: one still running says nothing yet, and the one
    before it tested the branch a week earlier. Not a job ``waits`` says
    was added to a backport note that is still awaited.
    """
    workflow = repo_entry.ci_followup_release_workflow
    if not workflow:
        return None

    def keep(run: Any, job: FailedJob) -> bool:
        name = release_job_name(job.name, target_branch)
        return (
            bool(name and job.id)
            and job.id not in handled.job_ids
            and job.id not in handled.reported_job_ids
            and _job_key(run, job.name) not in handled.job_keys | handled.backport_keys
            and name not in handled.fixed_jobs
            and not job_is_ignored(name, repo_entry.ci_followup_ignored_jobs)
            and not waits(run, job, True)
        )

    # The pull request's own CI was followed up already, and had nothing left:
    # a run that cannot be read now is read on the next hour's run. Its jobs
    # are several hundred, over several requests.
    try:
        runs = retry_github_call(
            lambda: list(islice(gh.get_repo(repo_entry.repo).get_workflow(workflow).get_runs(event="schedule"), 1)),
            description=f"find the newest scheduled {workflow} run",
        )
        return most_actionable_failure(gh, repo_entry.repo, runs, keep=keep)
    except Exception as exc:  # noqa: BLE001 - never a reason to fail the follow-up
        logger.warning("Could not read the scheduled %s run: %s", workflow, exc)
        return None


def plan_request(
    gh: Any,
    artifact_client: Any,
    request: dict[str, Any],
    *,
    bot_login: str,
    registry: str = "repos.yml",
    prior_plans: tuple[FixPlan, ...] = (),
) -> FixPlan | dict[str, Any]:
    """The fix plan for one failure on ``request``'s branch (``{"repo", "branch"}``), or why there is none.

    A job whose log shows the same tests failing as another job of the pull
    request did, for which it was told which pull request to backport, gets
    no fix job: the same test failing in another job, or in the scheduled
    run as well as the pull request's own, was read by a session each time
    and given the same answer. It is added to that note
    (``_suggest_backport``), and the next failure is planned. Not once that
    pull request is no longer awaited (``_awaited``): the job is then
    planned, and a session reads it.
    """
    repo_entry, _branch_entry = load_registry(registry).get_branch(str(request["repo"]), str(request["branch"]))
    target_branch = str(request["branch"])
    noted: set[int] = set()
    while True:
        target, reason = find_followup_target(
            gh,
            repo_entry=repo_entry,
            target_branch=target_branch,
            bot_login=bot_login,
            prior_plans=prior_plans,
        )
        if target is None:
            return {
                "repo": repo_entry.repo,
                "branch": target_branch,
                "action": "skipped",
                "reason": reason,
            }
        plan = _plan_target(gh, artifact_client, repo_entry, target_branch, target)
        told = target.backports.get(_failure_key(plan.job_log))
        # A job noted once is planned if it is chosen again: its note did not retire it.
        if (
            not told or target.job.id in noted
            or not _awaited(gh, repo_entry.repo, target.pr, told, release_run=target.release_run)
        ):
            return plan
        noted.add(target.job.id)
        logger.info("%s fails the tests a job #%s was suggested for did: it waits for that backport", target.job.name, told)
        try:
            report_result(gh, plan, FixResult(
                kind=ResultKind.SUGGESTED, summary=f"#{told} was suggested for the same failure.", task=plan.task,
                pr_number=told,
            ))
        except Exception as exc:  # noqa: BLE001 - no plan is saved yet: a session reads the job instead
            logger.warning("Could not add %s to the note for #%s: %s", target.job.name, told, exc)
            return plan


def _awaited(gh: Any, repo_full_name: str, pr: Any, number: int, *, release_run: bool) -> bool:
    """Whether #``number``, which the sweep ``pr`` was told to backport, is still a fix a job can wait for.

    Not once the sweep carries it and a job of its own CI still fails: that
    run had the backport. The release branch's scheduled run (``release_run``)
    has it only when the sweep merges. Nor one closed without merging, which
    was turned down, nor one that cannot be read. A job that fails the same
    tests is then planned and read by a session, and so is one that was
    added to the note before (``followup_for_pr``).
    """
    carried = parse_previous_applied(str(getattr(pr, "body", "") or ""))
    if not release_run and any(applied.source_pr_number == number for applied in carried):
        return False
    try:
        pull = retry_github_call(lambda: gh.get_repo(repo_full_name).get_pull(number), description=f"get #{number}")
    except Exception as exc:  # noqa: BLE001 - the job is planned as before
        logger.warning("Could not read #%s: %s", number, exc)
        return False
    return str(getattr(pull, "state", "") or "") == "open" or bool(getattr(pull, "merged_at", None))


def _plan_target(
    gh: Any, artifact_client: Any, repo_entry: RepoEntry, target_branch: str, target: FollowupTarget,
) -> FixPlan:
    """The fix plan for ``target``'s job, with the job's log when it could be read."""
    selected_job = target.job
    fix_branch = ci_sweep.fix_branch_for(target.head_branch, target_branch)
    upstream_branch = ""
    if fix_branch:
        # A sweep's own fix that applies to the default branch is a pull
        # request into it (scripts/agent_fix/upstream.py).
        upstream_branch = str(retry_github_call(
            lambda: gh.get_repo(repo_entry.repo).default_branch, description=f"get {repo_entry.repo}",
        ))
    run_attempt = int(getattr(target.run, "run_attempt", 1) or 1)
    job_name, described = selected_job.name, f"the failure in job `{selected_job.name}`"
    if target.release_run:
        # The job as the scheduled workflow names it, which is how it is
        # resolved and replayed on this pull request's head.
        job_name = release_job_name(selected_job.name, target_branch)
        described = (
            f"the failure in job `{job_name}` of the scheduled run of release branch `{target_branch}`, "
            "which this pull request is into. That run tested the release branch, not this pull "
            "request's head: the fix is prepared and checked on this head."
        )
    failure = Failure(
        repo_full_name=repo_entry.repo,
        run_id=int(target.run.id),
        run_attempt=run_attempt,
        head_sha=target.head_sha,
        job_id=selected_job.id,
        job_name=job_name,
        base_branch=target_branch,
        description=described,
        pr_number=int(target.pr.number),
        # A run of every release branch runs the scheduled workflow's jobs, as scheduled.
        source=Source.DAILY if target.release_run else None,
        workflow=workflow_file(target.run),
        # Those jobs are the ones of the commit the run was started on, the
        # default branch's: a release branch's own workflow may lack them.
        workflow_sha=str(getattr(target.run, "head_sha", "") or "") if target.release_run else "",
        failed_step=selected_job.failed_step,
    )
    task = FixTask(
        failure=failure,
        target=FixTarget(
            kind=TargetKind.UPDATE_PR,
            repo_full_name=repo_entry.repo,
            base_repo_full_name=repo_entry.repo,
            branch=target.head_branch,
            expected_sha=target.head_sha,
            fix_branch=fix_branch,
            closed_fix_branches=(
                ci_sweep.closed_branches(gh, repo_entry.repo, repo_entry.effective_push_repo) if fix_branch else ()
            ),
            upstream_branch=upstream_branch,
        ),
        # A backport branch's failure is usually a missing upstream change; a
        # pushed CI fix or an issue's PR has no upstream counterpart to port.
        policy=FixPolicy.BACKPORT if is_backport_branch(target.head_branch) else FixPolicy.GENERAL,
    )
    # Read here to know the failure by its tests. A log that cannot be read now leaves the plan as it was
    # before the log was read here: saved first, and its log downloaded where the job is resolved (``run._plan_job``).
    try:
        job_log = str(artifact_client.download_job_log(repo_entry.repo, selected_job.id) or "")
    except Exception as exc:  # noqa: BLE001 - the job is planned without it
        logger.warning("Could not read the log of %s while planning: %s", selected_job.name, exc)
        job_log = ""
    return FixPlan(
        front_door=FrontDoor.FOLLOW_UP, task=task, job_log=job_log,
        markers=tuple(markers(failure, target.run, (selected_job,), _failure_key(job_log))),
    )


def report_result(gh: Any, plan: FixPlan, result: FixResult) -> dict[str, Any]:
    """Comment a published fix or refusal; keep failures in workflow logs."""
    failure = plan.task.failure
    if result.kind is not ResultKind.FAILED:
        what = "backport" if is_backport_branch(plan.task.target.branch) else "pull request"
        lead = (
            f"Automatic follow-up on the scheduled test run of `{failure.base_branch}`, the branch this "
            "pull request is into." if failure.scheduled else f"Automatic follow-up on this {what}'s CI."
        )
        body = f"{lead}\n\n" + render_result(result)
        # With a fix that passed its tests and not its last round, posted and not pushed: another head
        # brings another like it, so it counts as the bot having declined.
        declined = result.candidate is not None and (
            (result.kind is ResultKind.REFUSED and result.candidate.action is CandidateAction.REFUSE)
            or (result.kind is ResultKind.SUGGESTED and bool(result.candidate.draft_why) and not result.pr_number)
        )
        # A pull request that fixes it upstream, merged or open: the job waits for its backport.
        backport = bool(
            plan.task.target.fix_branch and result.pr_number
            and (result.kind is ResultKind.SUGGESTED or result.open_upstream)
        )
        # No session read a job that has no candidate: it was added to the note for the tests it shares.
        waiting = _SHARED if result.candidate is None else _BACKPORT
        reason = f" reason={_DECLINED}" if declined else f" reason={waiting}" if backport else ""
        markers = "\n".join(
            marker.removesuffix(" -->") + f" outcome={result.kind.value}{reason} -->" for marker in plan.markers
        )
        pull = retry_github_call(
            lambda: gh.get_repo(failure.repo_full_name).get_pull(failure.pr_number),
            retries=3,
            description=f"get #{failure.pr_number}",
        )
        if backport:
            _suggest_backport(pull, result, body, markers)
        else:
            retry_github_call(
                lambda: pull.create_issue_comment(f"{body}\n\n{markers}"),
                retries=3,
                description=f"post automatic CI follow-up on #{failure.pr_number}",
            )
        if plan.task.target.fix_branch and result.pr_number and result.kind in _FIXED_KINDS and not backport:
            explained = render_ci_sweep_fix(result)
            try:
                retry_github_call(
                    lambda: gh.get_repo(failure.repo_full_name).get_pull(result.pr_number)
                    .create_issue_comment(explained),
                    retries=3,
                    description=f"explain the fix on #{result.pr_number}",
                )
            except Exception as exc:  # noqa: BLE001 - the commit message explains it too
                logger.warning("Could not explain the fix on #%s: %s", result.pr_number, exc)
    response: dict[str, Any] = {
        "repo": failure.repo_full_name,
        "branch": failure.base_branch,
        "action": result.kind.value,
        "pr": failure.pr_number,
        "head": failure.head_sha,
        "run": failure.run_id,
        "run_attempt": failure.run_attempt,
        "job": {
            "id": failure.job_id,
            "name": failure.job_name,
        },
        "summary": result.summary,
    }
    if result.commit_sha:
        response["commit"] = result.commit_sha
    return response


def _suggest_backport(pull: Any, result: FixResult, body: str, markers: str) -> None:
    """Say once on the sweep PR which upstream pull request to backport.

    A second failure the same pull request fixes is added to that comment,
    with its marker, rather than said again. So is a job no session read
    (no ``result.candidate``), whose log shows the tests of one of them
    failing: once, however often it is planned, and nowhere when the comment
    is gone.
    """
    tag = _SUGGESTION.format(number=result.pr_number)
    comments = retry_github_call(
        lambda: list(pull.get_issue_comments()), description=f"list comments on #{pull.number}",
    )
    earlier = next((
        comment for comment in comments
        if is_bot_author(str(getattr(getattr(comment, "user", None), "login", "") or ""))
        and tag in str(getattr(comment, "body", "") or "")
    ), None)
    if result.candidate is None and (earlier is None or markers in str(earlier.body)):
        return
    if earlier is None:
        retry_github_call(
            lambda: pull.create_issue_comment(f"{body}\n\n{tag}\n{markers}"),
            retries=3,
            description=f"suggest backporting #{result.pr_number} on #{pull.number}",
        )
        return
    job = result.task.failure.job_name
    if result.candidate is None:
        # Its log shows the tests failing that the pull request was suggested for. Not said to be fixed by it.
        also = f"`{job}` fails the same tests."
    elif result.same_lines:
        # Nobody compared the two: it is not said to fix this job.
        also = (
            f"A fix for `{job}` rewrites lines of `{result.same_lines}` that it rewrites too, so no second pull "
            "request was opened."
        )
    elif read_not_run(result):
        also = f"By the same reading, `{job}` does not fail there either."
    else:
        also = f"It also fixes `{job}`."
    retry_github_call(
        lambda: earlier.edit(body=f"{earlier.body}\n{also}\n{markers}"),
        retries=3,
        description=f"add a failure to the suggestion of #{result.pr_number} on #{pull.number}",
    )


# How many open PRs into one branch are inspected for a bot-owned fix PR.
_MAX_SCANNED_PRS = 50


def _validate_bot_pr(
    pr: Any,
    *,
    repo_full_name: str,
    target_branch: str,
    bot_login: str,
) -> str:
    """Return ``""`` only for an open, bot-owned PR into the target branch from this repository or the bot's fork."""
    if str(getattr(pr, "state", "open") or "") != "open":
        return "pr-not-open"
    if str(getattr(pr.base, "ref", "") or "") != target_branch:
        return "base-branch-mismatch"
    head_repo = str(
        getattr(getattr(pr.head, "repo", None), "full_name", "") or ""
    )
    if not is_own_repo(head_repo, repo_full_name):
        return "head-repository-mismatch"
    if not re.fullmatch(
        r"[0-9a-f]{40}",
        str(getattr(pr.head, "sha", "") or ""),
    ):
        return "invalid-head-sha"
    author = str(getattr(getattr(pr, "user", None), "login", "") or "")
    if author != bot_login:
        return "pr-not-bot-owned"
    return ""


def _handled_failures(
    pr: Any,
    head_sha: str,
    bot_login: str,
    *,
    prior_plans: tuple[FixPlan, ...] = (),
) -> _HandledFailures:
    """Return the attempts and handled jobs for ``head_sha`` only.

    A refusal changed nothing on the branch: it retires its job, but is not
    one of the head's attempts. A failure is one, and retires its job only
    after ``MAX_FAILED_ATTEMPTS`` of them, since it says nothing about the job.
    A fix or a refusal is commented on the PR; a failure is not, and is found
    in ``prior_plans``, the plans of this branch's earlier runs: a plan whose
    attempt left no comment is a failed one. One whose fix job failed before
    the engine started (a runner outage) is neither an attempt nor a failure
    of its job: it is counted on its own. A job the fixer declined
    ``_MAX_REFUSALS_PER_JOB`` times on any of the PR's heads is retired on
    this one too. A job whose upstream fix the PR was told to backport waits
    for that backport. A job that was only added to such a note
    (``_SHARED``), because its log showed the same tests failing, was read by
    no session: it is none of the above, on no head, and is returned apart
    (``shared_keys``) for the selection to leave alone while the note's pull
    request is awaited.
    """
    job_ids: set[int] = set()
    job_keys: set[str] = set()
    reported_job_ids: set[int] = set()
    backport_keys: set[str] = set()
    backports: dict[str, int] = {}
    shared_keys: dict[str, int] = {}
    failed_ids: Counter[int] = Counter()
    failed_keys: Counter[str] = Counter()
    refused_keys: Counter[str] = Counter()
    attempt_count = 0
    unstarted_count = 0
    commented: set[tuple[str | Any, ...]] = set()
    comments = retry_github_call(
        lambda: list(pr.get_issue_comments()), description=f"list follow-up markers on #{pr.number}",
    )
    for comment in comments:
        author = str(
            getattr(getattr(comment, "user", None), "login", "") or ""
        )
        if author != bot_login:
            continue
        every_head = tuple(_MARKER_RE.finditer(str(getattr(comment, "body", "") or "")))
        suggested = _SUGGESTION_RE.search(str(getattr(comment, "body", "") or ""))
        shared_keys.update({
            match.group("key"): int(suggested.group("number")) for match in every_head
            if suggested and match.group("key") and match.group("reason") == _SHARED
        })
        every_head = tuple(match for match in every_head if match.group("reason") != _SHARED)
        reported_job_ids.update(
            int(match.group("job")) for match in every_head
            if match.group("outcome") != ResultKind.FAILED.value
        )
        refused_keys.update(
            match.group("key") for match in every_head
            if match.group("key") and match.group("reason") == _DECLINED
        )
        backport_keys.update(
            match.group("key") for match in every_head
            if match.group("key") and match.group("reason") == _BACKPORT
        )
        for match in every_head:
            if suggested and match.group("failure") and match.group("reason") == _BACKPORT:
                backports.setdefault(match.group("failure"), int(suggested.group("number")))
        matches = tuple(match for match in every_head if match.group("head") == head_sha)
        if any(match.group("outcome") != ResultKind.REFUSED.value for match in matches):
            attempt_count += 1
        for match in matches:
            commented.add(match.group("run", "attempt", "job"))
            job, key = int(match.group("job")), match.group("key")
            if match.group("outcome") == ResultKind.FAILED.value:
                failed_ids[job] += 1
                if key:
                    failed_keys[key] += 1
                continue
            job_ids.add(job)
            if key:
                job_keys.add(key)
    for plan in prior_plans:
        if (
            plan.front_door not in (FrontDoor.FOLLOW_UP, FrontDoor.UPKEEP)
            or plan.task.failure.pr_number != int(pr.number)
            or plan.task.failure.head_sha != head_sha
        ):
            continue
        matches = tuple(
            match
            for marker in plan.markers
            for match in _MARKER_RE.finditer(marker)
            if match.group("head") == head_sha
        )
        if not matches or any(match.group("run", "attempt", "job") in commented for match in matches):
            continue
        if plan.never_started:
            unstarted_count += 1
            continue
        attempt_count += 1
        for match in matches:
            job, key = int(match.group("job")), match.group("key")
            failed_ids[job] += 1
            if key:
                failed_keys[key] += 1
    job_ids.update(job for job, count in failed_ids.items() if count >= MAX_FAILED_ATTEMPTS)
    job_keys.update(key for key, count in failed_keys.items() if count >= MAX_FAILED_ATTEMPTS)
    job_keys.update(key for key, count in refused_keys.items() if count >= _MAX_REFUSALS_PER_JOB)
    return _HandledFailures(
        job_ids=frozenset(job_ids),
        job_keys=frozenset(job_keys),
        reported_job_ids=frozenset(reported_job_ids),
        attempt_count=attempt_count,
        unstarted_count=unstarted_count,
        backport_keys=frozenset(backport_keys),
        backports=backports,
        shared_keys=shared_keys,
    )


def _job_key(run: Any, job_name: str) -> str:
    """Identify one logical job across twin events for the same workflow/head."""
    normalized_name = " ".join(job_name.casefold().split())
    return hashlib.sha256(
        f"{workflow_identity(run)}\0{normalized_name}".encode()
    ).hexdigest()


def _failure_key(job_log: str) -> str:
    """Identify the tests a job's log shows failing, whichever job it is; "" when they are not all it shows.

    By each test's name and file, all of them
    (``job_failures.failed_tests_alone``): a job that fails one test more
    than another did is another failure, and a log that shows anything
    failing but tests it names has no key, since a timeout or an exception
    prints one line for many causes. What a test failed on is not part of
    it: the detector, too, keeps one issue a test, whatever it asserts.
    """
    tests = sorted(f"{file}\0{name}" for name, file in failed_tests_alone(job_log))
    return hashlib.sha256("\0".join(tests).encode()).hexdigest()[:16] if tests else ""


def markers(
    failure: Failure,
    run: Any,
    jobs: tuple[FailedJob, ...],
    failure_key: str = "",
) -> list[str]:
    """Render terminal exact/logical markers consumed by ``_handled_failures``."""
    shown = f" failure={failure_key}" if failure_key else ""
    return [
        f"<!-- valkey-ci-agent:auto-ci-followup head={failure.head_sha} "
        f"run={failure.run_id} attempt={failure.run_attempt} job={job.id} "
        f"key={_job_key(run, job.name)}{shown} -->"
        for job in jobs
    ]
