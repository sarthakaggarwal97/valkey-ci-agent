"""Walk every merge of Valkey and its modules through the fuzzer, newest first, then every new one.

A run walks one repository: valkey ``unstable`` or a module in
:data:`~scripts.fuzzer.pr_batch.MODULES`, each with a state file of its own.
``plan`` reads it and lists the merges the run processes: the merges after
the forward head, oldest first, then the merges to retry, then backlog
merges from the cursor back toward the end (valkey: where ``unstable`` left
7.2, a module: its first commit). A merge that changes only docs, CI or
tests is done without a job (``no-code-change``).

``build`` builds a head for the whole run: ``unstable`` with ASan and its
tests/modules, or a module's default branch against it.

``run`` processes one merge, in its own job: it builds the merge and its
parent (for a module, both loaded into the run's ``unstable`` build), asks
Claude for as many tests as the change's size needs
(:func:`~scripts.fuzzer.propose.propose`), turns every check on, and runs
each test on three builds: the merge against its parent, the parent against
the merge, and ``unstable`` against the parent, on several seeds. A crash, a
sanitizer report or a check failure is filed only when it shows on
``unstable`` and again on one rerun, and so is a test that reached the
change at the merge but no longer does on ``unstable`` (a fix that
regressed). The rest is recorded. Issues go to the fuzzer repository, one
per signature: a repeat adds an occurrence. For a Valkey merge, the tests
then run once more on a gcov build of the merge, and while they leave too
many of its changed lines unrun, more rounds ask Claude for tests that reach
them (:func:`cover`).

``model`` keeps the fuzzer's TLA+ models current: ``plan`` routes each new
Valkey merge to the bundles under the fuzzer's ``formal/`` whose scope it
touches (:func:`~scripts.fuzzer.spec_draft.route`), and ``model``, in a job
of its own per bundle, asks Claude whether the change alters what the bundle
models and, if it does, for an update that the spec draft's gates judge
(:func:`~scripts.fuzzer.spec_draft.draft_spec`). The workflow opens an update
that passed as a pull request on the fuzzer, for a person to review.

``update`` folds a run's results into its repository's state on the state
branch, copies each merge's proven tests beside it under ``tests/``,
writes ``PROGRESS.md`` from every repository's state, and pushes, again
from a fresh fetch when another repository's run pushed first.
"""

from __future__ import annotations

import argparse
import copy
import json
import logging
import os
import re
import shlex
import shutil
import statistics
import subprocess
import sys
import tarfile
import tempfile
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable

import yaml

if __package__ in {None, ""}:
    sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from scripts.ai.runtime import AgentRunResult, run_agent
from scripts.common.incidents import compute_fingerprint
from scripts.common.issue_dedup import IssueContent, IssueDedupPublisher
from scripts.common.logging_utils import configure_logging, log_outcome
from scripts.common.proc import PROCESS_BASICS, filter_env
from scripts.common.text_utils import strip_ansi
from scripts.fuzzer.analyzer import (
    _ANOMALY_PATTERNS,
    _CRASH_TITLES,
    DISPUTED,
    SEQUENCE_EVIDENCE,
    TOOL_RUNS_EVIDENCE,
    UNEXPLAINED,
    UNREACHED,
    _change_outcome,
)
from scripts.fuzzer.batch import report_problem
from scripts.fuzzer.pr_batch import MODULES, module_repository
from scripts.fuzzer.propose import (
    VALKEY_REPO,
    ChangeRequest,
    ProposalRun,
    fetch_change,
    fuzzer_lister,
    fuzzer_validator,
    load_catalog,
    propose,
    validated_scenarios,
    write_results,
)
from scripts.fuzzer.replay import _PR_SUBJECT_RE
from scripts.fuzzer.spec_draft import PROFILE as SPEC_DRAFT_PROFILE
from scripts.fuzzer.spec_draft import RESULT_FILE as SPEC_DRAFT_FILE
from scripts.fuzzer.spec_draft import SpecTools, bundle_scopes, draft_spec, route

logger = logging.getLogger(__name__)

VALKEY_BRANCH = "unstable"
# git merge-base unstable 7.2.4: where unstable left 7.2, the end of Valkey's backlog.
VALKEY_BASE = "f4549d1cf4830c0584f8e41369a8628842a67aec"
# Valkey's first commit on unstable ("A single commit to get stuff building", 2024-03-21), right after Redis's
# #13154: the merges before it are Redis's, and their (#N) are redis/redis pull requests.
VALKEY_FORK = "38632278fd06fe186f7707e4fa099f666d805547"
REDIS_REPO = "redis/redis"
# The repositories walked, by name: valkey-io/<name>.
NAMES = ("valkey", *MODULES)
STATE_BRANCH = "walk-state"
# Each repository's state on the state branch: state/<name>.json.
STATE_DIR = "state"
# A push the state branch rejects (another repository's run pushed first) is redone this often.
MAX_PUSHES = 5
# A git command that fails is tried this often, waiting between tries: a plan's diff on a blobless clone
# fetches blobs over the network, and one blip ended the run (50400427809; publish's fetch too, 50381569853).
GIT_TRIES = 3
GIT_RETRY_WAIT_S = 10
PROGRESS_FILE = "PROGRESS.md"
RESULT_FILE = "result.json"
# A model job's record of its update: the merge, the bundle, the verdict.
MODEL_FILE = "model.json"
TESTS_DIR = "tests"
# GitHub runs at most this many jobs from one matrix.
MAX_JOBS = 256
# A merge whose run fails this often is given up and recorded with its last error; one whose job leaves no
# result at all (it never ran, or the runner was lost) is given up after MAX_MISSES runs.
MAX_ATTEMPTS = 3
MAX_MISSES = 10
# A merge whose request the API refused under its usage policy counts no attempt: the same request may be
# answered another time. It waits REFUSAL_WAIT before its next try, so it takes no run's place meanwhile, and is
# given up after MAX_REFUSALS refusals.
REFUSAL = "Usage Policy"
REFUSAL_WAIT = timedelta(days=1)
MAX_REFUSALS = 5
# A proposal whose answer ran past the output token maximum answers the same way again (valkey #2146: three
# runs, each cut off the same, $52 in all), so the merge is done with its error at once, never retried.
OVERFLOW = "output token maximum"
# When a proposal whose answer overflowed learnt to answer smaller in the same session (valkey #2146 once
# more: the prompt that bounds the answer itself, ANSWER_CAP, still drew an oversized one — a PATH_MAX check
# invites scenarios full of literal >4096-char paths — and the merge was given up with everything Claude read
# lost): a merge given up on an overflow before the recovery gets one more walk, by its date; one whose
# smaller answer overflows too is done at once with a later ``at`` and stays done.
OVERFLOW_RECOVERS_SINCE = "2026-12-18T06:00:00+00:00"
# Seeds each test runs with on unstable: its own and the next ones.
HUNT_SEEDS = 3
RUN_TIMEOUT_S = 900
# What valkey-server prints when its config file holds a directive or value the build does not accept, and
# when a module config no loaded module consumes makes it exit (valkey-search #1778: the merge's module does
# not register the scenario's search.* config, so the instance died at provision and the merge erred as
# "could not start" on every walk). A deployment instance that dies on either makes the run unsupported on
# that build, as the build probe says of the same exits, not a failure to walk again.
REJECTED_CONFIG = "FATAL CONFIG FILE ERROR"
UNUSED_MODULE_CONFIG = "Unused Module Configuration"
# What a run's error says when the deployment or an artifact failed before the test (valkey #4425, #3374,
# #3438: provisioning, environment acquisition, a flaky cluster). Nothing was tested, so this counts a miss,
# not an attempt: a transient infra blip must not give a merge up unwalked after MAX_ATTEMPTS.
UNSTARTED = "could not start"
# What a proposal's error says when the API itself failed server-side (valkey-search #1787: Bedrock answered
# 503 on every try): nothing of the merge was judged, so this too counts a miss, not an attempt. A merge given
# up on one before this rule carries ``gave_up`` already, so its one more walk goes by the give-up's date.
API_5XX_RE = re.compile(r"API Error: 5\d\d")
API_5XX_IS_A_MISS_SINCE = "2026-12-03"
# What a run's error says when GitHub refused the walk's token before anything ran (valkey-io's two-factor
# enforcement: every fetch_change answered 403 until the account complied): a policy or auth refusal judged
# nothing of the merge, so it too counts a miss, not an attempt. PyGithub renders such a refusal as the status
# and the API's JSON body. The refusal is the account's, not the merge's, and lasts until the account complies:
# the merge waits REFUSAL_WAIT before its next try, or ten runs in one night burn MAX_MISSES (valkey #5839,
# #5976, #6031 and #6034, given up unwalked in 75 minutes). One given up before the wait gets one more walk,
# by its date; one given up since waited REFUSAL_WAIT between misses and stays done.
GH_403_RE = re.compile(r'403 \{"message"')
GH_403_WAITS_SINCE = "2026-12-17T02:00:00+00:00"
# What the state records when a merge's job vanished (the runner died, or was shut down, before it wrote a
# result). Every job of valkey #5122 died so — each proposal built a >2 GB payload that exhausted the runner —
# until the proposal prompt learnt to give a boundary as the argument that names it, never a value that large:
# a merge given up on it before that cap carries ``gave_up`` already, so its one more walk goes by the
# give-up's date.
NO_RESULT = "the job left no result"
PAYLOAD_CAP_SINCE = "2026-12-07T01:00:00+00:00"
# When every agent moved to Claude Fable 5.2: a merge given up before it on a proposal timeout — Claude read
# the whole window and the time-up answer timed out too, run after run (valkey #3362, valkey-search #68) —
# gets one more walk on the newer model, by the upgrade's date; one given up since fails again honestly and
# stays done. A timestamp with slack past the upgrade's commit (8d37ab05, 05:03 UTC): a job runs the walk it
# checked out when it started.
MODEL_UPGRADE_SINCE = "2026-11-11T06:00:00+00:00"
# When the last known coverage-measurement bug was fixed (deps/lua's uninstrumented link, a file without
# functions, a file another compiles): a merge tested before it whose coverage failed gets one more walk.
COVERAGE_MEASURES_SINCE = "2026-11-12"
# When the walk began recording each merge's changed-line coverage: a Valkey merge tested before it carries
# no ``coverage`` at all (valkey #5122 and #5170, the first day's), so it gets one more walk.
COVERAGE_RECORDED_SINCE = "2026-11-05"
# When the last producer of a reasonless ``coverage: null`` was fixed. A failed measurement learnt to say
# why on 2026-11-10 (833bc674, the lua engine's uninstrumented link, #5117), and gcov learnt to follow the
# notes' recorded path for a file compiled from its parent directory on 2026-12-14 (e7057bc0, src/lua
# compiles from src/ as lua/script_lua.o, valkey #2229) — but gcov's no-code verdict was still filed under
# COVERAGE_NOT_APPLICABLE until 1cac4e13 kept it as the merge's reason: a measurement that read "no code"
# was recorded exactly like a merge with nothing to measure, and a gcov misread could hide behind it (46
# Valkey merges whose diffs add lines to flat C files under src/, among them #4099 and #1723, re-walked on
# 2026-12-13 only to come back silent again). Then a diff cut short at _MAX_DIFF_BYTES before its first
# changed C file under src/ read as "nothing to measure" (valkey #2032: 1.8 MB, the vendored deps/ churn
# ahead of src/), the cut's verdict recorded as a reasonless null too. A timestamp with slack past the fix's
# record: ``at`` is when the run was recorded, and a job runs the walk it checked out when it started.
NO_CODE_KEPT_SINCE = "2026-12-22T03:00:00+00:00"
# What the record said while a diff cut short before its first changed C file under src/ left the coverage
# unmeasured, and when coverage learnt to read the merge's whole diff from its fetched tree instead (valkey
# #2032: 1.8 MB, the vendored deps/ churn ahead of src/): a merge recorded with the cut's reason before it
# gets one more walk. A timestamp with slack past the fix: a job runs the walk it checked out when it started.
CUT_DIFF_REASON = "the diff was cut short before any changed C file under src/"
WHOLE_DIFF_SINCE = "2027-01-02T12:00:00+00:00"
# When the proposal prompt learnt the rules every proposal of a merge once broke (valkey #5360: a cluster
# deployment on an experiment without the mode; #5690: a sleep step; #2846: CONFIG SET of a harness-managed
# option, of which the prompt named only a few; #1265 and #759: a bare or multi-channel UNSUBSCRIBE; #3848:
# cluster-announce-human-nodename, which "an announce ip, port or hostname" did not name; #2661 and #1140:
# a required experiment input left unset or given a path string where its schema takes an environment
# reference, then declined again because the walk offered no test module for a change whose tests are
# tests/unit/moduleapi/, which touches_module_api now counts; #2872: `primaries` on a standalone
# deployment, which the prompt now says is cluster-only): a merge declined on one before it gets one
# more walk. A timestamp, not a date: each was declined the day the prompt learnt its rule.
PROMPT_RULES_SINCE = "2026-12-07T09:00:00+00:00"
# When a decline without Claude's reason learnt to name the first validation error (76 merges declined as
# "no proposed test validated" alone, their errors only in proposals.json, among them the validator bugs the
# rules above re-walk by their reasons), then to say when nothing was proposed at all (valkey #5810: Claude
# answered an empty scenarios list with no reason, so there was no error to name and the decline was bare
# again): a merge declined bare before the later date gets one more walk.
DECLINE_DETAIL_SINCE = "2026-11-21"
NO_PROPOSAL_DETAIL_SINCE = "2026-12-10T03:00:00+00:00"
BARE_DECLINE = "no proposed test validated"
NO_PROPOSAL = ": Claude proposed no scenario and gave no reason"
# When proposals learnt to set only configs the checkout's src/config.c has (the server_config gate, and the
# prompt's rule to propose probed experiments only for builds that know their configs): a merge whose every
# test died before it on a startup config the builds predate gets one more walk.
CONFIG_GATE_SINCE = "2026-11-14"
# When the last known cause of a whole merge's tests dropping was fixed: the fuzzer finding a redis-era
# build's tools by its server's prefix (redis/redis #12958, #12986, #10609, #13092: every tool run errored
# with "has no valkey-cli beside its valkey-server", fixed 2026-11-15), then the compat check's changed_write
# raising an IndexError on a marked read, raw, or restart step (70 tests across 24 merges dropped with
# "action.run: IndexError: list index out of range", 7 merges tested by nothing), then the probe reading
# an "Unused Module Configuration" exit as an error (six valkey-search merges dropped whole on "does not
# start with {...}", the probe run with a module config the build or the moduleless probe lacks): a merge
# whose every test was dropped before it gets one more walk. A timestamp just after the fix, never a day
# yet to come: a cutoff of "2026-12-08" re-queued six valkey-search merges dropped whole again on an
# unfixed cause three times in one day, each re-walk's ``at`` still before it. Just after the fix's own
# record, too, not the fix: ``at`` is when the run was recorded, and a job checks the fuzzer out when it
# starts, so the six merges' last re-walk ran the pre-fix fuzzer for hours and was recorded at 17:24:35,
# past a cutoff of 16:30 — done forever without one walk on the fixed probe. Since _walk errors a merge
# whose every test dropped, no later entry reads "tested" with nothing run: the cutoff re-queues the five
# merges the fixed probe's re-walk dropped whole again (valkey-search #49, #57, #63, #64, 1d8e30e25, the
# probe's "Server aborting" module-load exit), and one that keeps dropping is retried and given up visibly.
DROPPED_WHOLE_SINCE = "2026-12-08T23:00:00+00:00"
PROMPT_RULE_ERRORS = ("is not supported by experiment", "needs one of command, raw, read, and restart",
                      "is an option the harness manages", "takes one channel",
                      "experiment.inputs is missing required field", "must be an environment reference, got",
                      "experiment.inputs contains unknown fields",
                      "deployment.primaries is only valid in cluster mode")
# What a model job's error says when preflight rejected the fuzzer's own register bundle: a harness fault
# (the skip-gate bug, since fixed), not a verdict on the change, so the bundle missed its update.
PREFLIGHT_FAILED = "spec check fails on the fuzzer's own register bundle"
# What Claude is told when its timeout cuts it off, in the same session, and how long it has to answer.
TIME_UP_PROMPT = ("Your time is up. Stop reading and answer now with what you have: the one JSON object the first "
                  "message asks for, or its \"reason\" alone if you found no test worth writing.")
TIME_UP_TIMEOUT_S = 600
# The smaller answer an overflow asks for is written anew, and writing the answer is what ran out the first
# ask's clock: the re-ask gets time to write, not to read (valkey #2146: the time-up's 600s cut the smaller
# answer off too, and the walk erred a fourth time).
OVERFLOW_TIMEOUT_S = 1800
# What Claude is told when its answer ran past the API's output token maximum, in the same session: everything
# it read is kept, and the answer it already wrote once says what it meant to test (valkey #2146: three walks'
# answers cut off the same way, $52 in all, and a fourth on the capped prompt).
OVERFLOW_PROMPT = ("Your answer ran past the API's output token maximum and was cut off. Answer again, smaller: "
                   "the one JSON object the first message asks for, with fewer scenarios and every literal value "
                   "at its shortest, or its \"reason\" alone if no test fits the maximum.")
# A model job's time-up: its answer is blocks, not JSON (valkey #5811: the persistence update read for an
# hour, timed out, and everything it read was lost).
MODEL_TIME_UP_PROMPT = ("Your time is up. Stop reading and answer now with what you have: the blocks the first "
                        "message asks for, or NO-MODEL-CHANGE with the reason if the model still describes the "
                        "code as far as you read.")
# When a model job cut off by its timeout learnt to answer in the same session: a job given up on a timeout
# before it gets one more ask, by its record's date (just after valkey #5811's, the only one).
MODEL_TIME_UP_SINCE = "2026-12-09T02:00:00+00:00"
# A model time-up's blocks take longer to write than a proposal's one JSON object: the re-ask gets time to
# write, as an overflow's does (valkey #5811 once more: the resumed persistence update timed out after
# TIME_UP_TIMEOUT_S's 600s and the bundle missed the merge's update forever). A job given up on that 600s
# clock is asked once more, by its reason, not a date: the re-ask's own timeout never says 600s again.
MODEL_TIME_UP_TIMEOUT_S = 1800
MODEL_TIME_UP_CUT = "timeout after 600s"
# The tests asked for: MIN_TESTS for a change of a few lines, one more per 50 changed lines of code and per file
# of code past the first, at most MAX_TESTS.
MIN_TESTS, MAX_TESTS = 3, 15
# Changed-line coverage, of Valkey merges for now: while the tests run fewer than COVERAGE_TARGET percent of the
# merge's changed lines, up to COVERAGE_ROUNDS more rounds ask for tests that reach the rest. A round starts only
# within ROUNDS_WITHIN_S of the walk's start, so the job's time holds it. The first UNCOVERED_KEPT lines no test
# ran are kept, each shown to Claude with CONTEXT_LINES of code around it.
COVERAGE_TARGET = 80
COVERAGE_ROUNDS = 3
ROUNDS_WITHIN_S = 3 * 3600
UNCOVERED_KEPT = 50
CONTEXT_LINES = 3
# A fix merge (its subject names a bug, _BUG_RE) whose tests never showed the change, by a marked command replying
# otherwise on the parent or a crash of the parent, gets RECALL_ROUNDS more round: shown what its tests' marked
# commands replied on both builds, alike, the first MARKED_KEPT of them, each reply cut to REPLY_CHARS.
RECALL_ROUNDS = 1
MARKED_KEPT = 24
REPLY_CHARS = 200
MERGE_KEYS = ("repo", "sha", "parent", "pr", "pr_repo", "subject", "date")
# The coverage_reason values that mean "nothing to measure", plain from the merge itself, not a measurement
# that failed: any other reason shows in PROGRESS.md, so a breakage is not silent. COVERAGE_NO_CODE is not
# among them: it is gcov's verdict, not the diff's, and a measurement bug can hide behind it (the src/lua
# sub-directory notes read as no code, valkey #2229) — kept in the state, a null is never a reasonless entry
# only a diff heuristic can tell from "nothing to measure" (17 merges re-walked in vain on 2026-12-13).
COVERAGE_NO_CODE = "gcov counts none of the changed lines as code"
COVERAGE_NOT_APPLICABLE = ("not measured for modules yet", "the merge adds no line to a C file under src/")
# The checks the walk turns on in every compared command sequence.
CHECKS = {"variants": True, "replica": True, "acl": True, "concurrency": 4, "compat": True, "faults": True}
# The diagnostics.reason a failed check gives.
CHECK_REASONS = frozenset({
    "variant-mismatch", "replica-diverged", "acl-bypass", "acl-overreach", "compat-load", "compat-sync", "hang",
    # The faults check: a DEBUG RELOAD that failed, a node whose data changed across a restart or a DEBUG RELOAD.
    "reload-failed", "lost-data",
    # The client could not parse a reply; the diagnostics hold its raw bytes.
    "protocol-error",
})
MARKER_NAMESPACE = "valkey-ci-agent:fuzzer-walk"
VALKEY_TOOLS = ("valkey-server", "valkey-cli", "valkey-benchmark", "valkey-check-rdb", "valkey-check-aof")
_CRASH_PATTERNS = [(title, pattern) for title, _, pattern, _ in _ANOMALY_PATTERNS if title in _CRASH_TITLES]
# The software watchdog (watchdog-period) logs every thread's stack under this header and the server carries on:
# diagnostics a scenario asks for, not a crash (fuzzer-walk #153). A crash's own trace follows a BUG REPORT START
# instead, which stays.
_WATCHDOG_SECTION_RE = re.compile(r"--- WATCHDOG TIMER EXPIRED ---.*?(?:------ STACK TRACE DONE ------[^\n]*\n?|\Z)",
                                  re.S)
# A log excerpt (valkey.observer.log keeps only the last lines) can open inside a watchdog section, its header
# cut off (fuzzer-walk #164): a headerless fragment ending at the first STACK TRACE DONE is stripped too, unless
# a crash's own marker shows the fragment is a crash report's.
_WATCHDOG_REMNANT_RE = re.compile(
    r"\A(?:(?!BUG REPORT START|crashed by signal|ASSERTION FAILED|Guru Meditation|Sanitizer).)*?"
    r"------ STACK TRACE DONE ------[^\n]*\n?", re.S | re.I)
_SANITIZER_RE = re.compile(r"SUMMARY: \w*Sanitizer: [^\n]*")
_ASSERTION_RE = re.compile(r"ASSERTION FAILED[^\n]*\n([^\n]*)")
_SIGNAL_RE = re.compile(r"crashed by signal[^\n]*")
_FRAME_RE = re.compile(r"#\d+ 0x[0-9a-f]+ in (\S+)")
_LIBRARY_FRAME_RE = re.compile(r"alloc|Alloc|operator new|^rapidjson::|^std::|^__|^_Z")
_EIP_RE = re.compile(r"EIP:\s*\n[^\n(]*\((\w+)")
# backtrace_symbols' frames ("...(pthread_kill+0x11c) [0x7f..]"), and the machinery that delivers an abort
# (pthread_kill, raise, abort, an assert's __assert_fail), the same for every abort: the first frame past it
# says where the abort came from, so two aborts elsewhere are two findings (fuzzer-walk #87).
_TRACE_FRAME_RE = re.compile(r"\((\w+)\+0x[0-9a-fA-F]+\) \[0x[0-9a-fA-F]+\]")
_ABORT_MACHINERY_RE = re.compile(r"^(pthread_kill|raise|gsignal|abort|__assert\w*)$")
_FIX_RE = re.compile(r"\bfix", re.IGNORECASE)
# A subject that names a bug without the word "fix" ("Avoid double close on repl_transfer_fd", "Reject integer
# overflow of length fields"): the merges the recall round is for.
_BUG_RE = re.compile(r"\b(fix|bug|crash|leak|race|deadlock|overflow|corrupt|incorrect|wrong|use.after.free|uaf|prevent)"
                     r"|double (free|close)|out.of.bounds", re.IGNORECASE)
_HUNK_RE = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)")


def _git_tried(argv: list[str], what: str, reset: Callable[[], None] | None = None) -> str:
    # Tried GIT_TRIES times: a plan's diff on a blobless clone fetches the blobs over the network, and one
    # such fetch failing ended the whole run (plan, run 50400427809; the state branch's fetch too, run
    # 50381569853). The error carries git's own message: "exit status 128" alone said nothing of either.
    # ``reset`` runs before each try: a clone that failed partway leaves its destination behind.
    for attempt in range(1, GIT_TRIES + 1):
        if reset is not None:
            reset()
        done = subprocess.run(argv, capture_output=True, text=True)
        if done.returncode == 0:
            return done.stdout
        if attempt < GIT_TRIES:
            time.sleep(GIT_RETRY_WAIT_S)
    raise RuntimeError(f"git {what} failed (exit {done.returncode}): {done.stderr.strip()[:300]}")


def _git(repo_dir: Path, *args: str) -> str:
    return _git_tried(["git", "-C", str(repo_dir), *args], f"{args[0]} in {repo_dir}")


def _name(repo: str) -> str:
    return repo.split("/")[-1]


def _branch(repo: str) -> str:
    return VALKEY_BRANCH if repo == VALKEY_REPO else MODULES[_name(repo)].branch


def _pr_repo(merge: dict[str, Any]) -> str:
    """The repository the merge's pull request is in: its own, or Redis's before Valkey forked."""
    return str(merge.get("pr_repo") or merge["repo"])


def _short(merge: dict[str, Any]) -> str:
    """How a verdict names the merge: #PR (redis/redis#PR before the fork), or its commit."""
    if not merge.get("pr"):
        return str(merge["sha"])[:12]
    return f"#{merge['pr']}" if _pr_repo(merge) == merge["repo"] else f"{_pr_repo(merge)}#{merge['pr']}"


def _where(merge: dict[str, Any]) -> str:
    """How an issue or PROGRESS.md names the merge: OWNER/NAME#PR, or the repository and its commit."""
    return f"{_pr_repo(merge)}#{merge['pr']}" if merge.get("pr") else f"{merge['repo']}@{merge['sha'][:12]}"


def _pr_url(merge: dict[str, Any]) -> str:
    """The merge's pull request, or its commit."""
    if merge.get("pr"):
        return f"https://github.com/{_pr_repo(merge)}/pull/{merge['pr']}"
    return f"https://github.com/{merge['repo']}/commit/{merge['sha']}"


def merge_folder(merge: dict[str, Any]) -> str:
    """Where a merge's proven tests are kept: tests/<repository name>/<pr>-<short sha>."""
    folder = f"{merge['pr']}-{merge['sha'][:9]}" if merge.get("pr") else merge["sha"][:9]
    return f"{TESTS_DIR}/{_name(merge['repo'])}/{folder}"


# --- Plan ----------------------------------------------------------------------


def first_parent(repo_dir: Path, repo: str) -> list[dict[str, Any]]:
    """The commits on the checked-out branch's first-parent history, newest first."""
    history = []
    redis = False
    for line in _git(repo_dir, "log", "--first-parent", "--format=%H%x09%P%x09%cs%x09%s", "HEAD").splitlines():
        sha, parents, date, subject = line.split("\t", 3)
        match = _PR_SUBJECT_RE.search(subject)
        history.append({"repo": repo, "sha": sha, "parent": parents.split(" ")[0], "pr": int(match.group(1))
                        if match else None, "pr_repo": REDIS_REPO if redis else repo, "subject": subject[:200],
                        "date": date})
        # Older than Valkey's first commit: Redis's merges.
        redis = redis or (repo == VALKEY_REPO and sha == VALKEY_FORK)
    return history


def _code(path: str, repo: str) -> bool:
    """Whether a changed path is code: not docs (``*.md``, ``LICENSE``, REUSE's ``LICENSES/`` and ``REUSE.toml``,
    ``docs/``), CI (``.github/``) or tests (``tests/``, but Valkey's tests/modules, and ``integration/``)."""
    if (path.endswith(".md") or path in ("LICENSE", "REUSE.toml")
            or path.startswith(("docs/", "LICENSES/", ".github/", "integration/"))):
        return False
    return not path.startswith("tests/") or (repo == VALKEY_REPO and path.startswith("tests/modules/"))


def no_code_change(paths: list[str], repo: str) -> bool:
    """Whether a merge changes only docs, CI or tests."""
    return not any(_code(path, repo) for path in paths)


def _has_file(repo_dir: Path, sha: str, path: str) -> bool:
    return bool(_git(repo_dir, "ls-tree", "--name-only", sha, "--", path))


def model_jobs(repo_dir: Path, merge: dict[str, Any], scopes: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """One model job per bundle whose scope ``merge`` touches, with what of the scope it touches."""
    diff = _git(repo_dir, "diff", "-U0", merge["parent"], merge["sha"], "--", "*.c", "*.h")

    def head_file(path: str) -> str | None:
        shown = subprocess.run(["git", "-C", str(repo_dir), "show", f"{merge['sha']}:{path}"],
                               capture_output=True, text=True)
        return shown.stdout if shown.returncode == 0 else None

    return [{**{key: merge.get(key) for key in MERGE_KEYS}, "protocol": protocol, "touched": touched}
            for protocol, touched in route(diff, head_file, scopes).items()]


def plan(repo_dir: Path, repo: str, state: dict[str, Any], max_jobs: int, valkey_head: str, *,
         now: str, scopes: dict[str, list[dict[str, Any]]] | None = None) -> dict[str, Any]:
    """The run's merges, the merges done without a job, the repository's new pointer, and the heads the run
    builds: the repository's, and for a module the Valkey ``unstable`` commit ``valkey_head`` it loads into.
    A merge to retry is taken once its ``retry_after``, if it has one, is no later than ``now``.

    With the fuzzer's bundle ``scopes``, a new Valkey merge also gets a model job for each bundle it touches.
    Only a new one: the bundles model the code as it is now, which a backlog merge's change is long part of,
    and a retried merge got its model jobs in its first run.

    ``repo_dir`` is a full clone of ``repo`` with its default branch checked out. A repository the state does
    not know yet starts at its head: the forward head and the backlog cursor both name the newest merge, so the
    walk begins with it.
    """
    history = first_parent(repo_dir, repo)
    index = {merge["sha"]: i for i, merge in enumerate(history)}
    pointer = dict(state["pointer"] or {"head": history[0]["sha"], "cursor": history[0]["sha"],
                                        "end": VALKEY_BASE if repo == VALKEY_REPO else history[-1]["sha"]})
    for key in ("head", "cursor", "end"):
        if pointer[key] not in index:
            raise ValueError(f"the walk's {key} of {repo}, {pointer[key]}, is not on its first-parent history")
    new = [(i, "new") for i in reversed(range(index[pointer["head"]]))]
    retries = [(entry, "retry") for entry in state["failed"].values() if entry.get("retry_after", "") <= now]
    backlog = [(i, "backlog") for i in range(index[pointer["cursor"]], index[pointer["end"]])]
    jobs: list[dict[str, Any]] = []
    skipped: list[dict[str, Any]] = []
    models: list[dict[str, Any]] = []
    buildable = MODULES[_name(repo)].buildable if module_repository(repo) else ""

    def predates_recipe(merge: dict[str, Any]) -> bool:
        # The merge or its parent predates the recipe's reach (valkey-search before #33 builds only with
        # Bazel): its build can never succeed, so it is done without a job instead of retried forever.
        return bool(buildable) and not (_has_file(repo_dir, merge["sha"], buildable)
                                        and _has_file(repo_dir, merge["parent"], buildable))

    def stub_parent(merge: dict[str, Any]) -> bool:
        # The module's first code drop: its parent, a README-only stub, has nothing to build or compare with.
        return module_repository(repo) and no_code_change(
            _git(repo_dir, "ls-tree", "-r", "--name-only", merge["parent"]).split(), repo)

    module_file = MODULES[_name(repo)].file if module_repository(repo) else ""

    def given_up_before_its_fix(entry: dict[str, Any]) -> bool:
        # Given up on an error the walk has since learnt to survive: a run that could not start and an API
        # 5xx (valkey-search #1787: Bedrock's 503) now count a miss, not an attempt, and the recipe now builds
        # the module file it once left missing (the libsearch rename). One more walk each: a merge given up
        # since carries ``gave_up``, so none is re-queued twice.
        reason = str(entry.get("reason") or "")
        if API_5XX_RE.search(reason):
            # A 5xx give-up can carry ``gave_up`` already (#1787 postdates that marking, not this rule): one
            # given up before the rule is still re-queued once, by its date; one after fails again honestly.
            return "gave_up" not in entry or str(entry.get("at") or "") < API_5XX_IS_A_MISS_SINCE
        if GH_403_RE.search(reason):
            # GitHub's 403 ran out MAX_MISSES in one night before the refusal waited REFUSAL_WAIT between
            # tries (valkey #5839, #5976, #6031, #6034): one given up before the wait gets one more walk,
            # by its date; one given up since waited between misses and stays done.
            return "gave_up" not in entry or str(entry.get("at") or "") < GH_403_WAITS_SINCE
        if NO_RESULT in reason:
            # Jobs that vanished ran out of MAX_MISSES before the proposal prompt capped payload sizes
            # (valkey #5122: every proposal's >2 GB payload killed the runner). One given up before the cap
            # gets one more walk, by its date; one given up since fails again honestly and stays done.
            return str(entry.get("at") or "") < PAYLOAD_CAP_SINCE
        if "timeout after" in reason:
            # Claude read the whole window and the time-up answer timed out too, on every attempt (valkey
            # #3362, valkey-search #68): nothing of the merge was judged. One more walk on the model every
            # agent has since moved to, by the upgrade's date; one given up since fails again honestly and
            # stays done.
            return str(entry.get("at") or "") < MODEL_UPGRADE_SINCE
        if OVERFLOW in reason:
            # Claude's answer ran past the output token maximum the same way on every try (valkey #2146,
            # $52 in all), so the merge was done with its error at once and nothing of it was judged. The
            # capped prompt's one more walk overflowed the same way, so an overflown answer is now asked
            # again, smaller, in the same session: one more walk each, by the recovery's date; one whose
            # smaller answer overflows too is done at once with a later ``at`` and stays done.
            return str(entry.get("at") or "") < OVERFLOW_RECOVERS_SINCE
        explained = UNSTARTED in reason or bool(module_file and f"left no {module_file}" in reason)
        return explained and "gave_up" not in entry

    def declined_on_the_validator_bug(entry: dict[str, Any]) -> bool:
        # Declined because the validator refused every proposal on a bug since fixed (valkey-search #1766:
        # expect.not_equals takes a list now, and #1778: expect.contains too; #1062 and #941: a loadmodule
        # reference in the deployment serialized into the planned instances as its reserved marker; #1029:
        # the benchmark workload's command takes a number now, as a tool run's args do): nothing of the merge
        # was tested. One more walk each: a fixed validator leaves the reason out of any later decline, so
        # none is re-queued twice.
        reason = str(entry.get("reason") or "")
        return (entry.get("outcome") == "declined"
                and ("expect.not_equals must be a string" in reason
                     or "expect.contains must be a string" in reason
                     or "reserved '$valkey_fuzzer_ref' serialization marker" in reason
                     or ("'valkey.workload.benchmark' rejected" in reason
                         and "must be a string, got" in reason)))

    def declined_before_the_prompt_rule(entry: dict[str, Any]) -> bool:
        # Declined because every proposal broke a rule the prompt has since learnt to state (valkey #5360: a
        # cluster deployment on an experiment whose modes lack it; #5690: a sleep step in a sequence): nothing
        # of the merge was tested. One more walk each, by the rules' date: one declined again carries a later
        # ``at``, so none is re-queued twice.
        return (entry.get("outcome") == "declined"
                and any(error in str(entry.get("reason") or "") for error in PROMPT_RULE_ERRORS)
                and str(entry.get("at") or "") < PROMPT_RULES_SINCE)

    def declined_bare_before_the_detail(entry: dict[str, Any]) -> bool:
        # Declined as "no proposed test validated" alone, before the decline named the first validation error
        # or the no-proposal case: the rules above cannot tell whether a since-fixed bug refused every
        # proposal, so the merge sits untested forever. One more walk each, by the later detail's date: a
        # later decline carries the error, Claude's reason, or the no-proposal note, so none is re-queued
        # twice.
        return (entry.get("outcome") == "declined" and str(entry.get("reason") or "") == BARE_DECLINE
                and str(entry.get("at") or "") < NO_PROPOSAL_DETAIL_SINCE)

    def unmeasured_before_coverage_was_fixed(entry: dict[str, Any]) -> bool:
        # Tested, but the coverage measurement failed on a bug since fixed (valkey #4526 and #5183: deps/lua
        # linked uninstrumented; #2309: a file without functions; #740: a file another compiles): its changed
        # lines sit unmeasured in the state forever. One more walk each, by the last fix's date: one that
        # fails again carries a later ``at``, so none is re-queued twice.
        return (entry.get("outcome") == "tested" and entry.get("coverage") is None
                and bool(entry.get("coverage_reason")) and str(entry.get("at") or "") < COVERAGE_MEASURES_SINCE)

    def tested_before_coverage_was_recorded(entry: dict[str, Any]) -> bool:
        # Tested before the walk recorded coverage at all (no ``coverage`` key, valkey #5122 and #5170, the
        # first day's): their changed lines sit unmeasured in the state forever, and the reason rule above
        # cannot see them. One more walk each, Valkey's only (a module's coverage is not measured yet), by
        # the recording's date: a later walk always writes the key, so none is re-queued twice.
        return (repo == VALKEY_REPO and entry.get("outcome") == "tested" and "coverage" not in entry
                and str(entry.get("at") or "") < COVERAGE_RECORDED_SINCE)

    def unmeasured_silently_before_the_null_said_why(sha: str, entry: dict[str, Any]) -> bool:
        # Tested with ``coverage: null`` and no reason at all, before every failed measurement said why:
        # recorded exactly like a merge with nothing to measure, so no reason rule sees it and its changed
        # lines sit unmeasured in the state forever (46 Valkey merges before the failure said why, among them
        # #5118 and redis/redis #12892; the src/lua sub-directory notes read as no code, valkey #2229; then
        # 46 more on gcov's no-code verdict kept as no reason at all, among them #4099 and #1723, re-walked
        # on 2026-12-13 only to come back silent again). Only a merge whose diff adds lines to a C file under
        # src/ had something to measure: one more walk each, by the last fix's date. A later walk measures it
        # or keeps the reason, and one with nothing to measure carries a later ``at``, so none is re-queued
        # twice.
        if not (repo == VALKEY_REPO and entry.get("outcome") == "tested" and "coverage" in entry
                and entry.get("coverage") is None and not entry.get("coverage_reason")
                and str(entry.get("at") or "") < NO_CODE_KEPT_SINCE):
            return False
        merge = history[index[sha]]
        rows = (line.split("\t") for line in
                _git(repo_dir, "diff", "--numstat", merge["parent"], merge["sha"]).splitlines())
        return any(added not in ("0", "-") and path.startswith("src/") and path.endswith(".c")
                   and not path.startswith("src/unit/") for added, _, path in rows)

    def unmeasured_on_a_cut_diff(entry: dict[str, Any]) -> bool:
        # Tested, but the API's diff was cut short before its first changed C file under src/ (valkey #2032),
        # so nothing was measured: the walk now re-diffs the merge's fetched tree instead. One more walk each,
        # by the fix's date: a later walk measures it or keeps another reason, so none is re-queued twice.
        return (entry.get("outcome") == "tested" and entry.get("coverage") is None
                and entry.get("coverage_reason") == CUT_DIFF_REASON
                and str(entry.get("at") or "") < WHOLE_DIFF_SINCE)

    def skipped_whole_before_the_config_gate(entry: dict[str, Any]) -> bool:
        # "Tested", but every test died at startup on a config the builds predate (valkey #2852, #2753: each
        # recorded hunted 0 with only SKIP_UNSUPPORTED runs), so nothing of the merge ran. Proposals set only
        # configs the checkout's src/config.c has since the gate: one more walk each, by its date; one skipped
        # whole again carries a later ``at``, so none is re-queued twice.
        return (entry.get("outcome") == "tested" and not entry.get("hunted")
                and bool(entry.get("skipped")) and str(entry.get("at") or "") < CONFIG_GATE_SINCE)

    def dropped_whole_before_the_drop_fixes(entry: dict[str, Any]) -> bool:
        # "Tested", but every test was dropped (hunted 0 with no SKIP_UNSUPPORTED run, which the config gate's
        # rule covers): nothing of the merge ran, and the state reads done. Most hit the tool lookup the fuzzer
        # has since fixed (redis/redis #12958, #12986: a redis-era build ships redis-cli, and every tool run
        # errored with "has no valkey-cli"), then the compat check's changed_write, which raised an IndexError
        # on a marked read, raw, or restart step. One more walk each, by the latest fix's date; one dropped
        # whole again carries a later ``at``, so none is re-queued twice.
        return (entry.get("outcome") == "tested" and entry.get("hunted") == 0
                and not entry.get("skipped") and str(entry.get("at") or "") < DROPPED_WHOLE_SINCE)

    # A merge given up with an error before a skip rule learnt its cause (valkey-search's pre-CMake window ran
    # out of attempts before ``buildable`` landed) stays an error in the state, behind the cursor, forever: it
    # is re-done without a job here, so "Given up" keeps only the failures no rule explains. One whose error a
    # later fix addressed instead gets one more walk, after the run's own merges.
    redo: list[dict[str, Any]] = []
    for sha, entry in state["done"].items():
        if sha not in index:
            continue
        if entry.get("outcome") != "error":
            if ((declined_on_the_validator_bug(entry) or declined_before_the_prompt_rule(entry)
                    or declined_bare_before_the_detail(entry)
                    or unmeasured_before_coverage_was_fixed(entry) or tested_before_coverage_was_recorded(entry)
                    or unmeasured_silently_before_the_null_said_why(sha, entry)
                    or unmeasured_on_a_cut_diff(entry)
                    or skipped_whole_before_the_config_gate(entry)
                    or dropped_whole_before_the_drop_fixes(entry))
                    and sha not in state["failed"]):
                redo.append(history[index[sha]])
            continue
        merge = history[index[sha]]
        if stub_parent(merge):
            skipped.append({**merge, "skip_outcome": "no-parent-code"})
        elif predates_recipe(merge):
            skipped.append({**merge, "skip_outcome": "predates-build-recipe"})
        elif given_up_before_its_fix(entry) and sha not in state["failed"]:
            redo.append(merge)

    for item, kind in [*new, *retries, *backlog, *((merge, "redo") for merge in redo)]:
        if len(jobs) >= max_jobs:
            break
        if kind == "redo":
            jobs.append({key: item.get(key) for key in MERGE_KEYS})
            continue
        if kind == "retry":
            merge = {key: item.get(key) for key in MERGE_KEYS}
            if merge["sha"] in index and no_code_change(
                    _git(repo_dir, "diff", "--name-only", merge["parent"], merge["sha"]).split(), repo):
                # A merge that failed on a transient error yet changes no code (valkey-json 17eb897f: docs
                # licensing, refused by GitHub's 403 before _code knew REUSE files): done, not retried forever.
                skipped.append(merge)
            elif predates_recipe(merge):
                skipped.append({**merge, "skip_outcome": "predates-build-recipe"})
            else:
                jobs.append(merge)
            continue
        merge = history[item]
        if kind == "new":
            pointer["head"] = merge["sha"]
        else:
            pointer["cursor"] = history[item + 1]["sha"]
        if merge["sha"] in state["done"] or merge["sha"] in state["failed"]:
            continue
        if no_code_change(_git(repo_dir, "diff", "--name-only", merge["parent"], merge["sha"]).split(), repo):
            skipped.append(merge)
        elif stub_parent(merge):
            skipped.append({**merge, "skip_outcome": "no-parent-code"})
        elif predates_recipe(merge):
            skipped.append({**merge, "skip_outcome": "predates-build-recipe"})
        else:
            jobs.append(merge)
            if kind == "new" and repo == VALKEY_REPO and scopes:
                models += model_jobs(repo_dir, merge, scopes)
    # A model job that failed in the harness before Claude ran (the preflight skip-gate bug, since fixed)
    # judged nothing, and a model job is planned only when its merge is new: its bundle would silently miss
    # the merge's update forever. One more ask each: an error update() records since carries ``gave_up``,
    # so none is re-asked twice. A job that timed out before it learnt to answer in the same session
    # (valkey #5811's persistence update) judged nothing either: one more ask each, by its record's date.
    def lost_to_a_harness_fault(sha: str, entry: dict[str, Any]) -> bool:
        reason = str(entry.get("reason") or "")
        if PREFLIGHT_FAILED in reason:
            return "gave_up" not in entry
        if "timeout after" in reason and str(entry.get("at") or "") < MODEL_TIME_UP_SINCE:
            return True
        if MODEL_TIME_UP_CUT in reason:
            # The time-up answer ran under the proposal's 600s, time to answer one JSON object, not blocks
            # (valkey #5811 once more: the resume timed out too and the bundle missed the update). One more
            # ask each, by the reason itself: the re-ask's clock is MODEL_TIME_UP_TIMEOUT_S, so a job that
            # times out again never says 600s and stays done.
            return True
        # GitHub's 403 refused the walk's token before Claude ran (valkey #5976's persistence update): the
        # account's refusal judged nothing of the change. The record's reason, cut to 300 characters, loses
        # the 403's JSON tail, but the merge, refused the same way, keeps its full error: the job is asked
        # again beside the merge's own waited retries, so both run once the account complies, and the
        # merge's give-up or success ends the asking.
        refused = state["failed"].get(sha) or {}
        return (bool(GH_403_RE.search(str(refused.get("error") or "")))
                and refused.get("retry_after", "") <= now)

    if repo == VALKEY_REPO and scopes:
        planned_models = {(job["sha"], job["protocol"]) for job in models}
        for sha, bundles in (state.get("models") or {}).items():
            lost = {protocol for protocol, entry in bundles.items()
                    if entry.get("verdict") == "error" and lost_to_a_harness_fault(sha, entry)}
            if lost and sha in index:
                models += [job for job in model_jobs(repo_dir, history[index[sha]], scopes)
                           if job["protocol"] in lost and (job["sha"], job["protocol"]) not in planned_models]
    cursor = history[index[pointer["cursor"]]]
    pointer.update(remaining=index[pointer["end"]] - index[pointer["cursor"]], cursor_pr=cursor["pr"],
                   cursor_date=cursor["date"])
    # The workflow's names for the job's builds and cache.
    extra = {"name": _name(repo), "deps": MODULES[_name(repo)].deps if module_repository(repo) else ""}
    heads = {repo: history[0]["sha"]} if repo == VALKEY_REPO else {VALKEY_REPO: valkey_head, repo: history[0]["sha"]}
    return {"repo": repo, "merges": [{**job, **extra} for job in jobs], "skipped": skipped, "pointer": pointer,
            "heads": heads, "models": models}


def clone(repo: str, dest: Path) -> Path:
    """A clone of ``repo``'s default branch with its whole history, without the files' contents."""
    # Tried like _git's commands: the clone and ls-remote below open every plan, so one network blip here
    # still ended the whole run with a bare CalledProcessError. A clone that failed partway leaves its
    # destination behind, which the next try would refuse: reset clears it.
    def reset() -> None:
        if dest.exists():
            shutil.rmtree(dest)

    _git_tried(["git", "clone", "-q", "--filter=blob:none", "--single-branch", "--branch", _branch(repo),
                f"https://github.com/{repo}.git", str(dest)], f"clone of {repo}", reset=reset)
    return dest


def remote_head(repo: str) -> str:
    """The commit ``repo``'s default branch points at."""
    out = _git_tried(["git", "ls-remote", "--exit-code", f"https://github.com/{repo}.git",
                      f"refs/heads/{_branch(repo)}"], f"ls-remote of {repo}")
    return out.split()[0]


# --- Builds --------------------------------------------------------------------


def _sh(command: str, cwd: Path, log: Path, env: dict[str, str] | None = None) -> None:
    """Run bash ``command`` in ``cwd``, its output in ``log``; on failure, raise with the output's tail."""
    log.parent.mkdir(parents=True, exist_ok=True)
    with log.open("w") as out:
        # The repositories' own build scripts run without the job's tokens and credentials.
        done = subprocess.run(["bash", "-euo", "pipefail", "-c", command], cwd=cwd, stdout=out,
                              stderr=subprocess.STDOUT,
                              env={**filter_env((*PROCESS_BASICS, "CARGO_HOME", "RUSTUP_HOME")), **(env or {})})
    if done.returncode != 0:
        tail = "\n".join(log.read_text(errors="replace").splitlines()[-30:])
        raise RuntimeError(f"`{command.splitlines()[0]}` failed in {cwd.name} (exit {done.returncode}):\n{tail}")


def fetch(repo: str, sha: str, dest: Path) -> Path:
    """``repo`` at commit ``sha`` in ``dest``, without history."""
    dest.mkdir(parents=True, exist_ok=True)
    for args in (["init", "-q"], ["fetch", "-q", "--depth", "1", f"https://github.com/{repo}.git", sha],
                 ["checkout", "-q", "FETCH_HEAD"]):
        _git(dest, *args)
    if _git(dest, "rev-parse", "HEAD").strip() != sha:
        raise RuntimeError(f"{repo} at {sha} checked out another commit")
    return dest


def build_valkey(src: Path, *, asan: bool = False, coverage: bool = False) -> Path:
    """Build Valkey in ``src`` as the fuzzer's PR batch does, with ASan, or for gcov (Valkey's ``make gcov``, at -O0
    so each line keeps its code); the server it built."""
    nproc = os.cpu_count() or 2
    flags = " CC=clang OPT=-O3 SANITIZER=address" if asan else " gcov OPTIMIZATION=-O0" if coverage else ""
    # `make gcov` carries its flags in SERVER_CFLAGS, which the src/modules/lua sub-make does not read, so the
    # Lua engine compiled without .gcno and its merges' changed lines went unmeasured (valkey #5117): the
    # environment carries the flags there too, and the Makefiles' own CFLAGS assignments still win elsewhere.
    # LDFLAGS as well: deps/lua links its own binary from the instrumented objects, and without the flags the
    # link fails on __gcov_init (the walk's #4526 and #5183: `make gcov` failed in coverage, exit 2).
    gcov_flags = "-fprofile-arcs -ftest-coverage"
    env = {"CFLAGS": gcov_flags, "LDFLAGS": gcov_flags} if coverage else None
    _sh(f"make -j{nproc} BUILD_ZSTD=yes{flags}", src, src.parent / f"{src.name}-build.log", env)
    return built_server(src)


def built_server(src: Path) -> Path:
    """The server a build of Valkey in ``src`` made, by whichever name its commit used: redis-server before the
    fork's first commit (38632278f), placeholderkv-server until #62 (57789d4d0) named it valkey-server."""
    for name in ("valkey-server", "placeholderkv-server"):
        if (src / "src" / name).exists():
            return src / "src" / name
    return src / "src" / "redis-server"


def build_test_modules(src: Path) -> None:
    _sh(f"make -C tests/modules -j{os.cpu_count() or 2}", src, src.parent / f"{src.name}-modules.log")


def setup_module(name: str, work: Path) -> None:
    """What the module's builds need on the runner, once per job."""
    module = MODULES[name]
    if module.setup:
        _sh(module.setup, work, work / f"{name}-setup.log",
            {"DEPS_DIR": os.environ.get("DEPS_DIR", str(work / "deps")), "DEPS_VERSION": module.deps})


def build_module(name: str, src: Path, valkey_src: Path) -> Path:
    """Build the module checked out in ``src`` against the Valkey checkout ``valkey_src``; the module it built."""
    module = MODULES[name]
    _sh(module.build, src, src.parent / f"{src.name}-build.log", {"VALKEY_SRC": str(valkey_src.resolve())})
    built = src / module.file
    if not built.is_file():
        raise RuntimeError(f"building {name} left no {module.file}")
    return built


def build_head(repo: str, sha: str, valkey_sha: str, work: Path, out: Path) -> None:
    """Build ``repo``'s head for a whole run, into the tarball ``out``: unstable with ASan, its tools, module
    header and tests/modules; or a module's default branch, against unstable."""
    with tarfile.open(out, "w:gz") as tar:
        if repo == VALKEY_REPO:
            src = fetch(repo, sha, work / "valkey")
            build_valkey(src, asan=True)
            build_test_modules(src)
            paths = [src / "src" / tool for tool in VALKEY_TOOLS] + [src / "src" / "valkeymodule.h"]
            paths += sorted((src / "tests" / "modules").glob("*.so"))
            for path in paths:
                if path.exists() or path.is_symlink():
                    tar.add(path, arcname=str(path.relative_to(src)))
        else:
            if not valkey_sha:
                raise ValueError(f"building {repo} needs the Valkey commit it builds against")
            name = _name(repo)
            setup_module(name, work)
            built = build_module(name, fetch(repo, sha, work / name), fetch(VALKEY_REPO, valkey_sha, work / "valkey"))
            tar.add(built, arcname=MODULES[name].file)


# --- Coverage ------------------------------------------------------------------


def diff_lines(diff: str) -> tuple[dict[str, list[int]], dict[str, int]]:
    """Each file a diff changes: the numbers of its added lines in the new file, and how many lines it removes."""
    added: dict[str, list[int]] = {}
    removed: dict[str, int] = {}
    path, line, hunk = "", 0, False
    for text in diff.splitlines():
        if text.startswith("diff --git "):
            path, hunk = text.rsplit(" b/", 1)[-1], False
            added[path], removed[path] = [], 0
        elif text.startswith("@@") and path:
            match = _HUNK_RE.match(text)
            line, hunk = (int(match.group(1)), True) if match else (0, False)
        elif not hunk:
            continue
        elif text.startswith("+"):
            added[path].append(line)
            line += 1
        elif text.startswith("-"):
            removed[path] += 1
        elif not text.startswith("\\"):
            line += 1
    return added, removed


def budget(diff: str, repo: str) -> int:
    """How many tests a merge is asked for, from its diff's files of code (see MIN_TESTS)."""
    added, removed = diff_lines(diff)
    code = [path for path in added if _code(path, repo)]
    lines = sum(len(added[path]) + removed[path] for path in code)
    return min(MAX_TESTS, MIN_TESTS + lines // 50 + max(len(code) - 1, 0))


def coverage_lines(diff: str) -> dict[str, list[int]]:
    """The changed lines coverage measures: the added lines of Valkey's C files under src/, but its unit tests'."""
    added, _ = diff_lines(diff)
    return {path: lines for path, lines in added.items()
            if lines and path.startswith("src/") and path.endswith(".c") and not path.startswith("src/unit/")}


def whole_diff(repo: str, merge: dict[str, Any], tree: Path) -> str:
    """The merge's whole diff, from its fetched tree: the parent fetched beside HEAD, so a diff the API cut
    short at _MAX_DIFF_BYTES still names every changed C file under src/ (valkey #2032: 1.8 MB, the vendored
    deps/ churn ahead of src/)."""
    _git(tree, "fetch", "-q", "--depth", "1", f"https://github.com/{repo}.git", merge["parent"])
    return _git(tree, "diff", "FETCH_HEAD", "HEAD")


def gcov_counts(text: str) -> dict[int, int]:
    """How often each executable line ran, from a ``.gcov`` file: ``-`` is a line of no code, ``#####`` and
    ``=====`` never ran, ``N`` (or ``N*``, some of its blocks never ran) ran N times."""
    counts = {}
    for row in text.splitlines():
        parts = row.split(":", 2)
        if len(parts) < 3 or not parts[1].strip().isdigit() or parts[1].strip() == "0":
            continue
        count, number = parts[0].strip().rstrip("*"), int(parts[1])
        if count in ("#####", "====="):
            counts[number] = 0
        elif count.isdigit():
            counts[number] = int(count)
    return counts


def _recorded_source(report: Path) -> str:
    """The source path a ``.gcov`` report's preamble records: what the compiler was given, relative to where
    it ran, so a sub-directory's file compiled from its parent reads as ``lua/script_lua.c``."""
    for row in report.read_text(errors="replace").splitlines():
        parts = row.split(":", 2)
        if len(parts) == 3 and parts[2].startswith("Source:"):
            return parts[2][len("Source:"):]
    return ""


def gcov(tree: Path, path: str) -> dict[int, int] | None:
    """How often each executable line of ``path`` ran on the coverage build in ``tree``, from every run so far;
    None when the directory compiled without instrumentation (objects but no notes)."""
    source = tree / path
    report = source.parent / f"{source.name}.gcov"
    if source.with_suffix(".gcno").is_file():
        subprocess.run(["gcov", "-o", ".", source.name], cwd=source.parent, check=True, capture_output=True,
                       text=True, timeout=300)
        # A file of data alone (cli_commands.c is tables from commands.def) has no functions: gcov writes no report.
        if not report.is_file():
            return {}
        counts = gcov_counts(report.read_text(errors="replace"))
        recorded = _recorded_source(report)
        if not counts and recorded != source.name and str(source).endswith(f"/{recorded}"):
            # The notes name the source as the compiler saw it (src/lua compiles from src/ as lua/script_lua.c,
            # valkey #2229): from the file's own directory gcov cannot open it and writes a preamble-only
            # report, read as "no executable lines". Run gcov where the recorded path resolves.
            compile_dir = Path(str(source)[:-len(recorded) - 1])
            subprocess.run(["gcov", "-o", str(source.parent.relative_to(compile_dir)), recorded],
                           cwd=compile_dir, check=True, capture_output=True, text=True, timeout=300)
            moved = compile_dir / f"{source.name}.gcov"
            counts = gcov_counts(moved.read_text(errors="replace")) if moved.is_file() else {}
        return counts
    # No notes of its own: a file another compiles (ae.c #includes ae_epoll.c, the walk's #740), one the platform
    # leaves out (ae_select.c under epoll), or one the build never compiles (the src/modules examples). gcov over
    # the directory's notes writes the included files' reports too; a file still without one is compiled nowhere,
    # so it has no executable lines.
    noted = sorted(p.name for p in source.parent.glob("*.gcno"))
    if noted:
        subprocess.run(["gcov", "-o", ".", *noted], cwd=source.parent, check=True, capture_output=True, text=True,
                       timeout=300)
        return gcov_counts(report.read_text(errors="replace")) if report.is_file() else {}
    # A directory of objects without notes compiled uninstrumented (modules/lua before the CFLAGS fix, #5117):
    # a measurement that failed, kept visible; one with neither is not part of the build.
    return None if any(source.parent.glob("*.o")) else {}


def coverage(changed: dict[str, list[int]], counts: dict[str, dict[int, int] | None]) -> dict[str, Any]:
    """The changed lines gcov counts as code, how many of them ran, the percent (rounded down), the first
    UNCOVERED_KEPT that never ran, as ``file:line``, and the changed files the build left no gcov notes of
    (their lines went unmeasured, not measured as non-code: the lua engine compiled without them, #5117)."""
    executable = [(path, line, (counts.get(path) or {})[line]) for path, lines in changed.items()
                  for line in lines if line in (counts.get(path) or {})]
    uncovered = [f"{path}:{line}" for path, line, ran in executable if not ran]
    executed = len(executable) - len(uncovered)
    return {"lines": len(executable), "executed": executed,
            "percent": 100 * executed // len(executable) if executable else None, "uncovered": uncovered[:UNCOVERED_KEPT],
            "unnoted": sorted(path for path in changed if counts.get(path) is None)}


def uncovered_section(found: dict[str, Any], tree: Path, experiment_ids: list[str]) -> str:
    """The prompt's section for one more round: the changed lines no test ran, each with code around it."""
    shown: dict[str, set[int]] = {}
    for item in found["uncovered"]:
        path, line = item.rsplit(":", 1)
        shown.setdefault(path, set()).update(range(int(line) - CONTEXT_LINES, int(line) + CONTEXT_LINES + 1))
    blocks = []
    for path, numbers in shown.items():
        source = (tree / path).read_text(errors="replace").splitlines()
        rows: list[str] = []
        for number in sorted(n for n in numbers if 1 <= n <= len(source)):
            if rows and number - 1 not in numbers:
                rows.append("...")
            mark = ">" if f"{path}:{number}" in found["uncovered"] else " "
            rows.append(f"{mark} {number:5} | {source[number - 1]}")
        blocks.append(f"{path}:\n```c\n" + "\n".join(rows) + "\n```")
    ids = f" Experiment ids already used: {', '.join(experiment_ids)}; give new experiments other ids." \
        if experiment_ids else ""
    return ("## Changed lines no test reached\n"
            f"The tests proposed so far ran {found['executed']} of the change's {found['lines']} changed lines of code "
            f"({found['percent']}%); the lines marked > below never ran. Write new scenarios, unlike the earlier ones, "
            "that reach them: find in the code the commands, arguments, config or state that lead there." + ids
            + "\n\n" + "\n\n".join(blocks))


def marked_commands(experiment: str) -> list[tuple[str, int, Any]]:
    """The commands an experiment marks as the change's (``expect_difference``), as (component id, index, command):
    those that must reply otherwise on the parent."""
    try:
        doc = yaml.safe_load(experiment) or {}
    except yaml.YAMLError:
        return []
    marked = []
    for component in doc.get("components") or []:
        if not isinstance(component, dict) or component.get("use") != "valkey.action.commands":
            continue
        for index, item in enumerate((component.get("config") or {}).get("commands") or []):
            if isinstance(item, dict) and item.get("expect_difference"):
                marked.append((str(component.get("id")), index, item.get("command", item.get("raw"))))
    return marked


def _shown(value: Any) -> str:
    text = value if isinstance(value, str) else json.dumps(value, sort_keys=True, default=str)
    return text if len(text) <= REPLY_CHARS else text[:REPLY_CHARS] + "..."


def unreached_section(tests: list[dict[str, Any]], experiment_ids: list[str]) -> str:
    """The prompt's section for a fix merge whose tests never showed the change: each test, how its run ended, and
    what its marked commands replied on the merge and on the parent (``tests``: {"scenario", "experiment",
    "summary", "commands": [{"command", "merge", "parent"}]})."""

    blocks, kept = [], MARKED_KEPT
    for test in tests:
        rows = [f"### {test['scenario']} (experiment {test['experiment']})", f"Its run on the merge: {test['summary']}"]
        if not test["commands"]:
            rows.append("It marks no command with `expect_difference`, so nothing in it can show the change.")
        for command in test["commands"][:kept]:
            rows.append(f"- `{_shown(command['command'])}`: the merge replied `{_shown(command['merge'])}`, "
                        f"the parent `{_shown(command['parent'])}`")
        kept -= min(kept, len(test["commands"]))
        blocks.append("\n".join(rows))
    ids = f" Experiment ids already used: {', '.join(experiment_ids)}; give new experiments other ids." \
        if experiment_ids else ""
    return ("## The tests never showed the fix\n"
            "This merge fixes a bug, but no test so far made the parent behave otherwise than the merge: every "
            "command marked `expect_difference` replied alike on both builds, and the parent never crashed. Below "
            "is what each test's marked commands replied. Find in the diff what the parent got wrong and the "
            "commands, arguments, config, data or timing that make it show, then write new scenarios, unlike the "
            "earlier ones, whose marked commands reply otherwise on the parent." + ids + "\n\n" + "\n\n".join(blocks))


def cover(measure: Callable[[list[Any]], dict[str, Any]], more: Callable[[dict[str, Any]], list[Any]],
          tests: list[Any], started: float) -> dict[str, Any]:
    """The changed lines' coverage by ``tests``, and by the tests of more rounds while it is under COVERAGE_TARGET:
    at most COVERAGE_ROUNDS, each started within ROUNDS_WITHIN_S of ``started``, until one covers no new line.
    ``measure`` runs tests on the coverage build and returns the coverage of every test run on it so far; ``more``
    walks one more round and returns its tests."""
    found = {**measure(tests), "rounds": 0}
    while (found["lines"] and found["executed"] * 100 < COVERAGE_TARGET * found["lines"]
           and found["rounds"] < COVERAGE_ROUNDS and time.monotonic() - started < ROUNDS_WITHIN_S):
        tests = more(found)
        again = {**(measure(tests) if tests else found), "rounds": found["rounds"] + 1}
        if again["executed"] <= found["executed"]:
            return again
        found = again
    return found


# --- Running a test ------------------------------------------------------------


def with_checks(text: str, *, test_module: bool = False) -> str:
    """An experiment's YAML with CHECKS on every valkey.action.commands that compares two builds: of Valkey
    (``compare_with``), or of a module (``modules_parent``), which leaves out compat, a check of two Valkey
    builds. ``test_module`` (Valkey's test modules are loaded) leaves out the concurrency, replica and faults checks:
    the modules keep one client's state in globals, and N clients at once crash them by design; and their
    commands write without replicating as they please (test.call_argv_s calls CallArgv without REPLICATE).

    It edits the YAML's nodes, not the values they load as, so every scalar keeps its text: PyYAML reads ``no``
    as false, and a command's ``no`` would come back a boolean the fuzzer refuses."""

    def child(node: yaml.Node | None, key: str) -> yaml.Node | None:
        if isinstance(node, yaml.MappingNode):
            return next((v for k, v in node.value if isinstance(k, yaml.ScalarNode) and k.value == key), None)
        return None

    root = yaml.compose(text, Loader=yaml.SafeLoader)
    if root is None:
        # A comment-only or empty experiment holds no document node: serializing None is an EmitterError.
        return text
    components = child(root, "components")
    for component in components.value if isinstance(components, yaml.SequenceNode) else []:
        use, config = child(component, "use"), child(component, "config")
        if not (isinstance(use, yaml.ScalarNode) and use.value == "valkey.action.commands"):
            continue
        if not isinstance(config, yaml.MappingNode) or child(config, "checks") is not None:
            continue
        if child(config, "compare_with") is not None:
            checks = dict(CHECKS)
        elif child(config, "modules_parent") is not None:
            checks = {key: value for key, value in CHECKS.items() if key != "compat"}
        else:
            continue
        if test_module:
            checks.pop("concurrency")
            checks.pop("replica")
            # A test module's global state is for one server at a time, as replica and concurrency show.
            checks.pop("faults")
        key = yaml.ScalarNode("tag:yaml.org,2002:str", "checks")
        config.value.append((key, yaml.compose(yaml.safe_dump(checks), Loader=yaml.SafeLoader)))
    return yaml.serialize(root, Dumper=yaml.SafeDumper)


def log_cause(text: str) -> str | None:
    """What a crash or sanitizer report in a log names: the sanitizer's summary (with the first frame outside
    the allocator for a leak), the failed assertion, or the signal and the function it hit."""
    summary = _SANITIZER_RE.search(text)
    if summary:
        cause = summary.group(0)
        if "leaked" in cause:
            # The first frame of the project's own code: a library's (rapidjson's, the allocator's) is shared by
            # every leak through it, and the byte counts change with the data, not with the bug.
            frame = next((m.group(1) for m in _FRAME_RE.finditer(text) if not _LIBRARY_FRAME_RE.search(m.group(1))),
                         None)
            cause = re.sub(r"\d+ byte\(s\) leaked in \d+ allocation\(s\)\.", "leak", cause)
            cause += f" from {frame.split('(')[0]}" if frame else ""
        return cause
    assertion = _ASSERTION_RE.search(text)
    if assertion:
        return f"assertion failed: {assertion.group(1).strip()}"
    signal = _SIGNAL_RE.search(text)
    if signal:
        eip = _EIP_RE.search(text, signal.end())
        frame = eip.group(1) if eip else None
        if eip and frame and _ABORT_MACHINERY_RE.match(frame):
            # An abort's EIP is the machinery that delivered it, the same for every abort: the first frame
            # of the trace past it says where it came from.
            frame = next((f for f in _TRACE_FRAME_RE.findall(text[eip.end():])
                          if not _ABORT_MACHINERY_RE.match(f)), frame)
        return signal.group(0).split(",")[0] + (f" in {frame}" if frame else "")
    return None


def findings(report: dict[str, Any], run_dir: Path) -> dict[str, dict[str, Any]]:
    """The candidate's crashes, sanitizer reports and check failures in one run, by signature.

    A crash the components name (``diagnostics.crashes``) is its cause; otherwise the candidate's logs are
    scanned, never the compared build's (``parent.*``).
    """
    found: dict[str, dict[str, Any]] = {}

    def add(rule: str, detail: str, lines: list[str], *key: str) -> None:
        fingerprint = compute_fingerprint(namespace=("fuzzer-walk", rule, *key), shapes=[detail])
        found.setdefault(fingerprint, {"rule": rule, "detail": detail[:300], "lines": lines[:20]})

    causes = []
    for result in report["outcome"]["component_results"]:
        if not isinstance(result, dict):
            continue
        diagnostics: dict[str, Any] = result["diagnostics"] if isinstance(result.get("diagnostics"), dict) else {}
        crashes = diagnostics.get("crashes")
        if isinstance(crashes, dict):
            causes += [str(cause) for side, cause in crashes.items() if side != "parent"]
        reason = diagnostics.get("reason")
        if result.get("status") in ("FAIL", "ERROR") and reason in CHECK_REASONS:
            summary = " ".join(str(result.get("summary") or "").split())
            lines = [summary]
            if reason == "protocol-error":
                # The reply's raw bytes, and what else the diagnostics say of it, for the issue.
                lines.append(json.dumps({k: v for k, v in diagnostics.items() if k != "reason"}, default=str))
            add("check", f"{reason}: {summary}", lines, str(reason))
    for cause in causes:
        add("crash", f"crash: {cause}", [cause])
    if causes:
        return found
    for path in sorted(run_dir.rglob("*.log")):
        if path.name.startswith("parent.") or path.name == "console.log":
            continue
        text = _WATCHDOG_SECTION_RE.sub("", strip_ansi(path.read_text(errors="replace")))
        text = _WATCHDOG_REMNANT_RE.sub("", text)
        for title, pattern in _CRASH_PATTERNS:
            match = re.search(pattern, text, re.IGNORECASE)
            if match:
                start = text.rfind("\n", 0, match.start()) + 1
                lines = text[start:].splitlines()
                add("crash", f"{title}: {log_cause(text) or lines[0].strip()}", lines)
                break
    return found


def reached_commands(report: dict[str, Any]) -> set[tuple[str, int]]:
    """The commands (or tool runs) that reached the change in one run, as (component id, index): the
    ``reached`` lists of its sequence and tool runs evidence."""
    reached = set()
    for result in report["outcome"]["component_results"]:
        if not isinstance(result, dict):
            continue
        for evidence in result.get("evidence") or []:
            if isinstance(evidence, dict) and evidence.get("evidence_id") in (SEQUENCE_EVIDENCE, TOOL_RUNS_EVIDENCE):
                value = evidence.get("value")
                indexes = value.get("reached") if isinstance(value, dict) else None
                reached |= {(str(result.get("component_id")), int(index)) for index in indexes or []}
    return reached


def violating_commands(report: dict[str, Any]) -> set[tuple[str, int]]:
    """The commands (or tool runs) whose reply on the build under test violates their expect in one run, as
    (component id, index): the ``violating`` lists of its sequence and tool runs evidence."""
    violating = set()
    for result in report["outcome"]["component_results"]:
        if not isinstance(result, dict):
            continue
        for evidence in result.get("evidence") or []:
            if isinstance(evidence, dict) and evidence.get("evidence_id") in (SEQUENCE_EVIDENCE, TOOL_RUNS_EVIDENCE):
                value = evidence.get("value")
                indexes = value.get("violating") if isinstance(value, dict) else None
                violating |= {(str(result.get("component_id")), int(index)) for index in indexes or []}
    return violating


def sequence_replies(report: dict[str, Any]) -> dict[tuple[str, int], dict[str, Any]]:
    """The build under test's reply to each command of the run's sequences, by (component id, index), without
    the index."""
    replies = {}
    for result in report["outcome"]["component_results"]:
        if not isinstance(result, dict):
            continue
        for evidence in result.get("evidence") or []:
            if isinstance(evidence, dict) and evidence.get("evidence_id") == SEQUENCE_EVIDENCE:
                value = evidence.get("value")
                records = ((value.get("candidate") or {}).get("replies") or []) if isinstance(value, dict) else []
                for record in records:
                    replies[(str(result.get("component_id")), int(record["index"]))] = {
                        key: item for key, item in record.items() if key != "index"}
    return replies


# What LeakSanitizer does not report in the servers a run starts.
LSAN_SUPPRESSIONS = Path(__file__).with_name("lsan.supp")


def ensure_porcupine(fuzzer_dir: Path, work: Path) -> None:
    """Put the porcupine checker on PATH, built from the fuzzer checkout, so the history oracle a proposed
    experiment extends (valkey.history) errors no run; without go, the oracle keeps saying what is missing."""
    if shutil.which("porcupine") or not (fuzzer_dir / "porcupine").is_dir() or not shutil.which("go"):
        return
    # Absolute: go runs in the porcupine directory (-C) and refuses a relative GOPATH.
    work = work.resolve()
    bin_dir = work / "bin"
    try:
        _sh(f"go -C {shlex.quote(str((fuzzer_dir / 'porcupine').resolve()))} build -o "
            f"{shlex.quote(str(bin_dir / 'porcupine'))}", fuzzer_dir, work / "porcupine-build.log",
            {"GOPATH": str(work / "go"), "GOCACHE": str(work / "go" / "cache")})
    except RuntimeError as exc:
        # The oracle still names what is missing; a run without the history check beats no run.
        logger.warning("Building porcupine failed: %s", exc)
        return
    os.environ["PATH"] = f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"


def fuzz(fuzzer_bin: str, doc: dict[str, Any], seed: int, *, candidate: dict[str, Any], compare: dict[str, Any],
         core: bool, experiment_dir: Path, run_dir: Path) -> dict[str, Any]:
    """Run one test with ``candidate`` as the build under test and ``compare`` as what it compares with: each a
    ``{"server", "module"}``. The run's status, how it met the change, and its findings."""
    artifacts = {}
    if core:
        artifacts["parent"] = {"use": "valkey.artifact.local-binary", "with": {"path": str(compare["server"])}}
    if candidate.get("module"):
        artifacts["module"] = {"use": "valkey.artifact.local-module", "with": {"path": str(candidate["module"])}}
        artifacts["module_parent"] = {"use": "valkey.artifact.local-module", "with": {"path": str(compare["module"])}}
    run_dir.mkdir(parents=True, exist_ok=True)
    scenario = run_dir / "scenario.yaml"
    # The deployment's data and logs in the run's folder, where findings() reads the logs.
    deployment = {**doc["deployment"], "base_data_dir": str(run_dir / "artifacts" / "data")}
    scenario.write_text(yaml.safe_dump({**doc, "seed": seed, "deployment": deployment, "artifacts": artifacts},
                                       sort_keys=False))
    report_path = run_dir / "report.json"
    command = [fuzzer_bin, "run", str(scenario), "--valkey-binary", str(candidate["server"]), "--artifact-dir",
               str(run_dir / "artifacts"), "--timeout", str(RUN_TIMEOUT_S), "--output", str(report_path)]
    if any(experiment_dir.glob("*.yaml")):
        command += ["--experiment-dir", str(experiment_dir)]
    try:
        with (run_dir / "console.out").open("w") as out:
            subprocess.run(command, stdout=out, stderr=subprocess.STDOUT, timeout=RUN_TIMEOUT_S + 300,
                           env={**filter_env((*PROCESS_BASICS, "ASAN_OPTIONS")),
                                "LSAN_OPTIONS": f"suppressions={LSAN_SUPPRESSIONS}"})
    except subprocess.TimeoutExpired:
        return {"status": None, "error": "the run timed out", "found": {}}
    try:
        report = json.loads(report_path.read_text())
    except (OSError, ValueError) as exc:
        return {"status": None, "error": f"no run report: {exc}", "found": {}}
    problem = report_problem(report)
    if problem:
        return {"status": None, "error": problem, "found": {}}
    if report["status"] == "ERROR" and not report["outcome"]["component_results"]:
        summary = f"the run could not start: {report['summary']}"[:1000]
        if REJECTED_CONFIG in str(report["summary"]) or UNUSED_MODULE_CONFIG in str(report["summary"]):
            # The build refused the scenario's server config at startup (valkey #4005, #4076, #4425: a config
            # the build does not know in deployment.server_config; valkey-search #1778: a module config the
            # build's module does not register): the test is unsupported on that build, as a build probe would
            # have said, not a deployment failure to walk again.
            return {"status": "SKIP_UNSUPPORTED", "reason": None, "reached": False, "parent_exited": False,
                    "reached_commands": set(), "replies": {}, "found": {}, "summary": summary}
        # Nothing ran: the deployment or an artifact failed before the test, so the run says nothing of it.
        return {"status": None, "error": summary, "found": {}, "unstarted": True}
    outcome = _change_outcome(report)
    sequence = (outcome.sequence if outcome else None) or {}
    summary = " ".join(str(report["summary"]).split())
    # The report's error record names where the error was raised; the summary alone does not (19 tests dropped
    # on one day with a bare "IndexError: list index out of range" and nothing said which index).
    error = ((report["outcome"].get("diagnostics") or {}).get("error") or {})
    if error.get("at") and str(error["at"]) not in summary:
        summary += f" (at {error['at']})"
    # The head and the tail: a probe's error says what failed at the start and why at the end (six
    # valkey-search merges dropped whole on "does not start with {...} and modules ['/home/runner/wor",
    # which a plain [:300] cut off before the module and the probe's detail).
    if len(summary) > 300:
        summary = f"{summary[:150]} […] {summary[-144:]}"
    return {"status": report["status"], "reason": outcome.reason if outcome else None,
            "reached": bool(outcome and outcome.reached), "reached_commands": reached_commands(report),
            "violating_commands": violating_commands(report),
            "replies": sequence_replies(report),
            "parent_exited": isinstance(sequence.get("parent"), dict) and "exited" in sequence["parent"],
            "found": findings(report, run_dir / "artifacts"), "summary": summary}


def verdict(builds: dict[str, bool], pr: str, *, sanitizer: bool = False) -> str:
    """What a finding's outcome on the parent, the merge and unstable says of the merge. Only unstable is built with
    ASan, so a sanitizer's finding there alone says nothing of when it appeared."""
    if builds["unstable"]:
        if builds["merge"]:
            return f"predates {pr}" if builds["parent"] else f"introduced by {pr}"
        if sanitizer and not builds["parent"]:
            return "shown by ASan on unstable, the one build with it"
        return f"predates {pr}, which hid it" if builds["parent"] else f"appeared after {pr}"
    if builds["merge"]:
        return f"predates {pr}, since fixed" if builds["parent"] else "introduced and since fixed"
    return f"fixed by {pr}" if builds["parent"] else "not reproduced"


def files(finding: dict[str, Any]) -> bool:
    """The one filing rule: a finding is filed when unstable shows it, after a rerun, unless the change meant it."""
    return bool(finding["builds"]["unstable"]) and not finding.get("verdict", "").startswith("intended by")


_SIGNAL_CRASH_RE = re.compile(r"(crash: crashed by signal: \d+) in \w+")


def crash_matches(info: dict[str, Any], found: dict[str, dict[str, Any]], fingerprint: str) -> bool:
    """Whether ``found``, another build's findings, shows ``info``'s crash: by fingerprint, or for a signal
    crash by its signal alone, without the function. The EIP's symbol drifts across builds (inlining, the
    fork's renames), so one crash fingerprints apart and reads as new on unstable (fuzzer-walk #162: the same
    NULL free was callReplyGetPrivateData on unstable and RM_FreeCallReply on 2023's builds)."""
    if fingerprint in found:
        return True
    match = _SIGNAL_CRASH_RE.match(str(info.get("detail") or ""))
    if not match:
        return False
    return any(str(other.get("detail") or "").startswith(match.group(1)) for other in found.values())


def filed_fingerprint(repo: str, fingerprint: str) -> str:
    """The fingerprint a finding is filed under: its own, salted with the repository it was walked in. A
    cause that names no function ("crashed by signal: 11", a sanitizer SUMMARY without one) fingerprints
    the same in every repository, so a core Valkey crash read as one more sight of a valkey-search issue
    (fuzzer-walk #61, #72, #87: core merges commented on module issues) and never got an issue of its own."""
    return compute_fingerprint(namespace=("fuzzer-walk", repo, fingerprint), shapes=[])


def adopt_unsalted(repo: str, fingerprint: str) -> Callable[[list[Any]], int | None]:
    """Picks the open issue a finding filed before fingerprints carried the repository belongs to: the one
    with the unsalted marker whose merge is in the same repository. It gains the salted marker on update,
    so this fires once per issue; another repository's issue with the marker is left alone."""
    marker = f"<!-- {MARKER_NAMESPACE}:{fingerprint} -->"

    def match(issues: list[Any]) -> int | None:
        for issue in issues:
            body = issue.body or ""
            # The trailing slash: valkey-io/valkey is a prefix of valkey-io/valkey-search.
            if marker in body and f"github.com/{repo}/" in body:
                return int(issue.number)
        return None
    return match


_STRING_RE = re.compile(r'"((?:[^"\\]|\\.){12,})"')
_FORMAT_RE = re.compile(r"%[-+ #0-9.*]*(?:hh|h|ll|l|z|j|t|L)?[a-zA-Z]")


def intended_crash(diff: str, cause: str) -> bool:
    """Whether a crash's message is a string the change adds: a panic it raises on purpose (serverPanic's format,
    its arguments in place of %zu and the like). Assertions are not: a new assert that fires is the bug it guards."""
    for line in diff.splitlines():
        if not line.startswith("+") or line.startswith("+++"):
            continue
        for literal in _STRING_RE.findall(line):
            parts = [re.escape(part) for part in _FORMAT_RE.split(literal)]
            if sum(len(part) for part in _FORMAT_RE.split(literal)) >= 12 and re.search(".+?".join(parts), cause):
                return True
    return False


# Each pair: what the crash the test asks for leaves in the logs, and how the test asks for it.
_DELIBERATE_CRASHES = [
    (re.compile(r"DEBUG PANIC called|'1 == 2' is not true|crashed by signal: \d+ in debugCommand"),
     re.compile(r"\b(SEGFAULT|PANIC|ASSERT)\b", re.IGNORECASE)),
    # DEBUG AOF-OFFLOAD-SHORT-WRITE fails the next offloaded AOF write as a full disk would; under
    # appendfsync=always the server then exits on purpose, logging "Can't persist AOF" (aof.c's exit(1),
    # fuzzer-walk #277). A real AOF persist failure, with no test asking for one, still files.
    (re.compile(r"Can't persist AOF for fsync"),
     re.compile(r"\bAOF-OFFLOAD-SHORT-WRITE\b", re.IGNORECASE)),
]


def deliberate_crash(cause: str, *test_texts: str) -> bool:
    """Whether a crash is the one a test asks for: DEBUG SEGFAULT, PANIC or ASSERT in its scenario or experiment
    kills the server by design, on every build (fuzzer-walk #165-#167), and DEBUG AOF-OFFLOAD-SHORT-WRITE exits
    it (fuzzer-walk #277). The cause must be what the asked-for crash leaves (their own panic text, the '1 == 2'
    assert, a signal in debugCommand, the AOF exit's warning), so a real crash elsewhere still files."""
    return any(crash.search(cause) and any(asked.search(text) for text in test_texts)
               for crash, asked in _DELIBERATE_CRASHES)


def cli_steps(doc: dict[str, Any], experiments: dict[str, str], module: str) -> list[str] | None:
    """The valkey-cli steps that replay a test, when it is one plain command sequence on one server: commands of
    text, no other connection, node, raw bytes, restart or file. None otherwise."""
    experiment_id = str(doc["experiment"]["id"])
    text = experiments.get(f"{experiment_id}.yaml")
    if text is None:
        return None
    components = [c for c in yaml.safe_load(text).get("components") or [] if isinstance(c, dict)]
    sequences = [c for c in components if c.get("use") == "valkey.action.commands"]
    if len(sequences) != 1 or not isinstance(sequences[0].get("config"), dict):
        return None
    config = sequences[0]["config"]
    if set(config) - {"compare_with", "modules", "modules_parent", "commands", "timeout_s", "server_config",
                      "checks", "resp"} or config.get("resp", 2) not in (2, 3):
        return None
    server_config = config.get("server_config") or {}
    if not isinstance(server_config, dict) or any(isinstance(v, (dict, list, bytes)) for v in server_config.values()):
        return None
    lines = ["valkey-server --port 6379" + (f" --loadmodule {module}" if module else "")
             + "".join(f" --{key} {shlex.quote(str(value))}" for key, value in server_config.items()) + " &"]
    cli = "valkey-cli -p 6379" + (" -3" if config.get("resp") == 3 else "")
    for step in config.get("commands") or []:
        if not isinstance(step, dict) or set(step) - {"command", "expect", "expect_difference", "compare"}:
            return None
        args = step.get("command")
        if not isinstance(args, list) or not all(isinstance(a, (str, int)) and not isinstance(a, bool) for a in args):
            return None
        lines.append(f"{cli} {shlex.join(str(arg) for arg in args)}")
    return lines


def render_issue(finding: dict[str, Any], merge: dict[str, Any], context: dict[str, Any]) -> Callable[[str, int], IssueContent]:
    """The issue for a finding, and the comment a repeat adds: what failed, on which builds, the scenario, how to
    reproduce it, the key log lines, and a draft of the report to file upstream."""
    repo = merge["repo"]
    where, commit = _where(merge), f"https://github.com/{repo}/commit/{merge['sha']}"
    builds = finding["builds"]
    branch = VALKEY_BRANCH if repo == VALKEY_REPO else MODULES[_name(repo)].branch
    head = context["module_head"] or context["unstable"]
    rows = [("parent", merge["parent"], builds["parent"]), (f"merge, {where}", merge["sha"], builds["merge"]),
            (f"latest {branch} (on Valkey unstable with ASan)", head, True)]
    affected = ", ".join(f"{name} `{sha[:12]}`" for name, sha, failed in rows if failed)
    reproduce = ("valkey-fuzzer run scenario.yaml --valkey-binary /path/to/valkey-server"
                 + (" --experiment-dir experiments" if context["experiment"] else "")
                 + "  # the scenario's artifacts name the compared builds")
    steps = cli_steps(context["doc"], context["experiments"], "/path/to/module.so" if context["module"] else "") \
        if finding["rule"] in ("crash", "regressed-fix") else None
    title = f"[fuzzer-walk] {finding['detail'][:100]}"
    lines = "\n".join(finding.get("lines") or [])[:4000]

    def render(marker: str, occurrences: int) -> IssueContent:
        body = [
            marker, f"<!-- {MARKER_NAMESPACE}:occurrences:{occurrences} -->", "",
            f"**{finding['rule']}**: {finding['detail']}", "",
            f"{finding['verdict'].capitalize()}: [{where}]({_pr_url(merge)}) {merge['subject']} "
            f"(commit [`{merge['sha'][:12]}`]({commit}))", "",
            "| Build | Commit | Failed |", "|---|---|---|",
            *(f"| {name} | `{sha[:12]}` | {'yes' if failed else 'no'} |" for name, sha, failed in rows), "",
            f"Reproduce: `{reproduce}`. The test's files: {context['tests_url']}", "",
            "<details><summary>Scenario</summary>", "", "```yaml", context["scenario"][:20000], "```",
            *(["", "```yaml", context["experiment"][:20000], "```"] if context["experiment"] else []),
            "</details>", "", "Key log lines:", "", "```", lines, "```", "",
            "### Upstream report (draft)", "",
            f"**Title:** {finding['detail'][:120]}", "",
            f"**Affected builds:** {affected}", "",
            f"**Since:** {finding['verdict']}", "", "**Reproduce:**", "", "```",
            *(steps or [reproduce]), "```", "", "---", "*Filed by valkey-ci-agent's fuzzer walk*",
        ]
        comment = (f"Seen again testing [{where}]({_pr_url(merge)}) on "
                   f"`{head[:12]}`: {finding['verdict']}. The test's files: {context['tests_url']}")
        return IssueContent(title=title, body="\n".join(body)[:65000], comment=comment)
    return render


def session_id(stdout: str) -> str | None:
    """The session id Claude's stream names, so a run cut off by its timeout can be resumed."""
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get("session_id"):
            return str(event["session_id"])
    return None


def claude_cost(stdout: str) -> float:
    """The cost Claude's stream reports for one run (its ``result`` events' ``total_cost_usd``)."""
    total = 0.0
    for line in stdout.splitlines():
        try:
            event = json.loads(line)
        except ValueError:
            continue
        if isinstance(event, dict) and event.get("type") == "result":
            total += float(event.get("total_cost_usd") or 0)
    return total


def run(merge: dict[str, Any], *, gh: Any, token: str, publisher: Any, fuzzer_repo: str, fuzzer_dir: Path,
        fuzzer_bin: str, heads: dict[str, str], unstable: Path, module_head: Path | None, out: Path, work: Path,
        tests_url: str, runner: Callable[[str, Path], AgentRunResult] | None = None) -> dict[str, Any]:
    """Process one merge end to end; its result.json, beside its proven tests, in ``out``/:func:`merge_folder`."""
    repo = merge["repo"]
    core = repo == VALKEY_REPO
    folder = out / merge_folder(merge)
    folder.mkdir(parents=True, exist_ok=True)
    module_head_sha = "" if core else heads[repo]
    result: dict[str, Any] = {
        **{key: merge.get(key) for key in MERGE_KEYS}, "unstable": heads[VALKEY_REPO],
        "module_head": module_head_sha or None, "outcome": "tested", "proposed": 0, "proven": 0, "hunted": 0,
        "dropped": 0, "recall": False, "coverage": None, "cost_usd": 0.0, "findings": [], "recorded": [],
        "error": "the run did not finish",
    }
    cost = [0.0]

    def save() -> None:
        result["cost_usd"] = round(cost[0], 4)
        (folder / RESULT_FILE).write_text(json.dumps(result, indent=2), encoding="utf-8")

    def agent(prompt: str, workdir: Path, resume: str | None = None, timeout: int = TIME_UP_TIMEOUT_S,
              ) -> AgentRunResult:
        if runner:
            return runner(prompt, workdir)
        return run_agent("fuzzer_proposal_readonly", prompt, cwd=str(workdir), resume=resume,
                         timeout=timeout if resume else None)

    def ask(prompt: str, workdir: Path) -> AgentRunResult:
        answer = agent(prompt, workdir)
        cost[0] += claude_cost(answer.stdout)
        # A long reading of a complex change can run out the clock before it answers: what it read is kept.
        session = session_id(answer.stdout) if answer.stderr.startswith("timeout") else None
        if session:
            logger.warning("Claude ran out of time; asking it to answer with what it has")
            answer = agent(TIME_UP_PROMPT, workdir, resume=session)
            cost[0] += claude_cost(answer.stdout)
        # An answer cut off at the API's output token maximum overflows the same way on a retry of the whole
        # prompt (valkey #2146, even on the prompt that bounds the answer): asked again in the same session,
        # smaller, what it read is kept too, with time to write the answer anew.
        session = session_id(answer.stdout) if answer.returncode != 0 and OVERFLOW in answer.stdout else None
        if session:
            logger.warning("Claude's answer overflowed the output token maximum; asking for a smaller one")
            answer = agent(OVERFLOW_PROMPT, workdir, resume=session, timeout=OVERFLOW_TIMEOUT_S)
            cost[0] += claude_cost(answer.stdout)
        return answer

    save()
    try:
        _walk(merge, result, ask, gh=gh, token=token, publisher=publisher, fuzzer_repo=fuzzer_repo,
              fuzzer_dir=fuzzer_dir, fuzzer_bin=fuzzer_bin, heads=heads, unstable=unstable,
              module_head=module_head, folder=folder, work=work, tests_url=tests_url)
        del result["error"]
    except Exception as exc:
        logger.warning("The walk of %s failed: %s", merge["sha"], exc, exc_info=True)
        # The head and the tail: a build's error says what failed at the start and why at the end (a compiler's
        # error is the last lines of _sh's tail, which a plain [:1000] cut off).
        text = " ".join(str(exc).split())
        result["error"] = text if len(text) <= 1000 else f"{text[:500]} […] {text[-494:]}"
    finally:
        save()
    return result


def _walk(merge: dict[str, Any], result: dict[str, Any], ask: Callable[[str, Path], AgentRunResult], *, gh: Any,
          token: str, publisher: Any, fuzzer_repo: str, fuzzer_dir: Path, fuzzer_bin: str, heads: dict[str, str],
          unstable: Path, module_head: Path | None, folder: Path, work: Path, tests_url: str) -> None:
    started = time.monotonic()
    repo, core = merge["repo"], merge["repo"] == VALKEY_REPO
    ensure_porcupine(fuzzer_dir, work)
    server = unstable / "src" / "valkey-server"
    # The three builds: each a Valkey server and, for a module merge or a test module, the module it loads.
    sides: dict[str, dict[str, Any]]
    if core:
        sides = {build: {"server": build_valkey(fetch(repo, merge[key], work / build)), "module": None}
                 for build, key in (("merge", "sha"), ("parent", "parent"))}
        sides["unstable"] = {"server": server, "module": None}
    else:
        name = _name(repo)
        if module_head is None:
            raise ValueError(f"a merge of {repo} needs the run's build of its head")
        setup_module(name, work)
        sides = {build: {"server": server, "module": build_module(name, fetch(repo, merge[key], work / build), unstable)}
                 for build, key in (("merge", "sha"), ("parent", "parent"))}
        sides["unstable"] = {"server": server, "module": module_head / MODULES[name].file}

    change = fetch_change(gh, token, ChangeRequest(repo=repo, base=merge["parent"], head=merge["sha"]))
    change.title = merge["subject"]
    count = budget(change.diff, repo)
    logger.info("Asking for %d test(s) of %s", count, _short(merge))
    catalog = load_catalog(fuzzer_bin)
    # The proposed experiments as written, and with every check on; the runs read them from these folders.
    plain: dict[str, str] = {}
    experiments: dict[str, str] = {}
    plain_dir, experiment_dir = work / "experiments-plain", work / "experiments"
    walked: set[str] = set()
    rounds: list[ProposalRun] = []
    # Every round's tests that ran to their end, as (scenario, its document).
    finished: list[tuple[str, dict[str, Any]]] = []

    def ask_tests(extra: str = "") -> tuple[ProposalRun, dict[str, str]]:
        """One round of proposals: Claude's run, and the validated scenarios not walked yet."""
        proposals = work / ("proposals" + (f"-{len(rounds)}" if rounds else ""))
        with tempfile.TemporaryDirectory(prefix="fuzzer-walk-") as td:
            proposal_run = propose(change, count=count, workdir=Path(td), out_dir=proposals, catalog=catalog,
                                   fuzzer_dir=fuzzer_dir, validator=fuzzer_validator(fuzzer_bin),
                                   lister=fuzzer_lister(fuzzer_bin), runner=ask,
                                   valkey_sha="" if core else heads[VALKEY_REPO], extra=extra)
        rounds.append(proposal_run)
        write_results(proposal_run, proposals)
        _, scenarios, proposed = validated_scenarios(proposals)
        result["dropped"] += len(proposal_run.dropped)
        if core and proposal_run.module is not None and sides["merge"]["module"] is None:
            # A test module of Valkey's own, built in each tree; unstable's came with its build.
            module_file = proposal_run.module.file
            for build in ("merge", "parent"):
                tree = Path(sides[build]["server"]).parents[1]
                build_test_modules(tree)
                sides[build]["module"] = tree / module_file
            sides["unstable"]["module"] = unstable / module_file
        # A Valkey merge's module is one of Valkey's test modules (valkey #5159: postponed_unmatched_free, run by
        # four clients, freed its one global context twice).
        test_module = core and sides["merge"]["module"] is not None
        # A later round's experiment named like an earlier one's but unlike it is not taken, nor its scenarios.
        clash = {file for file, text in proposed.items() if plain.get(file, text) != text}
        plain_dir.mkdir(parents=True, exist_ok=True)
        experiment_dir.mkdir(parents=True, exist_ok=True)
        for file, text in proposed.items():
            if file not in clash:
                plain[file], experiments[file] = text, with_checks(text, test_module=test_module)
                (plain_dir / file).write_text(text, encoding="utf-8")
                (experiment_dir / file).write_text(experiments[file], encoding="utf-8")
        fresh = {}
        for test, text in scenarios.items():
            if test in walked:
                continue
            result["proposed"] += 1
            if f"{yaml.safe_load(text)['experiment']['id']}.yaml" in clash:
                result["dropped"] += 1
                result["recorded"].append({"scenario": test, "reason": "its experiment's id is an earlier one's"})
                continue
            fresh[test] = text
        return proposal_run, fresh

    first_round, scenarios = ask_tests()
    if not scenarios:
        result["outcome"] = "declined"
        # Without Claude's reason, the first dropped proposal's error says why nothing validated: 76 merges
        # declined as "no proposed test validated" alone, with the errors only in proposals.json, so a
        # validator misfiring on every proposal would never show in the state or PROGRESS.md. With nothing
        # dropped either, Claude proposed no scenario and gave no reason (valkey #5810): said too, or the
        # decline is bare again and reads as a validator's.
        errors = [error for error in (p.error for p in first_round.dropped) if error]
        errors += [error for error in (e.error for e in first_round.dropped_experiments) if error]
        detail = f": {' '.join(errors[0].split())[:300]}" if errors else NO_PROPOSAL if not first_round.proposals \
            and not first_round.experiments else ""
        result["reason"] = first_round.reason or f"{BARE_DECLINE}{detail}"
        return
    against = {"merge": "parent", "parent": "merge", "unstable": "parent"}
    runs: dict[tuple[str, str, int], dict[str, Any]] = {}

    def view(test: str, doc: dict[str, Any], build: str, seed: int, again: bool = False) -> dict[str, Any]:
        """The run of ``test`` on ``build`` at ``seed``, once; ``again`` runs it a second time. The checks run at
        the test's own seed: they do not change with the seed, and on ASan builds they take most of a run, so
        the further seeds the hunt adds for crashes that show only sometimes run without them."""
        key = (test, build, seed)
        if again or key not in runs:
            label = f"{test}-{build}-{seed}" + ("-again" if again else "")
            logger.info("Running %s", label)
            directory = experiment_dir if seed == int(doc["seed"]) else plain_dir
            done = fuzz(fuzzer_bin, doc, seed, candidate=sides[build], compare=sides[against[build]], core=core,
                        experiment_dir=directory, run_dir=work / "runs" / label)
            if again:
                return done
            runs[key] = done
        return runs[key]

    def all_started() -> None:
        # A run that could not start tested nothing: the merge is an error, to be walked again, not a pass.
        unstarted = [run for run in runs.values() if run.get("unstarted")]
        if unstarted:
            raise RuntimeError(f"{len(unstarted)} of {len(runs)} run(s) could not start: {unstarted[0]['error']}")

    pr = _short(merge)

    def walk_tests(scenarios: dict[str, str]) -> list[tuple[str, dict[str, Any]]]:
        """Prove, hunt and file each test; the tests that joined the hunt."""
        hunting = []
        for test, text in scenarios.items():
            walked.add(test)
            doc = yaml.safe_load(text)
            seed = int(doc["seed"])
            first = view(test, doc, "merge", seed)
            # A test whose expectations both builds violate alike ran to its end too: what it expected is kept, for
            # it may be a bug older than the merge (valkey-bloom's false positives, fuzzer#69).
            ran = (first.get("reached") or first["status"] in ("PASS", "FAIL")
                   or first.get("reason") in (UNREACHED, DISPUTED))
            if not ran:
                # It did not run to its end on the merge (it errored, or was skipped): dropped, only counted.
                result["dropped"] += 1
                result["recorded"].append({"scenario": test, "build": "merge", "status": first["status"],
                                           "reason": first.get("reason") or first.get("error") or first.get("summary")})
                continue
            # A test that ran to its end hunts, though its marked commands replied alike: it still runs the code
            # the change touched, and its lines count for coverage. It is proven only if it reached the change.
            hunting.append((test, doc))
            if first.get("reason") == DISPUTED:
                result["recorded"].append({"scenario": test, "build": "merge", "reason": DISPUTED,
                                           "summary": first.get("summary")})
            result["proven"] += int(bool(first.get("reached")))
            result["recall"] = result["recall"] or bool(first.get("reached")) or bool(first.get("parent_exited"))
            (folder / "scenarios").mkdir(exist_ok=True)
            (folder / "scenarios" / f"{test}.yaml").write_text(text, encoding="utf-8")
            experiment_file = f"{doc['experiment']['id']}.yaml"
            if experiment_file in experiments:
                (folder / "experiments").mkdir(exist_ok=True)
                (folder / "experiments" / experiment_file).write_text(experiments[experiment_file], encoding="utf-8")
            seeds = [seed + offset for offset in range(HUNT_SEEDS)]
            view(test, doc, "parent", seed)
            result["hunted"] += 1
            found: list[dict[str, Any]] = []
            judged: set[str] = set()
            for hunt_seed in seeds:
                for fingerprint, info in view(test, doc, "unstable", hunt_seed)["found"].items():
                    if fingerprint in judged:
                        continue
                    judged.add(fingerprint)
                    again = fingerprint in view(test, doc, "unstable", hunt_seed, again=True)["found"]
                    found.append({**info, "fingerprint": fingerprint, "seed": hunt_seed, "builds": {
                        "parent": crash_matches(info, view(test, doc, "parent", hunt_seed)["found"], fingerprint),
                        "merge": crash_matches(info, view(test, doc, "merge", hunt_seed)["found"], fingerprint),
                        "unstable": again}})
            for build in ("merge", "parent"):
                for fingerprint, info in view(test, doc, build, seed)["found"].items():
                    # Not a crash an unstable finding already judged under a drifted symbol: one bug, one line.
                    if fingerprint not in judged and not any(crash_matches(info, {"": f}, fingerprint)
                                                             for f in found):
                        judged.add(fingerprint)
                        found.append({**info, "fingerprint": fingerprint, "seed": seed, "builds": {
                            "parent": fingerprint in view(test, doc, "parent", seed)["found"],
                            "merge": fingerprint in view(test, doc, "merge", seed)["found"], "unstable": False}})
            hunted = view(test, doc, "unstable", seed)
            # A fix regressed when commands that reached the change at the merge no longer do on unstable: not when
            # some marked command is unreached on both, which unreached-change alone says, nor when unstable still
            # replies as the merge did and only the parent, replying in no fixed order, happened to agree, nor when
            # the merge's reply violated the command's expect: that merge broke what the parent did right, and
            # unstable fixed it again (fuzzer#82).
            lost = {command for command in first["reached_commands"] - hunted.get("reached_commands", set())
                    - first.get("violating_commands", set())
                    if command not in first.get("replies", {})
                    or hunted.get("replies", {}).get(command) != first["replies"][command]}
            if first.get("reached") and hunted.get("reason") == UNREACHED and lost:
                rerun = view(test, doc, "unstable", seed, again=True)
                named = ", ".join(f"{component} {index}" for component, index in sorted(lost))
                found.append({"rule": "regressed-fix", "detail": f"regressed fix: the change of {_where(merge)} no longer "
                              f"shows on {heads[repo][:12]} (commands {named})", "lines": [], "seed": seed,
                              "fingerprint": compute_fingerprint(namespace=("fuzzer-walk", "regressed-fix", repo,
                                                                            merge["sha"]), shapes=[]),
                              "builds": {"parent": True, "merge": False, "unstable": rerun.get("reason") == UNREACHED
                                         and lost.isdisjoint(rerun.get("reached_commands", set()))}})
            for hunt_seed in seeds:
                if view(test, doc, "unstable", hunt_seed).get("reason") == UNEXPLAINED:
                    result["recorded"].append({"scenario": test, "build": "unstable", "seed": hunt_seed,
                                               "reason": UNEXPLAINED})
            for finding in found:
                finding.update(scenario=test, verdict=verdict(finding["builds"], pr,
                                                              sanitizer="Sanitizer" in finding["detail"]))
                if finding["rule"] == "regressed-fix":
                    finding["verdict"] = f"the fix of {pr} regressed" if finding["builds"]["unstable"] else "not reproduced"
                if (finding["rule"] == "crash" and finding["builds"]["merge"] and not finding["builds"]["parent"]
                        and intended_crash(change.diff, finding["detail"])):
                    # The change raises this panic on purpose, as valkey#5155's ValkeyModule_Calloc does on overflow.
                    finding["verdict"] = f"intended by {pr}: a panic the change adds"
                if finding["rule"] == "crash" and deliberate_crash(finding["detail"], text, experiments.get(experiment_file, "")):
                    finding["verdict"] = "intended by the test: it asks DEBUG for this crash or exit"
                builds = finding["builds"]
                result["recall"] = result["recall"] or (builds["parent"] and not builds["merge"]
                                                        and finding["rule"] != "regressed-fix")
                if files(finding):
                    context = {"doc": doc, "scenario": text, "experiment": experiments.get(experiment_file, ""),
                               "experiments": experiments, "module": sides["unstable"]["module"],
                               "unstable": heads[VALKEY_REPO], "module_head": result["module_head"] or "",
                               "tests_url": f"{tests_url}/{merge_folder(merge)}"}
                    action, url = publisher.upsert(fuzzer_repo, fingerprint=filed_fingerprint(repo, finding["fingerprint"]),
                                                   render=render_issue(finding, merge, context),
                                                   idempotency_key=merge["sha"], keep_title=True,
                                                   match_existing=adopt_unsalted(repo, finding["fingerprint"]))
                    finding.update(issue=url, issue_action=action)
                    logger.info("%s %s: %s", action, url, finding["detail"])
                result["findings"].append({key: finding.get(key) for key in (
                    "rule", "detail", "scenario", "seed", "builds", "verdict", "fingerprint", "issue")})
        finished.extend(hunting)
        return hunting

    tests = walk_tests(scenarios)
    all_started()
    changed = coverage_lines(change.diff) if core else {}
    cut = core and change.diff_truncated
    if cut:
        # A diff cut short at _MAX_DIFF_BYTES loses the changed C files under src/ past the cut — all of them
        # when the churn ahead comes first (valkey #2032: 1.8 MB, the vendored deps/ ahead of src/): the
        # merge's tree is already fetched for its build, so the whole diff comes from git and every changed
        # line is measured after all.
        try:
            changed = coverage_lines(whole_diff(repo, merge, work / "merge"))
            cut = False
        except RuntimeError as exc:
            logger.warning("Could not re-diff the cut-short change: %s", exc)
            cut = not changed
    if not core:
        result["coverage_reason"] = "not measured for modules yet"
    elif cut:
        # The re-diff failed too: said instead of "nothing to measure", so it shows in PROGRESS.md as the
        # cut's verdict, not the merge's, never a reasonless null kept forever.
        result["coverage_reason"] = CUT_DIFF_REASON
    elif not changed:
        result["coverage_reason"] = "the merge adds no line to a C file under src/"
    else:
        tree = work / "coverage"

        def measure(tests: list[tuple[str, dict[str, Any]]]) -> dict[str, Any]:
            """Run ``tests`` once on the coverage build (built first), checks off, against the parent; the changed
            lines' coverage by every run on it so far."""
            try:
                if not (tree / "src").is_dir():
                    build_valkey(fetch(repo, merge["sha"], tree), coverage=True)
                server = built_server(tree)
                done = [fuzz(fuzzer_bin, doc, int(doc["seed"]), candidate={**sides["merge"], "server": server},
                             compare=sides["parent"], core=core, experiment_dir=plain_dir,
                             run_dir=work / "runs" / f"{test}-coverage") for test, doc in tests]
                if done and all(run["status"] is None for run in done):
                    raise RuntimeError(f"no run on the coverage build finished: {done[0]['error']}")
                return coverage(changed, {path: gcov(tree, path) for path in changed})
            except Exception as exc:
                raise _Unmeasured(" ".join(str(exc).split())[:500]) from exc

        def more(found: dict[str, Any]) -> list[tuple[str, dict[str, Any]]]:
            """One more round: tests aimed at the lines no test ran, walked like the first."""
            logger.info("Coverage %s%% of %d changed line(s): asking for tests that reach the rest",
                        found["percent"], found["lines"])
            try:
                _, scenarios = ask_tests(uncovered_section(found, tree, sorted(file[:-5] for file in plain)))
            except Exception as exc:
                logger.warning("Round %d proposed nothing: %s", len(rounds), exc)
                return []
            return walk_tests(scenarios)

        try:
            found = cover(measure, more, tests, started)
            result["coverage"] = found
            if found["percent"] is None:
                # No changed line was measured: say why, so the merge is not a silent gap in PROGRESS.md.
                result["coverage_reason"] = (
                    f"the build left no gcov notes of {', '.join(found['unnoted'])}" if found["unnoted"]
                    else COVERAGE_NO_CODE)
        except _Unmeasured as exc:
            result["coverage_reason"] = str(exc)
    if (_BUG_RE.search(merge.get("subject") or "") and not result["recall"] and finished
            and time.monotonic() - started < ROUNDS_WITHIN_S):
        shown = []
        for test, doc in finished:
            seed = int(doc["seed"])
            on_merge, on_parent = runs.get((test, "merge", seed), {}), runs.get((test, "parent", seed), {})
            experiment = f"{doc['experiment']['id']}.yaml"
            shown.append({"scenario": test, "experiment": doc["experiment"]["id"],
                          "summary": on_merge.get("summary") or on_merge.get("reason") or on_merge.get("status"),
                          "commands": [{"command": command,
                                        "merge": (on_merge.get("replies") or {}).get((component, index)),
                                        "parent": (on_parent.get("replies") or {}).get((component, index))}
                                       for component, index, command in marked_commands(plain.get(experiment, ""))]})
        logger.info("No test of fix %s showed the change: asking once more, with what its tests replied", pr)
        retried: list[tuple[str, dict[str, Any]]] = []
        for _ in range(RECALL_ROUNDS):
            try:
                _, scenarios = ask_tests(unreached_section(shown, sorted(file[:-5] for file in plain)))
            except Exception as exc:
                logger.warning("The recall round proposed nothing: %s", exc)
                break
            retried += walk_tests(scenarios)
        result["recall_round"] = {"tests": len(retried), "recall": result["recall"]}
    all_started()
    if not result["hunted"] and result["dropped"] and not any(
            record.get("status") == "SKIP_UNSUPPORTED" for record in result["recorded"]):
        # Every test was dropped on an error, none skipped as unsupported: nothing of the merge ran, and
        # "tested" with hunted 0 read as done forever (redis-era tool lookups, changed_write's IndexError,
        # the unused-module-config probe: each sat silent until a redo rule named it). An error instead:
        # the merge is retried, and one that keeps dropping is given up in the open, under "Given up".
        first: dict[str, Any] = next((record for record in result["recorded"] if record.get("reason")), {})
        raise RuntimeError(f"every test was dropped: {first.get('reason') or 'no reason recorded'}")


class _Unmeasured(Exception):
    """The coverage build, its runs or gcov failed: the merge's coverage is not known, and the merge goes on."""


def model(job: dict[str, Any], *, gh: Any, token: str, fuzzer_dir: Path, fuzzer_bin: str, tla2tools: str, out: Path,
          runner: Callable[[str, Path], AgentRunResult] | None = None) -> dict[str, Any]:
    """Ask for an update of the bundle a merge touches (one of plan's model jobs), gated as a spec draft is. The
    spec draft's output goes in ``out``, and beside it the walk's record of the job, model.json."""
    out.mkdir(parents=True, exist_ok=True)
    record = {**{key: job.get(key) for key in MERGE_KEYS}, "protocol": job["protocol"], "verdict": "error",
              "reason": "the run did not finish", "cost_usd": 0.0}
    cost = [0.0]

    def agent(prompt: str, workdir: Path, resume: str | None = None) -> AgentRunResult:
        if runner:
            return runner(prompt, workdir)
        return run_agent(SPEC_DRAFT_PROFILE, prompt, cwd=str(workdir), resume=resume,
                         timeout=MODEL_TIME_UP_TIMEOUT_S if resume else None)

    def ask(prompt: str, workdir: Path) -> AgentRunResult:
        answer = agent(prompt, workdir)
        cost[0] += claude_cost(answer.stdout)
        # A long reading of a complex change can run out the clock before it answers: what it read is kept
        # (valkey #5811: the persistence update read for an hour and everything it read was lost).
        session = session_id(answer.stdout) if answer.stderr.startswith("timeout") else None
        if session:
            logger.warning("Claude ran out of time; asking it to answer with what it has")
            answer = agent(MODEL_TIME_UP_PROMPT, workdir, resume=session)
            cost[0] += claude_cost(answer.stdout)
        return answer

    try:
        change = fetch_change(gh, token, ChangeRequest(repo=job["repo"], base=job["parent"], head=job["sha"]))
        change.title = job["subject"]
        if job.get("pr") and _pr_repo(job) == job["repo"]:
            change.pr_number = job["pr"]
        tools = SpecTools(fuzzer_bin, tla2tools)
        catalog = load_catalog(fuzzer_bin)
        tools.preflight(fuzzer_dir)
        with tempfile.TemporaryDirectory(prefix="fuzzer-walk-model-") as td:
            drafted = draft_spec(change, workdir=Path(td), out_dir=out, catalog=catalog, fuzzer_dir=fuzzer_dir,
                                 tools=tools, runner=ask, update=job["protocol"])
        record.update(verdict=drafted.verdict, reason=drafted.reason)
    except Exception as exc:
        logger.warning("The model update of %s for %s failed: %s", job["protocol"], job["sha"], exc, exc_info=True)
        record["reason"] = " ".join(str(exc).split())[:1000]
    record["cost_usd"] = round(cost[0], 4)
    (out / MODEL_FILE).write_text(json.dumps(record, indent=2), encoding="utf-8")
    return record


# --- State ---------------------------------------------------------------------


def initial_state(repo: str) -> dict[str, Any]:
    return {"repo": repo, "pointer": {}, "done": {}, "failed": {}, "last_run": {}}


def _summary(merge: dict[str, Any], result: dict[str, Any] | None, now: str) -> dict[str, Any]:
    """The state's line for a merge done."""
    entry = {key: merge.get(key) for key in ("repo", "pr", "pr_repo", "subject")}
    entry["at"] = now
    if result is None:
        return {**entry, "outcome": merge.get("skip_outcome", "no-code-change")}
    entry.update({key: result.get(key) for key in ("outcome", "proposed", "proven", "hunted", "recall", "cost_usd")})
    if result.get("recall_round"):
        # Whether the round a fix merge got for its unshown change found it, to judge the round by.
        entry["recall_round"] = result["recall_round"]
    entry["coverage"] = (result.get("coverage") or {}).get("percent")
    # A measurement that failed (the gcov build, its runs or gcov), kept so the failure shows in PROGRESS.md;
    # a merge whose diff alone says there is nothing to measure keeps no reason.
    reason = result.get("coverage_reason")
    if entry["coverage"] is None and reason and reason not in COVERAGE_NOT_APPLICABLE:
        entry["coverage_reason"] = str(reason)[:200]
    # Tests skipped as unsupported, most often a setting the build does not know: one reason, so a skip that
    # every merge hits (a renamed config) shows in PROGRESS.md, not only in a dropped count. The rejected
    # directive sits at the tail of a FATAL CONFIG error (">>> 'name value'"), past the capability prefix, so
    # keep the head and the tail, or PROGRESS.md shows an uninformative "at line " with no clue which; a plain
    # [:300] also stopped inside the instance's log path a provision error leads with (valkey #1252), losing
    # the directive entirely.
    skipped = [r for r in result.get("recorded") or [] if r.get("status") == "SKIP_UNSUPPORTED"]
    if skipped:
        reason = str(skipped[0].get("reason") or "")
        entry["skipped"] = {"count": len(skipped),
                            "reason": reason if len(reason) <= 300 else f"{reason[:150]} […] {reason[-144:]}"}
    if not result.get("error"):
        # record() keeps the tests of a merge whose run finished.
        entry["folder"] = merge_folder(merge)
    # One line per finding, though several of the merge's tests found it.
    unique: dict[Any, dict[str, Any]] = {}
    for f in result.get("findings") or []:
        unique.setdefault(f.get("fingerprint") or id(f), f)
    entry["findings"] = [{"rule": f["rule"], "verdict": f["verdict"], "issue": f.get("issue")}
                         for f in unique.values()]
    if result.get("reason") or result.get("error"):
        entry["reason"] = result.get("reason") or result.get("error")
    if result.get("error"):
        entry["outcome"] = "error"
    return entry


def update(state: dict[str, Any], planned: dict[str, Any], results: list[dict[str, Any]], *, now: str,
           run_url: str = "", models: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    """The state after a run: its pointer, the merges done (and those with no code change), the merges to
    retry, and its model jobs' outcomes (``models``, their model.json records). A merge whose run failed counts
    an attempt, and after MAX_ATTEMPTS it is done with its error; one whose job left no result (it never ran,
    or died) counts a miss, and is given up after MAX_MISSES."""
    state = copy.deepcopy(state)
    state["pointer"] = planned["pointer"]
    by_sha = {result["sha"]: result for result in results}
    cost = 0.0
    for merge in planned["skipped"]:
        state["done"][merge["sha"]] = _summary(merge, None, now)
        state["failed"].pop(merge["sha"], None)
    for merge in planned["merges"]:
        sha = merge["sha"]
        result = by_sha.get(sha)
        cost += float((result or {}).get("cost_usd") or 0)
        if result is not None and not result.get("error"):
            state["done"][sha] = _summary(merge, result, now)
            state["failed"].pop(sha, None)
            continue
        entry = state["failed"].get(sha) or {**{key: merge.get(key) for key in MERGE_KEYS}, "attempts": 0}
        entry["error"] = result["error"] if result is not None else NO_RESULT
        # A run that could not start tested nothing: like a job that left no result, it is a miss, not an
        # attempt, so a transient infra blip does not give the merge up after MAX_ATTEMPTS. An API that
        # failed server-side (a 5xx) judged nothing either, and is a miss the same way, as is GitHub refusing
        # the walk's token outright (the 403 of valkey-io's two-factor enforcement).
        unstarted = result is not None and (UNSTARTED in entry["error"] or bool(API_5XX_RE.search(entry["error"]))
                                            or bool(GH_403_RE.search(entry["error"])))
        if REFUSAL in entry["error"]:
            entry["refusals"] = entry.get("refusals", 0) + 1
            entry["retry_after"] = (datetime.fromisoformat(now) + REFUSAL_WAIT).isoformat(timespec="seconds")
        else:
            entry["attempts"] += int(result is not None and not unstarted)
            entry["misses"] = entry.get("misses", 0) + int(result is None or unstarted)
            if result is not None and GH_403_RE.search(entry["error"]):
                # The account's refusal, not the merge's: wait it out, or one night's runs burn MAX_MISSES.
                entry["retry_after"] = (datetime.fromisoformat(now) + REFUSAL_WAIT).isoformat(timespec="seconds")
            else:
                entry.pop("retry_after", None)
        entry["cost_usd"] = round(float(entry.get("cost_usd") or 0) + float((result or {}).get("cost_usd") or 0), 4)
        if (entry["attempts"] >= MAX_ATTEMPTS or entry.get("misses", 0) >= MAX_MISSES
                or entry.get("refusals", 0) >= MAX_REFUSALS or OVERFLOW in entry["error"]):
            # ``gave_up`` says the give-up postdates plan()'s redo rules: such a merge is never re-queued.
            state["done"][sha] = {**_summary(merge, result or {"error": entry["error"]}, now),
                                  "cost_usd": entry["cost_usd"], "gave_up": True}
            state["failed"].pop(sha, None)
        else:
            state["failed"][sha] = entry
    # Each model job's outcome, by merge and bundle; a job is never retried, so one that left no record says so.
    by_model = {(record["sha"], record["protocol"]): record for record in models or []}
    for job in planned.get("models") or []:
        record = by_model.get((job["sha"], job["protocol"])) or {"verdict": "error", "reason": NO_RESULT}
        cost += float(record.get("cost_usd") or 0)
        entry = {**{key: job.get(key) for key in ("repo", "pr", "pr_repo", "subject")}, "at": now,
                 "verdict": record["verdict"], "cost_usd": float(record.get("cost_usd") or 0)}
        for key, limit in (("reason", 300), ("pull_request", 200)):
            if record.get(key):
                entry[key] = str(record[key])[:limit]
        if record["verdict"] == "error":
            # ``gave_up`` says the error postdates plan()'s re-ask rule: such a job is never re-asked.
            entry["gave_up"] = True
        state.setdefault("models", {}).setdefault(job["sha"], {})[job["protocol"]] = entry
    state["last_run"] = {"at": now, "url": run_url, "merges": [m["sha"] for m in planned["merges"]],
                         "skipped": len(planned["skipped"]), "cost_usd": round(cost, 4)}
    if planned.get("models"):
        state["last_run"]["models"] = [[job["sha"], job["protocol"]] for job in planned["models"]]
    return state


def dump_state(state: dict[str, Any]) -> str:
    """The state as JSON, one line per merge, so its history diffs by merge."""
    parts = []
    for key, value in state.items():
        if key in ("done", "failed", "models"):
            lines = [f"  {json.dumps(sha)}: {json.dumps(entry, sort_keys=True)}" for sha, entry in value.items()]
            parts.append(f"{json.dumps(key)}: {{\n" + ",\n".join(lines) + ("\n" if lines else "") + "}")
        else:
            parts.append(f"{json.dumps(key)}: {json.dumps(value, sort_keys=True)}")
    return "{\n" + ",\n".join(parts) + "\n}\n"


def progress(states: list[dict[str, Any]], now: datetime) -> str:
    """PROGRESS.md, from every repository's state alone."""
    done = {sha: entry for state in states for sha, entry in state["done"].items()}
    failed = {sha: entry for state in states for sha, entry in state["failed"].items()}
    models = [entry for state in states for bundles in (state.get("models") or {}).values()
              for entry in bundles.values()]

    def since(entry: dict[str, Any], days: float) -> bool:
        return datetime.fromisoformat(entry["at"]) >= now - timedelta(days=days)

    def name(sha: str, entry: dict[str, Any]) -> str:
        merge = {**entry, "sha": sha}
        tests = f" ([tests]({entry['folder']}/))" if entry.get("folder") else ""
        return f"[{_where(merge)}]({_pr_url(merge)}){tests}"

    def spend(days: float | None) -> str:
        spent = [e for e in [*done.values(), *models] if days is None or since(e, days)]
        return f"${sum(float(e.get('cost_usd') or 0) for e in spent):.2f}"

    def model_outcome(entry: dict[str, Any]) -> str:
        if entry["verdict"] == "passed":
            pull = entry.get("pull_request")
            return f"the update passed every gate, [pull request]({pull})" if pull else \
                "the update passed every gate, no pull request"
        what = {"no_model_change": "no model change", "rejected": "the update was rejected"}.get(entry["verdict"],
                                                                                              entry["verdict"])
        return f"{what}: {entry.get('reason', '')}"[:300]

    states = sorted(states, key=lambda state: state["repo"])
    lines = ["# Fuzzer walk", "", f"Updated {now.isoformat(timespec='minutes')}.", "",
             "| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |",
             "|---|---|---|---|---|---|"]
    for state in states:
        mine, pointer = list(state["done"].values()), state["pointer"]
        cursor = f"#{pointer['cursor_pr']}" if pointer.get("cursor_pr") else pointer.get("cursor", "?")[:12]
        lines.append(f"| {state['repo']} | {len(mine)} | {pointer.get('remaining', 0) + len(state['failed'])} | "
                     f"{cursor} ({pointer.get('cursor_date', '?')}) | {sum(since(e, 1) for e in mine)} | "
                     f"{sum(since(e, 7) for e in mine) / 7:.1f} |")
    lines += ["", "## Last runs"]
    for state in states:
        last = state.get("last_run") or {}
        if not last:
            continue
        lines += ["", f"### {state['repo']}", "", f"[{last['at']}]({last['url']}): {len(last['merges'])} merge(s) "
                  f"tested, {last.get('skipped', 0)} without a code change.", ""]
        for sha in last["merges"]:
            if sha in failed:
                lines.append(f"- {name(sha, failed[sha])}: to retry, {failed[sha]['error'][:200]}")
                continue
            entry = done.get(sha)
            if entry is None:
                continue
            what = f"{entry.get('subject', '')}: "
            if entry["outcome"] == "tested":
                what += f"{entry['proven']} of {entry['proposed']} test(s) reached the change"
                what += (f", coverage {entry['coverage']}%" if entry.get("coverage") is not None
                         else f", coverage not measured ({entry['coverage_reason']})"
                         if entry.get("coverage_reason") else "")
                skipped = entry.get("skipped")
                what += f", {skipped['count']} skipped ({skipped['reason']})" if skipped else ""
                what += "".join(f"; [{f['rule']}, {f['verdict']}]({f['issue']})" if f.get("issue")
                                else f"; {f['rule']}, {f['verdict']} (recorded)" for f in entry.get("findings", []))
            else:
                what += f"{entry['outcome']}: {entry.get('reason', '')}"[:300]
            lines.append(f"- {name(sha, entry)}: {what}")
        for sha, protocol in last.get("models") or []:
            entry = ((state.get("models") or {}).get(sha) or {}).get(protocol)
            if entry is not None:
                lines.append(f"- model `{protocol}` for {name(sha, entry)}: {model_outcome(entry)}")
    tested = [e for e in done.values() if e["outcome"] == "tested"]
    fixes = [e for e in tested if _FIX_RE.search(e.get("subject") or "")]
    issues = sorted({f["issue"] for e in done.values() for f in e.get("findings", []) if f.get("issue")})
    reached = sum(1 for e in tested if e.get("proven"))
    covered = [e["coverage"] for e in tested if e.get("coverage") is not None]
    lines += ["", "## Totals", "",
              f"- Merges whose tests reached the change: {reached} of {len(tested)} tested"
              + (f" ({100 * reached / len(tested):.0f}%)" if tested else ""),
              f"- Changed-line coverage: median {statistics.median(covered):.0f}% of {len(covered)} merge(s) measured, "
              f"{sum(1 for c in covered if c < 50)} under 50%" if covered else "- Changed-line coverage: none measured",
              f"- Recall: {sum(1 for e in fixes if e.get('recall'))} parents flagged of {len(fixes)} fix merges",
              f"- Claude: {spend(1)} in the last 24 hours, {spend(7)} in the last 7 days, {spend(None)} in all",
              f"- Issues filed: {len(issues)}", *(f"  - {url}" for url in issues)]
    pulls = sorted(e["pull_request"] for e in models if e.get("pull_request"))
    verdicts = [e["verdict"] for e in models]
    lines += [f"- Model updates: {len(models)} asked for, {verdicts.count('no_model_change')} with no model change, "
              f"{verdicts.count('rejected')} rejected, {verdicts.count('error')} failed; {len(pulls)} pull request(s)",
              *(f"  - {url}" for url in pulls)]
    lines += ["", "## Retries", ""]
    # A refused merge counts refusals, not attempts, and waits out retry_after: "attempt 0 of 3" read as a
    # retry stuck at zero when the walk was waiting on purpose (valkey #3245). A merge whose job left no result
    # counts misses, not attempts, and is given up after MAX_MISSES, so it too showed "attempt 0 of 3" (valkey
    # #5122: three runner shutdowns) and read as a retry that never ran rather than one blocked on infra.
    def _retry_count(e: dict[str, Any]) -> str:
        if e.get("refusals", 0):
            return f"refusal {e['refusals']} of {MAX_REFUSALS}, next try after {e['retry_after']}"
        if e.get("misses", 0) and not e.get("attempts", 0):
            waits = f", next try after {e['retry_after']}" if "retry_after" in e else ""
            return f"miss {e['misses']} of {MAX_MISSES}{waits}"
        return f"attempt {e['attempts']} of {MAX_ATTEMPTS}"
    lines += [f"- {name(sha, e)}: {_retry_count(e)}, {e['error'][:200]}"
              for sha, e in failed.items()] or ["None."]
    # The merges given up with an error stay listed: once the backlog reads done and the retries empty, nothing
    # else says they were never tested (36 merges, 26 of them a valkey-search build window whose recipe fix
    # landed after they ran out of attempts), so a walk that silently skipped them would look complete. One a
    # redo rule re-queued is retrying, not given up: its give-up stays in the state until a retry succeeds, and
    # listed under both headings it read as given up while it waited (valkey #5839, #5976, #6031, #6034, each
    # under "Retries" and "Given up" at once).
    lines += ["", "## Given up", ""]
    lines += [f"- {name(sha, e)}: {str(e.get('reason', ''))[:200]}"
              for sha, e in done.items() if e.get("outcome") == "error" and sha not in failed] or ["None."]
    return "\n".join(lines) + "\n"


def model_records(models_dir: Path | None) -> list[dict[str, Any]]:
    """The model jobs' records, each one folder of ``models_dir``, with the pull request the job opened."""
    records = []
    for path in sorted(models_dir.glob(f"*/{MODEL_FILE}")) if models_dir else []:
        record = json.loads(path.read_text())
        draft = path.with_name(SPEC_DRAFT_FILE)
        if draft.is_file():
            record["pull_request"] = json.loads(draft.read_text()).get("pull_request")
        records.append(record)
    return records


def record(branch: Path, planned: dict[str, Any], results_dir: Path, *, now: datetime, run_url: str,
           models_dir: Path | None = None) -> None:
    """Fold a run into the state branch's checkout: its repository's state and the done merges' tests, then
    PROGRESS.md from every repository's state."""
    path = branch / STATE_DIR / f"{_name(planned['repo'])}.json"
    state = json.loads(path.read_text()) if path.is_file() else initial_state(planned["repo"])
    results = []
    for result_file in sorted(results_dir.glob(f"{TESTS_DIR}/*/*/{RESULT_FILE}")):
        results.append(json.loads(result_file.read_text()))
    state = update(state, planned, results, now=now.isoformat(timespec="seconds"), run_url=run_url,
                   models=model_records(models_dir))
    for result in results:
        if result["sha"] in state["done"] and not result.get("error"):
            target = branch / merge_folder(result)
            shutil.rmtree(target, ignore_errors=True)
            shutil.copytree(results_dir / merge_folder(result), target)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(dump_state(state), encoding="utf-8")
    states = [json.loads(p.read_text()) for p in sorted((branch / STATE_DIR).glob("*.json"))]
    (branch / PROGRESS_FILE).write_text(progress(states, now), encoding="utf-8")


def publish(remote: str, work: Path, apply: Callable[[Path], None], message: str) -> None:
    """Commit what ``apply`` does to a fresh checkout of the state branch at ``remote`` and push it. A push
    rejected because the branch moved (another repository's run pushed first) starts again from a new fetch,
    up to MAX_PUSHES times. Without the branch, the first push creates it."""
    for attempt in range(1, MAX_PUSHES + 1):
        shutil.rmtree(work, ignore_errors=True)
        work.mkdir(parents=True)
        _git(work, "init", "-q")
        listed = subprocess.run(["git", "-C", str(work), "ls-remote", "--exit-code", "--heads", remote, STATE_BRANCH],
                                capture_output=True, text=True)
        if listed.returncode == 0:
            _git(work, "fetch", "-q", "--depth", "1", remote, STATE_BRANCH)
            _git(work, "checkout", "-q", "-B", STATE_BRANCH, "FETCH_HEAD")
        elif listed.returncode == 2:
            _git(work, "checkout", "-q", "--orphan", STATE_BRANCH)
        else:
            raise RuntimeError(f"cannot read {remote}: {listed.stderr.strip()[:300]}")
        apply(work)
        _git(work, "add", "-A")
        _git(work, "-c", "user.name=github-actions[bot]",
             "-c", "user.email=41898282+github-actions[bot]@users.noreply.github.com", "commit", "-q", "-m", message)
        pushed = subprocess.run(["git", "-C", str(work), "push", "-q", remote, f"HEAD:{STATE_BRANCH}"],
                                capture_output=True, text=True)
        if pushed.returncode == 0:
            return
        logger.warning("Push %d of %d to %s was rejected: %s", attempt, MAX_PUSHES, STATE_BRANCH,
                       pushed.stderr.strip()[:300])
    raise RuntimeError(f"{STATE_BRANCH} rejected {MAX_PUSHES} pushes")


# --- Command line --------------------------------------------------------------


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    commands = parser.add_subparsers(dest="command", required=True)
    p = commands.add_parser("plan", help="list the run's merges of one repository")
    p.add_argument("--repo", required=True, choices=NAMES, help="the repository walked, by name")
    p.add_argument("--state", type=Path, required=True, help="its state file; absent means a walk that starts now")
    p.add_argument("--work", type=Path, required=True, help="where the repository is cloned")
    p.add_argument("--max", type=int, default=20, help="jobs in the run")
    p.add_argument("--fuzzer-dir", type=Path, help="the fuzzer, whose formal/ bundles new merges are routed to")
    p.add_argument("--out", type=Path, required=True)
    b = commands.add_parser("build", help="build a head for the run")
    b.add_argument("--repo", required=True, choices=NAMES)
    b.add_argument("--sha", required=True)
    b.add_argument("--valkey-sha", default="", help="for a module: the Valkey commit it builds against")
    b.add_argument("--work", type=Path, required=True)
    b.add_argument("--out", type=Path, required=True, help="the tarball of the build")
    r = commands.add_parser("run", help="walk one merge")
    r.add_argument("--merge", required=True, help="one of plan's merges, as JSON")
    r.add_argument("--heads", required=True, help="plan's heads, as JSON")
    r.add_argument("--unstable", type=Path, required=True, help="the run's unstable build, extracted")
    r.add_argument("--module-head", type=Path, help="for a module merge: the run's build of its head, extracted")
    r.add_argument("--fuzzer-repo", required=True, help="where issues are filed")
    r.add_argument("--fuzzer-dir", type=Path, required=True)
    r.add_argument("--fuzzer-bin", required=True)
    r.add_argument("--tests-url", required=True, help="where the state branch keeps the tests, for the issues")
    r.add_argument("--out", type=Path, required=True)
    r.add_argument("--work", type=Path, required=True)
    m = commands.add_parser("model", help="ask for an update of the bundle a merge touches")
    m.add_argument("--model", required=True, help="one of plan's model jobs, as JSON")
    m.add_argument("--fuzzer-dir", type=Path, required=True)
    m.add_argument("--fuzzer-bin", required=True)
    m.add_argument("--tla2tools", required=True)
    m.add_argument("--out", type=Path, required=True)
    u = commands.add_parser("update", help="fold a run into the state branch and publish it")
    u.add_argument("--remote", required=True, help="the repository whose state branch holds the walk's state")
    u.add_argument("--work", type=Path, required=True, help="where the state branch is checked out")
    u.add_argument("--plan", type=Path, required=True)
    u.add_argument("--results", type=Path, required=True, help="the jobs' tests folders, merged")
    u.add_argument("--models", type=Path, help="the model jobs' folders, one each")
    u.add_argument("--run-url", default="")
    args = parser.parse_args(argv)
    configure_logging()

    if args.command == "plan":
        if not 1 <= args.max <= MAX_JOBS:
            parser.error(f"--max must be 1 to {MAX_JOBS}")
        repo = f"{VALKEY_REPO.split('/')[0]}/{args.repo}"
        state = json.loads(args.state.read_text()) if args.state.is_file() else initial_state(repo)
        planned = plan(clone(repo, args.work / args.repo), repo, state, args.max,
                       "" if repo == VALKEY_REPO else remote_head(VALKEY_REPO),
                       now=datetime.now(timezone.utc).isoformat(timespec="seconds"),
                       scopes=bundle_scopes(args.fuzzer_dir) if args.fuzzer_dir else None)
        args.out.write_text(json.dumps(planned, indent=2), encoding="utf-8")
        log_outcome(logger, logging.INFO, f"{len(planned['merges'])} merge(s) of {repo} to walk, "
                                          f"{len(planned['skipped'])} without a code change, "
                                          f"{len(planned['models'])} model update(s)")
        return 0
    if args.command == "build":
        repo = f"{VALKEY_REPO.split('/')[0]}/{args.repo}"
        build_head(repo, args.sha, args.valkey_sha, args.work, args.out)
        log_outcome(logger, logging.INFO, f"Built {repo} at {args.sha} into {args.out}")
        return 0
    if args.command == "update":
        planned = json.loads(args.plan.read_text())
        now = datetime.now(timezone.utc)
        publish(args.remote, args.work,
                lambda branch: record(branch, planned, args.results, now=now, run_url=args.run_url,
                                      models_dir=args.models),
                f"Walk {planned['repo']}: {len(planned['merges'])} merge(s), {len(planned['skipped'])} without code")
        log_outcome(logger, logging.INFO, f"Published the walk's state of {planned['repo']} on {STATE_BRANCH}")
        return 0

    token = os.environ.get("TARGET_TOKEN", "")
    if not token:
        parser.error("the TARGET_TOKEN env var is required")
    from github import Auth, Github

    gh = Github(auth=Auth.Token(token))
    if args.command == "model":
        job = json.loads(args.model)
        done = model(job, gh=gh, token=token, fuzzer_dir=args.fuzzer_dir, fuzzer_bin=args.fuzzer_bin,
                     tla2tools=args.tla2tools, out=args.out)
        log_outcome(logger, logging.ERROR if done["verdict"] == "error" else logging.INFO,
                    f"formal/{job['protocol']} for {_short(job)}: {done['verdict']}"
                    + (f" ({done['reason']})" if done["reason"] else ""))
        return 1 if done["verdict"] == "error" else 0
    merge = json.loads(args.merge)
    result = run(merge, gh=gh, token=token, publisher=IssueDedupPublisher(gh, marker_namespace=MARKER_NAMESPACE),
                 fuzzer_repo=args.fuzzer_repo, fuzzer_dir=args.fuzzer_dir, fuzzer_bin=args.fuzzer_bin,
                 heads=json.loads(args.heads), unstable=args.unstable, module_head=args.module_head, out=args.out,
                 work=args.work, tests_url=args.tests_url)
    filed = [f["issue"] for f in result["findings"] if f.get("issue")]
    log_outcome(logger, logging.ERROR if result.get("error") else logging.INFO,
                f"{merge['repo']} {_short(merge)}: {result['outcome']}, {result['proven']} of {result['proposed']} "
                f"test(s) reached the change, {len(filed)} issue(s)"
                + (f"; error: {result['error']}" if result.get("error") else ""))
    return 1 if result.get("error") else 0


if __name__ == "__main__":
    raise SystemExit(main())
