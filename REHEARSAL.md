# Fork rehearsal only, do not merge

This branch runs the fix bot on Sarthak's forks: the workflows run in
`sarthakaggarwal97/valkey-ci-agent`, and the target is
`sa97-labs-c/valkey`. Under the one commit that adds this file is the
tree under test. There are two such branches, with the same harness:

| Branch | Tree under test |
|---|---|
| `rehearsal/factory-trial-5` (treatment) | upstream `main` merged with the head of the pull request being rehearsed |
| `rehearsal/factory-trial-5-control` (control) | upstream `main` alone |

The harness is made by `.rehearsal-make_harness.py <treatment|control>`, which
makes the same edits on both trees; the one edit only the treatment has is
marked below. Nothing here is for production. Every line below is one the
production repository does not need.

The fork has no usable GitHub App and no second login. One account,
`sarthakaggarwal97`, is the bot (through the `REHEARSAL_PAT_L3` secret) and the
committer who reviews it.

## Workflows (`.github/workflows/`)

| File | Edit | Why |
|---|---|---|
| `agent-fix.yml`, `agent-fix-ci-issues.yml`, `agent-fix-labelled.yml`, `agent-fix-review.yml`, `agent-fix-comment-poll.yml`, `agent-fix-ci-issue-dispatch.yml`, `agent-fix-labelled-dispatch.yml` (both jobs) | the repository gate names `sarthakaggarwal97/valkey-ci-agent` | the production gate stops every job on a fork |
| `agent-fix-run.yml` (5 steps), `agent-fix-comment-poll.yml` (2), `agent-fix-ci-issue-dispatch.yml` (1), `agent-fix-labelled-dispatch.yml` (1), `test-failure-detector-sweep.yml` (1) | each `actions/create-github-app-token` step is a shell step that hands out `secrets.REHEARSAL_PAT_L3` | the fork has no App; the PAT stands in for every App token |
| `agent-fix-run.yml` | the two App secrets are `required: false` | the callers no longer pass them |
| `agent-fix.yml`, `agent-fix-ci-issues.yml`, `agent-fix-labelled.yml`, `agent-fix-review.yml`, `agent-fix-labelled-dispatch.yml` (upkeep) | `secrets: inherit` in place of the three named secrets | so `REHEARSAL_PAT_L3` reaches `agent-fix-run.yml` |
| `agent-fix-ci-issues.yml`, `agent-fix-labelled.yml`, `agent-fix-labelled-dispatch.yml` (args and upkeep request), `agent-fix-ci-issue-dispatch.yml` (args) | the target repository is `sa97-labs-c/valkey` | the fork is the target |
| `agent-fix-review.yml`, `test-failure-detector-sweep.yml` | the `repo` input defaults to `sa97-labs-c/valkey`; the detector's `TARGET_REPO` fallback too | the fork is the target |
| `agent-fix-run.yml` (plan and publish), `agent-fix-ci-issue-dispatch.yml`, `agent-fix-labelled-dispatch.yml`, `agent-fix-comment-poll.yml`, `test-failure-detector-sweep.yml` | `E2E_BOT_LOGIN: sarthakaggarwal97` | the PAT's user is the bot: its comments, pull requests and claims are read by this login |
| `agent-fix-run.yml` (plan), `agent-fix-comment-poll.yml` | `AGENT_FIX_AUTH_ALLOWLIST: sarthakaggarwal97` | a personal account has no `contributors` team to ask |
| `agent-fix-run.yml` (plan), `agent-fix-comment-poll.yml` | `E2E_ACCEPT_DISPATCHED_DAILY: "1"` | the fork's Daily never runs on schedule, and its failures are planted on `ci-trial/*` branches |
| `agent-fix-comment-poll.yml` | `AGENT_FIX_POLL_TARGET_REPO`, `AGENT_FIX_POLL_AGENT_REPO`, `AGENT_FIX_POLL_REF` (the branch the poller runs from), `AGENT_FIX_POLL_BOT_LOGIN` | the poller reads the fork and dispatches this branch's workflows |
| `agent-fix-labelled.yml` | the `fix` job is not gated on `AGENT_FIX_DISPATCH` | a run started by hand must not need the one switch every other worker shares; the switch stays `false` |
| `agent-fix-labelled-dispatch.yml` | an `upkeep` input, and the upkeep job also runs for `workflow_dispatch && inputs.upkeep` | upkeep runs only on schedule in production, and no schedule fires on the fork |
| `test-failure-detector-sweep.yml` | an `only` input, handed on as `E2E_ONLY` | a run read from upstream holds the failures of other cases too; the one a case is about is filed alone |
| `rehearsal-replay.yml` (new file) | runs `scripts/agent_fix/replay.py` on a runner, with the fix job's isolated account staged by `scripts/agent_fix/job.sh` | the pull request under test adds `replay.py` and leaves it to be run by hand; the control's tree has no `replay.py`, so the workflow is for the treatment branch |
| `rehearsal-failed-job.yml` (new file) | one job that calls `agent-fix-run.yml` with the front door `follow-up` and a request that names a stand-in branch, a run id and a job id | Backport CI Follow-up finds a failure in a sweep pull request's own CI. The rehearsal fixes a job that failed once upstream, which no fork run fails again, so the job is named. `backport-ci-followup.yml` is not changed |

The `schedule:` blocks stay in these files: a schedule fires only from the
default branch. The copies registered on the fork's `main` have theirs
replaced by a comment, so nothing there runs on its own.

## Scripts

| File | Edit | Why |
|---|---|---|
| `scripts/agent_fix/policy.py` | `ORG` is the target's owner, `sa97-labs-c`, when `E2E_BOT_LOGIN` is set (the bot's login is still `E2E_BOT_LOGIN`) | `labelled.py` and `issue_dispatch.py` refuse any repository outside `ORG` |
| `scripts/agent_fix/policy.py` | `is_bot_author` also accepts `E2E_BOT_LOGIN` | the bot's pull requests are the PAT user's |
| `scripts/agent_fix/gate.py` | `_auth_allowlist()` tests for `valkey-io/` by name, not `ORG` | with `ORG` the fork owner the allowlist would be empty inside the fork's own runs; it still dies under `valkey-io/*` |
| `scripts/agent_fix/run.py`, `issue_dispatch.py`, `upstream.py` (`BOT_LOGIN`), `scripts/test_failure_detector/manage_issues.py` | the bot's login is `E2E_BOT_LOGIN` when set | the PAT's user is the bot |
| `scripts/agent_fix/main.py`, `review.py` (`_SCOPE`) | with `E2E_BOT_LOGIN` set, the one repository in scope is `sa97-labs-c/valkey` | the request names the fork, and a request that names `valkey-io/valkey` is refused before anything is read |
| `scripts/agent_fix/engine.py` (`guide_for`) | the fork reads Valkey's guide | the guide file is named for `valkey-io/valkey` |
| `scripts/backport/registry.py` (`get_repo`), `scripts/agent_fix/upkeep.py` | the fork reads Valkey's `repos.yml` entry | the fork is not in `repos.yml` |
| `scripts/agent_fix/issues.py` (`_validate_scheduled_run`) | with `E2E_ACCEPT_DISPATCHED_DAILY`, a Daily started by hand counts as the scheduled one | the fork's Daily never runs on schedule |
| `scripts/agent_fix/review.py` (`not_revisable`) | with `E2E_ACCEPT_DISPATCHED_DAILY`, a fix into a `ci-trial/*` branch is revisable | the bot's fix for a planted failure is a pull request into the planted branch, not the default branch |
| `scripts/agent_fix/review.py` (`_E2E_REPLY_MARKER`, `_marked`, `select_unanswered`, `answer_threads`) | the bot's reply in a review thread starts with `<!-- fork rehearsal: the bot's own reply -->`, and a thread that ends on such a reply is answered | the one-login fallback: the bot and the committer are the same account, so a marked comment is the bot's and an unmarked one is the committer's |

## A failed job read from upstream, and every write kept on the fork

Most cases are a flaky test that failed once in an upstream run. A fork run of
the same job would pass, and a planted failure is another case. So the failed
job is read from upstream, and nothing is written there.

| File | Edit | Why |
|---|---|---|
| `scripts/common/rehearsal.py` (new file) | three rules, below | the run id and job id are the only thing read from upstream, and the bot's own code is not changed to do it |
| `scripts/__init__.py` | `rehearsal.install()` | every process of a run keeps the rules, whatever module it starts in |
| `scripts/backport/ci_followup.py` (`_named_target`, and its call in `plan_request`) | a request with `run_id` and `job_id` is that job on the open pull request from the stand-in's sweep branch, with no search for a failure | the follow-up's own search reads the fork's runs, which do not have the failure |
| `scripts/backport/ci_followup.py` (`plan_request`), `scripts/backport/registry.py` (`get_branch`) | a stand-in branch `t5/<case>-<arm><n>/<release>` is read as its last part, the release branch | the weekly run names its jobs for `9.0`, and `repos.yml` lists `9.0` |
| `scripts/test_failure_detector/main.py` | with `E2E_ONLY` set, the failures the detector found are cut to the one it names (`rehearsal.only_asked`) | see the `only` input above |
| `scripts/agent_fix/upstream.py` (`publish`) | the fix branch of a run on a stand-in is `agent/fix/upstream/<case>-<arm><n>/<digest>` (`rehearsal.tagged`) | the bot keeps one branch a test, and a pull request from it in any state ends the next run of the case |
| `scripts/agent_fix/publish.py` (`_own_words`), **treatment only** | an edit by `E2E_BOT_LOGIN` counts as the bot's own | the pull request under test adds this check, and reads "the bot" as the GitHub App; the control's tree has no such check |

The three rules of `scripts/common/rehearsal.py`. `install()` puts them in
place inside the fork's own Actions runs only (`GITHUB_REPOSITORY` is
`sarthakaggarwal97/valkey-ci-agent`, `RUNS_IN`), on `requests.Session.request`, `urllib.request.urlopen`
and `subprocess.run`:

1. **Read.** A GET of `/repos/sa97-labs-c/valkey/actions/runs/<id>...`,
   `/actions/jobs/<id>...` or `/actions/artifacts/<id>...` that the fork
   answers with 404 is sent again to `valkey-io/valkey`. Its JSON is handed on as the fork's own: the
   repository is named as the fork, and `unstable` as `rehearsal-t5-unstable`
   in `head_branch`. A job's log text is handed on as it is.
2. **Write.** A POST, PATCH, PUT or DELETE to GitHub outside
   `/repos/sa97-labs-c/valkey/` (`TARGET`) and `/repos/sarthakaggarwal97/valkey-ci-agent/`
   (`RUNS_IN`), a GraphQL mutation, and a push by git to a remote that is
   neither of the two, raise `ForkOnly` and stop the run. The target of the
   rehearsals before this one, the fork under `sarthakaggarwal97`, and the
   other two lanes' forks (`LANES`) are refused by name (`NOT_OURS`).
3. **Scrub.** The `title`, `body` and `message` of a write, and the message of
   a commit the bot makes with `-m`, have `valkey-io/<repo>#N`,
   `github.com/valkey-io/<repo>/issues|pull|actions/runs/N` and a bare `#N`
   from 2000 up rewritten as plain words, and `@name` loses its `@`. Markdown
   code is left as it is. In a commit's message every other bare `#N` becomes
   `number N` too, unless N is an issue or pull request of the target that
   the process read or wrote by its number (`note_own`): the target's numbers
   start again from 1, so a number from a log would link someone's item.

A GraphQL mutation is refused because it names no repository. That turns off,
on these branches, marking a draft ready for review (upkeep) and a sweep's
updates of its project board.

## Tests

| File | Edit | Why |
|---|---|---|
| `tests/test_workflow_pinning.py` | six tests that check the App token steps and the production gates carry `@_rehearsal_skip` | they assert what the harness replaces; they run again once the harness is gone |
| `tests/test_agent_fix_issues.py`, `tests/test_agent_fix_review.py` (2), `tests/test_registry.py` | four tests for the harness's own branches | the dispatched Daily, the reply marker, the `ci-trial/*` base, the fork's registry entry |
| `tests/test_rehearsal.py` (new file) | the three rules, the named job, the stand-in's registry entry, the run's fix branch | the write rule is the one thing between a fork run and upstream |

## What the one login cannot show

- "The bot never overwrites a title or a description a person wrote" (the
  treatment's `publish._own_words`). Every edit on the fork is by the one
  login, which the harness has to count as the bot, or the bot's second
  revision would refuse to touch what its first one wrote. So this guard
  always passes here, and cannot be exercised.
- "Only a member's comment is a request": the allowlist is the one login.
- A committer who is not the pull request's author: every comment, review and
  commit is by the same account.

## Undo

The branch is disposable. Nothing of it is on the fork's `main` but the
registered workflow copies; the commit that registers them says how to revert.

## The lanes

Round 2e runs its first fixes in three lanes, one organisation's fork of Valkey each, so that runs of one
case go side by side. This branch is one lane's: its target is `sa97-labs-c/valkey`
(`scripts/common/rehearsal.py`, `TARGET`), and it refuses the other two lanes' forks as it refuses the old
target. The bot writes to the lane with the lane's own token, the secret `REHEARSAL_PAT_L3`, which reaches that
one fork. The comment poller's dispatch token, which is for the repository the run is in, still reads
`REHEARSAL_PAT`: no step uses that one for a write to a lane.

| File | What | Why |
|---|---|---|
| `.github/workflows/rehearsal-seed.yml` (new file; the name is one the default branch already has, so that it can be started) | dispatch-only: one operation of `scripts/common/rehearsal_lane.py` with the lane's token | a person's token does not reach an organisation's fork, so the hand-made writes of a run (the fork's set-up, placeholder issues, a stand-in, an issue copy, a close) go through here |
| `scripts/common/rehearsal_lane.py` (new file) | those operations, each a request to the lane's fork only; a text that holds `@`, `#N` or an upstream name is refused | the same rule as for the bot: nothing written links upstream or notifies anyone |
