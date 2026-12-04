# First unimplemented candidate: complete review retry history

This is a locally reproduced controller defect and a proposed fix specification. No production source was edited. It is a concrete candidate for the planned improvement loop, not an implemented fix or a production incidence claim.

## Evidence and provenance

- Controller baseline: `05a46f48a2a4c5e74fee1ba82b3f942e040332d5`.
- Inspected source: `scripts/agent_fix/review_poll.py`; SHA-256 `ab2bfdcb71c8492b12795e0e8246a2e3b4169e2c6ea19bc43d4dcce86e93f625`.
- Motivating human feedback: CI-agent PR #178, comment `4763035059`, `xdk-amz`, December 2, about the global newest-100 window losing a particular PR's attempts. Source: https://github.com/valkey-io/valkey-ci-agent/pull/178#discussion_r4763035059
- Existing reviewed change adds a created-date filter. Current test `test_a_pull_requests_runs_are_read_from_the_day_before_its_newest_comment` checks the query argument; it does not supply enough interleaved runs to demonstrate completeness.

Current `poll_once` at lines 80–81 reads a global workflow history and then filters by the PR's display title. `_recent_runs` at lines 126–142 takes the first `_MAX_RUNS=100` results with `itertools.islice`. Its date floor does not reduce unrelated newer traffic that is inside the same floor. If the PR's relevant failed runs are beyond those 100 rows, `why_not_started` sees none and permits another retry.

## Executed reproducer

Run locally under Python >=3.11:

```
python3 research/recursive-improvement/proposed-review-history-regression.py
```

Run from the repository root, with the repository dependencies installed under Python 3.11 or newer. The script defaults to this checkout; `--source-root /path/to/checkout` selects another inspected source tree. It verifies the baseline `review_poll.py` hash before importing it.

This prospective regression deliberately **fails on the pinned baseline**, exit status 1. It uses an in-memory fake workflow response and invokes the real pinned `_recent_runs` and `why_not_started`. It makes no network call and does not dispatch, comment, push or alter source.

Input: 101 newer successful runs for other PRs, followed by three failed runs for PR 5440. All 104 rows occur after the selected thread's request and inside the created-date query's window. Distinct IDs preserve their identities; response order is newest first.

Observed:

```json
{
  "input_run_count": 104,
  "history_returned": 100,
  "relevant_failed_runs": 3,
  "relevant_failed_runs_visible": 0,
  "observed_refusal_reason": "",
  "observed_dispatch_allowed": true,
  "expected_refusal_reason": "3 attempts since the last comment ended without an answer",
  "expected_dispatch_allowed": false
}
```

The full command output, source hash and expected assertion failure are saved in `proposed-review-history-regression-output.txt`. This reproducer is **not included in the 489 passing existing tests**. Those passing tests remain accurate; their coverage does not include this prospective invariant. The synthetic fixture proves algorithmic behavior under stated traffic conditions; it does not establish that live production has reached this traffic pattern.

## Proposed focused change

1. Replace a bare truncated list with a typed history result containing `runs`, `complete`, declared scope/time floor, pages/rows read, oldest observed time and a reason if incomplete.
2. Consume workflow-history pages through the declared request boundary, retaining the PR identity/title information. Do not truncate globally and then treat the matching empty subset as complete. GitHub's existing workflow-runs API must be checked for actual supported filters; do **not** assume it supports a server-side display-title/PR-number filter.
3. Bound pages, elapsed time and API calls. If a rate limit, read error, configured cap or server-side search bound prevents proving the relevant history complete, defer that PR with a specific `history_incomplete` reason. A known in-flight run or already-observed exhausted budget can safely defer immediately, but a partial empty/low-count result cannot authorize another dispatch.
4. Preserve the existing meaning of retries: successful handled batches do not consume failure attempts; the newest authorized request resets its retry window; other PRs' runs never consume the budget.
5. Check queued/running work over a sufficiently wide declared window. If a time floor is used to exclude an earlier in-flight run, tie it to a verified maximum run lifetime and retain that assumption in the history result. Otherwise read relevant active runs separately with completeness.
6. Avoid rereading the same global pages for each PR: build a bounded per-pass cache/index, or share a complete history snapshot for an explicit window. Cache incompleteness too; never convert a failed refresh into a fresh complete empty list.

The allowed patch surface is `scripts/agent_fix/review_poll.py` plus regression tests and the smallest necessary shared type/helper. It does not need changes to model prompts, retry cap, authorized-team policy, publication tokens or production workflow capacity. The optimizer must not simply raise `_MAX_RUNS` from 100 to another constant: that moves the failure boundary without making completeness true.

## Acceptance cases

- With the exact 104-row fixture and enough read budget, the complete history contains all three relevant failures and dispatch is refused.
- With a budget that stops after the first 100 rows, the result is incomplete and dispatch is deferred, even though zero matching failures were seen.
- With only one relevant failure and a complete history, the next attempt is allowed under the existing two-attempt limit.
- With the same one visible failure but incomplete history, dispatch is deferred because another failure may be hidden.
- A complete history of successful handled runs does not exhaust the failure budget; remaining threads can proceed.
- Another PR's in-progress run does not block this PR; a matching queued/running run does.
- A new authorized comment creates the existing new request boundary; prior failures outside it do not exhaust its budget.
- Page-boundary duplicates do not double-count the same run ID/attempt, and failed page reads retain an incomplete outcome.
- High traffic on another PR cannot erase attempts from a per-pass cache; a current request outside the cache's scope forces an explicit further read or deferral.
- Existing `test_agent_fix_review_poll.py` and `test_agent_fix_review.py` remain green.

The final case wrapper should compare incumbent B and candidate C on identical frozen histories. Freeze the evaluator outside the candidate tree. Keep `ci-agent/178/review-dispatch-state` and its interleaving variants in one data split. The current reproducer is a development seed, not a hidden held-out case. A new held-out variant should vary the number/order of unrelated runs, partial reads and request times while preserving the invariant.

## Decision packet expected from the future implementation

The local packet should contain the source feedback revision, this reproducer and input fixture hashes, B failure, C pass/defer outcomes, existing regression results, actual API query/pagination behavior, measured request count/runtime, candidate diff and rollback parent. A reviewer should be able to confirm that the change restores bounded retry behavior without changing who can request work or permitting unbounded history reads.
