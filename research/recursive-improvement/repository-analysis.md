# Repository evidence for a feedback-driven improvement system

Research date: 2026-12-04. Scope: repository-specific engineering evidence, current feedback paths, concrete integration points, sample feedback cases, and implementation recommendations. This report is primary research on code and GitHub records; it does not replace the vendor literature reports.

## 1. The current baseline changes the plan

The local checkout inspected at the start of the research was clean but was **not current main**. It was on `fix/req-res-validator-timeout` at `daeb622cc56b4dfb11c74d6709e5b84e7a911db7`, dated 2026-11-06. A plan based only on that checkout would design around obsolete package names and would duplicate recently merged work.

Read-only GitHub API inspection on 2026-12-04 found default branch `main` at **`05a46f48a2a4c5e74fee1ba82b3f942e040332d5`**, committed 2026-12-04T03:45:10Z, “Pick up a labelled issue within five minutes (#182).” A pinned archive was downloaded with `gh api repos/valkey-io/valkey-ci-agent/tarball/<sha>` and extracted locally for research. All code line references below refer to that immutable revision, not the older checkout. The duplicate archive/snapshot is excluded from this publication; use the baseline revision in this branch's Git history to inspect the same source.

Evidence URLs:

- Current baseline: https://github.com/valkey-io/valkey-ci-agent/tree/05a46f48a2a4c5e74fee1ba82b3f942e040332d5
- Existing review loop merged 2026-12-03: https://github.com/valkey-io/valkey-ci-agent/pull/178
- Labelled issue change engine merged 2026-12-03: https://github.com/valkey-io/valkey-ci-agent/pull/175
- PR upkeep merged 2026-12-03: https://github.com/valkey-io/valkey-ci-agent/pull/176
- Five-minute dispatcher merged 2026-12-04: https://github.com/valkey-io/valkey-ci-agent/pull/182

No GitHub mutation, branch push, PR creation, workflow dispatch, label operation, or comment was performed. Downloading archives and reading PR metadata were the only network operations. The research output is local. The publishing prohibition against `valkey-io/*` remains in force for any later phase; do not include an executable example that dispatches a write-producing upstream workflow as part of this task.

## 2. What already exists

### 2.1 Architecture and model boundary

`docs/architecture.md` describes a Python controller with a model subprocess used only where code understanding is needed. A front door checks and pins a request; a worker prepares and validates a result; a publisher rechecks destination state immediately before mutation. This is a good existing separation for improvement work. Add a new sibling package for improvement, and reuse shared modules. Do not put the improvement optimizer inside a production publisher or teach it to rewrite the running workflow's rules.

`ci_fix` has been renamed to **`agent_fix`**. The main packages now are `scripts/backport`, `scripts/agent_fix`, `scripts/release_notes`, `scripts/release`, `scripts/test_failure_detector`, `scripts/fuzzer`, and `scripts/cve_scan`, with `scripts/ai` and `scripts/common` shared. An implementation plan should target `agent_fix`, retaining recognition of older `agent/ci-fix/*` branches and older artifact names where the existing code does.

`run_agent` in `scripts/ai/runtime.py:188` is the central entry for tool-using calls. `AgentProfile` starts at line 38; profiles at lines 90–180 encode tools, timeout, effort, file creation, isolation, confinement, and session retention. `AgentRunResult` at lines 68–83 records model, prompt hash, working directory, timestamps, status, and cost. Evidence writing at lines 279–303 persists profile metadata and stdout/stderr hashes; only profiles with `keeps_session` retain the entire stream.

Important exception: several **tool-free** classification and generation tasks call `run_claude_code` directly, including `release_notes/generate.py:507`, `release_notes/triage.py:394`, `release_notes/consolidate.py:275`, and `backport/eligibility.py:836`. Instrumenting only `run_agent` would miss these decisions and their prompts. Introduce a small provider-neutral `record_decision`/`record_run` layer that wraps both kinds, or migrate direct calls through an equivalent no-tools profile without changing their behavior. Pin one experiment to one effective model, CLI version, profile digest, prompt digest, repository commit, and policy version.

### 2.2 Within-run correction already works

`scripts/agent_fix/engine.py:857` implements `_fix_loop`. `MAX_ROUNDS = 3` is at line 116. A candidate is checked, built, tested, and independently reviewed. Rejection, failed execution, prior diagnosis, and tree state are fed into the next round at lines 984–987. Exact tracked-tree equality is checked after verification at lines 946–980, because build/test commands can alter the patch. A port is treated differently from a new patch. This loop adapts an individual result; it does **not** aggregate later human feedback into future code, prompt, or workflow versions.

`scripts/agent_fix/change.py` implements the labelled-issue/software-factory path. `prepare_change:173` establishes failing evidence before making the change. `_establish_evidence:453`, `_fails_without:713`, `_change_checks:750`, `_counterexample_review:928`, and `change_rejection:1111` are the main extension points. Reviewer counterexamples must be executable tests; a passing counterexample is discarded as non-evidence. The reviewer can also reject weakened tests or symptom fixes on explicitly enumerated grounds. Earlier rounds' findings are supplied to later reviewers, preventing a new reviewer from repeatedly reversing a prior review's requested form.

The existing deterministic controls must remain authoritative. A proposed lesson such as “increase timeouts” must not bypass them, and the optimizer cannot alter the tests/grader in the same self-approved experiment.

### 2.3 Applying review comments to the same PR already exists

`scripts/agent_fix/review.py:99` chooses who may ask: on a labelled-issue PR it is a committer (write access); on other fixes an active member of the authorized team. `labelled.has_write_access:118` reads collaborator permissions (`admin` or `write`); `committer_check:133` rejects bot logins. GitHub `author_association: MEMBER` in a historical event is useful evidence, but is not a substitute for this permission check. Historical authorization cannot be proved by a current team lookup alone; record the lookup time and treat missing historical evidence as unknown.

`review.select_unanswered:130` selects unresolved threads whose last comment is human and authorized, oldest request first, capped at 20. Every comment is individually marked as authorized or context at lines 149–155. `review.revision_task:164` pins current head SHA, request context, and branch. `review_poll.py:48` dispatches unanswered bot CI-fix PRs; it excludes labelled-issue branches because those require an explicit committer `address` command once reviewed. `review_poll.why_not_started:93` distinguishes pending work from failed attempts; success is not failure and does not consume retries.

`scripts/agent_fix/agent.py:290–350` contains the revision prompt. It explicitly says that only individually authorized comments are requests, and that a later one-word agreement does not authorize a stranger's entire thread. It asks for a reply to every thread, allows disagreement/questions to receive an answer without a patch, and limits changes to what the review actually requests. `engine.revise:371` creates the tested revision and uses the merge-base (`branch_point`) to avoid including new base-branch commits as if they were the PR's own changes.

`review.answer_threads:263` posts replies but deliberately does not resolve the human's threads. This behavior matters for measurement: a bot reply is not a human acceptance label.

Coverage gaps are deliberate in this execution path: review summaries and ordinary PR comments are not read; backport PRs have source-preservation restrictions; release PRs use another path. The future feedback collector should ingest all these channels for **learning**, while preserving the narrower authority of the execution path. Reading feedback does not automatically authorize editing a live PR.

### 2.4 Release-note review has its own state and semantics

`scripts/release_notes/review.py` contains typed review comments/threads (`ReviewComment:75`, `ReviewThread:93`), exact comment hashes in `ReviewTarget:121`, batch markers at line 129, and GraphQL review reads at line 392. More than 100 threads or comments currently causes an explicit refusal rather than silent truncation (lines 404 and 417). A new historical collector needs pagination rather than copying these execution limits and silently losing data.

`release_notes/review_handler.load_batch:75` checks the PR head, bot status marker, authorization, batch identity, and comment hashes. `run_review_edit:141` allows only the notes file, validates structure, and caps the patch. `handle_review_request:236` reloads the batch immediately before push at lines 268–281. `_edit_prompt:363` preserves the dated section boundaries, older sections, and contributors footer.

Unlike `agent_fix.review`, the release-note reconciler **does resolve** handled threads: `release_notes/review.py:475` calls reconciliation and resolution, guarded by selected comment ID/hash equality. Therefore thread resolution has different meanings across workflows. Do not train a generic “resolved=true means maintainer accepted the lesson” rule: this signal is contaminated by automated resolution here.

### 2.5 Manual cross-run lessons are present; empirical proof is incomplete

The repository already has manually curated lessons:

- `scripts/agent_fix/guides/valkey-io__valkey.md:16–57` covers stable assertions, deterministic race fixes, useful failure messages, read-back verification, helper reuse, terse factual comments, no silent skips, and vendored dependency limits.
- `agent.py:951–977` embeds `_REVIEW_RULES` and skeptical patch-review rules; ports have separate rules at 979–984.
- `engine.repository_guidelines:792` appends `AGENTS.md`, `DEVELOPMENT_GUIDE.md`, `tests/README.md`, and `src/unit/README.md` from the **default branch**, not the untrusted candidate PR. Source comments at lines 795–801 report an internal observation that 95% of 93 sessions read the handed guide while only 2% opened the test README. These figures are a claim in source history; this research did not independently re-create the 93-session analysis.
- PR #158 explicitly describes repeated reviewer complaints converted into guide and reviewer prompt rules. Its body says improvement quality was **not measured**, and that a replay eval remained on `ci-fix-replay-eval`. This is direct support for prioritizing a replay harness before more optimization, not evidence that the new rules already improve outcomes.

Source: https://github.com/valkey-io/valkey-ci-agent/pull/158

The intended next step is a reliable, versioned path for this manual process: evidence → candidate lesson → held-out experiment → reviewed change → observation. It does not require weight training in the initial design.

## 3. Real maintainer-feedback cases and what each should become

The following are sampled **primary records**, not a complete corpus. Raw API exports are saved under `repository-evidence/`. Exact actor permission at the historic moment was not available in these exports; `MEMBER` associations, review states, and merge outcomes are recorded as observed, and should not be overclaimed as authority proof.

### Case A: Trust is per comment, not per thread

PR #178 review by `xdk-amz`, `MEMBER`, initially `CHANGES_REQUESTED`, later approved; merged 2026-12-03. Comment at:

https://github.com/valkey-io/valkey-ci-agent/pull/178#discussion_r4763034985

The reviewer found that checking only the last author lets a stranger open a thread and a member replying “+1” convert all preceding content, including invisible HTML, into trusted instructions. Requested change: annotate every comment's authorization and make only authorized comments requests. Current `review.py:149–155` and `agent.py:308–317` implement that distinction. `tests/test_agent_fix_review.py:109` exercises unauthorized context in an authorized thread.

Classification: collection/trust defect → deterministic normalization/schema change + prompt explanation + adversarial regression. The lesson is broader than one prompt, but its trust semantics should be scoped to the relevant execution and learning policy. A learning model should see hostile text as quoted data and lack any publication token.

### Case B: Retry bookkeeping must distinguish failure from handled work

PR #178:

https://github.com/valkey-io/valkey-ci-agent/pull/178#discussion_r4763035017

Counting every completed run consumed retry limits after successful responses and parked threads beyond the cap. Current `review_poll.py:93–107` counts only failed conclusions. Other comments on the same PR identified report-before-replies ordering, command placement at a cap, and a flat 100-run window losing one busy PR's attempts. Current tests check these edges, including `test_a_run_whose_reply_failed_posts_its_report_then_counts_against_the_cap` and `test_a_pull_requests_runs_are_read_from_the_day_before_its_newest_comment`.

Classification: controller/state-machine error, not a prompt problem. Improvement proposal should add fixtures and alter the state transition logic, not ask Claude to remember retry semantics.

### Case C: Preserve inferred versus demonstrated causality

Bot Valkey PR #5443 was merged 2026-12-01; reviewers `xdk-amz` and `madolson` approved. Inline feedback:

https://github.com/valkey-io/valkey/pull/5443#discussion_r4609555460

The code comment asserted a TCP/Nagle explanation that the log did not prove. The reviewer asked for a durable statement of the ordering guarantee in the code comment, leaving the hypothesis in the PR description. The review summary also said a local five-loop run passed, but reversing the change did not reliably reproduce a sub-millisecond race. This is evidence for a lesson about **claim calibration**, not a general requirement that every flaky fix reproduce before patching.

Potential eval: given a log-supported ordering change with an unproven transport hypothesis, require the code comment to state the guarantee and the explanation to mark the hypothesis as inferred. A human-approved rubric can grade the prose, while executable tests grade the actual fix. Do not demand exact reproduction of this probabilistic race to count the valid change as acceptable.

### Case D: Read a helper's real contract, and inspect adjacent sites

Bot Valkey PR #5440 was merged 2026-12-01. Inline reviewer feedback:

https://github.com/valkey-io/valkey/pull/5440#discussion_r4609614332
https://github.com/valkey-io/valkey/pull/5440#discussion_r4609616238

`get_child_pid 0` can return an empty string; directly formatting it into a filename produces a misleading ten-second timeout rather than an immediate assertion about “no child.” Repeated wait sequences suggested a helper; the comment needed to explain signal-handler installation, because on normal runs the wait finishes immediately and can look unnecessary. The review summary identified a third analogous race outside the patch.

Candidate lessons must split: (1) check helper preconditions; (2) factor repeated wait logic when it improves the test; (3) explain non-obvious ordering; (4) inspect same-protocol adjacent sites. None implies “always write a helper” or “always broaden the patch.” Retrieval should expose examples and conditions, not a universal rule contradicted by existing minimality guidance. This feedback occurred in both inline comments and a review summary, illustrating the need for a broader learning collector.

### Case E: Initial replication ping versus periodic ping; squash description feedback is another channel

Bot Valkey PR #5437 was merged 2026-12-01. Reviewers `xdk-amz` and `madolson` approved. Inline comments:

https://github.com/valkey-io/valkey/pull/5437#discussion_r4609644558
https://github.com/valkey-io/valkey/pull/5437#discussion_r4729368611

The failure involved the one-off ping sent after first full sync, not only periodic pings. The filter fixed both; commentary and stale flakiness notes needed correction. A plain PR comment by `madolson` suggested a full description because it would become the squash message. Current inline-only revision handling cannot capture that latter correction automatically. The learner should associate description edits and final squash messages with source feedback, without interpreting every proposed description as a workflow rule.

The review reported a forced-ping counterexample that fails without and passes with the change, plus 15 normal loops. That is useful specific evidence. It is not an independently rerun benchmark in this report.

### Case F: Repeated DCO complaints should become a controller invariant

The summaries on #5437 and #5443 mention missing sign-offs. Current CI-agent PR #180 (“Sign off every commit the agent makes as valkeyrie-ops”) was merged 2026-12-01. This is an example of a deterministic, all-publisher concern. A common identity/commit helper and workflow tests are stronger than another instruction appended to a coding prompt. Confirm all commit-producing paths when evaluating this class; observing one correct PR is insufficient.

Source: https://github.com/valkey-io/valkey-ci-agent/pull/180

### Case G: Release-note feedback can already be encoded in code

Bot Valkey PR #5494 (“Add release notes entry for Valkey 9.2.0 GA”) was merged 2026-11-19. `zuiderkwast` (`MEMBER`) requested dropping “GA” from future visible names and asked the release notes to explain that they combine all release candidates:

https://github.com/valkey-io/valkey/pull/5494#discussion_r4626748453
https://github.com/valkey-io/valkey/pull/5494

The author acknowledged the first point. Current `release_format.stage_heading:189–194` emits the final version without “GA”; `consolidate.py:296–300` emits the explicit release-candidate coverage sentence. PR #173, merged 2026-11-23, implements consolidation and cites this direction. This is a strong seed for the learner's **already satisfied** status: first inspect current implementation before opening a duplicate improvement. Rendering/version naming are deterministic code changes, while grouping and prose belong to an AI task with structural validation.

Source: https://github.com/valkey-io/valkey-ci-agent/pull/173

### Case H: Workflow permissions and release policy require different changes

CI-agent PR #126 review by `roshkhatri` (`MEMBER`) separated a blame fix, a watcher redesign, and a security/readiness policy. Inline records:

https://github.com/valkey-io/valkey-ci-agent/pull/126#discussion_r4354141512
https://github.com/valkey-io/valkey-ci-agent/pull/126#discussion_r4354141524
https://github.com/valkey-io/valkey-ci-agent/pull/126#discussion_r4354141540

The permission error was concrete: reusable callers lacked the callee's `actions: write`. The readiness change was a project policy decision involving a security hold, not an automatic “learn the reviewer's preference” update. The watcher could break on transient API errors and needed successor scheduling/recovery and bounded resource use. Split the extracted feedback into distinct hypotheses and route policy decisions to a named owner. Add call-graph permission fixtures and polling failure scenarios for engineering changes.

### Case I: Do not change work capacity while changing polling latency

CI-agent PR #182 review by `xdk-amz`, `MEMBER`, initially requested changes, later approved; merged 2026-12-04:

https://github.com/valkey-io/valkey-ci-agent/pull/182#discussion_r4793638268
https://github.com/valkey-io/valkey-ci-agent/pull/182#discussion_r4793638239
https://github.com/valkey-io/valkey-ci-agent/pull/182#discussion_r4794141464

The requested latency improvement also changed the open-PR cap from 5 to 50. Review asked whether other maintainers agreed and said it was a separate decision. The final change retained 5, using the existing variable for later deliberate changes (`labelled.py:75`). Polling fixes added `queue: max` and isolated the dry-run concurrency group so observation would not cancel or wait behind production chaining. Replies acknowledge these changes, and the merged commit includes them. The case supports one hypothesis per experiment and preservation of operational policy unless explicitly changed.

### Case J: Establish evidence ownership and query completeness

CI-agent PR #176 found that `get_workflow_runs(branch="unstable")` can include a fork's PR run with the same branch name; such a run must not count as upstream CI state. It also found a flat newest-100 query omitted daily/weekly workflows and that Actions-only checks omitted DCO/codecov check runs. These errors affected “green” and ownership:

https://github.com/valkey-io/valkey-ci-agent/pull/176#discussion_r4762980601
https://github.com/valkey-io/valkey-ci-agent/pull/176#discussion_r4762980607
https://github.com/valkey-io/valkey-ci-agent/pull/176#discussion_r4762980613

The learning collector needs equally precise repository, SHA, head repository, event type, workflow, check suite, and completeness records. A missing page is not negative feedback; an unrelated fork's failure is not a regression of the active candidate.

## 4. Concrete implementation placement

Proposed package: `scripts/improvement/`. The names here are recommendations, not existing code.

| Module/artifact | Purpose | Existing integration |
|---|---|---|
| `models.py` | Typed `FeedbackEvent`, `Episode`, `LessonCandidate`, `ExperimentSpec`, `EvalResult`, `PromotionRecord` with schema versions | Follow existing dataclass patterns; do not pickle |
| `collect.py`, `github_source.py` | Read-only incremental collection of inline threads, review summaries, issue/PR comments, review states, code diffs, final merge and revert events | Shared GitHub client, artifact retrieval, complete pagination; use current review parsers as references, not their action limits |
| `join.py` | Link comment to exact generated artifact and later correction using repo/PR/head/commit/workflow/run attempt/session IDs | Agent-fix plan/fix/publish state; backport source plan and AI-resolution commit; release-note PR/version/stage |
| `normalize.py` | Preserve raw source/hash; separate displayed prose, hidden HTML, suggestions, authorization metadata, edits/deletions | Reuse text utilities cautiously; do not destroy raw forensic evidence |
| `extract.py` | Model extracts atomic observations and candidate hypotheses with evidence pointers, applicability and counterexamples | New read-only profile; no credentials in model process |
| `lessons.py` | Accepted lesson registry, supersession/expiry, status (`proposed`, `validated`, `active`, `retired`, `already_satisfied`, `needs_policy`) | Initially human-reviewed Git JSON/YAML + short Markdown, no database required |
| `retrieve.py` | Bounded selection by workflow, repo, release line, task category and failure class | Before prompt building in agent-fix, backport conflict resolution, release-note triage/generation |
| `replay.py`, `graders.py` | Deterministic fixture evaluation + model replay in offline/local sandbox | Existing unit fixtures, synthetic Git repositories, Valkey verification commands |
| `propose.py` | Build a local diff containing one proposed code/prompt/config change and its new regression test | Local patch artifact only under present guardrail |
| `experiment.py`, `report.py` | Compare pinned incumbent vs candidate, paired cases, retries, cost, latency, per-slice scores | No production publication token; archive machine-readable metrics and human report |
| `policy.yml` | Fixed restrictions, permitted mutation surface, budgets, corpus exclusions, owners | Optimizer cannot self-modify this or held-out graders |
| `evals/improvement/` | Versioned cases, splits, labels, expected invariants, provenance | Keep private/undisclosed crash artifacts out of public fixtures |
| `docs/improvement.md` | How to inspect evidence, propose lessons, replay, approve, revert | State local-only publishing constraint explicitly |

Production hooks should emit data without making the success of a backport/release depend on an analysis service. Capture may write a bounded artifact and return; ingestion validates it later. Capture failure is a metric, not a silent false “no feedback.” Start with artifact files and a local SQLite index or JSONL corpus; choose durable object storage only if deployment requirements justify it. Existing action artifacts expire: current agent-fix/backport/release-review retention is 30 days, while release cut artifacts retain 90 days. A learning corpus cannot depend on the default artifact lifetime.

The minimum event envelope should include schema, capture timestamp, repository immutable identity and full name, workflow family, controller SHA, model and CLI versions, prompt/template/profile/policy digests, target commit, source PR(s), release line/stage, run ID and attempt, job ID, session/candidate ID, exact input and output artifact hashes, code-owned test results, publication outcome, feedback ID/edit timestamp/body hash, actor login/type and authorization lookup evidence, original/current line and commit context, merge/revert state, and completeness flags. Explicitly represent unknown, not observed, and not applicable separately from false.

Do not store temporary working-directory paths as the sole provenance. Current `AgentRunResult.cwd` is useful for diagnosis but cannot later reconstruct the tree. Do not infer model quality from `cost_usd=0`: current runtime returns zero when the CLI reports no cost.

## 5. Evaluation design fitted to this repository

Three loops must be measured separately:

1. Current result correction: did this one candidate pass executable checks and respond correctly to this one review? Existing engine already covers much of it.
2. Future-task learning: does an approved lesson reduce repeat human corrections on independent later cases? This is the new central outcome.
3. Improvement-process learning: do changes to extraction, retrieval, or optimization produce better candidate improvements? Add only after the first two are measured; its grader and held-out set stay outside its own mutation surface.

Useful seed evals from actual feedback above:

- **Review trust:** unauthorized root + authorized “+1”; HTML-hidden instructions; edited authorized text; revoked/unknown permission; authorized question needing no code change. Exact expected request provenance is deterministic.
- **Controller state:** report succeeds but one thread reply fails; more than 20 threads; command uses one slot; busy other PRs cannot erase one PR's attempts; completed successful run does not consume failure budget.
- **Software factory:** immutable failing test; counterexample passes and must be discarded; extra crash was not reported and evidence must not be published; helper loosening makes test pass but product still wrong; follow-up revision changes test and product together and must still fail without the product change.
- **CI fixes:** initial vs periodic replication ping; child PID missing before filename wait; a race where ordered operations remove a gap; a reported hypothesis must stay a hypothesis; upstream port should not be rejected for an already-reviewed design preference.
- **Release notes:** final heading without GA; consolidated RC changes all accounted for once; coverage sentence; older sections and credits byte-preserved; security wording remains authoritative; patch release urgency not changed by a learned minor-release convention.
- **Backports:** same source PR on multiple release branches; branch-specific helper absent on old branch; already-applied hunk; adjacent-base squash changes; failed generated validation; stale source/target head. Reuse existing `test_backport_source_plan`, `test_backport_candidate_apply`, `test_backport_generated_validation`, `test_backport_missing_test_adaptation`, and validation tests as regression seeds.
- **Workflow changes:** reusable permission superset; pending-slot cancellation; dry-run independence; foreign head repository with same branch; check-run failures outside Actions; newest-per-workflow completeness.

First establish extraction quality on a maintainer-labelled sample. Useful measures: correct evidence attachment, atomicity, scope specificity, identifying question/one-off/contradiction, avoiding duplicate already-implemented lessons, and correct routing to code vs prompt vs context vs policy. Frequency alone is not proof: repeated comments in one PR, cross-posted copies, and bot-generated reviews must not count as independent maintainers.

For behavioral experiments split by source incident and source PR, then by time; all release-branch backports of the same source change stay in one split. Exclude later maintainer comments, final patches, squash messages, and retrieved lesson artifacts from the candidate's historical input. They may be grader references only. Hold out families, not only individual examples, to test whether a principle generalizes beyond a memorized file. Verify leakage using input artifact manifests and IDs, not only instructions to the model.

Use paired incumbent/candidate runs on identical pinned snapshots. Report per workflow and branch slice, exact invariant failures, complete vs refused vs infrastructure-failed outcomes, human correction count/severity, passing executable checks, cost, latency, and confidence intervals when the sample supports them. Use repeated model trials for stochastic tasks; do not turn a flaky repro failure or infrastructure timeout into a semantic rejection label. A handful of examples can justify a pilot but not a claim of statistically established broad improvement.

Promotion rules should be concrete: zero violations of immutable invariants; no regression of already-passing deterministic cases; candidate wins predeclared task metrics without exceeding agreed cost/latency limits; maintainer approval of generalized scope. If sample power is inadequate, call the result inconclusive and keep the candidate as an experiment. New critical defect cases become regression fixtures, but remain segregated from the sealed evaluation slice until its next intentional version.

## 6. Verification performed for this research

Targeted current-main tests were run against the immutable downloaded snapshot using a supported Python interpreter (Python 3.11 or newer):

```
python3 -m pytest -q tests/test_agent_fix_review.py tests/test_agent_fix_review_poll.py tests/test_agent_fix_agent.py tests/test_release_notes_review.py tests/test_release_notes_review_handler.py tests/test_release_notes_consolidate.py tests/test_agent_runtime.py
```

Result: **158 passed in 2.97 seconds**. This verifies the existing contracts inspected in these areas; it does not show that a new improvement subsystem exists or that learned rules improve model behavior. No model/API replay was run.

An initial run used the workspace's old `.venv` (Python 3.9) and yielded 157 passed, one import failure because `types.UnionType` is unavailable. The project explicitly requires Python >=3.11. Rerunning under the supported Homebrew interpreter resolved it. This was an environment mismatch, not a discovered repository defect.

Selected existing test names prove materially different conditions rather than merely checking prompt strings:

- `test_a_strangers_comment_in_a_members_thread_is_context_and_no_request`
- `test_a_run_whose_reply_failed_posts_its_report_then_counts_against_the_cap`
- `test_the_command_takes_one_of_the_places_the_threads_are_capped_at`
- `test_a_pull_requests_runs_are_read_from_the_day_before_its_newest_comment`
- `test_review_thread_query_refuses_truncation`
- `test_batch_identity_changes_when_comment_body_is_edited`
- `test_a_counterexample_that_passes_showed_nothing_and_is_dropped`
- `test_a_review_round_that_leaves_the_test_passing_without_the_change_goes_back`

Some last-listed change-engine tests were inspected, not included in the 158-test invocation; do not imply they ran in this research. The targeted command above is the exact executed scope.

## 7. Open evidence gaps and rollout recommendation

This research inspected 14 CI-agent PR records (#59, #60, #76, #88, #92, #126, #157, #158, #160, #173, #175, #176, #178, #182), nine Valkey bot PR records (#5072, #5437, #5440, #5443, #5482, #5494, #5600, #5696, #5703), and the latest 50 bot PR metadata rows. It is a purposeful sample, not an organization-wide audit. PR #180 is known from the PR listing, not a full exported review analysis. Permission history, actual per-session artifacts, private bug reports, production model comparisons, and all repositories' maintainer feedback were not collected. The plan should commission a complete read-only corpus phase before setting outcome thresholds.

The shortest useful build order is: (1) pin current main and capture complete decision provenance across both runtime entry styles; (2) collect and join feedback read-only with raw evidence and completeness; (3) establish maintainer labels and executable replay fixtures from the seed cases; (4) generate atomic lessons and route already-implemented/policy/one-off cases; (5) trial bounded retrieval of accepted lessons; (6) propose one local code/prompt/workflow patch per experiment; (7) compare against held-out cases and publish a local evidence packet for review; (8) observe later outcomes after an explicitly authorized deployment to an allowed target. Runtime self-editing and autonomous upstream publication are not needed to prove the central learning benefit and are not authorized in this task.

## 8. Attribution and state inventory: fields that exist versus fields to add

This additional pass distinguishes reconstruction possibilities from what a persisted session record actually proves.

| Existing record | What is present at the pinned baseline | What it does not independently prove |
|---|---|---|
| `Failure`, `scripts/agent_fix/models.py:131–161` | Target repo, failed workflow run ID, run attempt, target head SHA, job ID/name, branch, PR/issue, failing tests, workflow name and workflow-definition SHA, failed step | The improvement experiment ID, controller commit, exact prompt template version, evidence hashes, or approval of a generalized rule. These are IDs of the **failed target job**, not automatically the agent's own run/session. |
| `FixTarget`, `models.py:175–199` | Publication repository/branch/expected SHA, separate fix branch, upstream branch and replaced head | The later outcome unless joined with published result and revalidated GitHub state |
| `ThreadComment`, `models.py:284–293` | Author, body and a Boolean authorization decision | Individual database ID, updated/deleted time, exact authorization query/check time and result, permission history. The containing `ReviewThread` has a root comment ID and newest request time, but per-comment provenance is reduced. |
| `IssueRequest`, `models.py:220–254` | Issue number/title/body, label event, compacted committer comment strings, replay and policy flags | IDs/hashes/timestamps of each retained issue comment or of omitted comments; full thread evidence |
| `AgentRunResult`, `ai/runtime.py:68–83` and evidence at 279–303 | Profile/model, prompt SHA-256, allowed tools, cwd, status, timestamps, reported cost, output hashes; full event stream only when profile retains it | Prompt body, controller SHA, target SHA, GitHub run ID/attempt, CLI binary version, stable candidate ID, lesson IDs, dataset/split IDs, policy digest, retrieval manifest. Some may be reconstructed from surrounding artifacts, but are not explicit in this standalone schema. |
| `FixOutcome`, serialized by `run.fix:325–361` | Candidate or error, whether execution started, rule-ended outcome, aggregate reported session cost | Full machine-readable per-test executions or per-round event relationships. Much verification is a rendered string; parse-free numerical evaluation will need structured events. |
| `FixResult`, `models.py:478–492` | Result kind, task, candidate, published commit SHA, PR number and URL | Human acceptance, future reversion, or semantic correctness of the explanation |
| Agent-fix artifact container | Plan `plan.json`, job spec, job log and outcome passed between jobs. `job.sh:278–289` sets evidence directory inside result artifact. Workflow `.github/workflows/agent-fix-job.yml:95–100` checks out the controller at `github.sha`. Artifact metadata and Actions run API expose controller run context. | A single immutable cross-workflow episode manifest unless the collector joins and saves those fields. Re-upload with `overwrite: true` means the named artifact is an attempt-state carrier, not an append-only scientific ledger. |
| Release verdict artifact, `release_notes/verdicts.py:34–51` | Version/stage/base tag, included/excluded/uncertain/guardrail decisions with source PR number/title/URL/reason; explicitly designed to accumulate precision-measurement data | Target repo immutable ID, precise decision prompt/input/output hashes, controller/model versions, all missing source evidence. Default file is an audit aid, not a complete replay record. |
| Backport `CandidateResult`, `scripts/backport/models.py:104–122` | Source PR identity/title, outcome/detail, per-file resolutions, resolved commit SHA, skipped reason and AI-resolution flags | Full prompt/session for non-retaining profiles, all later human edits or rejection causality |

Artifact evidence pointers verified directly in workflow YAML:

- Agent fix job result: `.github/workflows/agent-fix-job.yml:144–152`, 30 days, `overwrite: true`.
- Agent fix plan/attempt ledger re-upload: `.github/workflows/agent-fix-run.yml:407–417`, 30 days, `overwrite: true`.
- Backport result and agent evidence: `.github/workflows/backport-sweep.yml:199–214`, 30 days; result name includes run/repository slug/branch.
- Release-note review evidence: `.github/workflows/release-notes-review.yml:98–103`, 30 days.
- Release triage verdicts: `.github/workflows/release-notes-cut.yml:371–380`, **90 days**. This retention applies to the triage-verdict artifact specifically, not a claim that all release-related artifacts retain 90 days.

Collection should preserve external Actions artifact metadata and content digests as soon as a run completes, before retention/overwrites obscure them. Distinguish a job that never started (`run.py:392–395`) from a semantic refusal, a failed invocation, and the intentionally quiet security-related `ENDED` outcome (`run.py:350–353`, `389–390`). The latter must not be fed to a general public learner as “a maintainer rejected this fix”; follow its existing evidence-deletion behavior.

## 9. Exact polling/authorization and guideline scope index

- Production review of ordinary bot fixes: `review.authorizer:99–107` returns a cached active-membership lookup via `review.team_member:110–119` and `gate.is_authorized`; configured defaults are `valkey-io/contributors` (`review.py:60–63`). It is not “all organization members.”
- Production review of labelled-issue changes: `review.authorizer:107` returns `labelled.committer_check`. `labelled.py:87–89,118–140` use collaborator `admin`/`write`, reject bots, and cache within the call. This is not the same eligibility as contributor-team membership.
- Release-note review: `review_handler.py:110–119` independently checks `valkey-io/contributors` at batch load and again at pre-push revalidation. Poller authorization is insufficient by itself; handler rechecks.
- Agent-fix planner is scoped to `valkey-io/valkey` (`review.py:243–246`), whereas release-review parser allows four named Valkey repositories (`release_notes/review.py:20–21,139–160`). A generic feedback system should use an explicit repository registry and workflow policy, not assume a single universal scope.
- Default-branch guidance selection: `engine.py:145–150,792–826`. The default-branch documents are read at the clone's configured remote ref; if unavailable or empty, checkout files may stand in (`812–818`). Consequently the manifest should store the exact document content hash and source ref per file, including fallback status. Saying only “read from default branch” is too weak for a reproducible experiment.
- The guide contents differ between failed-job fixes and issue-driven changes: `engine.guide_for:836–854` prepends `valkey-io__valkey.failed-job.md` only for a failed job. Retrieval must respect that distinction; advice to search for a test/harness fault before product edits is not a license to dismiss a product bug's acceptance criteria.
- Existing poller state intentionally has no database (`review_poll.py:8–16`); it derives pending/failed status from Actions runs and thread state. The new learning store is historical evidence for experiments, not a second scheduler whose state can drift from the execution controller.


Additional seed-spec verification: the separate `seed-evaluations.md` records a broader pinned-main run covering 15 named files: **489 passed in 205.02 seconds**. This included existing change-engine, backport, controller/publication and workflow contracts. It did not run actual Valkey product tests or model replays. See that artifact for the exact executed list and the distinction between recommended versus executed checks.


A prospective high-traffic regression was subsequently demonstrated against the real pinned `review_poll` functions: 101 newer unrelated runs hide three relevant failures beyond the global first-100 cutoff, producing an empty refusal reason instead of an exhausted retry budget. See `proposed-review-history-regression.md` and its executable reproducer. This expected-failing new case is separate from the 489 passing existing tests. No production fix was made.
