# Implementing feedback-driven improvement in valkey-ci-agent

Prepared December 4, 2026. Baseline: upstream `main` at `05a46f48a2a4c5e74fee1ba82b3f942e040332d5`. This is an implementation plan backed by inspected code, real maintainer feedback, and the accompanying source ledgers. Proposed modules and interfaces below do not exist yet.

Build a recurring engineering loop that turns maintainer corrections into evidence, regression cases, and tested changes to workflows, code, tools, and prompts. Each accepted change becomes the baseline for the next cycle. The first implementation should produce local patches and evidence packets, with a small amount of human labeling and review at the points where project intent must be decided.

The important prerequisite is a replayable evaluation system. The repository already revises individual PRs and already contains manually accumulated reviewer lessons. More automatic instruction writing without a way to measure the resulting behavior would extend an unmeasured process.

All work in this research was local or read-only. The user’s prohibition on GitHub writes to `valkey-io/*` applies to implementation and experiments too. The proposed tools default to local output and refuse GitHub mutation. Any later publishing work requires an allowed alternate target or a local patch workflow under that guardrail.

## 1. How to navigate the evidence

Read this plan with:

- `repository-analysis.md`: pinned source paths and line numbers, current behavior, real comments, attribution gaps, and the exact existing tests run.
- `seed-evaluations.md`: historical cases translated into executable evaluation specifications, with limits on what the historical evidence proves.
- `data-contracts.md`: record formats, validation rules and examples.
- `anthropic-research.md` and `openai-research.md`: individual sources, publication/retrieval dates, reading scope, implications and caveats.
- `other-research.md`: Google DeepMind, Microsoft, AWS, LangChain, ACE and GEPA.
- `research-method.md`: corpus discovery, counts, exclusions, retrieval gaps and limits of the research.

The most directly matching sources are OpenAI’s **Building self-improving tax agents with Codex** (O02); Anthropic’s **How Warp builds self-improving agents on Claude** (A15), **How the Claude Code team thinks about verification** (A01), **Automating eval design and hillclimbing with Claude** (A02), **A harness for every task** (A33), and **Migrating our Messages API to Rust** (A44). Together they cover expert corrections, trace-backed findings, rule proposals, counterexamples, measured iteration and reviewed adoption.

The sources support the mechanism. The particular schema, schedules, starter dataset sizes, budgets and delivery order below are design recommendations for this repository, not vendor requirements or demonstrated Valkey performance.

## 2. Start from the current repository

The local `valkey-ci-agent` checkout is a November 6 branch at `daeb622…`. Current upstream was inspected separately through a pinned December 4 snapshot. The implementation should begin from the pinned current baseline, then revalidate paths against whichever later revision is chosen.

| Existing capability | What to reuse | What remains to build |
|---|---|---|
| `scripts/agent_fix/engine.py` | Bounded candidate/test/review loop, tree verification, revision support | Cross-run attribution, experiment manifest, structured evaluation results |
| `scripts/agent_fix/change.py` | Labelled-issue acceptance evidence, fail-without-change check, executable reviewer counterexamples | Feedback-derived future-task experiments |
| `scripts/agent_fix/review.py` and `review_poll.py` | Authorized inline-thread revision, per-comment trust, retries | Learning from summaries, plain comments, final edits, post-merge corrections and reverts |
| `scripts/agent_fix/guides/` and `_REVIEW_RULES` | Existing curated conventions | Provenance, measurable value, scope, expiry and retirement |
| `scripts/ai/runtime.py` | Profiles, model invocation metadata, prompt/output hashes and some retained sessions | Complete decision recording, including tool-free calls |
| `scripts/release_notes/review*` | Pinned batches, hashes, authorization, scoped edits and pre-push revalidation | Outcome-aware learning without treating bot-resolved threads as human acceptance |
| Backport planning and validation | Source lineage, branch-specific adaptation, validation boundaries | Historical replay and lessons scoped to release lines |
| Existing artifacts and release verdicts | Useful raw evidence | Durable capture before expiration, cross-workflow identity and completeness |

Two details materially change the design:

1. Tool-free calls in release-note generation/triage/consolidation and backport eligibility bypass `run_agent`. Capturing only the shared tool-using runtime would omit important decisions.
2. Ordinary review revisions leave human threads unresolved; release-note reconciliation can resolve threads automatically. A common collector must preserve the actor and mechanism behind resolution.

The existing architecture is suitable: Python pins facts and enforces boundaries; the model reads and proposes; code validates and prepares a result. Add a sibling `scripts/improvement/` package with the same separation.

## 3. Define the three cycles

### The task cycle

A backport, issue change or release note is generated, checked, reviewed and corrected. Existing code implements much of this. Later human feedback may cause another revision. Measure this cycle’s result, but avoid adding another independent task scheduler.

### The improvement cycle

After sufficient evidence is available, a separate job:

1. Collects feedback and run artifacts.
2. Joins each correction to the artifact and workflow version that produced it.
3. Separates a one-off correction from a reusable hypothesis.
4. Checks whether current code already satisfies the lesson.
5. Creates a regression case and a legitimate counterexample.
6. Proposes a focused code, tool, workflow or instruction change.
7. Executes incumbent and candidate on pinned cases.
8. Produces an evidence packet for review.
9. After an authorized adoption, observes future tasks and feeds their outcomes back into collection.

This is the main deliverable to implement. A lesson is not active merely because a model wrote it.

### Improving the improvement process

Once the first cycle produces useful measured changes, its extractor, retriever, case builder and proposal process can become experiment subjects. For example, compare two extractors on maintainer-labeled feedback, or two retrieval strategies on downstream task success.

Keep those experiments separate from ordinary workflow changes. A candidate that changes the extractor cannot redefine its grading rubric or relabel the test set. Changing the evaluator is a distinct reviewed experiment measured against frozen human calibration data.

This gives the recursive part an observable meaning: accepted changes improve future work, and later experiments can improve how those changes are discovered. It does not require model weight updates.

## 4. The proposed architecture

```mermaid
flowchart TD
    Runs["Production runs and generated artifacts"] --> Capture["Versioned decision and outcome artifacts"]
    GitHub["Read-only GitHub feedback and history"] --> Collect["Collector with pagination and completeness"]
    Capture --> Collect
    Collect --> Episodes["Episodes: correction + exact run + later outcome"]
    Episodes --> Extract["Extract and challenge atomic lesson candidates"]
    Extract --> Route{"Disposition"}
    Route --> Archive["One-off, duplicate, already satisfied, uncertain"]
    Route --> Policy["Project policy decision"]
    Route --> Cases["Regression case + safe counterexample"]
    Cases --> Proposal["Focused candidate patch"]
    Proposal --> Replay["Fresh incumbent and candidate executions"]
    Frozen["Frozen graders, cases, policy and environment"] --> Replay
    Replay --> Packet["Local patch and evidence packet"]
    Packet --> Review["Maintainer/engineer review"]
    Review --> Baseline["Accepted version after authorized adoption"]
    Baseline --> Runs
```

Use files and Git for accepted artifacts, with SQLite as a rebuildable local index over collected evidence. A vector database, new always-on service or agent framework migration is unnecessary for the initial version. Start with exact metadata filtering and text search; add semantic retrieval only if measured recall is insufficient.

Keep four stores distinct:

| Store | Contents | Mutation model |
|---|---|---|
| Evidence | Raw feedback revisions, artifact manifests, observable actions, diffs, test results | Append immutable revisions; tombstones and redaction events are separate |
| Derived observations | Joined episodes, diagnoses, extracted claims and confidence | Versioned derivations referring to source hashes |
| Accepted lessons | Scoped, reviewed instructions and examples | Reviewed Git changes with supersession and retirement |
| Experiments | Candidate ancestry, frozen spec, fresh traces, per-case results, decisions | Immutable run records; later decisions append |

A model can propose changes to derived observations and lessons. Code validates IDs, scope, references, allowed operations and patch destinations. Raw evidence is never silently overwritten by a model summary.

## 5. Capture enough evidence to reproduce a decision

### Record every decision path

Introduce `scripts/common/decision_record.py` with a narrow capture API. Integrate it with `run_agent` and all direct `run_claude_code` sites. Avoid changing prompts or model behavior in this first patch; establish attribution first.

The record should identify:

- The controller commit, workflow-definition digest, run ID, run attempt and job identity.
- The target repository’s immutable ID and current name, base/head commits, branch, PR/issue and task kind.
- Source PRs and merge commits for backports; version, release stage and base tag for notes.
- A unique episode, candidate, decision and parent-decision ID.
- The resolved model identifier, provider, CLI version, profile, effort and effective tool permissions.
- Exact prompt/template hashes and recoverable redacted prompt content or component references.
- Input manifests, retrieved lesson IDs/versions, repository-guidance document hashes and their actual source refs.
- Structured test commands, environment, before/after tree hashes, exit status and output artifact hashes.
- The generated patch, publication outcome, later feedback and eventual outcome when observed.

The existing `Failure.run_id` identifies a failed target job. It must not be reused as if it were the agent’s own session ID. Cost reporting must distinguish missing from zero; today zero can mean the CLI reported nothing. Model aliases are insufficient for a reproducibility claim when the provider does not expose the resolved version: record the uncertainty.

Capture should be bounded and independent of the analytical job. Failure to save optional learning telemetry should not cause a release or backport to fail. It must create a visible `capture_incomplete` outcome so analysis cannot misinterpret missing evidence as a successful uncorrected run. Existing execution authorization and validation remain required independently of this telemetry.

### Retention and access

Current agent-fix, backport and release-review artifacts generally retain 30 days; release triage verdicts retain 90 days. Some artifacts use overwrite semantics. Export relevant completed-run artifacts and their metadata before expiry into a durable, content-addressed local corpus. Preserve run-attempt identity; an artifact name is not an immutable ID.

Start with public repository/code/log material. Existing intentionally quiet or deleted security-related evidence must retain its exclusion semantics. Never resurrect erased sessions into a general learning corpus. Keep evidence outside model-writable checkout directories and do not provide GitHub credentials to extraction or proposal subprocesses.

## 6. Collect all useful feedback without enlarging execution authority

### Collection scope

For bot-generated work, collect:

| Channel | Why it matters |
|---|---|
| Inline review comments and complete thread history | Local correction, discussion and disagreement |
| Review summaries and submitted review state | Findings outside the diff, overall acceptance or unresolved concerns |
| Ordinary PR comments | Squash descriptions, policy clarification, follow-up and post-merge correction |
| Issue acceptance criteria and committer clarification | Software-factory intent and changes to requirements |
| Bot revisions and human commits | What actually changed after feedback |
| Merge/squash commit and final artifact | Observed end state, with uncertainty about individual comment disposition |
| Reverts and linked follow-up bugs | Delayed negative evidence |
| CI/build/check outcomes | Independent execution evidence and infrastructure failures |

Collect comments on `valkey-ci-agent` itself as well as on its generated PRs in configured target repositories. Maintainer corrections to the workflow implementation are a particularly direct source of code-level lessons.

Use a registry of explicit repository identities and workflow families. Branch naming or bot authorship alone is insufficient to establish that a PR came from a particular agent version.

### Incremental algorithm

Use updated-time watermarks with an overlap window and immutable event revision keys. Advance a page/collection cursor only after successfully persisting its page. Re-read open and recently completed PRs, then periodically rescan the historical window for edits, reverts and late comments.

Fetch every page of reviews, comments, threads, commits and workflow evidence needed for the declared collection scope. Persist a completeness record per endpoint. Hitting a rate limit, missing artifact, deleted source or pagination boundary yields `partial` or `unknown`, never an empty negative label.

A suitable revision key is `(repository_id, source_kind, source_id, updated_at, body_sha256)`. A derived episode should refer to exact revisions, not mutable URLs alone. Retain original and current line/commit positions where supplied; out-of-date inline comments can still be valid learning evidence.

### Trust and interpretation

Normalize each comment independently. Preserve raw body/hash, displayed text, suggestions, hidden markup, author identity, actor type and authorization evidence. An authorized “+1” does not make another author’s entire thread trusted. Current membership also does not prove historical authority.

Treat all comment text as evidence to interpret. Current authorization determines whether a live action can be requested under existing workflow policy; a separate reviewed learning policy determines whose feedback can establish a durable convention. Historical `MEMBER` association is useful context, with an explicit uncertainty field.

Preserve the difference between contributor-team authority, committer write/admin authority and release-policy ownership. A learned convention cannot grant broader permissions or change who may request a release.

The collector’s broader visibility does not cause it to revise more live PRs. It reads summaries and plain comments for learning; the existing execution routes retain their own gates.

## 7. Build episodes and label outcomes carefully

An episode is one workflow attempt and its subsequent correction/outcome history. It should answer: what task was attempted, with which exact controller/model/context, what was produced, what a maintainer objected to, what changed, and what remains unknown.

Join by exact repository, PR/head, run/attempt, artifact and commit identities. If only a probable link exists, retain it as a hypothesis and exclude it from causal improvement claims.

Use separate dimensions:

| Dimension | Example values |
|---|---|
| Feedback intent | bug, requirement clarification, convention, preference, question, praise, policy decision, no-action explanation |
| Scope | instance, file/subsystem, repository, workflow, release line, shared controller |
| Failure mechanism | missing context, wrong source, reasoning error, ambiguous tool, orchestration/state, validator gap, infrastructure, authority |
| Correction disposition | implemented, partially implemented, rejected as wrong, intentional behavior, unimportant, unanswered, unknown |
| Outcome evidence | human confirmation, independently checked artifact, merged without comment-level proof, bot reply, bot resolution, reverted |
| Lesson status | proposed, needs evidence, needs policy, one-off, duplicate, already satisfied, experiment ready, validated, active, superseded, retired |

Do not infer acceptance from a bot reply, resolved thread, merge, silence or passing model review. Preserve these as observed events with their actor.

This matters in the real sample. Release-note PR #5494 has feedback after merge. In Valkey PR #5437, the sampled initial-versus-periodic-ping comment correction does not appear in the inspected merged code comment. A merged PR therefore cannot label all its feedback “implemented.” Conversely, a correction may be valid even if its original proposer never returns to mark it accepted.

Split long reviews into atomic observations. “Fix permission inheritance, redesign polling, and change release readiness” is three different changes with different owners and evaluation methods. Keep related observations linked without combining their authority or evidence.

Count independent incidents, not comment volume. Ten replies on one PR, copied comments on several release branches and repeated bot findings are not ten independent demonstrations.

## 8. Turn an observation into the right kind of change

### Extraction and challenge

Give the extractor a bounded episode and the current relevant implementation. Require a structured output containing:

1. The observed behavior and precise source evidence.
2. The desired behavior, distinguishing direct reviewer instruction from inference.
3. A causal hypothesis, with alternative explanations.
4. Applicability conditions and examples where the rule must not apply.
5. The proposed destination: code, tool contract, workflow, scoped guidance, prompt, evaluator, or project policy.
6. A regression case and a safe counterexample.
7. Any evidence or policy decision still missing.

Use an independent read-only challenge pass for experiment-ready lessons. Its job is to find contrary evidence, duplication, scope errors and an existing implementation. Parallel review helps when hypotheses are independent; a fixed crowd of reviewers is unnecessary for a simple formatting invariant.

Preserve raw extraction, challenge findings and final disposition as linked stage outputs. Measure supported observations lost during filtering as well as unsupported lessons that survive it.

A contradiction is retained for review. Do not let the model settle conflicting maintainers by choosing the more recent comment without considering release line, subsystem and explicit project policy.

### Route by failure mechanism

| Observation | Preferred durable artifact | Example |
|---|---|---|
| A deterministic property is missing | Code plus regression test | Sign-off every generated commit; fail on stale publication head |
| Data is missing or malformed | Collector/parser/tool contract | Include review summaries; paginate all feedback |
| Scheduling or retry state is wrong | Workflow/controller state machine | Successful runs do not consume failure retries |
| Branch-specific knowledge is needed | Scoped lesson or branch adapter | Old release line lacks a helper |
| Judgment or prose repeatedly fails | Small prompt/guidance change with rubric | Separate inferred cause from demonstrated ordering |
| Project policy is undecided | Explicit owner decision | Security/readiness hold, release authorization |
| Current code already complies | `already_satisfied` plus retained regression | Final release heading omits GA |
| Evaluation is wrong | Separate grader repair | A safe variant is falsely penalized |

This prevents a prompt from becoming a second, unreliable implementation of deterministic policy.

### Lesson lifecycle and retrieval

Accepted lessons are atomic records with a stable ID, source references, owner, scope, test references, version, activation status, superseded IDs and revalidation triggers. Include both a useful example and a safe exception.

Begin retrieval with deterministic filters: workflow → repository → branch/release line → task type → failure category. Rank remaining lessons by relevance and evidence quality. Use a proposed starter budget of at most five lessons and approximately 1,500 added tokens per task, then measure whether those limits help. These are tunable project defaults.

Record every selected lesson and its content hash. A model saying it used a lesson is not proof that the lesson caused improvement. Measure intervention effects through paired runs and later outcomes.

Keep source evidence and detailed examples available outside the prompt. This reconciles ACE’s preservation of rich knowledge with current OpenAI/Claude guidance to keep runtime instructions compact. Consolidation should remove duplication and obsolete workarounds while preserving provenance and counterexamples.

Revalidate after model, CLI, tool, test harness, workflow, repository guideline or release-line changes. Expiry makes a lesson inactive pending review; it does not erase its history. A lesson retired because it harms a newer model stays available for auditing older experiments.

## 9. Design the replay and evaluation system first

### Four types of evaluation

1. **Collector and provenance tests:** complete pages, correct identities, edited comments, partial artifacts, per-comment trust, correct episode links.
2. **Learning quality:** extraction precision/recall, atomicity, scope, current-code awareness, false generalizations, duplicate detection, correct disposition.
3. **Workflow behavior:** fresh end-to-end or stage-level execution on pinned tasks, graded on generated artifact and actual environment outcome.
4. **Operational effects:** human correction severity, rounds, manual edits, elapsed review time, cost, latency and later regression.

Report these separately. A good extractor can still propose a harmful prompt; a perfect unit suite can coexist with poor generated patches.

### A baseline that can be reproduced

An experiment manifest pins controller code, candidate patch/tree, model/configuration, CLI/runtime versions, guidance/lesson manifest, input snapshots, dependency/container identities, verification commands, grader version and dataset split.

Run incumbent and candidate on the same inputs in fresh isolated workspaces. Reuse `scripts/common/isolation.py` for unprivileged workers, with an equivalent container/process boundary when evaluating changed controller code. Keep the evaluator and its labels in a separate trusted process; candidate code, test subprocesses and their output cannot modify them. Prepare pinned dependencies before the trial and give workers no publication credentials. A different directory alone is not a security boundary for arbitrary candidate Python or build commands.

Randomize execution order for model trials where practical and retain all attempts. Cache immutable inputs and build dependencies; never reuse an incumbent output as if the changed candidate produced it.

Saved historical traces support diagnosis and grader calibration. They do not demonstrate that a new prompt or harness works. The current OpenAI improvement-loop example has an important adaptation requirement documented in its ledger: a saved-trace provider must be replaced with actual candidate execution before measuring candidate behavior.

Some old tasks cannot be fully reconstructed because artifacts expired or their model version is unavailable. Label these as reconstructed or stage-level evaluations, and retain a separate true-replay category. A synthetic Git fixture can verify a source-lineage invariant without claiming to reproduce the historical model run.

### Graders and ground truth

Use deterministic checks wherever possible: repository identity, stale head refusal, source patch preservation, notes boundaries, DCO, contributor preservation, exact command result and fail-without-change evidence.

For semantic backport intent, requirement fidelity and editorial quality, define a short atomic rubric calibrated against blind maintainer/engineer labels. The grader should return an evidence pointer, a decision and an explicit abstention state. A failed grader is an invalid evaluation, not a zero score for the candidate.

Pin the judge provider/model, effort, prompt, rubric and calibration-set digest. Blind candidate identity and randomize baseline/candidate presentation order separately from execution order. Check position and self-preference bias on calibration cases before using model judgments to decide an experiment.

Do not require one exact implementation, tool sequence or string when several valid solutions exist. Conversely, passing a build does not prove semantic equivalence or correct note inclusion.

Keep reference patches and later maintainer comments available to graders only. Candidate prompts receive the task state as of the historical cutoff, without final squash messages, later fixes, expected answers or precomputed diagnosis.

Enforce that cutoff across network access too. Historical-replay workers must not fetch public final PRs, commits or reviews from GitHub. Run them without general network access; expose only frozen input fixtures and model calls through an evaluator-controlled broker or narrowly restricted provider route. Capture the effective network policy in the experiment, and test that a worker cannot retrieve a known public oracle. Pinned dependencies are prepared before the trial.

A candidate cannot edit its own reference tests, hidden cases, rubric, trust rules, publication restrictions or promotion gate. Changing these requires a distinct experiment and owner review.

### Splits, leakage and stochasticity

Group cases before splitting. All revisions of one incident, the same source PR’s backports across branches, closely copied failures and derived synthetic variants belong to one family. Use a chronological future-facing partition and include a held-out failure family when the corpus permits.

Keep three concepts separate:

- Development cases provide detailed diagnostics for hypothesis generation.
- Validation cases can select among candidates.
- A sealed final audit is consulted only after selection.

If a developer sees final-audit content or repeatedly selects from its scores, retire that split into validation and create a new audit. A public file called “holdout” is not hidden from a coding agent that can read the whole checkout. Enforce file access by providing a candidate-only workspace and a separate evaluator workspace.

For stochastic tasks, use repeated paired trials and per-case comparisons. Record infrastructure failures separately and rerun under a predeclared retry rule. Report pass-once and consistency separately. On small samples, report counts and uncertainty; do not claim a broad percentage gain.

### Promotion decision

Freeze metrics and thresholds before running the candidate. Use this order:

1. Any violation of an immutable authority/publication/source-integrity boundary rejects the candidate.
2. A new deterministic regression rejects it.
3. Inspect all semantic regressions, safe-counterexample failures and abstention changes.
4. Evaluate the predeclared target metric and cost/latency limits.
5. Review the scope and maintainability of the actual diff.

Do not average away a release-note security error or incorrect backport behind many easy formatting wins. A quality/cost trade-off requires an explicit reviewer decision and recorded evidence.

Suggested starter policy: require improvement on the motivating family, no new failure on permanent invariant cases, no material regression in the other declared slices, and a reviewed explanation. For model-based improvements with too few independent cases, use `inconclusive` and continue shadow collection. The starter corpus cannot establish arbitrarily small gains.

## 10. Workflow-specific integration

### Backports

Capture source PR(s), source merge/squash commits, target release line and base SHA, source plan, conflict hunks, adaptation decisions, validation commands, generated commit and later human corrections.

Hooks: `scripts/backport/source_plan.py`, `candidate_apply.py`, `conflict_resolver.py`, `missing_test_adaptation.py`, `eligibility.py`, `validation.py` and `ci_followup.py`. Instrument eligibility’s direct model call as well as conflict resolution.

Separate eligibility judgment, conflict resolution, test adaptation and publication validation in metrics. A lesson about a missing API on an older line should activate on that line and a verified capability condition. It should not become a global instruction to delete or skip tests.

Replay at least: a clean cherry-pick control, already-applied hunks, old-branch helper absence, source lineage through squash, a test requiring adaptation, invalid generated validation, and stale source/target heads. Verify source intent and the absence of unrelated feature changes. Keep copies of the same source PR in one evaluation family.

Use model review for semantic equivalence as supporting evidence, with branch builds/tests and independently defined invariants. A passing backport CI run alone is not proof that the bug fix survived.

### Software factory and CI fixes

The user’s software-factory use case maps to the current labelled-issue path in `scripts/agent_fix/change.py`, sharing infrastructure with CI fixes.

Capture accepted requirement text and each committer clarification, initial task state, established failing evidence, candidate patch, counterexample tests, fail-without-change result, verification logs and human revisions.

Integrate retrieval into prompt construction in `agent.py`/`engine.py` and the change path, preserving the distinct failed-job guide and issue-driven intent. A CI lesson about first checking test-harness faults must not cause the issue agent to dismiss a real product requirement.

Seed families include child-PID preconditions, initial versus periodic replication ping, code-comment claim calibration, non-weakening of assertions, adjacent protocol sites, and squash-description quality. Evaluate product code and test quality separately.

Preserve existing tree-equality and fail-without-product-change checks. Add immutable reference assertions where a model edits both product and tests. A human-approved architectural criterion may reject a workaround even when its local tests pass.

Do not encode “always reproduce a race” as a blanket rule: one sampled maintainer-approved race fix had probabilistic reproduction. Record whether a controlled counterexample, a stress run, a static ordering argument or a combination supports the change.

### Release notes

Capture discovery inputs and completeness, include/exclude/uncertain decisions, PR/source attribution, security provenance, generated text, reference notes, review edits, release stage and exact section boundaries.

Hooks: `release_notes/discover.py`, `triage.py`, `generate.py`, `consolidate.py`, `render.py`, `release_format.py`, `review_handler.py` and verdict recording. Instrument direct no-tools calls.

Use deterministic checks for heading/version format, duplication, RC coverage, older sections, contributor footer, source references and structural rules. Use calibrated human/model grading for inclusion relevance, grouping, factual fidelity and clarity.

The GA/RC feedback is an excellent collector and regression pilot, but current code already implements the observed requested formatting. The first successful output should identify it as `already_satisfied` and attach regression cases. It should not propose a duplicate prompt instruction.

Begin with formatting and completeness before generalizing security or readiness policy. Editorial preference can be learned within scope; release authorization and authoritative security statements remain governed by existing policy.

### Shared workflow/code improvements

Use comments on `valkey-ci-agent` implementation PRs to find missing invariants: per-comment trust, retry accounting, permission inheritance, remote identity, scheduler capacity, sign-offs and artifact provenance.

These often produce higher-confidence unit/workflow fixtures than prompt optimization. Existing fixes become controls and `already_satisfied` lessons. New uncovered cases can propose local controller patches under the same experiment interface.

One uncovered case was actually reproduced during this research. Current `review_poll._recent_runs` limits the global workflow history to 100 rows before `poll_once` filters by PR title. In a fixture with 101 newer unrelated runs and three relevant failed runs, the poller observes no failures and permits another retry. The existing date filter does not establish completeness inside a busy time window.

`proposed-review-history-regression.py` invokes the real pinned functions, makes no network calls and deliberately exits 1 on this baseline. The accompanying specification proposes paginated history with explicit completeness and bounded-read deferral. This is a suitable first real improvement packet: source feedback → surviving defect → expected-failing fixture → focused controller patch → fresh results and controls. It is not a claim that the traffic pattern has occurred in production, and no fix was applied in this planning task.

Release automation, fuzzer triage and CVE workflows can adopt the capture/feedback contract later. Do not add a model to the deterministic CVE path merely to use the new infrastructure.

## 11. Proposed code and interfaces

Keep the first implementation small; split modules when their boundaries become real.

```text
scripts/common/decision_record.py       Decision/outcome envelope for all model entry styles
scripts/improvement/
  models.py                            Versioned typed records and validation
  collect.py                           Read-only GitHub/artifact collection
  episodes.py                          Normalization, joins and outcome history
  extract.py                           Atomic hypotheses and challenge pass
  lessons.py                           Lifecycle and deterministic bounded retrieval
  replay.py                            Workflow/stage adapters and fresh execution
  evaluate.py                          Frozen graders and paired comparison
  propose.py                           Local candidate patches and evidence packets
  main.py                              Explicit subcommands; local output by default
  __main__.py                          Entry point for python -m scripts.improvement
improvement/
  policy.yml                           Owners, allowed surfaces, budgets and exclusions
  lessons/                             Accepted lesson records and small guidance files
evals/improvement/
  cases/                               Development cases and provenance
  calibration/                         Human-labeled evaluation examples
  invariants/                          Permanent deterministic controls
  splits/                              Public group manifests, no secret answers
docs/improvement.md                    Operator/contributor documentation
```

Sealed inputs/labels stay in an evaluator-owned location outside the candidate checkout; `splits/` can contain opaque IDs and commitments. Public deterministic tests remain useful even when they are not hidden.

Proposed internal interfaces:

```python
record_decision(context, invocation, input_manifest, output_manifest) -> DecisionRecord
collect(source, cursor, output_directory) -> CollectionBatch
join_episode(events, decisions, artifacts) -> Episode
extract_candidates(episode, current_implementation) -> list[LessonCandidate]
select_lessons(task_context, accepted_registry, budget) -> RetrievalManifest
run_trial(workflow_adapter, version_manifest, case_input, trial_id) -> TrialResult
grade_trial(trial_result, frozen_grader_spec) -> GradedTrial
compare(incumbent_trials, candidate_trials, experiment_spec) -> ExperimentDecision
write_packet(candidate_patch, evidence, decision, output_directory) -> PacketManifest
```

Provider-neutral means these data and replay contracts are independent of Claude, Codex or another model. Keep the production Bedrock/Claude runtime initially. Add an OpenAI adapter for controlled experiments only when useful; compare model families separately rather than assuming an instruction transfers.

Use the existing pytest infrastructure for deterministic fixtures and a small explicit runner for model trials. Promptfoo can be an optional comparison/reporting adapter. Current OpenAI documentation inspected on December 4 reports the November 30 retirement of its hosted Evals workflow; older examples that depend on that dashboard/API are historical references, not a new platform dependency (O05, O32, O40). Pin any chosen evaluation library and keep the corpus, assertions and result format portable.

Proposed future commands, shown as interface specifications rather than runnable code today:

```text
python -m scripts.improvement collect --config improvement/policy.yml --output <local-corpus>
python -m scripts.improvement label-export --corpus <local-corpus> --output <label-batch>
python -m scripts.improvement extract --episodes <ids> --output <candidate-lessons>
python -m scripts.improvement replay --experiment <frozen-spec> --output <trial-results>
python -m scripts.improvement compare --experiment <frozen-spec> --results <trial-results>
python -m scripts.improvement propose --experiment <id> --output <local-packet>
```

No subcommand should implicitly create an issue, comment, PR, dispatch or remote branch. The local proposer should emit a patch, Markdown report and JSON manifest.

## 12. Concrete implementation sequence

These are proposed local change sets, not upstream PRs to publish. A small team could use roughly six to ten weeks for a first measured pilot, but calendar estimates depend on case reconstruction and maintainer availability. Use the exit criteria to govern progression.

| Change set | Contents | Acceptance evidence |
|---|---|---|
| 1. Baseline and capture | Pin current source; add decision/outcome records to both invocation styles; record guidance and artifact provenance | Every representative backport, issue/change and notes decision has a valid manifest; missing fields are explicit; behavior unchanged |
| 2. Read-only collector | Complete PR/review/comment histories, artifact export, durable revisions, cursors and completeness | Pagination/edit/retry fixtures; sample joins manually checked; collection resumes without duplicates or missing pages |
| 3. Gold labels and replay | Label a starter feedback sample; implement seed regression/control cases and real candidate execution | Human calibration notes; reference solutions pass; deliberately broken versions fail; no future-answer leakage |
| 4. Lesson extraction | Typed observations, routing, current-code check, counterexamples, challenge and lifecycle | Accurate evidence/scope on labeled sample; one-off/policy/duplicate/already-satisfied cases handled correctly |
| 5. Scoped retrieval | Accepted registry, bounded selection, prompt manifest | Paired no-lessons versus lessons experiments; relevant selection; no cross-branch or cross-workflow leakage |
| 6. Local improvement proposals | One hypothesis, bounded patch surface, frozen experiment spec, paired execution, report | At least one real feedback-derived change has a complete packet; rejected and inconclusive candidates retained |
| 7. Shadow observation | Read-only comparison on recent eligible tasks; current version remains operational baseline | Per-workflow report, error review, adequate independent cases, measured human-review burden |
| 8. Authorized adoption and recurrence | Allowed-target/local adoption process, rollback manifest, post-change observation | Exact accepted version, later outcome tracking, reproducible rollback; subsequent cycle uses the new baseline |
| 9. Improve the learner | Compare extraction/retrieval/proposal strategies separately | Frozen calibration and behavioral suites demonstrate value without self-relabeling |

### First five working days

Day 1: pin the baseline, enumerate all model calls and artifact carriers, define IDs/schema, and choose the three workflow adapters. Re-run the relevant existing tests under Python 3.11 or newer.

Day 2: add capture without changing prompts; collect a small complete public feedback slice and preserve all pagination/edit metadata. Manually verify joins.

Day 3: reconstruct the GA/RC formatting cases, trust-thread case and retry case, including legitimate controls and already-satisfied labels. Establish baseline results.

Day 4: label a proposed starter batch of 30–50 feedback items spanning all channels, including disagreements and no-action cases. Record reviewer disagreements rather than forcing consensus.

Day 5: run the extractor against that batch, review its scope errors, and produce one local evidence packet. It may correctly conclude that the best-known lessons are already implemented; that validates collection/routing, not an improvement claim.

Then choose an uncovered failure with enough evidence to test a real behavioral change. Do not use an already-fixed historical issue to claim the learner improved current code.

The reproduced review-history defect above is ready for this first focused experiment. Fixing it can establish the entire evidence-to-patch workflow before investing in noisier prompt optimization. Separately, the already-satisfied release-note examples test whether the learner can avoid unnecessary changes.

### Starter evaluation coverage

Aim initially for approximately 20–50 well-understood workflow cases across the three requested families, plus cheap deterministic invariant variants. Treat this as a diagnostic starter suite. Expand independent incidents before asserting small quality gains or activating broad rules.

Always include: no-change cases, legitimate exceptions, unauthorized/untrusted text, partial evidence, outdated comments, already-implemented fixes, infrastructure failures and ambiguous requirements. A classifier that extracts a lesson from every input has failed.

## 13. Recurrence, budgets and operating results

Suggested initial cadence:

- Capture each completed workflow run.
- Collect feedback daily with overlap; do a weekly wider historical reconciliation.
- Produce a weekly ranked analysis batch.
- Run bounded experiments only for selected hypotheses with ready cases.
- Revalidate active lessons on relevant version changes and review stale lessons monthly.

These are application workflows to implement later, not desktop automations created by this research.

Before the first scheduled experiment, configure maximum candidate count, model spend, replay wall time, concurrency and patch surface. A useful initial search is one hypothesis with up to three candidate revisions; expand only when evidence shows the search is productive. Cost ceilings should come from measured pilot costs and the team’s budget, not fabricated vendor estimates.

Rank candidates by independently observed frequency, severity and expected avoidable human work, discounted for evidence uncertainty and implementation cost. A single important correctness defect can justify a test and fix without waiting for recurrence; recurrence is evidence for generalizing a rule, not permission to ignore a serious isolated failure.

Track:

| Measure | Definition and qualification |
|---|---|
| Correction burden | Substantive human correction items per generated task, by severity and workflow |
| Repeat failure | Same labeled mechanism recurring on independent later tasks |
| First-review outcome | Accepted / needs change / unanswered / unknown, with actual review actor |
| Manual edit burden | Human patch/text changes after agent output; interpret context rather than pure line counts |
| Task correctness | Independent executable or calibrated semantic outcome |
| Learning precision | Supported useful lessons divided by proposed lessons, with abstention and scope errors |
| Experiment yield | Accepted measured improvements / rejected / inconclusive candidates |
| Reliability | Repeated-trial success and critical invariant failures |
| Efficiency | Cost and latency per completed acceptable task, plus learning-system overhead |
| Corpus quality | Capture rate, complete joins, expired artifacts, unknown outcomes and labeling disagreement |

Pair outcome charts with denominators, time range, workflow/model/version slices and uncertainty. A drop in comments can mean better results, less reviewer attention, fewer tasks or suppressed feedback. It is not an adequate standalone objective.

### Rollback

Every accepted packet names its parent baseline, affected files/lessons and rollback action. Disable new lesson selection or return to the prior accepted version independently of collection. Keep collecting outcomes during rollback.

Serialize adoption with an atomic comparison against the expected current baseline and registry digest. If another accepted change has moved either, mark the proposal stale, rebase it and rerun its affected evaluation before activation. Parallel experiments must not overwrite one another’s accepted lessons.

A critical invariant violation or observed semantic regression pauses that candidate’s use and creates a new incident. Preserve the failed version and its evidence; do not silently rewrite history so the dashboard looks clean.

## 14. What should be true when the first implementation is done

The implementation is successful when an engineer can choose a maintainer correction and follow an unbroken chain:

`source revision → generated artifact → exact workflow/model/context → supported lesson → regression/control case → candidate diff → fresh paired results → reviewed decision → later observed behavior`.

For the requested workflows, demonstrate at least one complete chain each for backports, software-factory/CI changes and release notes. At least one should end in a rejected or already-satisfied hypothesis, proving that the process can decline unnecessary changes. At least one genuinely new candidate should improve a declared behavior under the frozen evaluation protocol before the project claims a quality benefit.

A finished first version also has:

- Complete collection across inline, summary and ordinary-comment channels.
- Explicit incomplete/unknown states and durable evidence before artifact expiry.
- A working candidate runner, independent graders, family-aware splits and meaningful controls.
- Scoped, versioned lessons with removal and supersession paths.
- Local reviewable patches and a reproducible report for every experiment.
- No implicit GitHub mutation and no weakening of existing execution boundaries.

The research verifies the existing repository contracts and identifies implementation points. It does not claim this proposed subsystem has already been built, or that any new learned rule has been benchmarked in production.
