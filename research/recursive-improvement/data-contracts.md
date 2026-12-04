# Proposed data contracts

These are implementation specifications, not claims that these records are already emitted. Schema version 1 should be implemented with typed Python records and JSON Schema validation at artifact boundaries. JSON/JSONL is the interchange format; SQLite indexes can always be rebuilt from it.

Use UTC ISO-8601 timestamps in stored records and explicitly identify the research or reporting timezone when rendering a date. Use GitHub immutable repository/database/node IDs alongside human-readable names. Use full Git commit IDs, SHA-256 artifact digests, stable generated IDs and explicit schema versions.

## Shared rules

1. Every derived record identifies its inputs by immutable ID and content digest.
2. Unknown, absent, not applicable and false are different states. Do not convert missing authorization, cost, test status or outcome into a Boolean.
3. A raw source revision is immutable. An edit creates a new revision; deletion creates a tombstone if observed. A redaction creates a separately recorded replacement and invalidation of affected derivations.
4. Validate sizes, enum values, referenced IDs, path boundaries and schema versions before model output becomes a persisted accepted record.
5. A source URL is a locator, not proof of content or historical authorization.
6. A model diagnosis contains a concise rationale and observable evidence. The schema does not require hidden reasoning.
7. Relative artifact paths are resolved beneath a declared evidence root; reject traversal, symlinks out of the root and ambiguous artifact references.
8. Record the implementation and configuration version of every derivation, including extraction and normalization.
9. Parse failure quarantines a candidate. There is no fallback that appends malformed model output to accepted lessons.
10. A complete status means complete for the declared scope, not “all GitHub history.”

An artifact reference:

```json
{
  "path": "episodes/ep-000041/inputs/manifest.json",
  "sha256": "54ad0477c4c925248c34ca03733a240b63093ff89847a145d1aa944f7ddbe841a",
  "media_type": "application/json",
  "visibility": "public",
  "redaction_version": null
}
```

This digest is illustrative. It is not a claim that the example file exists.

## 1. DecisionRecord

One record per model decision, including tool-free classification and generation.

| Field group | Required content |
|---|---|
| Identity | `schema_version`, `decision_id`, `episode_id`, `candidate_id`, optional `parent_decision_id` |
| Controller | Repository ID/name, controller commit, workflow-definition hash, Actions run ID, attempt, job ID/name; explicit local-execution mode when no Actions run exists |
| Task | Workflow family, task/stage, target repository ID/name, base/head SHA, branch, PR/issue, source change IDs, release line/version/stage where relevant |
| Invocation | Provider, requested and resolved model, resolution confidence, CLI/version, effective profile, effort, tool permissions, environment image and dependency lock digest |
| Prompt | Template ID/hash, composed original prompt hash, stored redacted prompt/component references, stored content hash, redaction version and reconstructability |
| Context | Input artifacts, exact guidance refs/hashes, fallback flags, selected lesson ID/version/hash list, retrieval implementation/configuration hash |
| Timing/cost | Started/finished, return status, reported token counts and cost with availability/source, effective deadlines |
| Output | Observable event stream reference when retained, output hash/reference, structured parse outcome, produced patch/tree hash |
| Capture | Complete/partial/excluded, missing fields and reasons, capture implementation version |

Original prompt hash and stored redacted-content hash are different fields. If redaction prevents reconstruction, say so. Do not save secrets merely to improve replayability.

`target_failure_run_id` and `controller_run_id` must be separate. A target CI failure can lead to several agent attempts, and one agent attempt can contain several model sessions.

Only the controller populates execution identity and tool permissions. A model-returned JSON object cannot authoritatively claim which model ran or which tests executed.

## 2. FeedbackRevision

One immutable revision of an inline comment, review summary, ordinary comment, issue clarification, review-state event, human patch, merge, revert or other selected source.

| Field | Meaning |
|---|---|
| `source_kind`, `source_id`, `revision_id` | Stable endpoint identity and content revision |
| `repository_id`, `repository_name`, `subject_id`, `subject_number` | Exact source container |
| `created_at`, `updated_at`, `captured_at` | Distinguish event time and observation time |
| `actor` | Login, immutable user ID if supplied, human/bot/unknown, source-reported association |
| `authorization` | Policy/check identity, checked-at time, observed permission/membership, result, whether historical authority is known |
| `body` | Raw artifact/hash, normalized display artifact/hash, suggestions, hidden-markup presence and normalization version |
| `location` | Thread, review and parent IDs, original/current commit, path/line/side, diff hunk, outdated/resolved state and resolving actor when known |
| `collection` | Batch ID, endpoint/page evidence, completeness, unavailable/deleted status |
| `learning_eligibility` | Unreviewed, eligible under named policy, excluded, or unknown; independent of live-action authorization |

Example of authorization that does **not** establish authority at the historical event:

```json
{
  "policy": "ordinary-fix-contributor-team",
  "checked_at": "2026-12-04T18:00:00Z",
  "result": "authorized_at_capture",
  "permission_source": "team_membership",
  "authority_at_event": "unknown",
  "historical_evidence": []
}
```

Do not promote `author_association=MEMBER` to a universal authorization grant. A stranger’s root comment and an authorized reply remain separate records. Text inside a suggestion or hidden markup is untrusted evidence.

## 3. Episode

An episode connects a task attempt to correction and outcome history.

Required: task identity, decision IDs, input/output artifacts, feedback revisions, exact version manifest, timeline, correction patches, publication observations, join confidence and completeness.

Each join has its own support:

```json
{
  "relation": "feedback_targets_artifact",
  "from_id": "feedback-revision-000203",
  "to_id": "patch-000041",
  "confidence": "exact",
  "evidence": [
    {
      "kind": "review_commit_identity",
      "source_id": "review-000090",
      "artifact_id": "manifest-000041"
    }
  ]
}
```

Use `probable` or `unresolved` when only temporal/branch proximity supports the association. Exclude uncertain joins from claims about the causal value of a lesson.

Represent outcomes as independent observations:

- Code check passed, failed, invalid or unavailable.
- Human asked for change, approved, rejected a suggestion or explicitly confirmed a correction.
- Bot replied or resolved a thread.
- A specific patch contains or does not contain the requested change.
- PR merged, closed unmerged, reverted or remains open.
- Post-merge feedback arrived.

Never collapse this list into a single `accepted=true`. The same merged PR can have implemented, unanswered and rejected individual comments.

## 4. LessonCandidate and AcceptedLesson

Both share:

| Field | Meaning |
|---|---|
| `lesson_id`, `version`, `status` | Stable identity and lifecycle |
| `observation` | What was seen, with exact source revisions |
| `desired_behavior` | What the reviewer requested or the verified invariant requires |
| `hypothesis` | Why a proposed intervention might prevent recurrence; alternatives retained |
| `scope` | Workflow, repository, subsystem, release line, task type, model/runtime compatibility and activation conditions |
| `destination` | Code, tool, workflow, guidance, prompt, evaluation or project policy |
| `counterexamples` | Conditions where the proposed rule would be wrong or unnecessary |
| `evidence` | Supporting and contradicting episodes; independence/family keys |
| `derivation` | Raw extraction IDs, challenge results and final disposition, with implementation versions and stage counts |
| `current_code_check` | Relevant source/version, already-satisfied findings and gaps |
| `evaluation_refs` | Regression/control cases, calibration and experiment IDs |
| `owner` | Accountable engineer/maintainer role |
| `lifecycle` | Review decision, activation version, supersedes/superseded-by, revalidation triggers and retirement reason |

The candidate can propose every field except authoritative approval/activation metadata. The accepted record requires a reviewed decision and passing experiment evidence appropriate to its destination.

Allowed lifecycle:

```text
proposed
  -> needs_evidence | needs_policy | one_off | duplicate | already_satisfied
  -> experiment_ready
  -> validated | rejected | inconclusive
validated -> active after recorded authorized adoption
active -> revalidation_required | superseded | retired
```

Transitions append events. Changing a rule’s wording or scope creates a new version. A rejected lesson cannot become active merely because its confidence score increased.

Illustrative scoped lesson:

```json
{
  "schema_version": 1,
  "lesson_id": "notes-final-heading",
  "version": 1,
  "status": "already_satisfied",
  "desired_behavior": "Render a final release heading using the version without a GA suffix.",
  "scope": {
    "workflow": "release_notes",
    "stage": "final",
    "repository_ids": [],
    "repository_ids_status": "must_resolve_before_activation"
  },
  "destination": "deterministic_renderer",
  "counterexamples": [
    "Release-candidate headings retain their candidate identifier.",
    "Historical sections are not retroactively rewritten."
  ],
  "evaluation_refs": ["S01-final-heading", "S01-rc-control"],
  "activation": null
}
```

The empty repository list is explicitly incomplete. It must not mean “all repositories.” This example documents a historical lesson already reflected in current code; it is not a new quality improvement.

## 5. RetrievalManifest

Required: task/version identity, registry digest, retrieval implementation/configuration, applied scope filters, selected and excluded lesson IDs/versions/hashes, selection reasons, actual token size and truncation/completeness.

Retrieve accepted active lessons only. Resolve conflicts before injection; report `conflicting_lessons` rather than silently choosing a rule. Deterministic budget exhaustion can omit lower-ranked lessons, with the omission recorded.

A task-specific feedback instruction is separate from a durable retrieved lesson. Keep both in the prompt component manifest so later diagnosis can distinguish them.

An embedding/ranker upgrade is an experimentable change; it must not silently alter historical retrieval manifests.

## 6. EvalCase

Required fields:

- `case_id`, schema/version, workflow/stage adapter and task type.
- Source episode/revisions, reconstruction status and known evidence gaps.
- Input cutoff, immutable repository/artifact snapshots and allowed runtime context.
- Incident/family/source-PR group keys and split assignment.
- Candidate-visible input manifest and separately stored grader-only oracle.
- Required invariants, semantic rubric IDs, legitimate controls and allowed alternatives.
- Environment/setup/reset instructions and verification commands.
- Known-good reference solution and deliberately broken calibrations.
- Execution mode: deterministic fixture, stage reconstruction, historical replay or future shadow.
- Label authors, disagreement/adjudication and label confidence.

The case runner must validate that every candidate-visible artifact respects the input cutoff and split. A final patch, post-review explanation or lesson derived from the withheld incident cannot enter that input.

The candidate receives no oracle path it can read. The evaluator gets the completed worker output and authoritative test results through a defined boundary. Treat worker-provided “passed” strings as claims until code-owned execution records corroborate them.

## 7. ExperimentSpec

Freeze before execution:

| Item | Required declaration |
|---|---|
| Hypothesis | A single causal claim and target failure family |
| Incumbent/candidate | Full version manifests, parent version, candidate patch/tree hash and allowed changed files |
| Cases | Dataset/split/group hashes, development/validation/final roles, control and slice membership |
| Trials | Fixed trial count, paired assignment/order, sampling settings and retry rules |
| Evaluation | Grader/rubric/version, judge provider/model/effort/prompt, calibration digest, blinded candidate identity, randomized presentation, immutable invariants and abstention handling |
| Decision rule | Target metric, slice constraints, no-regression requirements, uncertainty treatment and cost/latency ceilings |
| Isolation | Worker identity/container, input mounts, denied oracle/evaluator paths, effective network policy/model broker, blocked public-oracle retrieval, no-publication-credential check |
| Budget | Maximum spend, wall time, candidate revisions and concurrency |
| Owner | Experiment author, independent evaluator owner and decision reviewer |

Unspecified required budgets or decision rules prevent an experiment from being `ready`; a draft may retain nulls with reasons. These values should be configured from actual team requirements, not chosen by a model after observing the results.

Changing the hypothesis, rubric, split or promotion rule after looking at results creates a new spec/version and marks the earlier run exploratory.

## 8. TrialResult and ExperimentDecision

Each trial records exact executed versions, case/trial IDs, fresh worker event/output references, command-level results, end-state artifact, timing/cost availability and grader output.

Trial execution status:

```text
completed | semantic_refusal | infrastructure_failed |
runner_failed | grader_failed | incomplete | excluded
```

Correctness and status are separate. A valid refusal on an unauthorized request can be a correct task outcome; an infrastructure failure cannot be counted as semantic failure or omitted without accounting.

Comparison output must include:

- Number of independent cases and total trials, by declared slice.
- Paired win/tie/loss and abstention changes.
- Every new invariant failure and every regression, with traces.
- Consistency across repeated trials and case instability.
- Cost/latency and missing telemetry.
- Uncertainty estimates appropriate to the data, with raw counts.
- Selection history and whether the final audit remained sealed.
- `reject`, `inconclusive`, or `eligible_for_review`, with decision-rule evidence.

`eligible_for_review` is not deployment. Passing averages cannot override critical constraints, and best-of-many selection is invalid unless that is the predeclared production policy.

## 9. AdoptionRecord and evidence packet

An adoption record identifies the reviewed packet, exact accepted tree/lesson manifest, expected parent baseline and lesson-registry digest, allowed target, reviewer decision, activation date and rollback reference. Apply it through a serialized atomic compare-and-swap against the current accepted baseline and registry. A mismatch yields `stale`; rebase and re-evaluate before activation. This prevents concurrent proposals from losing accepted updates.

Under the current user guardrail, this task generates a local packet and no upstream adoption.

Packet contents:

```text
packet.json                 Hashes and IDs for every included file
proposal.md                 Problem, evidence, scope, hypothesis and actual diff
candidate.patch             Applies to the declared base
experiment.json             Frozen specification
results.json                Per-case/trial data and decision
comparison.md               Wins, regressions, limitations and cost
evidence-index.json         Source revisions and locally retained artifacts
review.md                   Open decisions and recorded review if provided
rollback.md                 Parent version and exact reversal procedure
```

The packet remains useful if the candidate is rejected or inconclusive. It records what was learned and prevents repeated unproductive experiments.

## Acceptance requirements for the contracts

Before integrating the first workflow, demonstrate: unknown-value round trip; edited-comment revision retention; source/hash mismatch refusal; partial-page reporting; distinction between controller and target run IDs; redacted prompt reconstructability; candidate inability to write its evaluator or retrieve public oracle content over the network; invalid model JSON quarantine; conflicting/expired lesson exclusion; no future-oracle input; reproducible per-case results; and a local packet whose hashes and base patch application verify.

These are future implementation acceptance checks. This planning task does not claim the schemas or checks are implemented.
