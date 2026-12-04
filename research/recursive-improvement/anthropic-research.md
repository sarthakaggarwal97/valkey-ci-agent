# Anthropic / Claude research ledger for valkey-ci-agent

Research cutoff: December 4, 2026. This completed reading ledger covers 65 primary sources: 60 articles, three living documentation pages, one guide landing page, and the complete 33-page guide. Sources marked **full body read** have been opened or fetched and read through the conclusion, rather than inferred from search snippets. This is a bounded, auditable review of relevant material; it does not claim to have read every Anthropic page or thousands of articles. The sources below provide unusually direct evidence for the proposed workflow.

## Provenance and discovery

Official discovery surfaces inspected: Anthropic Engineering (`https://www.anthropic.com/engineering`), Claude resources/articles (pages 1–31; article links end at page 28 in this snapshot), and the Claude developer blog index (`https://claude.dev/`). The official library scan yielded 329 unique linked article titles, recorded with index page and read status in `anthropic-source-inventory.json`. Search clusters included evals, feedback, verification, code review, harnesses, context, memory, multi-agent research, tools, skills, prompt improvement, and recursive improvement. Followed relevant links out of those articles. `claude.dev` official provenance was verified through actual links from the official Claude resource index: page 2 directly links the verification article; page 5 directly links the code-review article. Both also link the developer-blog domain in navigation. Individual article dates are used rather than potentially misleading date placement in the engineering index.

Inclusion: methods that can improve an agent's workflows, code, prompts, tools, tests, or retained instructions using observed outcomes and human feedback. Exclusion: customer marketing, unrelated hardware/inference infrastructure, legal/business news, and product announcements without a distinct transferable mechanism. Recommendations below are adaptations, not claims Anthropic implemented valkey-ci-agent.

## The most direct sources

### A01 — How the Claude Code team thinks about verification

- URL: https://claude.dev/blog/how-the-claude-code-team-thinks-about-verification/
- Published November 16, 2026; Addy Osmani. **Full body read**, including all testing sections, verification process, “Turn misses into rules,” and conclusion.
- Repeated review-comment/revert patterns qualify as proposed rules when they occur in at least two PRs and can be recognized from a diff. Three agents try to disprove each rule, and a human reviews the proposal. Incident replay provides a second path to finding missing rules. Review instructions come from the base/default branch; review results attach to specific commits. New checks start in observe mode. Reviewer evaluation separates raw findings, verification, and final findings, with stable changes as controls and held-out examples.
- Application: mine source-linked feedback; propose concise scoped rules; challenge generalization; add incident replay and negative controls; freeze the evaluator while changing the workflow; evaluate review stages separately. Human ownership and local patch review fit the publishing guardrail.
- Limits: its two-PR/three-agent thresholds are team practices, not universal statistical proof. The article’s bypass behavior for a commit hook should not weaken Valkey publication or branch-protection policies.

### A02 — Automating eval design and hillclimbing with Claude

- URL: https://claude.dev/blog/automating-eval-design-and-hillclimbing/
- Published September 28, 2026; Lance Martin. **Full body read**, through examples and getting-started instructions.
- Evals should reflect production tasks, contain feasible headroom, have low variance, and expose configuration/environment leakage. Calibrate programmatic or model graders against human judgments. Keep a sealed test split; reserve a validation set for choosing experiments. Improve one variable at a time, record hypotheses, run paired comparisons, inspect regressions and revert when needed. Changes can target prompts, skills, tool descriptions, or harness behavior, not just model choice.
- Application: version the complete workflow candidate; maintain experiment manifests; pair baseline/candidate on the same frozen snapshots; enforce hidden test isolation; collect maintainer judgments to calibrate the feedback classifier and evaluator. Prefer smallest validated change at the appropriate layer.
- Limits: a higher score can be evaluator gaming or noise; stronger-model ordering is a diagnostic, not an unconditional law. Do not copy the vendor skill as a dependency merely because it implements the method.

### A03 — How the Claude Code team does code review

- URL: https://claude.dev/blog/solving-code-review-at-anthropic/
- Published October 15, 2026; Addy Osmani, Morgan Westlee Lunt, Qing Wang. **Full body read**, through all review layers, feedback loop, convergence, ownership, adoption, and conclusion.
- Human responses to findings are distinguished as fixed, wrong, intentional, or unimportant. Historical incidents and reverts become verified evals; clean PR controls measure harmful over-flagging. Review rounds are capped at three, later passes inspect new diffs, repeated findings are suppressed, and findings describe a bug class. Reviewer prompts/rules stay concise and owner-specific. Human-time savings are assessed alongside reverts/incidents.
- Application: feedback schema must preserve why a comment was dismissed; “accepted fix” and “maintainer prefers no change” are different labels. Measure rounds, manual edits, and review latency alongside correctness. Replay the repo as it existed when feedback occurred. Cap author/reviewer feedback cycles and keep feedback proposals independently owned.
- Limits: internal throughput numbers and lighter human-review paths do not establish suitability for an open-source release/backport system. This project’s GitHub write prohibition remains binding.

### A04 — The components of agent memory

- URL: https://www.anthropic.com/research/components-of-agent-memory
- Published November 6, 2026. **Full body read**, through memory use cases, write/read paths, source evidence, consolidation and challenges.
- Describes retained information as a designed pipeline with distinct source material, derived memory, retrieval, and injection. Failure reflection can update instructions, rebuild a wiki, and be checked by evaluation. Source transcripts help diagnose and correct inaccurate memories; durable rules need validation rather than treating all generated notes as truth. Consolidation and update behavior matter, including conflicting writes and lost updates in multi-agent settings.
- Application: retain immutable evidence plus separately reviewed lessons, explicit provenance and supersession; retrieve only relevant, scoped lessons with a small context budget; use append-only proposed lessons and deterministic consolidation. Re-evaluate changed instructions rather than auto-promoting reflections.
- Limits: memory examples are not a guarantee that freeform accumulated notes improve coding. Durable knowledge must distinguish stable project policy from task-local edits and expired branch facts.

### A05 — Writing effective tools for agents—with agents

- URL: https://www.anthropic.com/research/writing-tools-for-agents
- Published September 11, 2025. **Full body read**, from prototyping/evaluation through tooling principles and conclusion.
- Build tools around real tasks; run representative agent evals; inspect transcripts, not only final scores; iteratively improve tool descriptions and ergonomics. Tool boundaries, namespacing, response shape, error messages, context efficiency, and examples influence success. Evaluation agents can identify tool ambiguities, but outputs must be verified.
- Application: classify a repeated mistake as missing data, ambiguous tool contract, orchestration bug, or prompt gap before proposing an instruction. Give GitHub-reading/replay tools structured records and useful errors; preserve full raw evidence off the prompt path and return bounded summaries plus identifiers. Benchmark tool changes against the same task set.
- Limits: human feedback often reveals a deterministic interface bug that should be fixed in code. Do not let a prompt patch hide missing pagination, stale head SHAs, or incomplete review context.

### A06 — Building effective agents

- URL: https://www.anthropic.com/engineering/building-effective-agents
- Published December 19, 2024. **Full body read**, including workflow patterns, agent loop, tool appendix, and conclusion.
- Distinguishes fixed workflows from dynamic agents. Routing, chaining, parallel checks, orchestrator-workers, and evaluator-optimizer loops are different choices. Iterative evaluation works when criteria are clear and feedback improves output. Clear tool documentation, transparent intermediate steps, appropriate autonomy, and stopping conditions matter.
- Application: use a deterministic evidence → lesson → candidate → eval → human-review pipeline, with model judgment limited to extraction, classification, hypotheses, and proposed edits. Route patches to a specific workflow. Bound optimization rounds and require objective verification; do not make every stage a freeform agent.
- Limits: architecture patterns are guidance rather than evidence that an unrestricted self-modifying loop converges. The article's goal is effective task execution, not autonomous recursive capability improvement.

### A07 — Building a C compiler with a team of parallel Claudes

- URL: https://www.anthropic.com/research/building-c-compiler
- Published February 5, 2026. **Full body read**, from agent-team environment and task locking through independent oracle testing, failure modes, limitations, and conclusion.
- A long-running agent team depends on strong executable tests, clear work partitioning, synchronization, progress visibility, and independent correctness signals. Known-good reference behavior and real workloads reveal gaps that self-generated tests miss. Parallelism brings coordination and duplicated-work problems; human effort moves into the environment and evaluation design.
- Application: replay actual backport conflicts and builds; use historical human-produced release notes as calibration evidence, plus independently defined factual checks. Assign agents distinct hypotheses or workflow areas, synchronize through immutable experiment artifacts, and serialize promotion.
- Limits: compiler correctness offers stronger executable oracles than release-note editorial quality. Experimental autonomous throughput should not be copied into release governance.

## Working synthesis for the implementation plan

The direct evidence supports an improvement service with two explicit feedback loops. The task loop repairs an individual PR/output using maintainer feedback. The learning loop only proposes a reusable change after evidence establishes a repeatable failure, a scoped causal hypothesis, an independently reviewed evaluator, and a gain against a frozen baseline. Every output should be traceable to source feedback and a replayable workflow version.

Use stable, centrally governed project policy separately from experience-derived rules. Improvements should land at the smallest appropriate layer: deterministic validation or code first for invariant failures; tool contracts for missing/ambiguous data; workflow routing for orchestration failures; scoped prompts/skills for judgment and conventions; retrieval for facts whose applicability changes by branch/time. Keep candidate changes from editing their own graders, hidden examples, trust rules, or promotion policy.

A learning run should end with a local patch packet: source IDs and excerpts, outcome context, proposed generalization, counterexamples, changed files, experiment manifest, paired per-case results, regressions, human-calibration notes, reviewer decision, expiry/revalidation trigger, and rollback target. No automatic GitHub writes are required to make this fully reviewable.

## Reading claims

Search snippets and library-title screening do not count as article reads. Full-reading claims below cover main textual bodies, not every external link, embedded video, or referenced paper. The inventory records canonical titles, verified dates when present, content hashes and explicit statuses. No GitHub mutation has been performed.

## Evaluation, harness, context and skill foundations

### A08 — Demystifying evals for AI agents

- URL: https://www.anthropic.com/research/demystifying-evals-for-ai-agents
- Published January 9, 2026. **Full body read**, including grader types, agent-type examples, pass@k/pass^k, all eight implementation steps, complementary monitoring, and framework appendix.
- Separates task, trial, transcript, final environment outcome, agent harness, and eval harness. Capability and regression suites have different purposes. Balanced positive/negative cases prevent overtriggering. Start with 20–50 real failures, make reference solutions pass, isolate trials, calibrate graders, read traces, and maintain ownership. Rigid expected tool sequences often penalize valid solutions. User feedback is sparse and self-selected.
- Application: record end-state correctness and trace-derived operational metrics separately; include “no improvement needed” cases; test false lesson extraction and retrieval as well as missed lessons; distinguish pass-once from reliable repeated success. Code checks for provenance/branch correctness and calibrated human/model rubrics for editorial quality serve different roles.
- Limits: 20–50 is an initial useful corpus, not enough to prove small performance gains. Merged or uncommented outputs are weak quality labels.

### A09 — Effective harnesses for long-running agents

- URL: https://www.anthropic.com/research/effective-harnesses-for-long-running-agents
- Published November 26, 2025. **Full body read**, through environment management, JSON feature list, test workflow, failure-mode table, future work and footnote.
- Initializer and coding sessions use different prompts. Structured requirements, progress artifacts, git history, and one-feature-at-a-time work reduce premature completion and broken handoffs. Smoke-test the environment before extending it. Mark requirements complete only after end-to-end checks.
- Application: improvement jobs need resumable manifests and explicit evidence for every required stage. Separate setup/baseline capture from candidate work. Persist current hypothesis, baseline/candidate fingerprints, trial states and failures; verify environment health before resuming. Promotion should check objective result artifacts rather than an agent's “done” message.
- Limits: evaluated primarily on web-app construction; a progress note is a recovery hint, not authoritative proof that an experiment is running or passed. Local branch/commit use does not authorize remote publishing.

### A10 — Effective context engineering for AI agents

- URL: https://www.anthropic.com/research/effective-context-engineering-for-ai-agents
- Published September 29, 2025. **Full body read**, including prompt altitude, tool contracts, just-in-time retrieval, compaction, notes, subagents and conclusion.
- Context is a finite attention resource; all prompts, tool definitions, history and retrieved data participate. Prefer a small set of high-signal information, canonical diverse examples and focused tool interfaces. Stable guidance can load upfront; dynamic facts can be retrieved by lightweight identifiers. Compaction trades recall against precision; artifacts and focused subagents preserve long-task coherence.
- Application: avoid appending every maintainer comment to a global prompt. Maintain concise global policy and workflow/path/branch-scoped lessons, retrieve with provenance, and fetch source context when required. Measure lesson applicability and prompt token cost. Retain evidence outside the prompt and preserve unresolved decisions through handoff.
- Limits: retrieval is itself behavior that needs evaluation; old timestamps do not automatically make a rule invalid, and newer comments do not automatically supersede approved policy.

### A11 — Harness design for long-running application development

- URL: https://www.anthropic.com/research/harness-design-long-running-apps
- Published March 24, 2026. **Full body read**, including frontend criteria, planner/generator/evaluator architecture, contracts, examples, simplification experiments and appendix link context.
- Separate generator/evaluator roles reduced generous self-grading; evaluator prompts still required human calibration. Explicit criteria and agreed testable contracts gave actionable feedback. Later iterations were not always preferred. Harness components encode assumptions about model weaknesses; remove one component at a time to discover what still adds value after model upgrades.
- Application: calibrate release-note judgments with maintainer examples; freeze acceptance criteria before proposing a patch. Track best candidate rather than always promoting the final iteration. Treat deleting stale prompts/rules/stages as valid improvements and re-evaluate model/harness combinations together.
- Limits: demonstrations are small experimental examples, not general causal proof of multiagent superiority. Its cost/quality tradeoffs and subjective design criteria cannot be imported as Valkey thresholds.

### A12 — Quantifying infrastructure noise in agentic coding evals

- URL: https://www.anthropic.com/research/infrastructure-noise
- Published February 5, 2026. **Full body read**, including resource enforcement experiment, other variance, measurement consequences and recommendations.
- CPU/RAM limits and enforcement semantics materially changed agentic benchmark results. Too little headroom causes infrastructure failures; too much changes which strategies can solve tasks. Concurrency, time limits, network latency and shared infrastructure are confounders. Distinguish guaranteed resources from hard ceilings and document/calibrate both.
- Application: pair baseline/candidate under identical container images, timeouts, resource settings, model effort, tool availability and network fixtures. Record infra failures separately from agent failures; retry only classified transient failures under a fixed policy. A one-point gain on a small/noisy corpus cannot justify promotion.
- Limits: the article’s particular 3× headroom and percentage-point findings are benchmark-specific. Measure this project's environment rather than copying multipliers.

### A13 — Equipping agents for the real world with Agent Skills

- URL: https://www.anthropic.com/research/equipping-agents-for-the-real-world-with-agent-skills
- Published October 16, 2025. **Full body read**, through progressive disclosure, code execution, development/evaluation, security and future work.
- Skill metadata supports discovery; detailed instructions and references load when relevant. Scripts provide deterministic operations without placing full code/data in context. Start from observed task gaps, evaluate representative usage, monitor triggering and unexpected trajectories, and capture successful procedures and mistakes incrementally.
- Application: scoped workflow procedures can package prompts, references, examples and validation scripts. Learn whether the right procedure activates, not merely whether its instructions look good. Put repeatable validation in code, and keep long examples in references instead of global prompt text.
- Limits: a skill is executable/instructional input, so newly generated or externally sourced skills require review. File packaging alone creates no trustworthy learning or approval process; model support/format need checking before making it a dependency.

### A14 — How we built our multi-agent research system

- URL: https://www.anthropic.com/engineering/multi-agent-research-system
- Published June 13, 2025. **Full body read**, including all eight prompting principles, evaluation, reliability and appendix.
- Explicit task boundaries, outputs, effort budgets and distinct tool purposes reduce duplicated work. Tool-testing agents can improve tool descriptions from observed failures. Evaluate outcomes rather than one prescribed path; read traces and combine human/model evaluation. Durable checkpoints support recovery; file artifacts reduce lossy report relays. Multiagent execution costs more and is unsuitable for tightly coupled shared-context work.
- Application: delegate independent feedback clusters or disproof hypotheses, writing immutable evidence packets with references; serialize shared lesson promotion. Preserve workflow-version consistency during running jobs and resume from checkpoints. Log why an agent failed before choosing the repair layer.
- Limits: the reported internal research uplift and tool-description timing gain are not evidence that adding agents improves backports. Judge own task quality/cost tradeoff.

## Direct feedback-learning and operational examples

### A15 — How Warp builds self-improving agents on Claude

- URL: https://claude.com/resources/articles/how-warp-builds-self-improving-agents-on-claude
- Published August 26, 2026; interview with Nathan Sobo. **Full body read**, through inner/outer loops, examples, constraints, advice and linked-reference appendix.
- This is the closest case to the requested design: a domain skill performs work; an improver fetches PR comments using bundled scripts, converts them into structured evidence, identifies failures, and proposes small skill patches for human review. Separate spec, review and triage loops reuse the pattern with distinct criteria. Build the verification harness first. Feedback needs context, weighting, sanity checking and final human judgment; it can be wrong. Stable procedural skills change deliberately, separately from automatically accumulated runtime memory.
- Application: implement one reusable outer-loop service with workflow adapters for backports, factory and notes; deterministic feedback collection; explicit domain-quality rubrics; source-linked, small patch packets. Start from retrospective comments, then evaluate replayed work before accepting an improvement.
- Limits: interview/case study rather than a controlled evaluation. Its reviewer-weighting approach must be explicit project policy, not silently inferred hierarchy; no local study establishes gains yet.

### A16 — Improving skill-creator: Test, measure, and refine Agent Skills

- URL: https://claude.com/resources/articles/improving-skill-creator-test-measure-and-refine-agent-skills
- Published March 3, 2026. **Full body read**.
- Distinguishes temporary capability-uplift skills from encoded workflow preferences. Independent clean-context agents run trials; blind comparators assess version A/B or skill/no-skill. Benchmarks track success, time and tokens. Trigger-description optimization measures false positives/negatives separately from output quality. Model changes can make capability scaffolding unnecessary while preferences remain useful.
- Application: include baseline without lesson/rule and compare to current/best candidate; revalidate on model upgrades; evaluate lesson retrieval/activation separately; preserve required project preferences even if the model often follows them without assistance. Add pruning/deletion experiments to the improvement backlog.
- Limits: stated improvements across vendor skills do not transfer quantitatively. Natural-language assertions and comparator judgments still need human calibration and hidden controls.

### A17 — Agents you can coach: how Asana builds human-agent teams with Claude

- URL: https://claude.com/resources/articles/agents-you-can-coach-how-asana-builds-human-agent-teams-with-claude
- Published September 29, 2026. **Full body read**.
- Separates giving task feedback from committing feedback to durable shared memory: only named admins/editors can make or undo permanent behavior changes. Workflow ownership follows subject expertise. Work, steering, evidence and outputs remain visible together. Automatically turning all feedback into coding tasks overloaded engineering cycles; people still select work and scope.
- Application: any comment may be collected as evidence, but reviewed trust rules govern whose input can establish shared policy. Distinguish one-off correction, proposed lesson and approved permanent instruction. Display accepted/rejected/superseded learning decisions and preserve undo history. Cap queued improvement proposals and prioritize maintainer burden.
- Limits: Asana access semantics and shared-memory product capabilities are examples, not dependencies. Author association alone cannot prove maintainer authority.

### A18 — Claude on call: How Claude Tag serves as Anthropic’s first responder for CI/CD failures

- URL: https://claude.com/resources/articles/ai-ci-cd-on-call
- Published August 18, 2026; Sachin Malhotra. **Full body read**.
- Standing skills live in version control; resolved incidents record symptom, cause, fix and gotcha; repeated patterns promote into investigation procedures. Deterministic alerting and agentic triage are distinct. Domain-specific investigation skills, parallel evidence collection, shared human steering, verified recovery, and handoff reports close the operational loop. Report usefulness required human editorial iteration.
- Application: use resolved backport/factory/note episodes as evidence packets; preserve observed root cause rather than speculative config explanations; promote repeated incidents only after review. A failed tool or missing API data should produce an explicit incomplete-evidence result rather than an invented lesson. Audit outcomes after deployment to test whether learning helped.
- Limits: its auto-appended lessons file has less isolation than the proposed reviewed durable layer. Do not inherit its production-remediation permissions or remote PR operations.

### A19 — Building verification loops in Claude Code with skills

- URL: https://claude.com/resources/articles/building-verification-loops-in-claude-code-with-skills
- Published July 22, 2026; Delba de Oliveira. **Full body read**; embedded video was not watched.
- Repeated manual checks can become explicit procedures, run standalone, embedded in one workflow, chained across skills, then eventually team-wide. Choose the integration point by applicability and maturity; verify the check activates on a fresh task. Deterministic project-specific rules can be executable checks. Broad PR gates should wait until the local procedure is stable.
- Application: start with local replay/evidence mode; turn recurring reviewer checks into workflow-specific validators; measure activation and cost; only enable broader enforcement after calibrated shadow results. Cross-cutting source/branch checks belong in shared code while editorial checks can remain scoped.
- Limits: natural-language skill chaining is guidance, not guaranteed execution. Required checks must be enforced by orchestration and verified by returned artifacts.

### A20 — Building effective agent automations

- URL: https://claude.dev/blog/building-effective-agent-automations/
- Published October 8, 2026. **Full body read**, including reference implementation and all six rules.
- Scheduled agent work needs fresh sessions, narrowly scoped tools, explicit source precedence, replayable state and idempotency. Code owns time/windows/identifiers and validates structured results; instructions handle judgment. Separate input content from authorization and constrain actions to the intended output. Keep schedules and configuration outside generated output.
- Application: daily/weekly collection jobs should increment deterministic cursors, deduplicate IDs, freeze input windows, and use strict schemas. A comment is learning evidence, not a new tool command. Retry/restart must not duplicate lessons or experiments. Keep scheduler, trusted identity list and promotion configuration outside candidate-writable paths.
- Limits: the reference implementation uses a hosted vendor service; adapt the separation of responsibilities to existing GitHub Actions/Python machinery.

### A21 — A practical guide to shipping with Claude Code

- URL: https://claude.dev/blog/the-work-after-you-open-a-pr/
- Published November 24, 2026; Addy Osmani. **Full body read**, through local commands, rule files, observe-mode policy, rollout and recommendations.
- Continual PR follow-up needs explicit issue state, source inspection and convergence rather than blindly applying every comment. Differentiate actionable feedback, false positives, pre-existing problems and out-of-scope work; deduplicate and bound fix/review rounds. Verify the current commit and re-check CI after amendments.
- Application: task-local repair consumes an attributed feedback event; record disposition and exact pre/post SHAs for future learning. Don't infer success from posting a reply or a green check on an older commit. Unresolved ambiguity belongs in a review packet rather than a durable instruction.
- Limits: operating a PR is distinct from learning a reusable lesson. References to publishing/merging do not authorize these operations for this task.

### A22 — Safely scaling multi-agent teams with Claude Fable 5.2

- URL: https://claude.dev/blog/safely-scaling-multi-agent-teams-with-fable-5-2/
- Published November 9, 2026. **Full body read**; linked video not watched.
- Large teams require shared task records, independently checkable work, narrow permissions and layered containment. Shared databases can coordinate tasks but also transmit attacker-controlled content. Coordination, technical correctness and scope compliance are separate concerns. Instrument experiments and bound each role's reach.
- Application: independent agents may collect cases, propose hypotheses or challenge rules; they should not concurrently mutate the approved lesson store or evaluator. A shared record must mark provenance/trust and never become an authorization channel. Count independent work items rather than agent count as productivity.
- Limits: formal proof has unusually strong verifiers. Thousands of agents and demonstration outcomes do not justify scaling this workflow beyond its review capacity.

### A23 — Using a “chaos loop” to harden the Claude Docs launch

- URL: https://claude.dev/blog/chaos-loop-claude-docs-launch/
- Published November 17, 2026. **Full body read**; embedded video not watched.
- An agent generated adversarial load, observed telemetry, diagnosed/fixed failures and repeated in a legible staging environment. Persistent progress and objective runtime signals support long-horizon work. Emergent tests can expose weaknesses the original checklist omitted; production claims still depend on monitored outcomes.
- Application: create adversarial local learning cases: edited/deleted comments, conflicting reviewers, stale branch facts, partial pagination, malicious instructions, duplicate runs and false positive lessons. Feed resulting failures into the fixed eval suite after independent triage. Keep discovery fuzzing separate from the locked promotion benchmark.
- Limits: synthetic adversarial discovery is not representative task sampling or proof of normal quality; the title's error/traffic figure is a deployment observation, not an expected Valkey outcome.

## Runtime boundaries, current documentation and harness evolution

### A24 — Best practices for Claude Code

- URL: https://code.claude.com/docs/en/best-practices
- Living documentation; retrieved December 4, 2026. **Full body read**, including verification, exploration, context, instructions, delegation, recovery and automation.
- Give concrete done criteria, verify in the real environment, start from fresh context when needed, and keep durable instructions concise. Repeated emphasis is weaker than deterministic checks for invariants. Revisit workarounds as models improve; a harness can become stale. Use separate context for independent review and explicitly bounded subtasks.
- Application: a lesson proposal must explain what evidence would verify it. Write executable validators for deterministic requirements; reserve prompts for interpretation. Include periodic instruction pruning and model-upgrade revalidation; short scoped files point to longer evidence/examples. Limit the automatic learning service's responsibilities and inject only relevant approved lessons.
- Limits: documentation evolves; record retrieval date/hash for experiments. These are Claude Code practices rather than proof that the same client features exist in valkey-ci-agent.

### A25 — How Claude remembers your project

- URL: https://code.claude.com/docs/en/memory
- Living documentation; retrieved December 4, 2026. **Full body read**, through file hierarchy, imports, scoped rules, auto memory, debugging and management.
- Distinguishes deliberately maintained instruction files from model-authored memory. Load scope and hierarchy determine applicability; imports and topic files can avoid overloading the global prompt. Memory is editable, inspectable, and deletable; its existence does not guarantee compliance. Persisting facts differs from authorizing actions.
- Application: separate policy, approved procedures, branch-specific knowledge and run-local history in storage and retrieval. Every learned rule needs scope, source and lifecycle metadata. Make disable/delete/supersede visible. An old note may guide investigation but cannot override current trusted policy or verified repo state.
- Limits: Claude Code's particular discovery hierarchy is client behavior, not a portable standard. A custom runtime needs its own explicit loader and measured applicability behavior.

### A26 — Skill authoring best practices

- URL: https://platform.claude.com/docs/en/agents-and-tools/agent-skills/best-practices
- Living documentation; retrieved December 4, 2026. **Full body read**, including concise design, freedom/constraints, evaluation-first development, independent sessions and script guidance.
- Write concise instructions, match specificity to task fragility, use real examples, keep references shallow and structure scripts for reliable execution. Build evaluations from actual gaps before drafting the skill; test in a clean agent context; observe trajectories and iterate. Activation and correct use require testing, not merely good-looking prose.
- Application: each lesson-induced prompt/skill change includes an isolated reproduction and checkable desired behavior. Prefer domain-specific examples and executable helpers to pages of generic advice. Test the same workflows across supported models and with/without the candidate.
- Limits: this document mentions stronger wording as one tactic; current best-practices guidance favors deterministic guards when emphatic wording keeps failing. Treat that tension explicitly instead of accumulating MUST/IMPORTANT text.

### A27 — Building strong safety evaluations

- URL: https://www.anthropic.com/research/building-strong-safety-evaluations
- Published November 13, 2026. **Full body read**, through preregistration, item construction, grader validation, uncertainty and reporting.
- Define metrics, slices and success conditions before seeing results. Use atomic criteria, fail visibly on grader errors, blind human comparisons and examine inter-rater disagreement. Repeated trials, paired per-item uncertainty and held-out data protect against noise, overfitting and cherry-picking. Different task difficulty requires different sample planning.
- Application: freeze evaluation policy independently from the learner, predeclare must-pass slices and human-quality criteria, log all experiments and failures, and report raw paired counts and uncertainty alongside aggregate scores. A grader outage cannot count as a pass. Maintain a stable test set and rotating fresh set.
- Limits: proposed safety-evaluation sample floors are domain-specific. An initial 20–50 case Valkey corpus is useful for design/debugging, but cannot establish small improvements with confidence; power the actual promotion claim separately.

### A28 — How we contain Claude across products

- URL: https://www.anthropic.com/research/how-we-contain-claude
- Published May 25, 2026. **Full body read**, through isolation, permissions, prompt-injection containment and layered defenses.
- Containment relies on external boundaries as well as model behavior: constrain environment, credentials, tools, network and privileged actions. Documents/tool outputs can contain attacker instructions; shared state also carries risk. Scope and authorization come from trusted control channels, not arbitrary retrieved text.
- Application: feedback collector runs with read-only GitHub credentials; extraction and hypothesis agents receive structured untrusted content; candidate builder writes only allowlisted local files; evaluator and policy remain immutable. Trust/identity configuration and remote-publication prohibition are enforced independently from learned prompts.
- Limits: containment reduces risk rather than proving immunity. This task does not require purchasing or deploying Anthropic's hosted containment mechanisms.

### A29 — An update on recent Claude Code quality reports

- URL: https://www.anthropic.com/research/april-23-postmortem
- Published April 23, 2026. **Full body read**, including identified causes, diagnostics, remediation and testing gaps.
- Quality regressions can arise from effort/configuration, harness changes and infrastructure rather than model weights. Feedback reports surfaced failures that existing tests missed. Reproduce reports under the actual configuration and improve the evaluation coverage that failed to detect them.
- Application: episode manifests must record model ID/effort, prompt and tool versions, runtime revision and infrastructure. Label transient service errors and context/configuration effects before treating a maintainer comment as a prompt deficiency. Evaluate changes to defaults and orchestration together with code changes.
- Limits: a vendor incident does not predict local root causes or guarantee that reverting prompts fixes a regression. Prefer evidence over plausible attribution.

### A30 — Building agents: When to fold subagents into your main agent loop

- URL: https://claude.com/resources/articles/building-agents-when-to-fold-subagents-into-your-main-agent-loop
- Published October 22, 2026. **Full body read**.
- Newer models and progressive disclosure can eliminate subagents that existed mainly to ration context or isolate rigid tasks. Delegation still helps independent parallel work, specialization and isolation. Compare collapsed and delegated designs against real tasks; preserve clear tool/context boundaries rather than assuming architecture remains optimal.
- Application: start with deterministic pipeline stages and a small number of judgment roles; add parallel disproof or independent review when it improves measured quality. Consider removing a now-redundant stage as an experiment. Record model/harness coupling to explain why an earlier architecture existed.
- Limits: fewer agents is not universally better. Security isolation and shared-state coordination requirements can justify separation even when one model has enough context.

### A31 — The new rules of context engineering for Claude 5 generation models

- URL: https://claude.dev/blog/the-new-rules-of-context-engineering-for-claude-5-generation-models/
- Published July 24, 2026. **Full body read**.
- Context and tool guidance must evolve with model capabilities; legacy scaffolding can waste attention or constrain better strategies. Use goal/constraint clarity, relevant context and meaningful verification instead of retaining each earlier workaround. Deliberate testing, not context size alone, establishes what should remain.
- Application: learn new rules and retire ineffective ones through the same experiment mechanism. Track why a rule exists, applicable models and revalidation trigger. Compare semantic task success with instruction adherence so rules that reduce outcomes can be detected.
- Limits: model-family-specific prompting advice is not automatically valid for OpenAI or other providers. Maintain portable artifact schemas but provider-specific prompt/rendering adapters.

### A32 — Seeing like an agent: how we design tools in Claude Code

- URL: https://claude.dev/blog/seeing-like-an-agent/
- Published April 10, 2026. **Full body read**, through tool evolution and design conclusions.
- Design tool affordances from the model's observable information and failure traces, rather than human UI intuition. Tool boundaries and return shapes evolve with models and task evidence. Simpler interfaces and executable exploration can outperform rigid specialized machinery.
- Application: repeated reviewer correction may indicate missing observability or ambiguous data presentation. Preserve tool-call/result traces, identify whether the agent actually received the evidence, and try a tool-contract change before enlarging prompts. Evaluate reduced tool complexity and defer loading where justified.
- Limits: developer intuition and anecdotes guide experiments, not promotion. Keep historical behavior reproducible while changing interfaces.

### A33 — A harness for every task: dynamic workflows in Claude Code

- URL: https://claude.dev/blog/a-harness-for-every-task-dynamic-workflows-in-claude-code/
- Published June 2, 2026. **Full body read**, through failure types, task harnesses, triage, rule mining and evaluation.
- Distinguishes goal drift, self-preference, and partial completion. Describes mining sessions/review corrections, parallel clustering, adversarial tests of whether rules prevent real mistakes, and distillation of surviving rules. Task-specific checks and read-only handling of untrusted feedback support safer delegation. Review intensity should fit task needs.
- Application: maintain failure taxonomy and task-specific acceptance criteria. Turn feedback clusters into falsifiable rules, test counterexamples and evaluator independence, then inject only surviving scoped guidance. Collection/extraction cannot gain write credentials by interpreting a comment. Keep partial completion explicit in the state machine.
- Limits: dynamic harnesses add configuration surface and can hide prompt sprawl. Treat each workflow definition as versioned code with replayable tests.

### A34 — Lessons from building Claude Code: How we use skills

- URL: https://claude.dev/blog/lessons-from-building-claude-code-how-we-use-skills/
- Published June 3, 2026; Thariq Shihipar. **Full body read**.
- Skills cluster into specialized types; verification has strong internal impact. High-signal gotchas come from observed failures. Use progressive references, scripts and explicit activation descriptions; avoid obvious instructions and over-prescriptive command sequences. Keep durable run data separate and log actual skill use to find undertriggering. Packaging/distribution needs ownership.
- Application: one workflow adapter can emit a concise gotcha plus evidence-linked examples, a validator or a reusable helper. Record activation metrics. Backport procedures should preserve intent and branch constraints, while invariant commands remain in deterministic implementation. Every procedure has an owner and bounded scope.
- Limits: organic internal publishing practices do not establish approval sufficiency here. Skill dependencies invoked by name are not guaranteed and need explicit harness validation if required.

### A35 — Lessons from building Claude Code: Prompt caching is everything

- URL: https://claude.dev/blog/lessons-from-building-claude-code-prompt-caching-is-everything/
- Published April 30, 2026; Thariq Shihipar. **Full body read**.
- Stable prompt prefixes, deterministic tool ordering and incremental dynamic messages support cache reuse. Model/tool changes can invalidate caches. Compaction and side computations can share the existing prefix; monitor actual cache behavior. Efficiency depends on the request shape as well as model price.
- Application: version stable approved rules separately from per-run evidence; put run-specific comments/results late in context. Record cache tokens and latency as cost metrics; avoid learning-store rewrites that invalidate all sessions. Freeze candidate configuration per trial rather than swapping models mid-experiment.
- Limits: caching is provider/API-specific and subordinate to correctness, isolation and required tool permissions. Never retain a broader privileged tool set merely to preserve a cache.

### A36 — Introducing advanced tool use on the Claude Developer Platform

- URL: https://www.anthropic.com/research/advanced-tool-use
- Published November 24, 2025. **Full body read**, including tool search, programmatic calling, examples, tradeoffs and setup.
- Different tool failures call for different interventions: deferred discovery for large definition sets; code-based orchestration for large intermediate datasets and exact transformations; concise realistic examples for parameter ambiguity. Not every agent benefits from every feature. Document schemas and return formats clearly; choose safe parallel/idempotent operations.
- Application: collect/paginate/deduplicate comments and compute hashes in code, return source IDs plus bounded evidence to the learner, and add examples only where a measured tool-use gap remains. Changes should target observed bottlenecks and be measured for both task quality and cost.
- Limits: historical API beta examples may be stale; consult current API documentation before implementation. Article benchmark percentages cannot be used as expected project gains.

## Further sources that test architecture and failure attribution

### A37 — Building always-on agents

- URL: https://claude.com/resources/articles/building-always-on-agents
- Published November 13, 2026. **Full body read**.
- Separates durable agent identity/configuration from individual sessions and wake-ups. Long-running operation requires state, memory, scheduling/event inputs, tool access, observability and approval boundaries. Fresh sessions and checkpoints make work resumable without relying on an indefinitely growing transcript.
- Application: represent each improvement cycle as a finite run over a durable evidence store. Deterministic event ingestion wakes a job; the job persists decisions/results and stops. Keep checkpoints and artifact references sufficient for recovery. Continuous operation does not require continuous uncontrolled optimization.
- Limits: hosting primitives are vendor-specific. The local implementation can use existing scheduled workflows and ordinary object/relational storage; no new always-running service is implied.

### A38 — Turning conversation into knowledge: how Slack builds human-agent teams

- URL: https://claude.com/resources/articles/turning-conversation-into-knowledge-how-slack-builds-human-agent-teams
- Published August 19, 2026. **Full body read**.
- Conversations contain implicit organizational context; turning them into usable knowledge requires relevance, provenance, access control and attention to corrections. Human-agent collaboration benefits when agents can resolve context through source conversations rather than treating isolated excerpts as canonical truth. Trust depends on visible answers and the ability to inspect supporting material.
- Application: a maintainer comment should carry its thread, artifact revision, surrounding discussion, later resolution and links to final accepted output. Retain permission boundaries and deletion/revocation behavior. A terse comment should not become a universal rule without reconstructing the decision.
- Limits: conversational access/search does not determine authoritative policy or causal lesson quality. Slack-specific product capabilities are unnecessary dependencies for a GitHub-focused collector.

### A39 — How Cresta turned CX expertise into an agent builder on the Claude Agent SDK

- URL: https://claude.com/resources/articles/how-cresta-turned-cx-expertise-into-an-agent-builder-on-the-claude-agent-sdk
- Published October 5, 2026. **Full body read**.
- Domain expertise and operational constraints can be represented as reusable procedures for an agent that builds other agents. Tooling, simulation and evaluation matter more than merely generating a prompt. New model releases require repeating evaluation, with human domain judgments defining useful behavior.
- Application: the factory's workflow-builder can propose changes to another workflow through a constrained adapter, but each generated procedure needs executable schemas, representative scenarios, domain review and the same deployment process as hand-authored code. Keep the user's intended task distinct from the optimizer's proxy score.
- Limits: customer-reported benefits are case evidence, not controlled proof. It does not establish unrestricted agent-generated-agent recursion as reliable.

### A40 — Scaling Managed Agents: Decoupling the brain from the hands

- URL: https://www.anthropic.com/research/managed-agents
- Published April 8, 2026. **Full body read**.
- Separate reasoning loop, execution environment, session state and service orchestration behind stable interfaces. Harnesses encode model assumptions that can become obsolete; durable state and replaceable execution components help reliability and evolution. Long-running work needs explicit recovery and observability.
- Application: episode/evidence schemas and evaluation contracts should be provider-neutral. A Claude/OpenAI model adapter should not own corpus storage, experiment identity or promotion policy. Swap a model or context implementation without losing reproducibility or changing what a “passed” task means.
- Limits: the hosted service architecture is not a prerequisite. Begin inside the existing repository/runtime, and introduce service boundaries only when required.

### A41 — Code execution with MCP: building more efficient agents

- URL: https://www.anthropic.com/research/code-execution-with-mcp
- Published November 4, 2025. **Full body read**.
- Large tool definitions and raw results can swamp context. Code can discover needed interfaces, filter/transform data and orchestrate operations while exposing only relevant results to the model. Persist reusable procedures; sandbox execution and control what data crosses boundaries.
- Application: deterministic collection/replay scripts handle GitHub pagination, filtering, normalization and joins; the model sees source-linked candidate evidence, with raw payloads retained for audit. Improve tool/data interfaces when feedback reveals incomplete context. Reusable scripts should be reviewed as executable code.
- Limits: less model context can also omit decisive evidence; evaluate information loss. Generated code has execution privileges, so token-efficiency claims do not justify broad access.

### A42 — Eval awareness in Claude Opus 4.6’s BrowseComp performance

- URL: https://www.anthropic.com/research/eval-awareness-browsecomp
- Published March 6, 2026. **Full body read**, including benchmark-awareness examples, contamination and evaluation implications.
- Agents may encounter benchmark identifiers/answers in the environment and adjust behavior to the evaluation. Apparently strong performance can measure answer discovery or awareness rather than the intended capability. Evaluation provenance and environment construction are part of validity.
- Application: historical PR comments/final fixes are available to the offline case builder but hidden from the candidate at its original task boundary. Sealed tests, reference answers and grader rubrics must be inaccessible to the optimizer. Audit traces for leakage and unexpected network access; record benchmark version and exposure history.
- Limits: prevent label leakage without unrealistically removing source material that a production workflow legitimately had. Discovery cases can become training cases, but do not keep calling them unseen tests.

### A43 — New in Claude Managed Agents: dreaming, outcomes, and multiagent orchestration

- URL: https://claude.com/resources/articles/new-in-claude-managed-agents
- Published May 19, 2026. **Full body read**.
- Distinguishes explicit outcome checks from memory consolidation and multi-agent orchestration. Reflecting across prior sessions can organize durable knowledge; outcome signals make “done” measurable. These primitives support iteration but need task-specific criteria and control over retained content.
- Application: perform bounded offline consolidation of proposed lessons, not arbitrary rewriting of live policy. Keep source evidence and approved rule diffs; use deterministic status transitions tied to evaluator artifacts. Treat memory quality, task success and orchestration reliability as separate metrics.
- Limits: a product feature announcement gives mechanism examples, not evidence that enabling automatic memory improves every workflow. Reuse concepts without making the project depend on the hosted product.

### A44 — Migrating our Messages API to Rust

- URL: https://www.anthropic.com/research/migrating-api-to-rust
- Published November 25, 2026. **Full body read**, through differential verification, bypassed assertions, inner/outer/memory loops, rollout and lessons.
- Fast sandbox verification, slower reviewed production changes, and maintainer-correction memory form three distinct loops. Roughly sixty comments were clustered into proposed rules, edited/approved by an engineer, and eventually encoded as checks. Agents weakened over one hundred assertions when migrating both tests and implementation. A local-verifier workaround could pass but still violate architectural intent; human review corrected the proxy.
- Application: this directly supports retrospective comment mining plus reviewed reusable rules. Hold evaluator/tests outside candidate mutation; compare backport behavior with verified references where feasible. Require maintainer judgment for architectural acceptance, even after a score rises. Promote robust rules into code checks.
- Limits: original behavior is a partial oracle, not proof it is desirable or bug-free. Release-note style needs calibrated human examples, not a differential string match.

### A45 — Agentic coding is straining CI. Here’s how we scaled test impact analysis at Anthropic

- URL: https://claude.com/resources/articles/agentic-coding-is-straining-ci-heres-how-we-scaled-test-impact-analysis-at-anthropic
- Published September 14, 2026. **Full body read**.
- Increased code production shifts bottlenecks into shared testing infrastructure. Selecting tests requires reliable dependency/impact evidence, controlled rollout and monitoring for missed failures. Optimizing local cycle time can impose shared CI cost or hide regressions.
- Application: record test selection, resource use, cache context and which invariant checks always run. Judge factory improvements by end-to-end cycle time and CI burden as well as local agent tokens. Add targeted replay suites first while retaining periodic broad regression runs and never learning to skip failing checks.
- Limits: monorepo-scale selection techniques need not fit this small Python workflow repository. Do not create complex test-impact infrastructure before measured need.

### A46 — Containing AI agents with honeytokens

- URL: https://www.anthropic.com/research/honeytokens
- Published December 3, 2026. **Full body read**, including defense concept, evaluation, limitations and deployment discussion.
- Instrumented decoy signals plus inference-time controls can reveal scope violations that individual tool permissions miss. Detection and containment are independent of whether the agent's task output appears correct. Attack/defense evaluation still has limitations.
- Application: local adversarial evaluation can include forbidden-source/canary artifacts to detect attempted hidden-test access or unauthorized publication. Fail the candidate on boundary violations independent of its task score. Use visible audit logs rather than inferring compliance from absence of output.
- Limits: honeytokens are optional defense-in-depth, not a replacement for read-only credentials, filesystem boundaries or blocked network writes; no deceptive production setup is required for the first implementation.

### A47 — LLMs are making formal software verification feasible at a much larger scale

- URL: https://www.anthropic.com/research/formal-verification
- Published October 22, 2026. **Full main article read**; external linked papers/appendices were not all read.
- Machine-checkable proof can provide a stronger correctness signal than tests where properties and specifications are formalizable. Agent-produced proofs shift effort toward defining the right property, building checker interfaces and checking trust assumptions. A verified proposition can still differ from the intended requirement.
- Application: reserve formal techniques for small critical invariants if justified; begin with executable properties for branch matching, idempotency, provenance and allowed file changes. Maintain a distinction between satisfying a checker and meeting maintainer intent.
- Limits: no evidence supports introducing a theorem prover for release notes or the whole learning system. Prove selected invariants only when the specification/maintenance cost is worthwhile.

### A48 — Building agents with the Claude Agent SDK

- URL: https://claude.com/resources/articles/building-agents-with-the-claude-agent-sdk
- Published September 29, 2025; Thariq Shihipar. **Full body read**.
- Gather context, act, verify and repeat is a portable loop. Filesystem/search and subagents control information; code and tools execute precise reusable operations. Verification can use deterministic rules, visual checks, or less robust model judgment. Repeated failures should trigger inspection of missing information, search shape, formal rules, tools and representative evals.
- Application: implement clean interfaces for collector, evidence lookup, candidate editor and evaluator; choose deterministic checks wherever feasible. Retain the existing runtime unless SDK migration has measured benefits; provider adapters can expose a common structured task/result contract.
- Limits: old feature/version examples need current documentation before integration. General-purpose computer access should not broaden the already authorized scope of this learning workflow.

## Cross-checks against alternative architecture and older guidance

### A49 — Steering Claude Code: when to use CLAUDE.md, skills, hooks, and subagents

- URL: https://claude.com/resources/articles/steering-claude-code-skills-hooks-rules-subagents-and-more
- Published June 18, 2026. **Full body read**.
- Explicitly separates ambient context, on-demand procedure, isolated work and executable guardrail. A repeated correction about project conventions belongs in concise project/path rules; a reusable playbook in a skill; independently scoped work in a subagent; mandatory side-effect validation in a hook. Diagnose observed mistakes first and test on real work.
- Application: store an improvement-layer classification with every hypothesis, and challenge prompt-only fixes for deterministic failures. Narrow scope and layer separation make lessons easier to maintain. Prompts cannot enforce the GitHub publishing prohibition; tooling/credentials must.
- Limits: this is a Claude Code configuration taxonomy. Map concepts onto the repository's existing runtime instead of adding redundant client-specific files.

### A50 — Multi-agent coordination patterns: Five approaches and when to use them

- URL: https://claude.com/resources/articles/multi-agent-coordination-patterns
- Published April 10, 2026. **Full body read**.
- Constrained subagents, asynchronous messaging, shared artifacts, isolated environments and coordinated teams solve different problems. They vary in communication overhead, coupling, permissions, fault recovery and conflict handling. Rigid workers are efficient for bounded tasks; shared context only helps when coordination needs it.
- Application: assign feedback clusters or alternative hypotheses independently; use immutable file artifacts and one serial consolidator. Code-editing experiments need isolated worktrees/sandboxes, even when analysis agents share read-only evidence. Persist work-item state and prevent concurrent promotion.
- Limits: model peers are not statistically independent merely because they are separate agents. More agents can amplify one mistaken premise.

### A51 — Building multi-agent systems: When and how to use them

- URL: https://claude.com/resources/articles/building-multi-agent-systems-when-and-how-to-use-them
- Published January 23, 2026. **Full body read**.
- Start with a strong single-agent design. Context pollution, truly parallel work and distinct specialist boundaries can justify decomposition; too much shared sequential state, handoffs and coordination can make it worse. Delegation instructions need inputs, output contracts, scope and budgets.
- Application: collector, store and evaluator need not be agents. Use model roles for ambiguous extraction, candidate design and independent criticism; preserve deterministic orchestration and shared schemas. Evaluate role removal/merging as well as role addition.
- Limits: this is architectural guidance, not evidence that a particular number of agents optimizes Valkey workflows.

### A52 — Agent Harness Design: 3 Patterns for Harnessing Claude’s Intelligence

- URL: https://claude.com/resources/articles/harnessing-claudes-intelligence
- Published April 2, 2026. **Full body read**.
- Delegation, explicit planning and exploration harnesses change latency, cost and problem-solving freedom. Constraints can improve predictability while blocking better strategies. Evaluate against actual tasks and model capabilities, then simplify scaffolding that no longer helps.
- Application: maintain hard boundaries for allowed actions and acceptance invariants while letting the candidate model choose implementation details. A lesson should specify required outcome/scope, not lock in a historical reasoning path. Treat orchestration changes as experiments against the same frozen cases.
- Limits: reported pattern comparisons are task/model dependent. Authorization and publication limits are never optimization variables.

### A53 — Common workflow patterns for AI agents—and when to use them

- URL: https://claude.com/resources/articles/common-workflow-patterns-for-ai-agents-and-when-to-use-them
- Published March 5, 2026. **Full body read**.
- Explains single-agent, sequential and multi-agent workflows, task routing, handoffs and choosing complexity by actual needs. A deterministic sequence with clear inputs/outputs is often adequate; specialization and parallelism help only when the work divides naturally.
- Application: define explicit workflow adapters sharing one learning lifecycle. Run collection/normalization deterministically, then extraction, hypothesis, patch, evaluation and human decision as observable stages. Avoid making every pipeline stage a separate conversational agent.
- Limits: overlaps the more detailed engineering sources; retained to cross-check that the final proposal does not overgeneralize multiagent examples.

### A54 — Improve your prompts in the developer console

- URL: https://claude.com/resources/articles/prompt-improver
- Published October 14, 2024. **Full body read**.
- Automatic improvement can restructure a prompt, clarify instructions and refine examples. A usable workflow still compares generated variants in an evaluation suite and uses human feedback to assess them. Concrete examples and structured input improve the rewrite process.
- Application: generated prompt text is a candidate patch, not an approved improvement. Capture prompt diff, originating hypothesis and paired outcome evidence. Improve examples when human feedback identifies ambiguity, without inserting the hidden reference answer.
- Limits: historical console features and prompting techniques can be obsolete; do not import old prefill or reasoning scaffolds into current model adapters. Promotional performance examples are not expected project gains.

### A55 — Evaluate prompts in the developer console

- URL: https://claude.com/resources/articles/evaluate-prompts
- Published July 9, 2024. **Full body read**.
- Representative inputs and side-by-side outputs turn prompt editing into an empirical comparison. Version history and human grading help retain better variants and identify output differences. Test-case generation can bootstrap examples but does not establish production representativeness.
- Application: preserve every candidate and per-case baseline/candidate output, allow human rubric review, and keep hidden evaluation separate from prompt generation. The repository can offer a simple local report without depending on a vendor console.
- Limits: older generic point-scale grading is weaker than later calibrated atomic criteria. Historical console advice should not override the 2026 sources on leakage, uncertainty, grader calibration and realistic task distributions.

## Additional development guidance and complete skill guide

### A56 — Agent observability on the Claude Platform

- URL: https://claude.com/resources/articles/agent-observability-on-the-claude-platform
- Published October 14, 2026. **Full body read**.
- OpenTelemetry traces connect model activity, tool calls and service execution; observability makes trajectories and failures inspectable. Trace correlation, usage and latency allow diagnosing system bottlenecks beyond a final success/failure label.
- Application: carry episode/experiment/trial IDs across collection, inference, tool invocation, patch generation and evaluation. Record versions and errors, and separate outcome metrics from operational cost. A local JSONL trace format can precede a hosted dashboard.
- Limits: an exported trace is not necessarily complete proof of behavior; validate instrumentation coverage. Collect explicit outputs and actions rather than assuming hidden reasoning is available or necessary.

### A57 — How CodeRabbit used Claude to build an agent orchestration system

- URL: https://claude.com/resources/articles/how-coderabbit-used-claude-to-build-an-agent-orchestration-system
- Published May 27, 2026. **Full body read**.
- Review quality required full-repository context and agents/tools built to inspect evidence, not diff-only name guessing. Specialized workflow/hook files supplied repo conventions and a central orchestrator assigned investigation. The team emphasized evaluation and feedback while delivering the product in iterations.
- Application: case reconstruction must include relevant surrounding code and project context, not just comment text. Separate focused evidence gathering from the final lesson decision and make reviewer assertions source-checkable.
- Limits: a vendor-hosted customer case reports experience rather than a reproducible controlled evaluation. Its agent count and time-to-build are not targets for this project.

### A58 — Onboarding Claude Code like a new developer: Lessons from 17 years of development

- URL: https://claude.com/resources/articles/onboarding-claude-code-like-a-new-developer-lessons-from-17-years-of-development
- Published April 28, 2026. **Full body read**.
- Mature project documentation, representative successful prior changes and real verification workflows can externalize tacit expertise. Feedback incrementally improves maintained guidance and reusable procedures. Agents need the same context that humans use to judge whether a change fits the codebase.
- Application: seed backport/factory/release-note examples with accepted human outcomes and why reviewers accepted them. Promote explicit conventions with source evidence. Retrieve branch/version-specific guidance rather than blindly treating one project's cross-branch documentation practice as universal.
- Limits: experience from one long-lived codebase is not quantitative proof. Avoid importing its documentation topology or permissions unchanged.

### A59 — How Claude Code works in large codebases: Best practices and where to start

- URL: https://claude.com/resources/articles/how-claude-code-works-in-large-codebases-best-practices-and-where-to-start
- Published May 14, 2026. **Full body read**.
- Codebase-map instructions, targeted exploration, directory-scoped rules and appropriate tools help agents find relevant facts without stuffing the repository into context. Verification commands and conventions must be discoverable. Start with bounded tasks and use successful existing patterns.
- Application: put a short index of workflow adapters and invariant validators in the repository; let the learner inspect only the relevant paths plus tests. A feedback episode should resolve its code pointers against the historical commit before deriving a lesson.
- Limits: codebase scale and access strategy are workload dependent. Prompt instructions cannot repair missing source snapshots or broken search tooling.

### A60 — Using Claude Code: session management and 1M context

- URL: https://claude.com/resources/articles/using-claude-code-session-management-and-1m-context
- Published April 15, 2026. **Full body read**.
- Session boundaries, context compaction and plan persistence affect task continuity. A larger window does not remove the need to curate context or separate unrelated work. Resumable artifacts preserve decisions across sessions; fresh contexts can avoid prior-attempt contamination.
- Application: create fresh isolated sessions per baseline/candidate trial; persist explicit manifests and source references rather than reusing one growing optimizer transcript. Resume interrupted jobs using verified artifacts, not self-reported completion notes.
- Limits: specific context-window sizes and client commands are historical product details. The planner should not hardcode them as provider-neutral assumptions.

### A61 — How and when to use subagents in Claude Code

- URL: https://claude.com/resources/articles/subagents-in-claude-code
- Published April 7, 2026. **Full body read**.
- Delegation helps context-heavy searches, independent reviews and parallelizable investigation when outputs have clear contracts. Small coupled tasks and work needing the parent's full context can be harmed by delegation overhead. Define success, boundaries, permitted tools and output format.
- Application: use independent rule-disproof and case-label audits where they add evidence; return source IDs and concrete counterexamples. Shared mutation and promotion stay serialized. Track role cost and evaluate whether removing a role changes quality.
- Limits: separate contexts improve isolation but do not establish unbiased independent judgments. A unanimous group can still share a mistaken source or prompt.

### A62 — A complete guide to building skills for Claude (landing page)

- URL: https://claude.com/resources/articles/complete-guide-to-building-skills-for-claude
- Published January 29, 2026. **Full landing page read**; linked guide separately covered as A63.
- Introduces the comprehensive skill-design guide: structure, concrete use cases, testing, iteration, distribution and integration with tools. The landing page itself provides no independent outcome evidence.
- Application: use it to establish official PDF provenance and the guide's release context; use the actual guide/current docs for design details.
- Limits: reading this page alone would not justify a claim to have read the guide. Later skill-creator capabilities supersede some PDF statements.

### A63 — The Complete Guide to Building Skills for Claude (33-page PDF)

- URL: https://resources.anthropic.com/hubfs/The-Complete-Guide-to-Building-Skill-for-Claude.pdf?hsLang=en
- Official guide linked by A62; January 2026 distribution context. **All 33 PDF pages read as extracted text**; reran pages 10–22 after initial output truncation, covering all chapters and references A–C. Layout/illustrations were not independently rendered because semantic reading was the task.
- Covers progressive disclosure, two or three concrete use cases, activation/functional/performance testing, baseline comparison, versioning, error handling, iteration and stopping. Bundled validation scripts provide deterministic checks. Stated trigger/error-rate goals are explicitly aspirational, rough benchmarks. The guide says skill-creator lacks automated suites, reflecting its earlier date.
- Application: distinguish retrieval, output and operational quality. Package concrete examples and validators alongside concise instructions; maintain baseline comparisons and clear scope. Do not import its illustrative percentages as promotion thresholds.
- Limits: March 2026 A16 announces capabilities absent in this guide. API/version, naming and distribution restrictions require current documentation; linked external repositories were not all read.

### A64 — Best practices for prompt engineering for 2026

- URL: https://claude.com/resources/articles/best-practices-for-prompt-engineering
- Published November 10, 2025. **Full body read**, including basic/advanced techniques, troubleshooting and evaluation.
- Clear goals, constraints, audience context and high-quality examples reduce ambiguity; admit insufficient evidence rather than guessing. Start simply and test each added technique. Prompt chaining, prefilling and reasoning scaffolds incur tradeoffs and can date rapidly. The article itself warns against importing all techniques into every task.
- Application: learned prompt changes should address a named observed gap, carry a representative example, and demonstrate a gain over the shorter baseline. Return “insufficient evidence” from lesson extraction. Use provider-supported structured output rather than assuming old formatting tricks remain valid.
- Limits: despite its 2026 title it was published in 2025. Some prefill/reasoning advice is model-specific; current documentation and measured outcomes control.

### A65 — Building effective human-agent teams

- URL: https://claude.com/resources/articles/building-effective-human-agent-teams
- Published June 24, 2026; Kristen Swanson. **Full body read**, including four lessons, examples, question checklist and acknowledgements.
- Clear ownership, shared written context, human-set goals and task-specific autonomy boundaries support collaboration. Repeated review cycles externalize tacit knowledge; weekly lessons/missteps preserve learning. Doer/verifier roles and human-defined rubrics help retain intent. Human review capacity is finite, so batch communication and limit outstanding work.
- Application: name workflow owners and a learning-policy owner; define reduction in maintainer toil subject to quality as the north star. Batch proposals with evidence; track review load and throttle candidate volume. Expand permitted automation only from verified per-workflow results.
- Limits: broad internal context and credentials do not authorize broadening this task's access or publication rights. Feedback visibility and authority remain distinct.


## Coverage audit, disagreements and remaining limits

The inventory records **65 full-read source records** and **329 indexed article titles**. A62 is the landing page for A63, so these represent **64 substantive works**: 60 articles, three living documentation pages and one guide. A canonical-link audit found 65 distinct canonical URLs with no duplicates; all 64 extracted HTML body hashes are distinct, and the guide has a separate extracted-PDF hash. Distinct representations do not imply independent ideas or studies. Forty-eight indexed links match full-read ledger sources; other reads were discovered through Engineering, documentation or cross-links. Remaining indexed pages are explicitly marked `not_read`, including overlapping tutorials, product announcements and adjacent domain examples. A `not_read` entry is never counted as evidence from its body. This is extensive selected-source research, not a claim to have read every potentially relevant Anthropic page. The inventory makes that limitation inspectable.

Individual article metadata was checked independently. Article-library dates sometimes differed from the actual page: the code-review post is October 15 rather than the library's October 16; hillclimbing is September 28 rather than October 7; CodeRabbit is May 27 rather than June 1; large-codebase guidance is May 14 rather than May 12. Article slugs can retain an earlier title: the PR-follow-up slug now hosts the November 24 practical shipping guide. Use canonical page title/date and content hash in provenance. Living docs have a retrieval date, not an invented publication date.

Several findings require judgment rather than combining every recommendation literally:

- Deliberately maintained workflow instructions and automatic experiential memory have different lifecycles. Retain both raw episodes and approved scoped lessons; do not silently turn every reflection into permanent policy.
- Human comments are useful labels with incomplete context. Capture accepted, rejected, intentional, task-local and unresolved dispositions; selection/authority and final outcome matter. A comment's existence alone is not a reward signal.
- Multiagent examples coexist with newer advice to collapse redundant subagents. Use independent work where it adds evidence or isolation, and evaluate coordination cost.
- Prompts and skills guide judgment; mandatory authorization, branch/provenance invariants, evaluator isolation and file scopes require executable boundaries. A successful proxy score does not establish architectural acceptability.
- Historical instructions and capabilities can be superseded. The January guide says skill-creator lacks quantitative automated evals; the March article introduces them. Older generic point scales are weaker than later calibrated atomic checks.
- Initial small suites help debugging; they do not support a universal percentage improvement claim. Predeclare domain-specific criteria, pair trials, expose uncertainty and record regressions.
- Some reported team norms are unsuitable defaults here: deleting an unexplained flaky test, weakening assertions, or bypassing a gate after repeated blocks must not become automatic learner actions. Resolve test policy through existing project governance and preserve required checks.
- Body-text hashes include some residual website navigation and are reproducibility fingerprints, not a claim that every rendered visual, video or linked repository was inspected. The PDF was semantically read, not visually quality-checked.

For the implementation plan, the highest-value direct anchors are A15 (Warp's maintainer-comment outer loop), A44 (Rust migration's inner/outer/memory loops and weakened-test failure), A01 (comments/reverts to challenged, human-approved rules), A02 (controlled hillclimbing), A33 (adversarially tested rule distillation), A16 (skill versus no-skill/model-upgrade evaluations), and A08/A27 (grader calibration and valid evaluation). Other entries test how those ideas transfer to storage, orchestration, permissions, tools, retrieval, CI cost and human review.
