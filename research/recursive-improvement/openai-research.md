# OpenAI research ledger for valkey-ci-agent

Research date: 2026-12-04 (America/Los_Angeles). Scope: official OpenAI engineering articles, developer blog, documentation and cookbook material directly applicable to learning workflow improvements from maintainer feedback. Inclusion is relevance-based, not a claim to have read every OpenAI publication. The ledger contains 45 substantive article/guide/notebook/PDF-body reads; the catalog audit below distinguishes those reads from discovery-only records. All proposed implementation behavior is a recommendation, not a statement that Valkey already implements it. No GitHub mutations were performed.

## Current finding that changes the design

The current [Prompt optimizer guide](https://developers.openai.com/api/docs/guides/prompt-optimizer) explicitly says the dashboard Prompt Optimizer shut down on 2026-11-30 as part of the OpenAI Evals retirement. It recommends prompts in code, a Promptfoo baseline, and changing one part at a time using the same cases and assertions. Historical notebooks that call the Evals platform are research examples, not a suitable new runtime dependency. Other current docs and the May improvement-loop cookbook independently recommend grading traces and Codex-assisted harness iteration. The Valkey design should use a repository-owned provider-neutral runner and file artifacts.

## Reading ledger

### O01. Harness engineering: leveraging Codex in an agent-first world

URL: https://openai.com/index/harness-engineering/  
Date: 2026-02-11. Read scope: full retrieved article body, including environment, repository knowledge, architecture constraints, entropy management and limitations.

The OpenAI team describes an application built through agents, with engineers primarily improving the environment and feedback paths. Repository-resident knowledge is the system of record; a short AGENTS.md points to deeper documents. Mechanical checks encode architecture and conventions, and error output gives remediation guidance. Agent visibility into logs and UI matters. Recurring garbage collection reduces accumulated drift. The article also describes different merge practices in its particular high-throughput environment; those are context-specific.

Valkey implication: capture comments as evidence, then choose the durable destination: executable invariant, workflow/tool contract, scoped guidance or evaluation. Keep the top-level prompt small. A lesson without a measurable failure and an owning artifact is unfinished. Do not copy the article's merge-throughput practices into Valkey's contributor governance.

### O02. Building self-improving tax agents with Codex

URL: https://openai.com/index/building-self-improving-tax-agents-with-codex/  
Date: 2026-05-27. Read scope: full retrieved article body, including feedback capture, trace analysis, grouping, eval generation and reviewed engineering changes.

The strongest directly matching case study connects practitioner corrections with agent traces, groups related failures, creates focused tests, and asks Codex to propose code, schema, tool, prompt or grader changes. Domain feedback remains the grounding signal; the implementation agent performs engineering work, with validation and engineering review before adoption.

Valkey implication: connect a comment to the exact generated artifact and run version; preserve subsequent human corrections. Aggregate repeated failures across runs into a finding. Each proposal must name its causal hypothesis, affected workflow, regression evidence and concrete patch. A prompt-only optimizer would miss tool and orchestration defects. One helpful correction is a candidate local lesson; it is not automatically a repository-wide rule.

### O03. Rethinking skills and prompts for GPT-6 Astra

URL: https://developers.openai.com/blog/rethinking-skills-and-prompts-for-gpt-6-astra  
Date: 2026-09-11. Read scope: full retrieved body, including simplification process, scope, optionality and examples.

The author recommends checking whether instructions compensate for an older model, removing obsolete forcing functions, narrowing overly broad skill triggers, and making large skills into small focused ones. Keep the intent while loosening unnecessary process prescriptions. New model capability can change which scaffolding helps.

Valkey implication: learned guidance needs provenance, scope, version compatibility, supersession and a removal path. Measure prompt size and conflicting rules. Test candidate rules against safe counterexamples and the actual supported models; prompt accumulation is not evidence of improvement. Use an explicit compression/retirement review when lessons overlap.

### O04. Custom Code Review rules for Codex

URL: https://developers.openai.com/blog/custom-code-review-rules-for-codex  
Date: 2026-07-20. Read scope: full retrieved body, including common patterns, rule authoring, safe examples and evaluation dimensions.

The article starts with repeated code review comments and turns them into concise repository-specific instructions. Useful rules state the invariant, affected scope, consequence, safe path and situations that should not be flagged. Evaluation covers known violations, safe counterexamples, ordinary bug retention and whether feedback is actionable; false positives and overly broad rules are explicit concerns.

Valkey implication: an extracted lesson should contain both a failing example and a safe example, with a scoped activation condition. Evaluate improvement on the motivating issue and restraint on legitimate variants. Avoid converting a preference from one review thread into an unconditional rule for every workflow.

### O05. Prompt optimizer

URL: https://developers.openai.com/api/docs/guides/prompt-optimizer  
Date: living documentation, inspected 2026-12-04. Read scope: complete current guide body, including retirement notice and current workflow.

The guide's current body is short: keep prompts in code, establish a baseline with Promptfoo, change one prompt part at a time, and compare with the same cases and assertions.

Valkey implication: the improvement loop should run from pinned source versions with reproducible local artifacts and provider adapters. Do not make this system depend on the retired dashboard or old Evals APIs. A hosted optimizer can remain an optional adapter only after verifying availability and retention rules.

### O06. Build an Agent Improvement Loop with Traces, Evals, and Codex

URL: https://developers.openai.com/cookbook/examples/agents_sdk/agent_improvement_loop  
Date: 2026-05-12. Read scope: full retrieved notebook body, including Python, prompts, assertions, local provider, HALO grouping and feedback artifacts.

The worked loop preserves agent traces and feedback, grades cases, analyzes repeated failures, routes findings to the owning layer, and gives Codex a bounded improvement task. Changes may belong to prompts, tools, harness logic, graders or fixtures. It uses local, versioned evaluation artifacts and explicitly limits the change surface.

Code audit: the included Promptfoo provider returns the final assistant message from the saved trace. Regrading those outputs tests a grader or diagnosis change; it does not prove a candidate agent became better. A candidate evaluation must execute the modified agent on frozen inputs. Also, the sample evidence validator checks file existence, not whether cited content supports a claim. Replace it with semantic/provenance checks appropriate to the task. Distinguish example code from production readiness. Valkey should preserve this architecture while adding candidate execution, immutable case versions and an independently held promotion suite.

### O07. Evaluation best practices

URL: https://developers.openai.com/api/docs/guides/evaluation-best-practices  
Date: living documentation, inspected 2026-12-04. Read scope: complete current guide body.

The guide recommends defining success first, collecting representative examples including typical, edge and adversarial cases, evaluating early and continuously, and expanding the dataset from real failures. Prefer precise comparisons/classification and specific rubrics over unconstrained judgments. Automated metrics need calibration with human judgment; agent complexity creates additional failure surfaces.

Valkey implication: a maintainer correction should become a regression case with a concrete expected property. Keep hidden validation examples separate from the examples used to generate the patch. Report paired changes for the same tasks and environments. Evaluate both final artifact quality and workflow behavior, rather than using merge rate or a model's self-assessment as the only success measure.

### O08. Context Engineering for Personalization — State Management with Long-Term Memory Notes

URL: https://developers.openai.com/cookbook/examples/agents_sdk/context_personalization  
Date: publication date not relied on; retrieved 2026-12-04. Read scope: full notebook body, including note retrieval, extraction, consolidation and demonstration code.

The example treats durable memory as an application-managed lifecycle: retrieve relevant notes, extract candidate notes, consolidate with existing memory and apply write-back. It distinguishes stable facts/preferences from transient session context. Schemas and explicit consolidation decisions make memory inspectable.

Code audit: the demonstration fallback following failed consolidation parsing appends session notes. Do not use that fallback for Valkey lessons: parsing failure must retain the old memory and quarantine candidates, because appending can persist session-only, contradictory or unsupported material. Store source events and lesson versions separately. A lesson needs workflow scope, evidence, validity interval and supersession links; model-generated memory text is not the source of truth for a PR or release.

### O09. Building Reliable Agents with Memory and Compaction

URL: https://developers.openai.com/cookbook/examples/agents_sdk/building_reliable_agents_memory_compaction  
Date: retrieved 2026-12-04; living example. Read scope: complete current notebook body and code, cross-checked against official search-index body.

The example separates three responsibilities: compaction preserves working state within a long investigation; memory preserves reusable workflow lessons across runs; a reviewed, cited memo remains the record of the actual investigation. It includes a workspace manifest, evidence batches that narrow earlier assumptions, a forced compaction checkpoint, memory generation constraints and explicit generated-memory inspection. The default is an illustrative non-live run.

Valkey implication: keep comments, checks and exact Git revisions in an evidence store; keep continuation state in run checkpoints; put reusable procedures in reviewed lesson artifacts. Do not let a learned claim that a particular backport was safe become a reusable branch policy. Later contradictory comments should narrow or supersede the old lesson while preserving its history.

### O10. Testing Agent Skills Systematically with Evals

URL: https://developers.openai.com/blog/eval-skills  
Date: 2026-01-22. Read scope: full article, fixture table, machine-readable execution, artifact checks, judge schema and iteration advice.

The article starts with observable requirements, builds a small representative prompt set, captures Codex JSONL execution and exit code, and checks both artifacts and behavior. A structured read-only rubric supplements deterministic assertions. Suggested dimensions include outcome, process, style and efficiency; evaluation examples grow from real failures.

Valkey implication: evaluate a learned release-note rule through actual generated notes and preserved inputs. Use deterministic coverage, reference and branch-policy checks first; a calibrated reviewer grades semantic accuracy and editorial quality. Record the command, source revision, exit code and result artifacts. Test activation on realistic paraphrases and negative cases, not only a prompt that names the lesson. Its prose still shows the removed `--full-auto` flag; use current CLI guidance.

### O11. Using skills to accelerate OSS maintenance

URL: https://developers.openai.com/blog/skills-agents-sdk  
Date: 2026-03-09. Read scope: full body including Python/JS skill examples, compatibility policy, release review, integration runner and CI trigger guidance.

This is the closest repository-maintenance analogue: short AGENTS.md rules route into narrowly scoped skills, deterministic scripts handle repeated mechanics, and models interpret source, logs and release diffs. Examples include release readiness, changeset validation, current-doc lookup and installed-package integration checks. Skills are stabilized locally before running in CI. The article emphasizes that exit code alone can miss incorrect API or example behavior.

Valkey implication: keep shared mechanics in scripts and let lessons change the narrow workflow contract that owns the failure. Release notes should derive from a verified release diff and link migration requirements to evidence. Check generated output against intended behavior even when the job succeeded. The author's review policy and reported throughput are organization-specific observations, not evidence that Valkey should change its human review requirements.

### O12. Shell + Skills + Compaction: Tips for long-running agents that do real work

URL: https://developers.openai.com/blog/skills-shell-tips  
Date: 2026-02-11. Read scope: full body and ten implementation tips.

The article describes progressive loading of versioned procedures, explicit routing criteria, negative examples, templates loaded only when relevant, stable execution workspaces and context compaction. It also explains enforcing narrower per-request network permissions within organization policy, and avoiding exposure of raw credentials.

Valkey implication: a backport lesson should be loaded because workflow, branch and failure type match—not because every task receives every historical lesson. Include situations where the rule does not apply. Keep artifacts on disk at known paths and preserve checkpoints across retries. A lesson's text must never be able to expand the runner's network, credential or publishing policy.

### O13. Run long horizon tasks with Codex

URL: https://developers.openai.com/blog/run-long-horizon-tasks-with-codex  
Date: 2026-02-23. Read scope: full article body; screenshots were not independently transcribed.

The experiment externalizes the specification, milestone plan, execution instructions, status and decisions in repository files. Each milestone has acceptance criteria and validation commands; errors trigger repair before advancing. The author explicitly labels the 25-hour build as an experiment, not production-ready evidence.

Valkey implication: an improvement job needs a durable hypothesis, allowed edits, validation plan, status and stopping condition. Preserve records between turns rather than trusting conversation context. Small independently reviewable experiments make failure attribution easier. This is evidence for checkpointing and verification structure, not justification for an unlimited autonomous learner.

### O14. Build iterative repair loops with Codex

URL: https://developers.openai.com/cookbook/examples/codex/build_iterative_repair_loops_with_codex  
Date: 2026-05-11. Read scope: full body, schemas, review/repair/validation implementation and stopping examples.

The example separates structured review, edits to a copy, execution and rubric judgment. Each iteration writes a receipt containing findings, changes, validation and remaining work. Stop reasons include passing checks, attempt bounds, stalled deltas and required human judgment.

Code audit: fixtures intentionally force different pass counts through `target_iteration`/`staged_delta`; their 1/2/3-pass results are instructional, not an empirical convergence benchmark. The validator also treats the model's overall verdict as authoritative even though individual failed cases are separately collected. Valkey must calculate required-case success itself, stop already passing cases, validate agent-returned output paths, and prevent a repair from changing protected tests. Reuse the structured receipts and bounded feedback loop, not the staged benchmark or deprecated Evals modernization target.

### O15. Iterating Development Workflows with Codex

URL: https://developers.openai.com/cookbook/examples/codex/iterating-development-workflows-with-codex  
Date: 2026-08-03. Read scope: full retrieved body, retrospective examples, ownership mapping, prompt changes and implementation flow.

The article makes workflow retrospective work explicit: examine prior runs and human interventions, find recurring friction, determine whether the fix belongs to instructions, skills, tools, harness or product behavior, and test the change. It uses concrete run artifacts and differentiates inadequate task framing from execution-system defects.

Valkey implication: implement a failure-to-owner matrix. Wrong branch enumeration belongs in deterministic code; an unsupported release claim belongs in evidence assembly or semantic evaluation; repeated missing maintainer context can justify retrieval or scoped instructions. Count interventions and reruns alongside artifact correctness. Keep the motivating trace and the resulting patch linked so later maintainers can revisit the causal claim.

### O16. Automating repetitive work at OpenAI with Codex

URL: https://developers.openai.com/blog/automating-repetitive-work-at-openai-with-codex  
Date: 2026-08-25. Read scope: full article body, notebook workflow and indexing mechanism.

The Runme workflow records intent, reviewed plans, commands, outputs, dead ends and decisions in one shared artifact. A companion Markdown index helps future agents find earlier runs. The operator captures why alternatives were rejected and what should change next time. Existing permissions remain outside the reusable notebook.

Valkey implication: create an episode artifact containing the original request, generated artifact, comments, repair decisions and final result. Index episodes by workflow, failure type and source revision. Preserve negative findings and rejected approaches; they can prevent repeated maintainer correction. Reuse an episode as evidence, then derive a compact lesson rather than pasting whole histories into every prompt. Runme itself is optional; plain JSON and Markdown can provide the same record structure.

### O17. Maintaining software with the GPT-6 family

URL: https://developers.openai.com/blog/maintaining-software-with-the-gpt-6-family  
Date: 2026-10-14. Read scope: complete body, prompts, model comparisons, outcomes and caveats.

The author repeatedly incorporates review comments into the next maintenance prompt, scales from a small pass to broader audits, and validates findings against production configuration and history. An explicit suggested experiment replays one original task from the same repository snapshot and model with exactly one AGENTS.md instruction changed. Measurements include task quality, behavior, calls, tokens, time and cost. The article warns that prompt workarounds can become obsolete and low-value improvements can add complexity.

Valkey implication: use paired controlled ablations to prove that an instruction helps. Freeze the source/environment and change one cause at a time. Compare actual accepted findings and maintainer effort, not raw proposal count. Re-run a lesson suite after model upgrades, and retire guidance whose former benefit has disappeared.

### O18. Production monitoring with Codex

URL: https://developers.openai.com/blog/production-monitoring-with-codex  
Date: 2026-11-24. Read scope: full body and process diagram text.

The workflow gathers evidence, forms testable hypotheses, proposes a bounded action, obtains the relevant approval, verifies against agreed signals and documents the outcome. Its retrospective advice is unusually concrete: replay historical incidents, identify where someone corrected the agent, update that exact step, rerun, and compare single-agent and reviewer-agent configurations by time and correction frequency.

Valkey implication: replay real maintainer review episodes offline before promoting lessons. Record which step required correction and why, then measure whether that correction recurs. A second model reviewer should earn its cost through evidence; do not make multi-agent complexity a prerequisite for the first implementation.

### O19. Securing persistent agents like OpenClaw at OpenAI

URL: https://developers.openai.com/blog/securing-persistent-agents-like-openclaw-at-openai  
Date: 2026-11-12. Read scope: full body and configuration examples.

The article separates trusted deterministic networking, identity, configuration and sandboxing from untrusted agent execution and generated code. It describes managed network controls, workspace/process isolation, credential brokerage, separate agent identity and logging of both configuration changes and turns. Model-based review supplements these boundaries.

Valkey implication: the optimizer must not edit the evaluator, promotion policy or publishing permissions that authorize its own experiment. Keep trusted evaluation execution and credentials outside candidate worktrees. Record source policy hashes and configuration changes as well as outputs. The article's OpenClaw-specific settings and internal deployment figures are not needed for the initial Valkey design.

### O20. Building security review into your SDLC with Codex Security

URL: https://developers.openai.com/blog/building-security-review-into-your-sdlc-with-codex-security  
Date: 2026-11-23. Read scope: full article, context artifacts, scoped review modes, exact-revision examples and sample CI workflows.

The article distinguishes engineering instructions, evaluation policy, a system threat model and supporting knowledge. Findings should include locations, reasoning, severity, confidence, remediation and explicit coverage/exclusions. A diff scan and a component scan answer different questions. GitHub PR assessment uses authenticated base/head metadata and records scan artifacts.

Valkey implication: feedback trust and publishing permissions belong in a protected policy; learned workflow instructions belong elsewhere. A candidate report should identify exact base/head hashes, evaluated workflows, omitted cases, failures and limits. Shared helper changes require testing their consumers even if those consumers' files did not change. Keep scan evidence distinct from a generated conclusion.

### O21. Codex as a platform: build on the open agent harness

URL: https://developers.openai.com/blog/codex-as-a-platform  
Date: 2026-08-19. Read scope: complete article body and integration-layer comparison.

The application owns its business context, records, tools and controls; the harness supplies task execution, context, tool use, progress and configured execution boundaries. The article distinguishes bounded `codex exec` jobs, programmatic SDK workflows and interactive app-server lifecycle control.

Valkey implication: keep the learning data model and evaluation runner provider-neutral. An implementation worker can use an existing Codex or Claude adapter without making the lesson store depend on that vendor's thread state. Bounded CI work probably needs the current execution adapter, not a new app-server product. Tool, prompt, environment and harness versions are separate experiment variables.

### O22. Using Codex for education at Dagster Labs

URL: https://developers.openai.com/blog/codex-for-documentation-dagster  
Date: 2025-10-27. Read scope: full body, CONTRIBUTING.md example, PR-to-doc workflow and documentation-coverage experiment.

The case study reports that clearer contributor guidance improved Codex output, and that inspecting actual PR diffs plus implementation supports better documentation. It proposes generating executable code from documentation and testing that output as an indirect coverage signal.

Valkey implication: release-note cases should include PR diffs and authoritative implementation context, not only titles. Learn editorial policy from reviewed corrections. For instructions, test that following them produces a useful result; a plausible document alone is weak evidence. The article's proxy from successful generated code to human comprehension remains indirect and should not be treated as a complete documentation-quality metric.

### O23. Optimizing Customer Support Agents for Cost and Quality

URL: https://developers.openai.com/cookbook/examples/agent_optimization/optimizing_agents_for_cost_and_quality  
Date: 2026-09-14. Read scope: full current notebook, tables, simulation limitations, live helper descriptions and judge flow.

The pattern is baseline measurement, one change at a time and quality gates before savings. It measures whole-workflow outcomes, including retries and human work, and separates online response work from offline analysis. It explicitly distinguishes a legitimate escalation, case opening and actual customer resolution.

Evidence caveat: default numbers come from synthetic traces, fixture-derived routing/actions and modeled timing/token/cache formulas. Even optional real judge calls assess canned outputs. They do not establish real model gains. Valkey should measure cost per accepted useful artifact including failed candidates, evaluation and maintainer corrections. Compare critical correctness by workflow slice before using aggregate cost or latency. Record cached replay versus new candidate execution and keep judge cost separate from worker cost.

### O24. Harness-aware evaluation of plugins

URL: https://developers.openai.com/cookbook/examples/partners/harness_aware_plugin_evals/harness_aware_plugin_evals  
Date: 2026-09-23. Primary joint OpenAI/deepsense.ai article. Read scope: full body, three evaluation layers, fixture code, result caveats and repeat analysis.

The same cases run through direct tools, a standalone model loop and the deployed harness. Prompt framing, shell availability, tool configuration and turn limits change behavior. Candidate filesystem access is denied to protect expected answers and credentials. Repeats reveal that stable aggregate scores can conceal unstable individual cases.

Valkey implication: use cheap helper tests during iteration, then evaluate actual Claude/Codex workflow execution with pinned versions before promotion. Keep withheld answers and grade configuration outside candidate workspaces. Measure per-case repeat success and tool behavior. The five-case demo grader checks calls and a nonempty answer, not semantic answer correctness; add artifact-level grading. Its recorded before/after run is a teaching artifact, not proof that guidance improves all deployments.

### O25. Macro Evals for Agentic Systems

URL: https://developers.openai.com/cookbook/examples/partners/macro_evals_for_agentic_systems/macro_evals_for_agentic_systems  
Date: 2026-05-19. Primary joint OpenAI/Slalom article. Read scope: full notebook including loading, normalization, clustering, impact ranking and trace diagnosis.

The example joins per-run evaluations with compact trace documents, discovers recurring patterns and narrows investigation to upstream events. It distinguishes generated case type, run outcome, local evaluation finding and cross-run behavior pattern. Clustering and suspect scores prioritize inspection; the authors explicitly do not claim causality. Saved synthetic traces and labels permit offline replay.

Valkey implication: aggregate related maintainer corrections across episodes while retaining the ability to inspect original events. Count independent episodes, not duplicate comments. Slice by workflow, prompt/model and branch before labeling a pattern general. A review pause or blocked run may be correct behavior. Start with a small human-auditable taxonomy and grouping; topic modeling is optional when data volume justifies it. Do not treat cluster proximity as proof of the defect's owner.

### O26. Self-Evolving Agents — A Cookbook for Autonomous Agent Retraining

URL: https://developers.openai.com/cookbook/examples/partners/self_evolving_agents/autonomous_agent_retraining  
Date: 2025-11-04; currently archived. Primary joint OpenAI/Bain example. Read scope: full notebook, UI instructions, four graders, prompt versioning, two loops, GEPA adapter and appendix.

Useful ideas are feedback-rich reflection, versioned candidates and bounded attempts. Critical code caveats: a lenient pass accepts three of four graders or a sufficient average; versions are evaluated on different section counts; the best-candidate updater stores the most recent passing candidate, while prose claims highest cumulative selection. Aggregate totals are only printed. The small loop reads five rows. The GEPA validation prefix remains inside the full training set, so the declared split overlaps. The final static-metaprompt example forbids summarizing, undermining the original task.

Valkey implication: never promote on an aggregate that can hide critical failures. Enforce disjoint episode-based splits and equal evaluation exposure. Verify the implementation matches its prose and preserve task intent. Use the current local evaluation approach instead of its retired hosted-Evals mechanics. This is a prototype and failure-analysis source, not a production blueprint.

### O27. Building resilient prompts using an evaluation flywheel

URL: https://developers.openai.com/cookbook/examples/evaluation/building_resilient_prompts_using_an_evaluation_flywheel  
Date: 2025-10-06; currently archived. Read scope: full article including open/axial coding, synthetic coverage and judge alignment.

The methodology is analyze failures qualitatively, measure their frequency with a baseline, then make targeted changes. Open coding starts with concrete symptoms before grouping into a taxonomy. Synthetic examples vary explicit dimensions and perturbations. Judge accuracy alone can be misleading on imbalanced labels; compare its failure detection and correct-pass recognition against expert labels on separate calibration and test splits.

Valkey implication: begin by reading a bounded historical sample of genuine maintainer corrections. Build categories from that evidence rather than imposing a generic taxonomy alone. Calibrate semantic graders on known acceptable and unacceptable release notes/backports. Keep expert disagreement visible. The article's suggested split ratios and 50-case starting sample are examples, not universal thresholds; its dashboard optimizer steps are superseded.

### O28. Use Codex CLI to automatically fix CI failures

URL: https://developers.openai.com/cookbook/examples/codex/autofix-github-actions  
Date: 2025-09-30; archived. Read scope: complete current page including new archive warning and old YAML.

The page now explicitly warns that its original job exposed a provider credential to repository-controlled execution while also granting repository writes. It links to current separated patch-generation/publication guidance. The high-level trigger remains useful: a failed workflow is evidence for a bounded repair task followed by validation.

Valkey implication: treat historical automation snippets critically, including official ones. Execute candidate code in a job without publishing credentials, save a patch/report, and let an independently governed publisher apply an authorized action. Under this task's guardrail, outputs remain local-only. Failure metadata must identify the exact failed revision; a branch name alone can move between observation and repair.

### O29. Non-interactive mode

URL: https://learn.chatgpt.com/docs/non-interactive-mode  
Date: living official docs, inspected 2026-12-04. Redirect target of developers.openai.com/codex/noninteractive. Read scope: full body, structured output, authentication, resume and current CI example.

Current `codex exec` supports JSONL events, final-message artifacts and schema-constrained results. The docs recommend scoping API credentials to the execution mechanism, avoiding job-level credentials around repository-controlled code, and separating generation from publication. `--full-auto` is no longer supported. Resume reuses saved workspace and permissions unless explicitly overridden.

Valkey implication: pin the CLI adapter version and record full events, status and usage alongside the final artifact. Schema validity is necessary but cannot prove a claim is correct. Verify restored scope and policy during resume. The current CI example is a pattern to inspect and harden for the host repository; it does not authorize any publishing under the user's Valkey rule.

### O30. Codex GitHub Action

URL: https://learn.chatgpt.com/docs/github-action  
Date: living official docs, inspected 2026-12-04. Redirect target of developers.openai.com/codex/github-action. Read scope: complete body and security checklist.

The action runs the execution adapter under explicit sandbox/privilege policy, supports prompt files and pinned versions, captures final outputs, and restricts trigger users. It separates a model job from feedback posting in its example. The docs note that a read-only Codex sandbox alone does not protect secrets from elevated runner privileges.

Valkey implication: keep candidate execution, trusted grading and any future publication as separate permission domains. Treat public comments, issue text and PR metadata as untrusted data even when a trusted maintainer caused collection. Pass verified identity/association fields separately from comment content; a string claiming to be a committer is not authorization. Pin dependencies and adapters in the reproducibility manifest.

### O31. Evaluate agent workflows

URL: https://developers.openai.com/api/docs/guides/agent-evals  
Date: living docs, inspected 2026-12-04. Read scope: complete current 156-word body.

The current guide recommends traces covering model calls, tools, guardrails and handoffs; checks on final and important intermediate actions; and the same cases before and after prompt/tool/workflow changes. It now points to Promptfoo for runnable evaluations.

Valkey implication: evaluate exact tool arguments and approval boundaries alongside the release note or patch. A final answer can look correct while the workflow used an unauthorized or incorrect intermediate action. Keep trace normalization independent from provider-specific storage.

### O32. Trace grading

URL: https://developers.openai.com/api/docs/guides/trace-grading  
Date: living docs, inspected 2026-12-04. Read scope: complete current 39-word body.

The page states that the Evals-dashboard grading workflow shut down on 2026-11-30. Agents SDK traces remain useful; the page redirects the evaluation workflow conceptually to the current agent-evaluation guide.

Valkey implication: retain trace capture and offline grading, but build no dependency on the old dashboard's grading workflow.

### O33. Graders

URL: https://developers.openai.com/api/docs/guides/graders  
Date: living docs, inspected 2026-12-04. Read scope: full body, all grader types/examples and limitations.

The guide now distinguishes supported fine-tuning graders from retired hosted-Evals graders. The useful transferable distinction is exact/string checks, text similarity, model rubrics and executable checks. It recommends calibrated model graders, varied examples and testing whether known quality orderings are preserved.

Valkey implication: prefer executable requirements for branch selection, coverage and citation resolution; use calibrated semantic criteria for factual support and maintainer intent. Do not equate text overlap with release-note correctness. Judge configuration and its expert-labeled calibration suite require their own versions and review. Invalid, refused or missing grades are unavailable evidence, not passing results.

### O34. Building Consistent Workflows with Codex CLI & Agents SDK

URL: https://developers.openai.com/cookbook/examples/codex/codex_mcp_agents_sdk/building_consistent_workflows_codex_cli_agents_sdk  
Date: 2025-10-01; archived. Read scope: full notebook including single-agent demo, role prompts, handoffs and trace discussion.

The example externalizes requirements and per-role deliverables, routes handoffs through an orchestrator and records tool/handoff traces. Its current warning says `codex mcp-server` is deprecated for new integrations, recommends SDK or app-server, and states this is not a migration example.

Valkey implication: preserve explicit ownership and artifact contracts when using specialists. Deterministic runtime checks must enforce completion; a prompt telling a coordinator to verify file existence does not guarantee validation or correctness. Reuse the current adapter rather than adding the deprecated MCP execution surface. Start with one learner and an independent evaluator unless measured evidence supports additional roles.

### O35. Unrolling the Codex agent loop

URL: https://openai.com/index/unrolling-the-codex-agent-loop/  
Date: retrieved 2026-12-04. Read scope: full retrieved article body, prompt assembly, tool execution, state and compaction discussion.

The article explains the harness as the loop that assembles context, invokes the model, executes tools and continues from results. Prompt prefixes include environment and repository instructions; the model response alone is only one component of the resulting behavior. Tool results and context management affect subsequent decisions.

Valkey implication: version the assembled prompt and relevant retrieval alongside model, tools, harness and environment. When a maintainer identifies a problem, inspect the run to determine whether the needed evidence was missing, instructions conflicted or a tool returned the wrong result. A prompt hash by itself is insufficient reproduction metadata.

### O36. Unlocking the Codex harness: how we built the App Server

URL: https://openai.com/index/unlocking-the-codex-harness/  
Date: retrieved 2026-12-04. Read scope: full retrieved body, protocol/lifecycle design and integration discussion.

The App Server exposes thread/turn lifecycle, streamed activity and approval interactions around the existing harness, allowing different clients to use the same execution system. Product logic and execution transport remain distinct concerns.

Valkey implication: normalize durable run identity and event provenance in the application's schema. Provider adapters can collect events without owning the lesson store. Interactive agent lifecycle support is optional for a batch improvement pilot; avoid introducing a new orchestration layer solely because an example uses one.

### O37. Open-source Codex orchestration with Symphony

URL: https://openai.com/index/open-source-codex-orchestration-symphony  
Date: retrieved 2026-12-04. Read scope: full retrieved engineering article, orchestration/issue workflow and limits; repository implementation/specification not independently audited.

Symphony describes turning issue-tracker work into isolated agent workspaces with observable evidence for review. The work contract is versioned in the repository, and orchestration handles task state and execution rather than replacing the code-review process.

Valkey implication: a learning finding can become a scoped improvement work item with its own workspace, bounded patch, test results and evidence. Guard against duplicated candidates when an issue is reobserved, and preserve job identities across retries. Treat the architecture as an optional scaling reference; the initial learner can use existing job scheduling and workspace machinery.

### O38. Inside our in-house data agent

URL: https://openai.com/index/inside-our-in-house-data-agent/  
Date: retrieved 2026-12-04. Read scope: full retrieved body, context layers, tools, memory and learning discussion; internal implementation unavailable.

The case study assembles multiple context layers rather than relying on a single prompt: system metadata, human descriptions, usage/history, organizational knowledge and contextual relationships. It describes using prior investigations and feedback to make future work more effective while grounding answers in source systems.

Valkey implication: maintainers' words need repository context: branch policy, actual diff, prior decisions, checks and final edits. Retrieval must be scoped to the current workflow and version. A learned convention should point back to reviewed evidence rather than become an unsupported claim through repetition. Internal results are case-study observations and cannot establish performance for Valkey without replay tests.

### O39. Optimize Prompts

URL: https://developers.openai.com/cookbook/examples/optimize_prompts  
Date: 2025-07-14; archived. Read scope: full notebook, checker/rewrite prompts, schemas, golden cases and examples.

The prototype checks genuine instruction contradictions, incomplete output contracts and conflicts between examples and explicit rules, then rewrites only the affected parts. Checker prompts explicitly constrain over-reporting and distinguish redundancy from impossibility. The system uses hand-labeled golden cases and structured findings.

Valkey implication: before adding a lesson, compare it with existing scoped instructions and examples. A candidate should preserve original intent and capabilities; apparent ambiguity is not permission to invent a new policy. Include no-change cases and false-positive checks. Code caveat: the demonstration always returns `changes: true`, so calculate actual content differences instead. Its small development golden set does not establish generalization, and retired optimizer references are historical.

### O40. Moving from OpenAI Evals to Promptfoo

URL: https://developers.openai.com/cookbook/examples/evaluation/moving-from-openai-evals-to-promptfoo  
Date: retrieved 2026-12-04. Read scope: complete current guide, mapping, manual recreation and grader-validation advice.

The guide maps test cases, prompts, providers and scoring criteria into portable configuration. It says manual recreation does not require an export feature and creates new runs distinct from old hosted results. Recreated graders, especially model judges and similarity scores, need validation before regression decisions.

Valkey implication: keep evaluation data and assertions in repository-owned formats. A runner migration must be a separate measured change; numerical scores from two different grading implementations are not directly comparable. This guide supports the retirement finding independently from the brief optimizer and trace-grading notices.

### O41. Using PLANS.md for multi-hour problem solving

URL: https://developers.openai.com/cookbook/articles/codex_exec_plans  
Date: 2025-10-07; archived. Read scope: full article and complete embedded planning document.

The example plan is self-contained, records decisions and discoveries, maintains progress, specifies exact repository context and defines observable outcomes. It includes validation, idempotence, recovery and retrospective sections so another worker can resume without chat history. Its formatting and terminology are examples rather than built-in model features.

Valkey implication: a proposed improvement should ship with the motivation, affected paths, causal claim, concrete tests, expected outcomes, rollback and remaining uncertainty. Preserve these as artifacts independent of the worker's conversation. Do not mechanically impose the article's lengthy plan template on every small lesson or assume its prose alone enforces completion.

### O42. Context Engineering — Short-Term Memory Management with Sessions

URL: https://developers.openai.com/cookbook/examples/agents_sdk/session_memory  
Date: 2025-09-09. Read scope: full body and trimming/summarization implementations, outputs and evaluation suggestions.

The notebook compares deterministic last-turn trimming with generated summaries. Trimming loses earlier constraints; summarization can distort facts and propagate errors. It recommends transcript replay, next-step accuracy, entity checks, dropped-constraint tracking and before/after token measurements. Synthetic summaries are labeled separately from genuine messages.

Valkey implication: retain immutable raw events outside compacted context. A summary should preserve unresolved maintainer concerns, superseded assumptions and evidence links, while remaining derived data. Do not use the example's retained `get_full_history` view as the original audit log: trimmed/replaced events are already absent. Production compaction also needs revision-aware concurrency handling and support for structured tool/event content; the example is not a general-purpose event store.

### O43. Build a per-run spending controller with the Responses API

URL: https://developers.openai.com/cookbook/articles/per_run_spending_controller_responses_api  
Date: 2026-08-17. Read scope: full article and controller implementation.

The controller reserves a worst-case request cost before submission, settles confirmed usage and blocks on uncertain charges. It warns that process-local locking does not coordinate workers, retries may incur charges, account alerts may lag, and example prices/limits are fictional. The provided controller covers a narrow synchronous model-token case, not tools, storage or background workflows.

Valkey implication: the improvement scheduler should enforce independent limits for experiments, workers, attempts, time and total spend. Use atomic shared reservations if multiple workers share a budget; charge failed and interrupted attempts. A timeout does not prove a process stopped. Capture actual usage and explicit unavailable accounting, and do not allow the optimizer to raise its own bounds. Adopt the accounting principles with the existing provider cost model rather than copying this limited controller.

### O44. Safety in building agents

URL: https://developers.openai.com/api/docs/guides/agent-builder-safety  
Date: living docs, inspected 2026-12-04. Read scope: complete current 66-word body.

The guide says Agent Builder shut down on 2026-11-30 and directs migrations to preserve safeguards across handoffs: untrusted inputs, data passed to tools and reviewer authorization. Rebuilt workflows need cases that exercise those boundaries.

Valkey implication: candidate and provider migrations must retain the workflow's trust and approval properties, including the prohibition on publishing to valkey-io under this task. Evaluate those properties through actual execution rather than assuming an old guardrail survives a harness change.

### O45. A practical guide to building agents

URL: https://cdn.openai.com/business-guides-and-resources/a-practical-guide-to-building-agents.pdf  
Date: publisher date not asserted. PDF creation metadata: 2025-04-07. Retrieved 2026-12-04, HTTP 200. Read scope: complete text extracted from all 34 pages, including instructions, tools, orchestration, guardrails, code, conclusion and resource page. Layout/images were not independently assessed.

The guide distinguishes judgment over unstructured inputs from deterministic execution, recommends establishing an evaluation baseline, defines standard reusable tools and explicit instructions, and starts orchestration with one capable agent before splitting roles. It emphasizes exit conditions, failure thresholds, appropriate human intervention and controls outside prompts. Improvements should come from real users and edge cases.

Valkey implication: use models for interpreting review feedback and proposing scoped changes, with deterministic ingestion, permissions, state transitions and gating. Let measured tool/instruction complexity justify specialists. Preserve concrete actions and observable outputs in each workflow. The guide's older model/API examples and optimistic concurrent guardrail execution are not a current implementation contract; protected operations must wait for required checks.

Audit: 7,759,978-byte PDF; 4,242 extracted words. PDF SHA-256 `4b975a125f3884443f2b6f4ff121866b6219e418dc9e6fa100308e70032bbaa1`; extraction SHA-256 `d5bd9afdee8c269dcd75fc44dd07e90aaae50760d5ed37f138a06dbbec49c4f1`.

## Catalog audit and scope boundaries

The audit uses publisher-owned catalogs, primary article bodies and links from those bodies. It does not count search snippets, index cards, body downloads alone or linked third-party claims as completed article reads.

- **Developer blog:** inspected the current official index, which contains **40 unique actual article URLs** after removing topic/navigation links. Its raw relevant-path extraction has 46 entries. Metadata is in `openai-catalog-discovery.json`. All 40 titles and available descriptions/date labels were screened. The 14 directly applicable blog bodies have independent HTTP status, body-word counts and hashes in `openai-body-audit.json`; 13 are full-body reads in this ledger, and the remaining time/async article was screened only.
- **Current Cookbook:** retrieved the publisher's current search-index JSON from `/cookbook/search-index/50890f64e55cbcde.json`; screened all **61 entries** by title/description/tags, then read selected complete bodies/code. The deliverable `openai-cookbook-catalog.json` retains metadata and body word counts, not copyrighted full article text.
- **Cookbook archive:** inspected all index labels for **261 entries: 249 examples and 12 articles**. Metadata is in `openai-cookbook-archive-discovery.json`. Current and archive catalogs have no URL overlap in this snapshot, giving **322 unique cookbook entries screened**. Older directly applicable material was read while marking deprecated APIs and interfaces.
- **Engineering:** read the current engineering index's nine visible cards and followed directly relevant older sources and links, supplemented by targeted site searches. `?page=2`, `?page=3` and `?page=4` did not yield usable additional catalog pages. Direct HTTP to openai.com and its sitemap returned 403, so engineering bodies relied on web retrieval. This is a declared catalog limitation, not a claim that nine cards cover the entire engineering archive.
- **Documentation:** followed the current optimizer, trace, agent-evaluation, grading and safety guides and the official redirects to current Codex automation/action docs. Rechecked product availability against December 2026 notices instead of relying on older code samples.

**Depth:** 45 ledger entries include full retrieved substantive bodies. This means prose, embedded prompts, code, warnings, limitations and appendices where present. Website navigation/chrome and linked implementation repositories are outside that body-read claim. Video content and screenshots without text equivalents were not independently transcribed; no demo was executed and no reported benchmark was independently reproduced. The practical-guide PDF has complete text extraction and is included, with no layout or nontextual-illustration claim.

**Exclusions after catalog screening:** image/video/audio generation and voice-only evaluation recipes; vector-database setup and vendor-specific retrieval demos; model-serving/fine-tuning deployment tutorials; financial, healthcare and commerce domain implementations whose transferable mechanism is already covered by direct workflow/evaluation sources; old individual hosted-Evals API use-case recipes superseded by current evaluation guidance; model-specific prompting parameter reference guides; frontend/game/design examples; account administration, payments, licensing and marketing/product announcements. The time-awareness/async article is relevant to scheduler UX but was not needed to establish cross-run learning and is a screened/partial source, not a body read. These exclusions define task relevance; they do not assert that excluded articles lack all useful ideas.

## Concrete requirements carried into the Valkey design

The following are this researcher's proposed requirements, derived from the combined evidence above rather than copied from one source:

1. **Evidence before instruction.** Store the exact task, generated artifact, tool/check outcomes, maintainer feedback and final correction with stable IDs and source revisions. Keep append-only raw events separate from summaries and reusable lessons.
2. **Scope and ownership.** Classify a failure before patching: missing evidence, incorrect helper, orchestration, prompt, ambiguous policy, evaluation defect or environment. Route the change to the layer that caused it. Scope lessons to the workflow and applicable branch/version conditions.
3. **Controlled experiments.** Freeze baseline/candidate source, cases, environment, harness, model and grader versions. Execute the actual candidate; old-output replay only validates regrading. Use paired cases, safe counterexamples, repeated trials and independent withheld cases.
4. **Protected evaluation.** Keep expected answers, critical assertions, promotion policy and publishing credentials out of candidate-controlled workspaces. Critical requirements are conjunctive gates, not an average that other scores can offset. Missing evidence or unavailable grades cannot count as passes.
5. **Small reviewed patches.** Produce a patch and an evidence packet containing hypothesis, changed files, before/after results, regressions, limits and rollback. A model suggestion or schema-valid result does not authorize promotion.
6. **Lesson lifecycle.** Version activation, supersession, conflicts and retirement. Test removal as well as addition, including after model upgrades. Retrieve only relevant guidance and measure context cost.
7. **Measured recursion.** When an episode reveals a flaw in learning or grading, create a separate improvement proposal against the learner or evaluator. The current candidate cannot change the rules by which its own experiment is accepted.
8. **Operational bounds.** Reserve shared budget atomically; cap attempts, wall time, workers and patch scope. Preserve process identities and audit artifacts across retries. Stop on stalled deltas or unresolved decisions and retain the evidence needed for review.
9. **Outcome metrics.** Prioritize correct accepted artifacts, fewer repeat maintainer corrections and reviewer effort. Also track rejection/false-positive rates, repeated-case stability, cost per accepted outcome and model/harness slice regressions. Merge counts and successful process exits are incomplete proxies.
10. **Provider independence.** Keep event, lesson and evaluation schemas in application code and files. Adapt OpenAI/Claude execution and tracing beneath those contracts. No new dependency on retired OpenAI Evals, Agent Builder or deprecated Codex MCP-server workflows.
