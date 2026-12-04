# Additional primary-source research

Research cutoff: December 4, 2026. These sources supplement the separate OpenAI and Anthropic ledgers. They were chosen for a specific design question: how to turn real corrections into measured improvements to code, orchestration, tools, or instructions. Vendor benchmark results are evidence about those experiments, not forecasts for Valkey.

## Reading and retrieval record

Full article bodies were read for V01–V06. V02 and V03 were readable through web retrieval although direct HTTP downloads returned 403; that limitation is recorded in the fetch manifest. Papers P01–P03 received the explicitly stated reading scope below. A downloaded HTML file is a retrieval record, not proof that every embedded image or linked reference was read.

`source-cache/other-vendors-fetch-manifest.json` records original URLs, redirects, retrieval failures, byte counts and SHA-256 hashes for local downloads. Only that metadata is included in this publication; downloaded HTML/text article bodies remain local research working material.

### V01 — AWS: Introducing agent quality optimization in AgentCore, now in preview

Source: https://aws.amazon.com/blogs/machine-learning/introducing-agent-quality-optimization-in-agentcore-now-in-preview/
Published: May 4, 2026. Full article body read. The older `introducing-the-agent-performance-loop-agentcore-optimization-now-in-preview` URL redirects here.

The article describes production traces feeding evaluation, recommendations, immutable configuration bundles, offline batch evaluation, and optional live A/B testing. Its preview is developer triggered: a recommendation is distinct from the decision to promote. Prompt/tool-description changes can be configuration variants; code changes need separate runtime endpoints. The preview's documented optimization surfaces are narrower than the broader future roadmap.

Application: use a pinned manifest to define a candidate; run it on real cases; retain a control and explicit promotion decision. Keep the evaluator dimensions visible rather than optimizing an unexplained aggregate.

Limit: a CI agent that opens PRs cannot safely replay a live task twice against GitHub. Use local replay, read-only shadow execution, and eventually assignment of different eligible tasks to versions. Do not translate traffic splitting into duplicate backport branches, review replies or releases. AgentCore is an optional implementation adapter, not a necessary platform migration.

### V02 — Microsoft Research: PromptWizard: The future of prompt optimization through feedback-driven self-evolving prompts

Source: https://www.microsoft.com/en-us/research/blog/promptwizard-the-future-of-prompt-optimization-through-feedback-driven-self-evolving-prompts/
Published: December 12, 2024. Full article body read through web retrieval.

PromptWizard alternates generation, evaluation, critique and refinement, including optimization of instructions and examples. Its task-aware process is a useful earlier example of treating prompt design as an experiment instead of a one-off rewrite.

Application: require a baseline and a feedback set before changing a prompt. Record the examples, critique, candidate and results. For Valkey's limited maintainer labels, use small focused experiments with counterexamples.

Limit: the article's task benchmarks and cost comparisons do not establish improvement on repository agents. Example selection can leak answers or overfit. Do not make automatic prompt rewriting the default response to deterministic parser, validation or source-selection defects. Direct download was blocked; this report does not claim a local snapshot of the article body.

### V03 — Microsoft Research: Agent Lightning v1.0

Source: https://www.microsoft.com/en-us/research/blog/agent-lightning-v1-0-a-3500-line-lightweight-agentic-rl-framework-for-training-agents-with-real-harnesses/
Published: November 12, 2026. Full article body read through web retrieval.

The article places a real agent harness inside training and describes pluggable optimization recipes, including prompt optimization and reinforcement learning. Instrumented rollouts and a separation between execution and optimization make framework reuse possible.

Application: make Valkey replay adapters produce a consistent result and trace contract so optimization techniques can be substituted later. Preserve the deployed harness during evaluation; measuring an artificial prompt-only substitute can miss orchestration behavior.

Limit: training infrastructure and weight updates add operational requirements and need reliable rewards and sufficient data. Begin with code, guidance and prompt changes that the existing repository can review and test. Revisit model training only if measured failures remain and the corpus justifies it. Direct download was blocked; web retrieval supplied the body.

### V04 — LangChain: Better Harness: A Recipe for Harness Hill-Climbing with Evals

Source: https://www.langchain.com/blog/better-harness-a-recipe-for-harness-hill-climbing-with-evals
Published: April 8, 2026. Full article body read, including the example table, regression section and caveats.

The implementation uses hand-authored cases, production traces and adapted datasets; tags cases by behavior; separates optimization and holdout sets; establishes baselines; diagnoses traces; and makes targeted harness changes. Human review removes overfit instructions even when scores do not reveal the problem. Stable regression controls coexist with retirement of obsolete cases.

Application: tag Valkey cases by workflow and failure mechanism, retain per-case results, and distinguish a development set from a final withheld evaluation. Keep a small permanent invariant suite while maintaining the broader case collection.

Limit: the published model experiment uses a small selected sample and two behavioral categories. It is not a general guarantee. Repeatedly checking the same holdout during optimization makes it a validation set; a separate final audit is still needed.

### V05 — LangChain: Continual learning for AI agents

Source: https://www.langchain.com/blog/continual-learning-for-ai-agents
Published: April 5, 2026. Full article body read.

The article distinguishes learning at the model, harness and context layers, and distinguishes shared agent learning from per-tenant context. Traces can support all three. Context can update in a task or in an offline job.

Application: organize a lesson by the artifact that should change: deterministic workflow code, shared agent instructions, or scoped repository/branch knowledge. Keep task-local correction separate from a durable shared rule. For this project, schedule cross-run analysis after the task has produced an observable outcome.

Limit: the article is a conceptual taxonomy and product discussion, not an experiment proving that automatic memory updates improve quality. Scope, validation and conflicts require repository-specific design.

### V06 — Google DeepMind: AlphaEvolve

Source: https://deepmind.google/blog/alphaevolve-a-gemini-powered-coding-agent-for-designing-advanced-algorithms/
Published: May 14, 2025. Full announcement article body read, including evaluator description and deployment examples. The linked full white paper was not read for this entry.

AlphaEvolve combines generated programs, automatic verification/scoring and a population of candidate programs. The key transferable condition is that progress must be verifiable. Human-readable code makes successful candidates inspectable and deployable.

Application: favor executable validators for factual requirements and small reviewable patches. Retain alternate candidates and failed experiments rather than accepting every rewrite.

Limit: mathematical and performance objectives offer much stronger automatic signals than maintainer intent. Do not extrapolate the announcement's gains to code-review quality or release-note correctness. Optimizing a proxy such as PR acceptance or review-comment count can reward the wrong behavior.

### P01 — Google DeepMind: AutoHarness

Source: https://arxiv.org/html/2603.03329v1
Read: abstract, main sections 1–5, experimental setup, results and conclusion; appendix B prompts and C function signatures. Appendix A was inspected for evaluation scope; the full generated game-code listings in appendix D were not audited line by line.

The paper refines executable harnesses using execution feedback and search. Its verifier separates legal action from strategic quality. Training and novel-seed evaluation are explicit. A benchmark claim of legal moves across 145 games is distinct from comparative gameplay evaluation on 32 games; full code-policy evaluation is narrower again.

Application: separate hard constraints from quality scores. A lesson that says “do not publish against a stale head” belongs in a mechanically checked publication boundary; semantic backport quality still needs additional evidence.

Limit: legality in observed game rollouts is not a proof for all states. Generated validators must be tested independently; the same candidate must not redefine its own legality standard. The paper describes distillation toward recursive improvement as future work, so this is evidence for harness optimization, not proof of unconstrained recursive learning.

### P02 — ACE: Agentic Context Engineering

Source: https://arxiv.org/html/2510.04618v3
Read: full HTML main text, methods, results, limitations and relevant appendix analyses; PDF appendix prompts, figures 9–14, extracted in full. Rendered the curator prompt page to verify content lost from HTML. Bibliography links were not individually followed.

ACE uses generator, reflector and curator roles and itemized context with stable identifiers. Local delta updates preserve useful detail that can disappear during whole-context rewriting. Helpful/harmful labels, deduplication and pruning support maintenance. The PDF examples expose an implementation detail: the shown curator schemas offer ADD operations, so a complete production lifecycle must separately implement correction and retirement.

Application: store atomic lessons with IDs and provenance; apply validated operations; retrieve a small relevant selection. Preserve full evidence outside the prompt. A curator may propose `supersede` or `retire`, but code validates references and applies the transaction.

Limit: model-generated helpfulness is a hypothesis, not causal attribution. The paper's noisy-feedback experiments do not eliminate poisoning risk. Ground-truth-assisted reflection must not leak the answer into runtime context or withheld cases. Paper prompts request reasoning traces; Valkey should retain observable actions/results and concise diagnoses without requiring hidden reasoning.

### P03 — GEPA: Reflective Prompt Evolution Can Outperform Reinforcement Learning

Source: https://arxiv.org/html/2507.19457v1
Read: main text sections 1–9, algorithms 1–2; appendix A result tables, D–F analyses/merge algorithm, and J inference-search discussion. The HTML omits prompt boxes in B/G/I; those boxes and all search-tree images were not fully inspected. This is explicitly a version-pinned methods read, not a complete reading of the latest paper.

GEPA combines textual execution feedback with prompt mutation, candidate ancestry and per-instance Pareto selection. Its train, validation and test access rules differ; validation scores can select candidates while test contents remain withheld. The paper reports that validation consumes much of the rollout budget and that crossover can help one model while hurting another.

Application: preserve rejected candidates, parent versions and per-case scores. Use textual failure evidence to select a small intervention. If simple bounded experiments plateau, trial GEPA as an optional proposal algorithm behind the same replay and promotion interface.

Limit: benchmark gains are model/task-specific. A score used to select candidates is not an untouched holdout. Initial Valkey implementation does not need evolutionary population management or reinforcement learning to establish a useful loop.

## Decisions supported by this additional reading

The recommendation is to build a small repository-owned experiment system first. It should accept proposed changes to code, tools, prompts or scoped knowledge; execute the real candidate; record per-case results; and keep promotion separate. Optional platforms and optimizers can reuse those contracts later.

There are two apparent tensions worth resolving deliberately. ACE preserves detailed accumulated knowledge while recent prompt-engineering guidance encourages smaller prompts: retain rich evidence and atomic lessons in storage, then select a bounded relevant subset for each task. Evolutionary systems explore multiple candidates while engineering guidance favors one intervention at a time: an experiment can have one causal hypothesis and a few alternative implementations, with independent result records.

## Coverage limits

These sources were discovered through official company research/engineering search, links in the directly relevant papers and articles, and targeted searches for feedback, continual learning, harness optimization, evaluation and memory. They provide additional perspectives beyond the primary OpenAI/Anthropic corpus. This does not assert that every publication by Google, Microsoft, AWS or LangChain was read. Product introductions without a concrete implication, generic RAG material, and broad model-training papers were not expanded into the core reading corpus.
