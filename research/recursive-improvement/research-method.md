# Research scope, reading audit and decision traceability

Cutoff: December 4, 2026, America/Los_Angeles. The objective was a concrete plan for valkey-ci-agent to learn from maintainer/committer feedback across backports, software-factory changes, release notes and shared workflow code.

The work used three parallel research tracks: Anthropic/Claude, OpenAI, and current repository/feedback analysis. A fourth track examined other vendors and original research. The primary agent synthesized the implementation and data contracts; the repository and vendor researchers then audited that synthesis. Distinct ownership of reports avoided concurrent edits to the same artifact.

## What “read” means here

**Full body read** means the retrieved substantive prose was read through its conclusion, including embedded code, prompts, warnings and relevant appendices where present. It does not mean all linked websites, videos, image-only content or implementation repositories were also read. Each ledger describes exceptions.

**Screened** means a title, description, tags or index record was examined to decide relevance. Screening is not a body read. A downloaded file or search snippet alone is not a completed read either.

**Partial or targeted paper read** means only the sections explicitly named in the ledger were read. These papers are not added to the full-body census.

The source notes are original analysis rather than wholesale reproductions. Detailed code/notebook audits distinguish an article’s architecture from the guarantees its sample code actually supplies. Reported vendor gains are not represented as independently reproduced results.

## Coverage census

| Corpus | Discovery coverage | Completed reading scope |
|---|---|---|
| Anthropic/Claude | 31 official resource-index pages fetched; 329 distinct article links/titles indexed; Engineering, official docs and article cross-links also inspected | 65 full-read records: 60 articles, 3 living docs, 1 guide landing page and the complete 33-page guide |
| OpenAI developer blog | 40 actual article URLs screened after separating navigation/topic links | Relevant complete bodies represented in O01–O45 |
| OpenAI Cookbook | 61 current and 261 archived entries screened; 322 unique catalog entries | Relevant complete notebooks/articles, including embedded code, represented in O01–O45 |
| OpenAI Engineering/docs | Nine current Engineering cards, targeted older links/searches, and current documentation/redirects | Together with the rows above, 45 full substantive source reads, including the complete 34-page practical guide |
| Other company articles | Targeted official Google DeepMind, Microsoft Research, AWS and LangChain sources | 6 full article reads, V01–V06 |
| Original research | AutoHarness, ACE and GEPA | 3 explicitly scoped methods/paper reads, P01–P03; not counted as complete paper reads |
| Repository | Pinned current source; 14 CI-agent PR exports, 9 Valkey PR exports, latest 50 bot-PR metadata rows and selected commit APIs | Code/feedback analysis, 10 seed families, existing-contract verification and one new synthetic regression |

There are **116 full-read source records**, representing **115 substantive works**: Anthropic’s landing page and its PDF are two records for the same guide. The three scoped paper reads are additional. These counts describe the documented corpus, not every potentially relevant publication on the internet.

The repository sample is purposeful rather than an organization-wide feedback census. It provides grounded integration points and seed evaluations. Full production corpus collection is a proposed implementation phase.

## Reproducibility files

| Artifact | Contents |
|---|---|
| `anthropic-source-inventory.json` | 329 indexed links; read/not-read dispositions; 65 reading records with canonical URLs, dates, body/file hashes and substantive-work identity |
| `openai-reading-inventory.json` | O01–O45, reading scope/date, canonical URL and retrieval evidence |
| `openai-catalog-discovery.json` | Official developer/Engineering catalog observations and status |
| `openai-cookbook-catalog.json` | Current 61-entry catalog metadata |
| `openai-cookbook-archive-discovery.json` | Archived 261-entry catalog metadata |
| `openai-body-audit.json`, `openai-additional-body-audit.json` | HTTP/body checks where retrieval succeeded |
| `source-cache/other-vendors-fetch-manifest.json` | Other-source requests, redirects, status, byte counts and hashes |
| `repository-evidence/` | Public PR/comment/review exports and selected historical commit API records; the duplicate source archive/snapshot is excluded from publication and available through the pinned Git revision |

Hashes identify the content retrieved during this pass. They do not establish that an article’s claims are correct, or that all rendered visual content was inspected.

## Inclusion and stopping method

Search and catalog screening covered these mechanisms:

- Expert/user/reviewer corrections feeding future work.
- Evaluation-driven development, graders, replay, human calibration and regression.
- Harness, workflow, tool and prompt optimization.
- Durable memory, context selection, consolidation and instruction maintenance.
- Coding-agent review/repair, software maintenance, CI, release work and skills.
- Agent orchestration, isolation, operational bounds and evidence provenance.

Directly matching sources were read first, then their relevant linked foundations, then catalog-discovered late material and historical predecessors. Separate coverage passes found exact-match sources beyond the engineering indexes, including Warp’s maintainer-comment loop, the Rust migration memory process, OpenAI’s workflow retrospectives, and current harness-aware evaluation.

The pass stopped after the core mechanism clusters had direct primary evidence, current/historical differences were recorded, the catalog sweeps and gap passes were completed, and the repository-specific plan had been independently checked. The resulting plan does not depend on a single vendor example.

Excluded after screening: unrelated product/business news, image/audio/video generation, generic frontend demos, model-serving infrastructure, domain examples without an additional relevant mechanism, and obsolete hosted-evaluation recipes whose transferable method is covered by more direct current sources. Some adjacent tutorials remain explicitly unread; no claim is made about their full contents.

This is an extensive, auditable selected-source review. It cannot certify that every possible relevant article was found, and it does not claim “thousands read.” The inventories expose that boundary instead of disguising discovery as reading.

## Retrieval limits and freshness

Direct HTTP access to `openai.com` and its sitemap returned 403; the relevant Engineering article bodies were read through web retrieval. Attempts to extend the Engineering index using pages 2–4 did not yield usable catalog pages. Older coverage used direct links, article references and targeted searches, so the Engineering archive is not a complete enumerated census.

Microsoft Research direct downloads also returned 403, while web retrieval supplied the two selected article bodies. Those are recorded without a claim to local body snapshots.

Individual page dates sometimes differ from adjacent library dates or from dates implied by article titles/slugs. The Anthropic inventory records the actual page’s title/date and canonical URL. Living documentation has a retrieval date.

Current OpenAI docs explicitly report retirement of the hosted Evals/Agent Builder workflows on November 30, 2026. Old notebooks were read as historical designs with implementation caveats. The proposed implementation uses repository-owned cases, runners, assertions and files rather than making those retired services dependencies.

The current source baseline was independently inspected because the user’s local checkout predates recent review/software-factory work. All source references in the repository report point to the downloaded December 4 snapshot.

## Why the plan makes these decisions

Source IDs resolve in the corresponding reading ledgers.

| Implementation decision | Primary source anchors | Repository evidence that changes the adaptation |
|---|---|---|
| Corrections become trace-backed episodes and focused changes | O02, O06, O15; A15, A44 | Current within-PR revision exists; cross-run attribution is missing |
| Keep task repair separate from durable learning | A15, A33, A44; O09 | Existing bounded `_fix_loop` and shared review responder should be reused |
| Route fixes to code, tools, workflow, context or prompt | O01, O15; A05, A49 | Retry bookkeeping and permissions are deterministic defects |
| Capture every invocation style | O35; A56 | Tool-free release/backport decisions bypass `run_agent` |
| Use atomic lessons with provenance and retirement | A04; O03, O08; P02 | Existing guides lack a complete measured lifecycle |
| Include safe exceptions and no-change cases | O04, O10; A01, A08 | Some apparent lessons are already implemented or policy-specific |
| Evaluate actual deployed harness behavior | O24, O25; A09, A11 | Stage mocks cannot establish generated patch/notes quality |
| Fresh execution for candidate comparisons | O06, O17; A02 | Saved outputs cannot show an edited prompt changed behavior |
| Preserve independent assertions and graders | A27, A44; O14, O26 | Agent edits both product and tests; fail-without-change matters |
| Family-aware splits and a sealed final audit | A02, A27; O07; P03 | One source PR may have several backports/revisions |
| Separate evidence of merge, resolution and acceptance | A03; O27 | Release-note threads can be resolved by the bot; #5437 still has corrected wording after merge |
| Keep rich storage and bounded runtime context | A04, A10; O03, O12; P02 | Guide scope differs between failed jobs and labelled issues |
| Pin judges, blind identity and inspect regressions | A02, A11, A16, A27; O07, O33 | Editorial quality needs calibrated evaluation beyond structural checks |
| Independent execution/evaluation/adoption boundaries | O19, O28–O30; A28, A40 | Existing isolated account and publisher separation are reusable |
| Serialize adoption with parent/version preconditions | A04, A22; O42 | Concurrent lesson/patch proposals must not lose accepted changes |
| Start with files/pytest and portable adapters | O05, O31, O40; A06, A53 | Existing Python/test/artifact machinery already covers most mechanics |
| Preserve budget/worker/attempt bounds | O43; A20, A65 | Five-minute pickup must not cancel or reduce work capacity |
| Keep provider migration optional | O21, O24; A48, A52 | Existing Claude/Bedrock profile runtime is operational |

## Tensions resolved explicitly

**Preserve knowledge versus shorten prompts.** ACE and memory articles preserve detailed experience; newer prompt guidance removes stale scaffolding. The plan retains raw evidence and atomic lessons in storage and injects a small relevant subset.

**Automated optimizer versus human intent.** Vendor examples can increase a score while weakening task requirements, assertions or architecture. The plan freezes critical tests, calibrates graders and reviews the actual patch and generalization.

**Recurrence versus isolated severity.** Repetition supports broad rules, but a single serious defect still deserves a test and fix. Independent incident count affects generalization confidence rather than whether a correctness problem matters.

**Multiple agents versus coordination cost.** Parallel independent research/hypotheses can help. Deterministic pipeline stages do not need conversational agents, and more reviewers do not make labels statistically independent.

**Historical recipes versus current capabilities.** January skill-creator guidance is superseded by March capabilities; older Evals examples are superseded by current retirement/migration docs. The ledgers preserve dates rather than blending all recommendations into one timeless recipe.

**Small starter suites versus proof of broad improvement.** Twenty to fifty good cases can diagnose behavior. Claims about small gains, rare defects or broad rollout require more independent data and appropriate uncertainty estimates.

## Verification and practical limits

The repository researcher ran a 15-file current-baseline suite: **489 existing tests passed in 205.02 seconds**. An earlier 158-test run overlaps and is not added to that number. The exact commands and their scope are recorded in the repository and seed-evaluation reports.

A new expected-failing regression was executed twice, including independently by the primary agent. With 101 unrelated newer runs hiding three relevant failures, current review-history truncation permits another retry. The script’s exit 1 is expected evidence of the uncovered defect; it is separate from the passing existing suite.

The immutable downloaded source files were compared against their archive; the original local checkout remains unchanged. No historical model session, Valkey product workload, vendor demo or new learning subsystem was executed. Model-quality benefit remains a future experiment.

No branches, issues, PRs, comments, labels, releases or workflow dispatches were written to `valkey-io/*`. Research, specifications, raw evidence and the local regression reproducer are the deliverables.
