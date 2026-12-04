# Recursive improvement research and implementation plan

Start with [the detailed implementation plan](implementation-plan.md). It covers the proposed architecture, exact integration points, collection and labeling, replay/evaluation, lesson lifecycle, workflow-specific behavior, delivery sequence, operating metrics and rollback.

The plan targets upstream `05a46f48a2a4c5e74fee1ba82b3f942e040332d5`, inspected December 4, 2026. This publication contains the research reports, inventories and public evidence. The runtime improvement subsystem has not been implemented.

| Document | Purpose |
|---|---|
| [Implementation plan](implementation-plan.md) | Concrete build plan for backports, software factory/CI fixes and release notes |
| [Data contracts](data-contracts.md) | Fields, validation, state transitions and evidence packet format |
| [Ten seed evaluation families](seed-evaluations.md) | Real feedback, historical inputs, graders, controls and evidence gaps |
| [First uncovered improvement candidate](proposed-review-history-regression.md) | Reproduced retry-history defect and focused fix specification |
| [Repository analysis](repository-analysis.md) | Current code, exact paths, maintainer feedback and existing verification |
| [Anthropic reading ledger](anthropic-research.md) | 65 full-read records / 64 substantive works |
| [OpenAI reading ledger](openai-research.md) | 45 full substantive reads |
| [Other vendors and papers](other-research.md) | Six full articles plus three scoped paper reads |
| [Research method and source-to-decision map](research-method.md) | Discovery census, reading definitions, exclusions and limitations |

The machine-readable inventories preserve source URLs, reading status, publication/retrieval metadata and hashes where available. A screened index title is not counted as a read.

The review-history reproducer deliberately exits 1 against the pinned baseline:

```text
python3 research/recursive-improvement/proposed-review-history-regression.py
```

Use Python 3.11 or newer with the repository dependencies installed. Run it from the repository root; an alternate inspected checkout can be selected with `--source-root /path/to/checkout`. The script verifies the inspected source hash before importing it. It uses in-memory histories, makes no network calls and changes no production source. Its failure demonstrates a prospective regression that the proposed implementation can turn into a first measured local patch.

The downloaded source archive/snapshot, generated caches and full third-party article bodies are excluded from this publication. The inspected controller source is in this branch's Git history; public PR/review/commit exports remain in `repository-evidence/`. The source-cache directory contains retrieval metadata only.
