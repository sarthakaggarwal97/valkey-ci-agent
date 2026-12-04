# A release-notes correction, replayed against the current controller

## What actually happened

On November 18 a committer corrected two notes in the 8.1.12 draft. Source #4875 concerned hexadecimal floats in sorted-set score ranges and `SORT` in builds using `USE_FAST_FLOAT=yes`. The draft omitted the build condition and described compatibility with 9.0. Source #5246 corrected the reply schema for both a canonical Sentinel command and its legacy alias. The edit used the canonical name and retained the null-reply behavior. Two commits on the release PR applied the suggestions. The 8.0.13 and 9.0.8 drafts contain related edits. There are **five corrected bullets across three releases, from two source changes**. The triage artifact, first draft and human edits are independently identifiable. [Review, triage and merged evidence](repository.md#release-notes-from-original-triage-through-human-wording) · [8.1.12 suggestions and commits](https://github.com/valkey-io/valkey/pull/5484)

The probe downloaded the full changelog at the draft and merge SHAs for all three releases, checked six SHA-256 digests, isolated each release's own dated section, and passed the contents through the controller's parser. In both appearances of #4875, only the merged text carries the explicit build condition. In all three appearances of #5246, the draft names the legacy command and the merged note names the canonical command. This is a different problem from inclusion. In the original 8.1.12 triage, the model included #4875 with uncertainty and excluded #5246 before a deterministic guardrail rescued it. Crediting both inclusions to the model would conceal a failure. [Machine-readable observations](release-scope-result.json) · [Original preparation run](https://github.com/valkey-io/valkey-ci-agent/actions/runs/44398230911)

## What the experiment changed

Current main can copy a published sibling's wording onto a generated bullet. Its existing material-scope check recognizes some platform and architecture differences. I set up a counterfactual using the real corrected target wording and the real broad draft wording as the sibling, and also tested the reverse. **The draft’s role as a published sibling was simulated.** The historical evidence does not say that sibling reuse caused any of these edits. The benchmark calls `prior_notes.align_wording` with a one-entry index so the choice of text and the comparison of scope are the only moving pieces. I ran the same function with the current token extractor and with one extra recognizer for an explicit `when built with USE_FAST_FLOAT=yes/no` clause. The runner and the research-only recognizer are included. [Probe](probe_release_scope.py) · [Pinned alignment implementation](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/release_notes/prior_notes.py#L443)

| Comparison | Current main | With the pilot recognizer |
|---|---|---|
| Precise target, broad sibling | Copies sibling and loses the build qualifier | Holds for review and keeps target |
| Broad target, precise sibling | Copies sibling and adds an unverified qualifier | Holds for review and keeps target |
| Same text | Records consistency | Records consistency |
| Stylistic difference with the same build clause | Copies sibling | Copies sibling |
| Existing ARM-only disagreement | Holds for review | Holds for review |
| A test fixture mentions the variable without making a build-scope claim | Copies sibling | Copies sibling |
| Same clause with opposite flag values | Copies sibling | Holds for review |

The last row and the four controls are constructed tests. They share the same source family. In the reverse direction the broad target remains broad and goes to review. The check cannot infer which branch the qualifier applies to or write the missing fact. A carry in the test-fixture control checks the behavior of the scope comparator only. Factual support for every sentence still belongs to a separate grader. [Per-case outputs](release-scope-result.json)

## What to implement after this probe

1. **At generation**, pass the evidence for material conditions to the notes worker with a path, blob identifier and hunk. Ask for affected behavior and the condition under which it holds. Record whether the target-equivalent diff was available. A demonstration run should test both with and without that evidence. If a correct answer needs information the worker never received, fix retrieval first.
2. **Before sibling alignment**, compare source-supported conditions in the target and the sibling. Separate conditions of the shipped behavior from test commands, examples and documentation. Preserve a disagreement for review with both wordings and their branch evidence. Prove the representation on independent flags, negation, disabled features, implied defaults and cases where cross-branch scope legitimately differs. A flag-specific regular expression is a calibration instrument.
3. **For terminology**, resolve canonical and alias names through the target command metadata. Use canonical terminology for ordinary notes where both describe the change. Preserve an alias when the change is specifically about the alias. Distinguish schema corrections from behavior changes. Run this experiment separately from build scope and sibling agreement.
4. **For evaluation**, save the generated and aligned wording separately. Count unsupported facts per emitted claim, lost qualifiers per independently established material condition, and unnecessary holds per eligible sibling comparison. Measure omissions against independently eligible source PRs, including changes that produced no bullet. The same source appearing in different maintenance releases offers a within-family reproducibility check. Reserve other source families for the transfer test.

## Reproduce

Run from the root of the checkout containing this research with Git and Python 3.11 or later. These commands fetch the exact controller revision and install its declared dependencies in a disposable environment.

```sh
pilot_dir="$(mktemp -d)"
controller_dir="$pilot_dir/controller"
git init --quiet "$controller_dir"
git -C "$controller_dir" fetch --quiet --depth=1 https://github.com/valkey-io/valkey-ci-agent.git \
  05a46f48a2a4c5e74fee1ba82b3f942e040332d5
git -C "$controller_dir" checkout --quiet --detach FETCH_HEAD
python3 -m venv "$pilot_dir/venv"
"$pilot_dir/venv/bin/python" -m pip install --quiet "$controller_dir"
"$pilot_dir/venv/bin/python" -B valkey-ci-agent-research/probe_release_scope.py \
  --controller "$controller_dir"
```

The script verifies the aggregate digest of the controller's Python sources before importing them. Its only default network calls retrieve the six immutable public changelog files. For offline use, place those same files in a directory named individually by their commit SHA and supply `--blobs-dir`. It emits JSON to stdout and needs no API key, model call, or GitHub token. [Saved result](release-scope-result.json)
