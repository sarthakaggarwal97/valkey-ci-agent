# A reverted backport still appears as applied on current main

A collaborator reported on Valkey Search #1190 that source #1031 had been reverted before the merge while the sweep description still listed it. I replayed the two current controller functions that determine branch membership and render the body against the original Git commits. They still produced an `Applied` row for #1031. This gives the first backport implementation slice a deterministic baseline, independent of a model response or a subjective label. [Original conversation](https://github.com/valkey-io/valkey-search/pull/1190#issuecomment-4859665568) · [Current membership scanner](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep_git.py#L94) · [Current body builder](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep_reporting.py#L86)

**Tree and patch evidence.** The historical base was `bdd922f4ee5e7a716069e99ece01c558d3cfae8d`, the applied pick `b127fc1e5bcaa9ab590e1646e62ad63ae9c7a3da` and the final head/revert `d237458d230656ce180f995fbbb9984892ca85da`. Five of the pick's six paths, including the TAG implementation and header, returned to exactly their pre-pick blob IDs. The sixth, `src/indexes/vector_base.cc`, also had an intervening change. The stable Git patch ID of the original pick equals the patch ID of the **reverse of the revert**, `084721b7603edf967b2661445112ddcdc2c6e578`. This supplies stronger evidence of cancellation than comparing all six final blob IDs for equality. The revert message names `96a24bad…`, a different SHA from the observed pick on this branch. An exact-trailer-SHA-only solution would miss this case. [Pick](https://github.com/valkey-io/valkey-search/commit/b127fc1e5bcaa9ab590e1646e62ad63ae9c7a3da) · [Revert](https://github.com/valkey-io/valkey-search/commit/d237458d230656ce180f995fbbb9984892ca85da)

**Replayed output.** The membership scanner visits the six commits and keeps the first occurrence of each identified PR number. It returned `[999, 1031, 1046, 1087, 1015]`. Given that membership, the formatter rendered an `Applied` row for all five. This experiment supplied an empty current-run result and no previous PR body. The undesired membership therefore exists independently of the old description or a fresh model decision. I called only the read-only scanner and the local formatter. The normal publication path uses this same scanner to populate `branch_applied`. [Call site](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep.py#L847) · [Membership merge](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep_reporting.py#L194)

**Patch to propose.** Start in `sweep_git.list_applied_prs_on_branch`. Keep ordered provenance and reconcile an explicitly identified revert with a unique matching pick before returning effective membership. Preserve unrelated sources in order. A complete inverse can cancel a pick. A later effective reapplication can restore it. Treat ambiguous or partial cancellation as uncertain and expose that state to reporting. Stable patch IDs normalize content, so use them as supporting evidence alongside source identity, explicit revert intent, branch ordering and affected hunks.

**Preserve the decision to revert.** `list_already_applied` uses the same scanner before planning a pick. I replayed this wrapper and it returned #1031 in its skip set. Removing that ID from a shared flat list could solve the report and make a future run attempt to reapply the deliberately reverted change if it returned as a candidate. Store the history of the pick and the revert. A worker can then report `reverted`, preserve an explicit `hold` in planning, and require evidence of renewed branch intent before reconsidering that change. An explicit reapplication can establish the newly effective state. Add a fixture that submits #1031 as a candidate again after the revert and verifies both its report row and its local planning decision. The historical reproduction did not attempt a reapplication. [Caller and planning exclusion](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep.py#L505) · [Existing skip behavior](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep.py#L557)

**The label and comment paths also consume membership.** `upsert_pr` pools `branch_applied` with newly applied candidates when choosing whether to add the AI-conflict label. The historical scanner records themselves all had `resolved_by_ai=False`. `_reconcile_sweep_diff_comments` uses membership to decide which prior diff comments to retain. I supplied it with one simulated prior comment on #1031 and replaced its GitHub-facing helpers with in-memory fakes. With the scanner's membership it kept the link and made zero reconciliation calls. When I omitted #1031 it called stale cleanup with an empty resolution list. A partial or ambiguous revert should preserve the prior comment and avoid a new affirmative label based solely on uncertain evidence. Include a separate genuinely applied AI-resolved pick in the label control. The experiment exercised the reconciliation decision locally. Label selection was inspected in source. [Label selection](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep_prs.py#L89) · [Comment reconciliation](https://github.com/valkey-io/valkey-ci-agent/blob/05a46f48a2a4c5e74fee1ba82b3f942e040332d5/scripts/backport/sweep_prs.py#L253)

**Reproduce locally.** Run with Git and Python 3.11 or later. These commands fetch the pinned controller and Search snapshots and install the controller's declared dependencies in a disposable environment. The comment reconciliation uses in-memory fakes.

```sh
pilot_dir="$(mktemp -d)"
controller_dir="$pilot_dir/controller"
git init --quiet "$controller_dir"
git -C "$controller_dir" fetch --quiet --depth=1 https://github.com/valkey-io/valkey-ci-agent.git \
  05a46f48a2a4c5e74fee1ba82b3f942e040332d5
git -C "$controller_dir" checkout --quiet --detach FETCH_HEAD
python3 -m venv "$pilot_dir/venv"
"$pilot_dir/venv/bin/python" -m pip install --quiet "$controller_dir"
search_sweep_dir="$pilot_dir/search.git"
git init --bare --quiet "$search_sweep_dir"
git -C "$search_sweep_dir" fetch --quiet --depth=12 https://github.com/valkey-io/valkey-search.git \
  d237458d230656ce180f995fbbb9984892ca85da:refs/heads/sweep \
  bdd922f4ee5e7a716069e99ece01c558d3cfae8d:refs/remotes/origin/1.2
git -C "$search_sweep_dir" diff --no-ext-diff --no-renames b127fc1^ b127fc1 | git patch-id --stable
git -C "$search_sweep_dir" diff --no-ext-diff --no-renames sweep sweep^ | git patch-id --stable
"$pilot_dir/venv/bin/python" -B - "$search_sweep_dir" "$controller_dir" <<'PY'
import sys
from unittest.mock import Mock, patch
sys.path.insert(0, sys.argv[2])
from scripts.backport import sweep_prs
from scripts.backport.sweep_git import list_already_applied, list_applied_prs_on_branch
from scripts.backport.sweep_models import BranchSweepResult
from scripts.backport.sweep_reporting import build_pr_body

members = list_applied_prs_on_branch(sys.argv[1], "1.2", "sweep")
print([r.source_pr_number for r in members])
result = BranchSweepResult("1.2")
print(build_pr_body(result, branch_applied=members))
print("skip set", sorted(list_already_applied(sys.argv[1], "1.2", "sweep"), key=int))
for membership in (members, [item for item in members if item.source_pr_number != 1031]):
    with patch.object(sweep_prs, "marked_source_pr_urls", return_value={1031: "existing"}), \
         patch.object(sweep_prs, "reconcile_diff_comments", return_value={}) as reconcile:
        links = sweep_prs._reconcile_sweep_diff_comments(Mock(), result, branch_applied=membership)
        print("retained", links, "reconciled", [(c.args[1], c.args[2]) for c in reconcile.call_args_list])
PY
```

The experiment reproduces one historical false-positive `Applied` entry under the current scanner. It does not estimate how often the problem occurs across repositories, and no candidate production patch has been evaluated. Controls for clean picks, revert–reapply, partial reverts and duplicated patches belong in the first implementation slice.

## What closed, unmerged work adds to the learning set

I repeated the repository dossier’s title-based searches with `is:closed is:unmerged`, then filtered to the same GitHub App. The searches returned 26 core backport PRs, 11 Search backport PRs and four core notes PRs from all authors. The app authored five, six and two respectively. For those **13 PRs** I retrieved all pages needed for conversation comments (37), submitted reviews (8) and inline comments (3). Three materially different labels emerge. [Searches, selected PRs, channel counts and links](unmerged-evidence.json)

| Observation | Lesson for the collector and curator |
|---|---|
| A committer called Valkey #4235 and #4236 duplicates of #4238 and #4239 respectively. Both referenced alternatives merged to their intended branches. On Search #1164 one reviewer linked a replacement and a maintainer confirmed the supersession. | Join a replacement to the original opportunity. Mark these `duplicate` or `superseded` with corroborating links. Treating them as substantive backport rejections would train the wrong eligibility policy. [#4235](https://github.com/valkey-io/valkey/pull/4235#issuecomment-5036364253) · [#4236](https://github.com/valkey-io/valkey/pull/4236#issuecomment-5036312179) · [#1164](https://github.com/valkey-io/valkey-search/pull/1164#issuecomment-4775138126) |
| On Search #1761, the closer explicitly objected to new features #864 and #936 on 1.3. Both appeared in the proposed sweep. The next merged 1.3 sweep, #1764, omitted them from its applied list. The same person merged #1764. The dated roster available for that period does not list the actor. | Store evidence of a branch-specific decision, subsequent behavior, and the actor's observed merge authority as separate facts. Historical formal title remains unknown. This is a calibration seed for *false inclusions*. Examine the policy and counterexamples before deriving a rule for every maintenance branch. [Explicit objection](https://github.com/valkey-io/valkey-search/pull/1761#issuecomment-7113971241) · [Subsequent sweep](https://github.com/valkey-io/valkey-search/pull/1764) · [Governance file](https://github.com/valkey-io/valkey-search/blob/6dcc60563eeac49807dcd0ea1644a761480273e8/MAINTAINERS.md) |
| On Valkey #3970 the committer discussed pick/revert ordering and closing the PR to rebuild. On #3733 a maintainer raised failed Sentinel tests, a committer disputed their relevance, and the eventual comment called for a clean rerun. | Keep workflow recovery separate from a decision about the source changes. Preserve both hypotheses until an as-of test or authoritative disposition settles them. An agent that turns the final closure into “these tests are unrelated” would attribute a stronger conclusion than the evidence supports. [#3970 ordering](https://github.com/valkey-io/valkey/pull/3970#issuecomment-4709757756) · [#3733 discussion](https://github.com/valkey-io/valkey/pull/3733#issuecomment-4479573203) |

These are selected public examples. Some closed PRs contained no substantive human comment. The correct label for their closure reason from these channels is `unknown`.
