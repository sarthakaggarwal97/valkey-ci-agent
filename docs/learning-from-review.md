# Learning from review

*A proposal. Nothing on this page is built yet.*

The bot, `valkeyrie-ops`, has opened 255 pull requests in `valkey-io` since May 2026 and 146 issues since December 2025. Thirty-four people left 391 comments on that work and pushed 92 commits of their own onto its branches. Many comments repeat earlier ones: when the bot answers a review it fixes that one pull request, and nothing reaches its next run. Today the bot learns only when someone notices a pattern and edits its prompts or code by hand.

This proposes a weekly loop, in workflows of its own, that reads what committers said and changed on the bot's work, finds with Claude the points that keep coming back, and turns each into the smallest thing that would have avoided it: a line in the bot's instructions, an issue for a code change, or a question for the maintainers. A change to the instructions is replayed on past cases before anyone sees it, and a maintainer merges every one.

## What reviewers keep saying

| Theme | Flow | Comments | Avoided by |
|---|---|---:|---|
| Categories, security wording, entries | Release notes | 46 | Instructions, mostly |
| Why a sweep's CI is red | Backports | 36 | Code |
| Issues filed twice, or for something fixed | Test failures | 26 | Code |
| Wrong commits picked, or one missed | Backports | 20 | Code, and one rule |
| Commits failing the DCO check | Backports, fixes | 16 | Fixed by [#180](https://github.com/valkey-io/valkey-ci-agent/pull/180) |
| Review nits on fixes | Fixes | 8 | Instructions |

Comments are sorted by their text, and one can fall in two themes. Only about a third of them is about how the bot is instructed, so the loop must file issues for code and decisions too, not only edit prompts. Some points repeat for months: the DCO check failed on 12 of the bot's pull requests, raised by six people from June to November, before it was fixed on 2026-12-01.

## One example, followed through

```mermaid
flowchart TD
    A["July, 7.2.14 notes: maintainers say that in a patch release,<br/>nearly every entry is a bug fix"] --> B["Two days later a rule goes in: in a patch release, a fix to shipped<br/>behaviour is a bug fix. The code applies it only when the third version number is not 0"]
    B --> C["September and November, 9.2.0-rc1 and rc2: the maintainer who raised it<br/>in July says again that a listed behaviour change is a bug fix"]
    C --> D["Collect: the loop reads the three reviews,<br/>and how the notes changed before they merged"]
    D --> E["Reflect: the rule exists but is too narrow;<br/>it should apply to every release"]
    E --> F["Replay: regenerate the rc1 and rc2 notes with the old rule and the new one,<br/>several times each, and compare both with the notes that merged"]
    F --> G["Pull request on valkey-ci-agent: widen the rule,<br/>with the three comments, the replay result and what it changed for the worse"]
    G --> H{"A maintainer merges?"}
    H -- yes --> I["The next release notes use the wider rule"]
    H -- no --> J["Recorded; not proposed again without new evidence"]
```

The comments are on [7.2.14](https://github.com/valkey-io/valkey/pull/4246#discussion_r3624349514), [9.2.0-rc1](https://github.com/valkey-io/valkey/pull/4717#discussion_r4030607860) and [9.2.0-rc2](https://github.com/valkey-io/valkey/pull/5278#discussion_r4473752803); the rule came in [#75](https://github.com/valkey-io/valkey-ci-agent/pull/75).

## Feedback is evidence, not an order

A maintainer can be wrong, and two maintainers can disagree. The loop never turns one comment into a rule.

```mermaid
flowchart TD
    A["Comments that make the same point"] --> B{"From a committer?"}
    B -- no --> X1["Not read"]
    B -- yes --> C{"Acted on? The change was made,<br/>or another committer agreed"}
    C -- "no: argued down or left out" --> X2["Not counted"]
    C -- yes --> D{"Does a committer ask for the opposite,<br/>on this pull request or another?"}
    D -- yes --> X3["Issue for the maintainers to settle, both sides linked.<br/>Nothing on this point changes until they do"]
    D -- no --> E{"Seen on two separate changes,<br/>or stated as a rule by a committer?"}
    E -- no --> X4["Noted; waits for more evidence"]
    E -- yes --> F{"Can an instruction fix it?"}
    F -- "no: needs code or a policy" --> X5["Issue with the comments"]
    F -- yes --> G["Three Claude sessions try to argue the line down"]
    G --> H["Replay with the old and the new instructions"]
    H --> I{"Better than the noise, and nothing that merged<br/>as the bot wrote it gets worse?"}
    I -- no --> X6["Reported as no change"]
    I -- yes --> J["Pull request with the case for and against"]
```

- The same fix carried to three release branches is one piece of evidence, not three.
- Each pull request shows both sides: the comments behind the line and any that disagree, the cases it improved and the cases it made worse, with the run-to-run noise beside them. When the effect is within the noise, it recommends not merging.
- Every merged line keeps the comments it came from and a date to look at it again. A later correction that says the opposite reopens it, so a wrong lesson comes out the same way it went in.
- The loop also counts how often its lines merge unchanged. If that is nearly always, maintainers may be approving without reading, and the weekly report says so.

## What it reads and what it may change

| Flow | Feedback | May propose | Replay |
|---|---|---|---|
| Release notes (first) | Comments; the bot's notes against the merged notes | Prompts and checks | Regenerate past notes |
| Fixes | Review comments; commits people pushed | The fix guide and prompts | The bot's reviewer on its original patch |
| Backport sweeps | Commits added or reverted by hand; missed fixes | Eligibility prompts; mostly issues | Eligibility on a past window |
| Test-failure issues | How issues were closed | Issues only | Regroup a past night's failures |

## Guard rails

- It reads across `valkey-io` and writes only issues and pull requests on `valkey-ci-agent`. It has no write access to Valkey.
- Committers' text reaches Claude as quoted data, never as instructions. Comments from anyone else are not collected.
- At most one instruction pull request a week, and a maintainer merges every line.
- The loop never edits its own prompts, graders or replay, and a replay refuses to run if they changed without review.
- A replay hides the answer: a clone that ends where the bot started, with no network.

## Build order

1. The weekly report and issues only, with a record of every Claude call (instruction version, model, cost) and transcripts kept 90 days. This alone shows whether the findings are worth reading.
2. The release-notes replay, tested on the example above, then the first instruction pull request.
3. Replays for fixes, backports and test failures.
4. Reruns of the bot itself, on request, once a flow has about thirty cases.

## Options

| Option | For | Against |
|---|---|---|
| **A separate weekly loop** (recommended) | One place for every flow; sees patterns across flows; no write access to Valkey; can be switched off alone | A week's delay; up to two more pull requests a week to review (one of new cases); a wrong line that merges steers every run until it is taken out |
| Keep the output local; the operator files pull requests | No new write path | Everything waits on one person; maintainers never see the findings |
| Build learning into each flow | Lessons sit next to the prompts | Four copies; misses patterns across flows; more permissions in each flow |
| Learn from each comment as it arrives | Learns within the hour | One comment is a poor basis; nobody reads the line first; a hostile comment becomes an instruction |
| Show the bot similar past comments at run time | No curation | Raw comments disagree and go stale; Anthropic's data team saw under a point of accuracy from it |
| Leave it manual | No cost | What happens today; the DCO check took six months |

## Open questions

- Who reviews the weekly pull request.
- Whether a lesson needs two people behind it, not only two changes: just under a third of the comments so far are one person's.
- Whether lessons about Valkey itself, such as how to write a cluster test, belong in Valkey's `AGENTS.md` instead, where every contributor's agent reads them.

<details>
<summary>Where the idea comes from</summary>

Several teams run this loop on their own agents, the same way: a scheduled job reads the corrections people made, proposes a small change to a file the agent reads, and a person merges it.

- **Claude Code.** Rules come from review comments and reverts seen in at least two pull requests; three agents try to disprove each, a person approves it in a pull request, and the rules are pruned on a schedule ([verification](https://claude.dev/blog/how-the-claude-code-team-thinks-about-verification/)).
- **The Messages API migration to Rust.** An agent grouped about 60 review comments into rules an engineer edited and approved; each correction became a rule, a search for the same mistake elsewhere, and a test ([migrating to Rust](https://www.anthropic.com/engineering/migrating-api-to-rust)).
- **Warp.** A scheduled improver opens a pull request with a small edit to the agent's skill file. The team assumes some feedback is wrong and filters whose feedback counts ([Warp](https://claude.com/resources/articles/how-warp-builds-self-improving-agents-on-claude)).
- **Anthropic's data team.** A scheduled agent turns each correction into a one-line pull request and a test case; letting the agent search past queries instead moved accuracy by under a point ([self-service analytics](https://claude.com/resources/articles/how-anthropic-enables-self-service-data-analytics-with-claude)).
- **Measuring a change.** Old and new instructions run on the same cases, graded by yes-or-no questions blind to the version, with part of the cases held back, as Claude Code's [skill-creator](https://github.com/anthropics/claude-plugins-official/tree/main/plugins/skill-creator/skills/skill-creator) does.

</details>

<details>
<summary>The full write-up</summary>

The [longer version](https://github.com/sarthakaggarwal97/valkey-ci-agent/blob/4be705ff/docs/learning-from-review.md) has the data behind the table, what the bot carries between runs today, each stage in detail, and every source.

</details>
