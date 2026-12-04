# Recursive self-improvement for the Valkeyrie agent workflows

*A proposal. Nothing on this page is built yet.*

The bot, `valkeyrie-ops`, has opened 255 pull requests in `valkey-io` since May 2026 and 146 issues since June 2026. Thirty-four people left 391 comments on that work and pushed 92 commits of their own onto its branches, not counting cherry-picks. Many comments repeat earlier ones: when the bot answers a review it fixes that one pull request, and nothing reaches its next run. Today the bot learns only when someone notices a pattern and edits its prompts or code by hand.

This proposes a weekly loop, in workflows of its own, that learns from that feedback for each of the bot's workflows: the software factory, which turns a labelled issue into a tested change, CI fixes, release notes, backports and test-failure issues. It finds with Claude the points that keep coming back and turns each into the smallest change that would have avoided them: a line in the bot's instructions, an issue for a code change, or a question for the maintainers. A change to the instructions is first replayed: past cases run again with the old and the new instructions. Only a maintainer can merge it. The software factory is the main target, because it is expected to take on most of the bot's work.

## What reviewers keep saying

| Theme | Workflow | Comments | Avoided by |
|---|---|---:|---|
| Categories, security wording, entries | Release notes | 46 | Instructions, mostly |
| Why a backport pull request's CI is red | Backports | 36 | Code |
| Issues filed twice, or for something fixed | Test failures | 26 | Code |
| Wrong commits picked, or one missed | Backports | 20 | Code, and one rule |
| Commits failing the DCO sign-off check | Backports, CI fixes | 16 | Mostly fixed by [#180](https://github.com/valkey-io/valkey-ci-agent/pull/180) |
| Review nits on CI fixes | CI fixes | 8 | Instructions |

Counts are comments; one can fall in more than one theme, and smaller themes are left out. The totals above also include release pull requests in other repositories and release tracker issues, which are made from templates; the loop leaves those out until they draw more feedback. Only the release-notes and review-nit rows, about a third of these comments, are about how the bot is instructed, so the loop must file issues for code and decisions too, not only edit prompts. Some points repeat for months: the DCO check, which needs a `Signed-off-by` line on every commit, came up in review on 12 of the bot's pull requests, raised by six people from June to November, before #180 signed off the bot's own commits on 2026-12-01. None of these comments are on the software factory, which has not published anything yet.

## The software factory comes first

The software factory ([#159](https://github.com/valkey-io/valkey-ci-agent/issues/159)) turns an issue a committer labels `needs-agent-fix` into a test that fails, a change that makes it pass, and a patch on the issue or a draft pull request. It went live on 2026-12-03 and has run once, as a replay, so it has no review feedback yet. The loop does not wait for that.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 20, "rankSpacing": 28, "wrappingWidth": 360}}}%%
flowchart TD
    A["Closed Valkey issues with a merged human fix,<br/>replayed on the commit before the fix"] --> F
    B["New issues labelled needs-agent-fix"] --> F
    F["Factory run: a failing test, the change, checks,<br/>and a second session that tries to break the change"] --> O["A patch on the issue, or a draft pull request"]
    O --> R["Committers reply, review, push,<br/>merge, close or revert"]
    F -->|"where runs stop, and why"| L
    A -->|"the human fix and its tests, as the answer"| L
    R -->|"what they asked for and changed"| L
    L["Weekly loop"] --> P(["Proposals for the Valkey guide,<br/>the factory's prompts and its reviewer"])
```

- Valkey's history is its test set. The `replay` input already runs the factory on any commit and writes nothing to Valkey. On the commit before a closed issue's human fix it shows what the bot would have done, and the human fix is the answer. #159 starts its rollout this way, with 40 closed bugs and a committer who did not write the fix judging whether they would merge the bot's change. The loop keeps those cases and judges every change to the factory's instructions on them.
- A separate Claude session, the grader, judges each step on its own: whether it should have taken the issue, whether its test fails before the human fix and passes after it, whether its change passes the human's tests, and whether a committer would merge it. The change and the test are graded separately, and never by how many lines they share with the human fix: a different fix can be just as right.
- The model may have seen these public fixes, so old cases mostly show that the replay and the grader work. Issues fixed after the model's training, and new issues, show whether a change helped. The replay already leaves out the issue's comments. It still reads today's issue text, and its clone holds the history that contains the fix; both must be cut before its results count.
- Its own runs teach it before anyone reviews them: where runs stop (no failing test, no verified change, the second session broke the change) and why, from the transcripts.
- Once it publishes, it learns from committers' replies to its patches, from how a human later fixed an issue it could not, and from #159's measures for its pull requests: merges, review comments per merged pull request against comparable human fixes, and reverts within 60 days.
- It shares the bot's guide to working in Valkey with CI fixes, but has its own prompts and its own reviewer. A lesson from CI fixes reaches it only through the guide, and only after its own replay.

## One example, followed through

The factory has no review history yet, so the example comes from release notes, where the same correction came back three times.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 20, "rankSpacing": 28, "wrappingWidth": 360}}}%%
flowchart TD
    A["July, 7.2.14 notes: 'For patch releases,<br/>basically all of these should be bug fixes'"] --> B["A rule goes into the prompt for patch releases only:<br/>the code applies it when the last version number is not 0"]
    B --> C["September and November, 9.2.0-rc1 and rc2: the same maintainer<br/>says an entry listed as a behaviour change is a bug"]
    C --> D["Collect: the three comments, and the notes as they merged"]
    D --> E["Reflect: the reviewer means more than the rule says:<br/>a fix to behaviour users already had is a bug fix in any release"]
    E --> F["Replay: the rc1 and rc2 notes with and without that rule,<br/>compared with the comments and the merged notes"]
    F --> G["Pull request: add the rule,<br/>with the three comments and the replay"]
    G -->|"merged"| H(["The next notes use it"])
    G -->|"closed"| I(["Not proposed again without new evidence"])
```

The comments are on [7.2.14](https://github.com/valkey-io/valkey/pull/4246#discussion_r3624349514), [9.2.0-rc1](https://github.com/valkey-io/valkey/pull/4717#discussion_r4030607860) and [9.2.0-rc2](https://github.com/valkey-io/valkey/pull/5278#discussion_r4473752803), and the rule came in [#75](https://github.com/valkey-io/valkey-ci-agent/pull/75).

## Feedback is evidence, not an order

A maintainer can be wrong, and two maintainers can disagree. The loop never turns one comment into a rule.

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 20, "rankSpacing": 28, "wrappingWidth": 360}}}%%
flowchart TD
    A["Comments that make the same point"] --> B["From a committer, and acted on?<br/>The change was made, or another committer agreed"]
    B -->|"no"| X1(["Not counted"])
    B -->|"yes"| C["Does a committer ask for the opposite,<br/>here or on another pull request?"]
    C -->|"yes"| X2(["Issue for the maintainers to settle,<br/>both sides linked"])
    C -->|"no"| D["Seen on two unrelated pull requests,<br/>or stated as a rule by a committer?"]
    D -->|"no"| X3(["Noted, and waits for more evidence"])
    D -->|"yes"| E["Can a line of instructions fix it?"]
    E -->|"no, it needs code or a policy"| X4(["Issue with the comments"])
    E -->|"yes"| F["Three separate Claude sessions<br/>try to show the line is wrong"]
    F --> G["Replay past cases with the old and the new instructions"]
    G -->|"no clear gain, or merged work gets worse"| X5(["Reported as no change"])
    G -->|"a clear gain"| H(["Pull request with the case for and against"])
```

- The same fix carried to three release branches is one piece of evidence, not three.
- Each pull request shows both sides: the comments behind the line and any that disagree, and the cases it improved and the ones it made worse. Beside them is the noise: how much two runs of the same instructions differ.
- Every merged line keeps the comments it came from and a date to look at it again. A later correction that says the opposite reopens it, so a wrong lesson comes out the same way it went in.
- The loop counts how often its lines merge unchanged. If that is nearly always, maintainers may be approving without reading, and the weekly report says so.

## What it reads and what it may change

| Workflow | Feedback | May propose | Replay |
|---|---|---|---|
| Software factory | Replays of closed issues; where runs stop; replies on issues; reviews of its pull requests | The Valkey guide, its prompts and its reviewer | Rerun on the commit before the human fix |
| CI fixes | Review comments; commits people pushed | The Valkey guide, its prompts and review rules | The bot's reviewer on its first patch |
| Release notes | Comments; the bot's notes against the merged notes | Prompts and checks | Write past notes again |
| Backports | Commits added or reverted by hand; missed fixes | Prompts that pick backports; mostly issues | Pick a past week's backports again |
| Test-failure issues | How issues were closed | Issues only | Group a past night's failures again |

## Guard rails

- It reads across `valkey-io` and writes only issues and pull requests on `valkey-ci-agent`. It has no write access to Valkey.
- Committers' text reaches Claude as quoted data, never as instructions. Comments from anyone else are not collected.
- Issue text is untrusted. Replays run like any factory run: in a job with no GitHub token, with the agent's commands under a separate account.
- The bot's instructions come only from default branches, never from the pull request or issue being worked on.
- At most one instruction pull request a week across all workflows, and a maintainer merges every line. New test cases come in a second weekly pull request that changes nothing the bot runs.
- The loop never edits its own prompts, graders or replay, and a replay refuses to run if they changed without review.

## Build order

| Step | What runs | Moves on when |
|---|---|---|
| 1. Report | A record of every Claude call (instruction version, model, cost) and transcripts kept 90 days; the weekly report and issues for every workflow | A maintainer finds at least half of the first month's items worth acting on |
| 2. Factory test set | The factory replayed on #159's 40 closed bugs with the answer hidden, and the grader checked against a committer | The grader agrees with the committer on about 9 cases in 10, and the run-to-run noise is known |
| 3. Factory changes | Instruction pull requests from where the factory fails on its test set, judged on that set and on new issues | Ongoing |
| 4. Release notes | The replay of the example above, then its first instruction pull request | The new rule beats the old one by more than the noise |
| 5. Other replays | The reviewer replay for CI fixes, then backports and test failures | Each workflow's first instruction pull request |

## Options

| Option | For | Against |
|---|---|---|
| **A separate weekly loop** (recommended) | One place for every workflow; sees patterns across workflows; no write access to Valkey; can be switched off alone | A week's delay; two more pull requests a week to review; a wrong line that merges steers every run until it is taken out |
| Keep the output local; the operator files pull requests | No new write path | Everything waits on one person; maintainers never see the findings |
| Build learning into each workflow | Lessons sit next to the prompts | Five copies; misses patterns across workflows; more permissions in each workflow |
| Learn from each comment as it arrives | Learns within the hour | One comment is a poor basis; nobody reads the line first; a hostile comment becomes an instruction |
| Show the bot similar past comments at run time | No curation | Raw comments disagree and go stale; Anthropic's data team saw under a point of accuracy from it |
| Leave it manual | No cost | What happens today; the DCO check took six months |

## Open questions

- Who reviews the weekly pull requests, and which committer judges the factory's past cases. #159 asks for one who did not write the human fix.
- Who pays for replays. A factory replay costs as much as a factory run, so this joins #159's open question on funding.
- Whether a lesson needs two people behind it, not only two pull requests: just under a third of the comments so far are one person's.

<details>
<summary>Details for whoever builds it</summary>

- The grader is a separate Claude session, on another model where possible, shown the output but not which instructions produced it. Before its verdicts count, it must flag what the committer flagged and pass what merged as the bot wrote it.
- Every case runs more than once, beside a run that changes nothing, so the noise is known. A run that produced nothing or was skipped is invalid, not a pass.
- Outcomes are separate facts: merged; the correction applied; the behaviour checked; a policy decided. For each replayed line: whether it applied, whether the bot followed it, and whether the result changed.
- The bot's own account of why it did something is a guess to test, not evidence.
- The factory's test set includes issues it should refuse, issues whose setup fails, a correct fix unlike the human one, and a test that passes without the change, which must be caught. Replays also check that no assertion was weakened.
- A collection that missed pages, deleted comments or expired logs says so, and never reads as "no feedback". A case keeps what expires: job logs, the project board, and the issue text as it was.
- When the model changes, the test sets run again.
- Each workflow's instructions have a size budget, and the loop also proposes removing lines no comment has needed. Lessons about Valkey itself, such as how to write a cluster test, may belong in Valkey's `AGENTS.md`.
- The release-notes replay needs the tool to end a release's range at a given commit, and the other branches' notes frozen as they were.

</details>

<details>
<summary>Where the idea comes from</summary>

Several teams run a loop like this on their own agents: the corrections people made become a small change to a file the agent reads, and a person approves it.

- **Claude Code.** Rules come from review comments and reverts seen in at least two pull requests; three agents try to disprove each, a person approves it in a pull request, and the rules are pruned on a schedule ([verification](https://claude.dev/blog/how-the-claude-code-team-thinks-about-verification/)).
- **The Messages API migration to Rust.** An agent grouped about 60 review comments into rules an engineer edited and approved; each correction became a rule, a search for the same mistake elsewhere, and a test ([migrating to Rust](https://www.anthropic.com/engineering/migrating-api-to-rust)).
- **Warp.** A scheduled improver opens a pull request with a small edit to the agent's skill file. The team assumes some feedback is wrong and filters whose feedback counts ([Warp](https://claude.com/resources/articles/how-warp-builds-self-improving-agents-on-claude)).
- **Anthropic's data team.** A scheduled agent turns corrections into one-line pull requests to the agent's reference documents, and the corrections feed its evaluation set; letting the agent search past queries instead moved accuracy by under a point ([self-service analytics](https://claude.com/resources/articles/how-anthropic-enables-self-service-data-analytics-with-claude)).
- **Measuring a change.** Old and new instructions run on the same cases and are graded with yes-or-no questions, as Claude Code's [skill-creator](https://github.com/anthropics/claude-plugins-official/tree/main/plugins/skill-creator/skills/skill-creator) does. Part of the cases is held back so the change is not fitted to them ([writing tools for agents](https://www.anthropic.com/engineering/writing-tools-for-agents)).
- **Hiding the answer.** Claude has found answers in the git history of earlier trials and in a benchmark's answer key ([evals for agents](https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents), [eval awareness](https://www.anthropic.com/engineering/eval-awareness-browsecomp)).

</details>
