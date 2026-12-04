# Recursive self-improvement for the Valkeyrie agent workflows

*A proposal. Nothing on this page is built yet.*

The bot, `valkeyrie-ops`, has opened 255 pull requests in `valkey-io` since May 2026 and 146 issues since December 2025. Thirty-four people left 391 comments on that work and pushed 92 commits of their own onto its branches. Many comments repeat earlier ones: when the bot answers a review it fixes that one pull request, and nothing reaches its next run. Today the bot learns only when someone notices a pattern and edits its prompts or code by hand.

This proposes a weekly loop, in workflows of its own, that reads what committers said and changed on the bot's work in its four flows (release notes, the software factory and CI fixes, backports, and test-failure issues), finds with Claude the points that keep coming back, and turns each into the smallest change that would have avoided the repeated comment: a line in the bot's instructions, an issue for a code change, or a question for the maintainers. A change to the instructions is first replayed: the bot's past cases run again with the old and the new instructions. Only a maintainer can merge it.

## What reviewers keep saying

| Theme | Flow | Comments | Avoided by |
|---|---|---:|---|
| Categories, security wording, entries | Release notes | 46 | Instructions, mostly |
| Why a backport pull request's CI is red | Backports | 36 | Code |
| Issues filed twice, or for something fixed | Test failures | 26 | Code |
| Wrong commits picked, or one missed | Backports | 20 | Code, and one rule |
| Commits failing the DCO check | Backports, CI fixes | 16 | Fixed by [#180](https://github.com/valkey-io/valkey-ci-agent/pull/180) |
| Review nits on CI fixes | CI fixes | 8 | Instructions |

Counts are comments; one can fall in two themes, and smaller themes are left out. The software factory, which turns an issue labelled `needs-agent-fix` into a pull request, has not opened one yet, so none of these comments are on its work. It shares its prompts and review with the CI fixes, and the loop reads its pull requests the same way once there are some. Only about a third of them is about how the bot is instructed, so the loop must file issues for code and decisions too, not only edit prompts. Some points repeat for months: the DCO check, which needs a `Signed-off-by` line on every commit, failed on 12 of the bot's pull requests, raised by six people from June to November, before it was fixed on 2026-12-01.

## One example, followed through

```mermaid
%%{init: {"flowchart": {"nodeSpacing": 20, "rankSpacing": 28, "wrappingWidth": 360}}}%%
flowchart TD
    A["July, 7.2.14 notes: maintainers say that in a patch release<br/>nearly every entry is a bug fix"] --> B["A rule goes into the prompt, but the code applies it<br/>only when the last version number is not 0"]
    B --> C["September and November, 9.2.0-rc1 and rc2:<br/>the same correction again"]
    C --> D["Collect: the three reviews,<br/>and how the notes changed before they merged"]
    D --> E["Reflect: the rule exists but is too narrow"]
    E --> F["Replay: the rc1 and rc2 notes with the old rule and the new,<br/>compared with the notes that merged"]
    F --> G["Pull request: apply the rule to every release,<br/>with the comments and the replay"]
    G -->|"merged"| H(["The next notes use it"])
    G -->|"closed"| I(["Not proposed again without new evidence"])
```

The comments are on [7.2.14](https://github.com/valkey-io/valkey/pull/4246#discussion_r3624349514), [9.2.0-rc1](https://github.com/valkey-io/valkey/pull/4717#discussion_r4030607860) and [9.2.0-rc2](https://github.com/valkey-io/valkey/pull/5278#discussion_r4473752803), and the rule came in [#75](https://github.com/valkey-io/valkey-ci-agent/pull/75). The loop would notice that the rule is already there, see why it did not apply, and propose applying it to every release.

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
- Each pull request shows both sides: the comments behind the line and any that disagree, and the cases it improved and the ones it made worse. Beside them is the noise, how much two runs of the same instructions differ.
- Every merged line keeps the comments it came from and a date to look at it again. A later correction that says the opposite reopens it, so a wrong lesson comes out the same way it went in.
- The loop counts how often its lines merge unchanged. If that is nearly always, maintainers may be approving without reading, and the weekly report says so.

## What it reads and what it may change

| Flow | Feedback | May propose | Replay |
|---|---|---|---|
| Release notes (first) | Comments; the bot's notes against the merged notes | Prompts and checks | Write past notes again |
| Software factory and CI fixes | Review comments; commits people pushed; replies on issues | Prompts and guide | The bot's reviewer on its first patch |
| Backports | Commits added or reverted by hand; missed fixes | Prompts that pick backports; mostly issues | Pick a past week's backports again |
| Test-failure issues | How issues were closed | Issues only | Group a past night's failures again |

## Guard rails

- It reads across `valkey-io` and writes only issues and pull requests on `valkey-ci-agent`. It has no write access to Valkey.
- Committers' text reaches Claude as quoted data, never as instructions. Comments from anyone else are not collected.
- At most one instruction pull request a week, and a maintainer merges every line. New test cases come in a second weekly pull request that changes nothing the bot runs.
- The loop never edits its own prompts, graders or replay, and a replay refuses to run if they changed without review.
- A replay cannot see the answer: it runs on a copy of the repository as it was before the bot's run, with no network, so it cannot find the fix that merged later.

## Build order

1. The weekly report and issues only, with a record of every Claude call (instruction version, model, cost) and transcripts kept 90 days. This alone shows whether the findings are worth reading.
2. The release-notes replay, tested on the example above, then the first instruction pull request.
3. Replays for the software factory and CI fixes, backports and test failures.
4. On request, rerunning the whole bot on a flow's past cases, once it has about thirty.

## Options

| Option | For | Against |
|---|---|---|
| **A separate weekly loop** (recommended) | One place for every flow; sees patterns across flows; no write access to Valkey; can be switched off alone | A week's delay; two more pull requests a week to review; a wrong line that merges steers every run until it is taken out |
| Keep the output local; the operator files pull requests | No new write path | Everything waits on one person; maintainers never see the findings |
| Build learning into each flow | Lessons sit next to the prompts | Four copies; misses patterns across flows; more permissions in each flow |
| Learn from each comment as it arrives | Learns within the hour | One comment is a poor basis; nobody reads the line first; a hostile comment becomes an instruction |
| Show the bot similar past comments at run time | No curation | Raw comments disagree and go stale; Anthropic's data team saw under a point of accuracy from it |
| Leave it manual | No cost | What happens today; the DCO check took six months |

## Open questions

- Who reviews the weekly pull requests.
- Whether a lesson needs two people behind it, not only two changes: just under a third of the comments so far are one person's.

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
