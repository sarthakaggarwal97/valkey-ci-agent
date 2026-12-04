# Learning from review

*A proposal. Nothing on this page is built yet.*

Since May the bot has opened 255 pull requests and 146 issues in `valkey-io`.
Thirty-four people left 391 comments on them, about 185 of which say
something about what the bot did, and people pushed 92 commits onto the bot's
branches that fix or revert what it wrote. Many of those comments say the
same thing as earlier ones. Today the bot only learns from them when someone
reads the reviews, notices the pattern, and changes the bot's instructions by
hand. When the bot answers a review, it fixes that one pull request, and
nothing from the review reaches the next run.

This page proposes a loop that does the reading and the noticing. Once a week
it collects what committers said about the bot's work and what they changed
in it, has Claude work out which points keep coming back and what would have
avoided them, checks each proposed change against the bot's past work, and
opens a pull request on this repository with the evidence. A maintainer
merges it or not. The bot never changes its own instructions without that
merge.

```mermaid
flowchart TD
    A[The bot publishes a pull request, an issue or a comment] --> B[Committers review it: comments, their own commits, merge or close]
    B --> C[Collect: once a week, read every committer's comment and commit from GitHub]
    C --> D[Reflect: Claude groups what keeps coming back and proposes what would have avoided it]
    D --> E[Check: replay past cases with the old instructions and the new ones]
    E --> F[Open a pull request on valkey-ci-agent with the change and the results]
    D --> J[Open an issue for what needs code or a decision instead]
    F --> G{A maintainer merges it?}
    G -- yes --> H[The next runs use the new instructions]
    G -- no --> I[The pull request records why, and the loop does not propose it again]
    H --> A
```

## What the reviews say

The numbers below come from reading every pull request and issue the bot
opened, and every comment it posted elsewhere, on 2026-12-04. Comments were
sorted into themes by their text, so the counts are comments, not causes.

| Theme | Comments | Pull requests or issues | What would avoid it |
|---|---|---|---|
| People working out why a sweep's CI is red | 40 | 33 | Code |
| Release-notes categories, security wording, entries | 46 | 15 | Instructions, mostly |
| A backport picks the wrong commits, or misses one | 20 | 13 | Code, and one rule |
| Bot commits fail the DCO check | 16 | 12 | A decision |
| Issues filed twice, or for something already fixed | 26 | 24 | Code |
| The fix belongs in `unstable` | 4 | 4 | A decision, now taken |
| Code comments in CI fixes | 8 | 3 | Instructions |
| Descriptions reviewers could not follow | 6 | 6 | Instructions and code |

Two things stand out. First, only some of this is about how the bot is
instructed. A line in a prompt would have avoided the release-notes edits and
the comment nits on CI fixes, but no prompt makes a sweep explain its own red
CI, stops the detector from filing one cause as eight issues, or signs a
commit. The loop has to propose code changes and decisions too, as issues,
or it will only ever address the smaller half.

Second, some feedback repeats for months without anything changing. The DCO
check failing on the bot's commits came up on 12 pull requests in three
repositories, from six people, between May and November. A weekly list of
what keeps coming back, with links, is useful on its own, before any of the
rest is built.

People's commits on the bot's branches are feedback too, and for release
notes the most direct kind. Fifteen of the 23 release-notes pull requests
that merged were edited by hand first, 31 commits in all, and the difference
between what the bot wrote and what merged says exactly what it got wrong.

## An example: a rule written too narrowly

On 2026-07-21, reviewing the notes for 7.2.14
([valkey#4246](https://github.com/valkey-io/valkey/pull/4246#discussion_r3624349514)),
a maintainer said that in a patch release nearly every entry should be a bug
fix, and another asked for two more entries to move to Bug Fixes. Two days
later a rule went into the release-notes prompt and into the code that checks
its output (`scripts/release_notes/generate.py`): in a patch release, a
correction to shipped behaviour is a bug fix. That is the loop done by hand,
and done quickly.

The rule says *patch release*, which the code takes to mean a version whose
third number is not zero. On 9.2.0-rc1 in September
([valkey#4717](https://github.com/valkey-io/valkey/pull/4717#discussion_r4030607860))
and 9.2.0-rc2 in November
([valkey#5278](https://github.com/valkey-io/valkey/pull/5278#discussion_r4473752803)),
the same maintainer said again that an entry the bot had listed as a behavior
change was a bug fix. The rule had not applied, because 9.2.0 is not a patch
release. What the
reviewers meant was wider than what was written down: a change that corrects
behaviour users already had is a bug fix, whatever kind of release it ships
in.

The weekly reflection would see the two later comments, find that the
instructions already make the point, read the run's transcript to see that
the rule was skipped because the release was not a patch release, and
propose widening it, with the three comments as evidence. The check would
regenerate the notes for 9.2.0-rc1 and rc2 with the old rule and the new one,
and compare the categories with what was merged.

## What the bot carries between runs today

Each run starts from instructions written into this repository: for fixes,
the prompts in `scripts/agent_fix/agent.py` and the bot's guide for the
repository (`scripts/agent_fix/guides/valkey-io__valkey.md`, 84 lines, plus
37 for CI fixes), with Valkey's own `AGENTS.md` and development guides added
from the default branch; for release notes, the prompts and checks in
`scripts/release_notes/`; for backports, the eligibility and conflict
prompts in `scripts/backport/`. A separate reviewer session checks every fix
before it is published, against `_REVIEW_RULES`, a short list headed "what
reviewers keep repeating".

Much of this was written after a review, by hand, and that has worked: the
guide's lines on exact assertions and on comments that narrate the fix, and
the patch-release rule above, all came from committers' comments. It depends
on someone reading every review and having the time to turn it into a line,
and on that line being scoped right.

Nothing else carries over. Review answering reads the open threads of one
pull request, pushes one commit and replies, and keeps nothing. The
labelled-issue flow pauses after three closed pull requests in a row but
does not record why they were closed. The runs' own records are kept as
workflow artifacts for 30 days. There is no set of past cases to test a
change to the instructions against, so a change is tested by running the bot
on new work and reading the result.

## Where the idea comes from

Anthropic has written about how Claude learns from experience and how they
change the instructions of their own agents. These are the parts this design
takes, and where each comes from.

**A lesson is a correction someone had to make twice.** Claude Code keeps
corrections and approaches the user confirmed as "feedback" notes in its
memory, and its guidance for `CLAUDE.md` is to add a line when Claude makes
the same mistake a second time or a code review catches something it should
have known ([memory](https://code.claude.com/docs/en/memory),
[best practices](https://code.claude.com/docs/en/best-practices)). The loop
uses the same bar: a point a committer made on two different pull requests,
or one a committer stated as a rule.

**Keep what is always loaded small, and load the rest when it applies.** Long
instruction files are followed less well, so Claude Code loads only the first
200 lines of its memory index and keeps detail in topic files it reads when
needed, and rules can be scoped to paths so they load only when Claude works
on matching files. Each set of instructions gets a size budget, and lessons
about one area (cluster tests, say, or one release line) go where they are
loaded only for that area.

**Heuristics and examples, not a list of edge cases.** Instructions work best
at the altitude of a heuristic: specific enough to steer, general enough to
judge with. A few canonical examples teach more than a long list of rules
([context engineering](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents)).
The example above is a rule that was too specific.

**Reflect offline, against the record.** Anthropic calls it dreaming: between
sessions, Claude reads its own logs, corrects notes that turned out wrong,
merges duplicates, and promotes what matters to the small layer every session
loads. In one of their experiments, a loop in which Claude reflected on its
failures, proposed a change to its own instructions and rebuilt its notes
raised the share of graded criteria met from 72% to 100%
([the components of agent memory](https://www.anthropic.com/engineering/components-of-agent-memory)).
The weekly reflection is that pass. It reads the reviews and the transcripts
of the runs that drew them, so it can tell what the bot actually did from
what a reviewer thought it did.

**Claude is a good prompt engineer when it is shown the failure.** Given a
prompt and the way an agent failed with it, Claude can say why and propose a
better prompt; a tool-testing agent that rewrote tool descriptions this way
cut later agents' task time by 40%
([multi-agent research system](https://www.anthropic.com/engineering/multi-agent-research-system),
[writing tools for agents](https://www.anthropic.com/engineering/writing-tools-for-agents)).

**Test every change on real past failures, more than once.** Twenty to fifty
tasks drawn from real failures are enough to start. Each task has a known
good outcome, results are graded on the outcome rather than the steps, each
task runs several times because runs differ, part of the set is held back so
the change is not fitted to it, and someone reads the transcripts
([evals for agents](https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents)).
A difference of a few points can be noise from the machine the eval ran on
([infrastructure noise](https://www.anthropic.com/engineering/infrastructure-noise)).

**One line in a prompt can cost more than a narrow test shows.** In April
2026 a single instruction added to Claude Code's system prompt to make it
less verbose passed weeks of internal testing, and a broader evaluation then
found it cost about 3% on coding. They reverted it, and now run a broad
evaluation for every system prompt change, remove lines one at a time to
measure what each is worth, and roll out with a soak period
([quality reports postmortem](https://www.anthropic.com/engineering/april-23-postmortem)).
This is why the loop never merges its own change, and why its proposals are
replayed before a person sees them.

**Judge with a separate, skeptical reviewer, tuned where it disagrees with
people.** An agent grading its own work praises it. A separate evaluator,
told to be skeptical and calibrated with examples of its author's own
judgments, is easier to make strict; it was tuned by reading where its
verdicts differed from a person's and changing its prompt there
([harness design](https://www.anthropic.com/engineering/harness-design-long-running-apps)).
The bot already has that reviewer session. The loop measures how often it
approved what a committer then asked to change, and uses those cases to tune
it.

**What must always hold goes in code.** An instruction in a prompt is
followed most of the time; a check in the harness is followed every time. If
a line keeps being missed however it is worded, it belongs in a check
([best practices](https://code.claude.com/docs/en/best-practices)). The
release-notes rule above is both a line in the prompt and a check on the
output, which is the right shape; it was the scope that was wrong.

**Every piece of the harness is an assumption about what the model cannot
do.** Those assumptions go stale as models improve, and pieces should be
taken out one at a time to see whether they still carry weight
([harness design](https://www.anthropic.com/engineering/harness-design-long-running-apps),
[managed agents](https://www.anthropic.com/engineering/managed-agents)). The
loop proposes removals as well as additions: lines no review has needed and
that the model follows without being told.

**Text from outside is data, not instructions.** Claude Code's auto mode
judges an action without reading the tool output that may have prompted it,
so that a planted instruction cannot argue for itself
([auto mode](https://www.anthropic.com/engineering/claude-code-auto-mode)).
The loop turns comments into instructions, so it takes comments only from
committers, and a person reads every line before it applies.

## The loop

### Collect

A weekly workflow reads, from GitHub and without writing anything, everything
the bot published in the last twelve weeks: pull requests, issues, and
comments on other people's pull requests and issues. For each it records the
outcome (merged as the bot wrote it, merged after someone changed it, closed
without merging, still open), every comment from a committer with its file
and line, the commits other people pushed to the bot's branch, and from the
run's own record which instructions and which model produced it.

A committer is someone with write access to the repository the comment is
in, the same check the bot makes before it acts on `needs-agent-fix`.
Comments from anyone else are not collected: the loop turns text into
instructions, and only the project's committers may write the bot's
instructions.

GitHub keeps pull requests, issues and comments, so the collection can be
rebuilt from scratch at any time and needs no store of its own. The one thing
that does not last is the run's transcript, kept for 30 days. Reflection
needs it to see why the bot did what it did, so the transcripts of runs that
published something are kept for 90 days, the most GitHub allows.

### Reflect

One Claude session, with read access only, gets the collected feedback, the
instructions each flow ran with, and the transcripts of the runs that drew
comments. For each comment it works out what the bot did, what the committer
wanted instead, and why the bot did not do that. It groups comments that make
the same point, and for each group it decides:

- The instructions do not say it. If two different pull requests drew it, or
  a committer put it as a rule, propose a line, with links to the comments it
  comes from. A point about one area goes where it loads only for that area.
- The instructions say it and the bot did not follow it. Say why, from the
  transcript: the line was scoped too narrowly, lost in a long file, or
  contradicted by another, or it needs to be a check in code. Propose that
  fix.
- No instruction could have avoided it: it needs code (the bot should check
  something before it acts) or a decision (how the bot's commits are
  signed). Propose an issue, with the comments that show it, unless one is
  already open.
- It was about this change only, a name or a missing case. No lesson.
- The reviewer session approved what a committer then changed. Add the case
  to the set the reviewer is calibrated on.

It also reads each flow's instructions for lines no comment has needed and
proposes removing some, so the always-loaded part stays within its budget.
And it lists what keeps coming back with no change made, with the dates it
came up.

### Check

Before a change reaches a person, it is replayed on past work. How depends on
what changed.

For the reviewer session, the replay is cheap. For every past fix where a
committer asked for a change, the reviewer session is run on the bot's
original patch with the old instructions and with the new ones: do the new
ones make it raise the point the committer raised? For fixes merged as the
bot wrote them, it must still approve. Each case is one short session.

For release notes, the bot regenerates the notes for past releases with the
old instructions and the new ones, and a Claude grader compares each with
what was merged, entry by entry, given the comments as the rubric. The notes
that merged are the reference answer.

For how the bot writes a fix, the replay reruns the bot. Each case is the
original issue or failed job, at the commit the bot started from, so the
later fix is not in the history it can read. It runs three times with the old
instructions and three times with the new. A result passes when its test
fails before the change and passes after, as today's verification checks,
and when a Claude grader, given the committer's comment, finds the result no
longer does what the comment objected to. This is the expensive one, so it is
kept to the cases the change is about and a fixed set of fixes that were
merged as the bot wrote them.

The results go into the pull request, case by case. A difference of one or
two cases is reported as noise.

### Propose and merge

The workflow opens one pull request on this repository a week, with the
instruction changes and, for each, the comments it comes from and its replay
results; and an issue for each code change or decision, if none is open. A
maintainer merges what they agree with. A line they reject stays rejected:
the next reflection is given the loop's closed pull requests, so it does not
propose the same line again unless new comments make the point.

Each run already records the prompt it used. The collection adds the version
of the instructions, so a later collection can tell whether the comments that
led to a change stopped coming after it merged.

### The loop does not edit itself

The reflection prompt, the graders and the replay set are files in this
repository, and changing them is an ordinary pull request. The loop proposes
changes to the bot's instructions and to the reviewer's rules, never to its
own prompt or graders: a loop that can change how it is graded can improve
its grade without improving the bot.

## Options

**Write a lesson as soon as a comment arrives**, as Claude Code's memory does
within a session. For: the bot learns within the hour, and there is no weekly
job. Against: one comment is a poor basis for a rule, nobody reads the line
before it steers every run, and a comment becomes an instruction with no
person in between, which is what a hostile comment would want.

**Reflect weekly and propose a pull request** (recommended). For: a lesson
needs repeated evidence, a maintainer sees each line before it applies, the
same pass prunes the instructions, every change is replayed, and the code
changes and decisions get issues instead of being lost. Against: a week's
delay, one more pull request a week to review, and the replays cost runs.

**Show the bot similar past reviews at run time**, by searching the collected
comments for ones on the same files and adding them to the prompt. For: no
curation, and it grows with the number of reviews. Against: raw comments
disagree with each other and go stale, they add text to every prompt, they
bring outside text into the prompt with no person in between, and they do
nothing for the half of the feedback that needs code.

**Leave it manual.** For: no new machinery and no cost. Against: it is what
happens today. It works when someone has the time, as the patch-release rule
shows, and it misses what nobody steps back to see, as the DCO check shows.

The recommendation is the weekly pull request, built in three steps so each
can be judged before the next:

1. Collect and reflect, with the weekly list of what keeps coming back, the
   pull request and the issues, and no replay. This shows whether the
   proposals are worth reading.
2. The cheap replays: the reviewer session against past fixes, and release
   notes against what merged.
3. The full replay of fixes, required for any pull request that changes the
   instructions or the prompts, whether the loop or a person wrote it.

## What is not settled

- How long each set of always-loaded instructions may be. Claude Code's limit
  for its memory index is 200 lines; the fix guide is 84 today.
- Who reviews the weekly pull request, and what happens in a week nobody
  does. The proposal is that the next week's pull request replaces it and
  carries its lines forward.
- The cost of the full replay, which depends on the number of cases. Each
  run's cost is in its record, so it can be measured in step 2 before step 3
  is built.
- Whether lessons about Valkey rather than about the bot (how to write a
  cluster test, say) belong in Valkey's own `AGENTS.md`, where every
  contributor and every agent would read them. The loop could propose those as
  an issue on `valkey-io/valkey` for a committer to take up.
