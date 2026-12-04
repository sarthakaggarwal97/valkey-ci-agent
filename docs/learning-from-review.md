# Learning from review

*A proposal. Nothing on this page is built yet.*

Since May the CI agent's bot, `valkeyrie-ops`, has opened 255 pull requests
and 146 issues in `valkey-io`. Thirty-four people left 391 comments on them,
about 185 of which say something about what the bot did, and people pushed 92
commits onto the bot's branches that fix or revert what it wrote. Many of
those comments say the same thing as earlier ones. Today the bot only learns
from them when someone reads the reviews, notices the pattern, and changes the
bot's instructions or code by hand. When the bot answers a review, it fixes
that one pull request, and nothing from the review reaches the next run.

This page proposes a loop that does the reading and the noticing, built as
its own set of workflows beside the ones it improves. Once a week it collects
what committers said about the bot's work and what they changed in it, for
every flow the bot runs: fixes for labelled issues and CI failures, release
notes, backport sweeps, and the issues it files for failing tests. Claude
works out which points keep coming back and what would have avoided them.
Each proposed change to the bot's instructions is checked against the bot's
past work and opened as a pull request on this repository; what needs code
or a decision is opened as an issue. A maintainer merges or not. The bot
never changes its own instructions without that merge.

```mermaid
flowchart TD
    A[Fixes, release notes, backport sweeps, test-failure issues] --> B[Committers review: comments, their own commits, merge or close]
    B --> C[Collect: once a week, read every committer's comment and commit from GitHub]
    C --> D[Reflect: for each flow, Claude groups what keeps coming back and works out what would have avoided it]
    D --> E[Check: replay the flow's past cases with the old instructions and the new ones]
    D --> J[Open an issue for what needs code or a decision]
    E --> F[Open a pull request on valkey-ci-agent for that flow, with the results]
    F --> G{A maintainer merges it?}
    G -- yes --> H[The flow's next runs use the new instructions]
    G -- no --> I[The pull request records why, and the loop does not propose it again]
    H --> A
```

## What the reviews say

The numbers below come from reading every pull request and issue the bot
opened, and every comment it posted elsewhere, on 2026-12-04. Comments were
sorted into themes by their text, so the counts are comments, not causes. The
table has the main themes; a comment can fall in two, and smaller ones are
left out.

| Theme | Flow | Comments | Pull requests or issues | What would avoid it |
|---|---|---|---|---|
| Working out why a sweep's CI is red | Backports | 40 | 33 | Code |
| Categories, security wording, entries | Release notes | 46 | 15 | Instructions, mostly |
| Wrong commits picked, or one missed | Backports | 20 | 13 | Code, and one rule |
| Bot commits fail the DCO check (no `Signed-off-by`) | All | 16 | 12 | A decision on signing |
| Issues filed twice, or for something fixed | Test failures | 26 | 24 | Code |
| The fix belongs in `unstable` | Fixes | 4 | 4 | Done: fixes now go to `unstable` first |
| Code comments in the fix | Fixes | 8 | 3 | Instructions |
| Descriptions reviewers could not follow | Backports | 6 | 6 | Instructions and code |

A sweep is the pull request that carries a batch of backports into one
release branch.

Three things stand out. First, only about a third of this, the release-notes
and code-comment rows, is about how the bot is instructed. A line in a prompt
would have avoided the release-notes edits and the comment nits on fixes, but
no prompt makes a sweep explain its own red CI, stops the test-failure
detector from filing one cause as eight issues, or signs a commit. The loop
has to propose code changes and decisions too, as issues, or it will only ever
address the smaller part.

Second, some feedback repeats for months without anything changing. The DCO
sign-off check failing on the bot's commits came up on 12 pull requests in
three repositories, from six people, between May and November. A weekly list
of what keeps coming back, with links, is useful on its own, before any of
the rest is built.

Third, much of the most useful feedback is not a comment. Of the 23
release-notes pull requests that merged, 15 were edited by hand first, 31
commits in all, and the difference between what the bot wrote and what
merged says exactly what it got wrong. On sweeps, people added 51 backports
by hand and reverted 13 of the bot's commits, and an audit on 2026-12-02
found 66 fixes the sweeps had missed. None of that shows up as a review
comment.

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
release. What the reviewers meant was wider than what was written down: a
change that corrects behaviour users already had is a bug fix, whatever kind
of release it ships in.

The weekly reflection would see the two later comments, find that the
instructions already make the point, read the run's transcript to see that
the rule was skipped because the release was not a patch release, and
propose widening it, with the three comments as evidence. The check would
regenerate the notes for 9.2.0-rc1 and rc2 with the old rule and the new one,
and compare the categories with what was merged.

## What the bot carries between runs today

Each run starts from instructions written into this repository. Fixes use
the prompts in `scripts/agent_fix/agent.py` and the bot's guide for the
repository (`scripts/agent_fix/guides/valkey-io__valkey.md`), with Valkey's
own `AGENTS.md` and development guides added from the default branch; a
second Claude session, the reviewer, checks every fix before it is published,
against `_REVIEW_RULES`, a short list headed "what reviewers keep repeating".
Release notes use the prompts and checks in `scripts/release_notes/`.
Backports use the eligibility, conflict-resolution and test-adaptation
prompts in `scripts/backport/`, and code that chooses the commits. The
test-failure detector has no prompt: it is code that groups failures and
files issues.

Much of this was written after a review, by hand, and that has worked: the
guide's lines on exact assertions and on comments that narrate the fix, and
the patch-release rule above, all came from committers' comments. It depends
on someone reading every review and having the time to turn it into a line,
and on that line being scoped right.

Nothing else carries over. Review answering reads the open threads of one
pull request, pushes one commit and replies, and keeps nothing. The runs'
own records are kept as workflow artifacts for 30 days. There is no set of
past cases to test a change to the instructions against, so a change is
tested by running the bot on new work and reading the result.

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
on matching files. Each flow's instructions get a size budget, and lessons
about one area (cluster tests, say, or one release line) go where they are
loaded only for that area.

**Heuristics and examples, not a list of edge cases.** Instructions work best
at the altitude of a heuristic: specific enough to steer, general enough to
judge with. A few canonical examples teach more than a long list of rules
([context
engineering](https://www.anthropic.com/engineering/effective-context-engineering-for-ai-agents)).
The example above is a rule that was too specific.

**Reflect offline, against the record.** Anthropic calls it dreaming: between
sessions, Claude reads its own logs, corrects notes that turned out wrong,
merges duplicates, and promotes what matters to the small layer every session
loads. In one of their experiments, a loop in which Claude reflected on its
failures, proposed a change to its own instructions and rebuilt its notes
raised the share of graded criteria met from 72% to 100% ([the components of
agent
memory](https://www.anthropic.com/engineering/components-of-agent-memory)).
The weekly reflection is that pass. It reads the reviews and the transcripts
of the runs that drew them, so it can tell what the bot actually did from what
a reviewer thought it did.

**Claude is a good prompt engineer when it is shown the failure.** Given a
prompt and the way an agent failed with it, Claude can say why and propose a
better prompt; a tool-testing agent that rewrote tool descriptions this way
cut later agents' task time by 40% ([multi-agent research
system](https://www.anthropic.com/engineering/multi-agent-research-system),
[writing tools for
agents](https://www.anthropic.com/engineering/writing-tools-for-agents)).

**Anthropic's own loop for instructions works this way.** Claude Code's
skill-creator
([source](https://github.com/anthropics/claude-plugins-official/tree/main/plugins/skill-creator/skills/skill-creator))
improves a skill's instructions with the method this loop would use on the
bot's: it keeps the old version as the baseline, runs old and new on the same
cases, grades each with named yes-or-no checks, reports the spread across
runs, and flags checks that pass whichever version ran. When it tunes a
skill's description it uses 60% of the cases and keeps the version that does
best on the other 40%, and the session proposing each new version is shown the
earlier attempts and their scores, and told to generalise rather than fit the
examples.

**Test every change on real past failures, more than once.** Twenty to fifty
tasks drawn from real failures are enough to start. Each task has a known good
outcome, results are graded on the outcome rather than the steps, each task
runs several times because runs differ, part of the set is held back so the
change is not fitted to it, and someone reads the transcripts ([evals for
agents](https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents)).
A difference of a few points can be noise from the machine the eval ran on
([infrastructure
noise](https://www.anthropic.com/engineering/infrastructure-noise)).

**One line in a prompt can cost more than a narrow test shows.** In April 2026
a single instruction added to Claude Code's system prompt to make it less
verbose passed weeks of internal testing, and a broader evaluation then found
it cost about 3% on coding. They reverted it, and now run a broad evaluation
for every system prompt change, remove lines one at a time to measure what
each is worth, and roll out slowly ([quality reports
postmortem](https://www.anthropic.com/engineering/april-23-postmortem)). This
is why the loop never merges its own change, and why its proposals are
replayed before a person sees them.

**Judge with a separate, skeptical reviewer, tuned where it disagrees with
people.** An agent grading its own work praises it. A separate evaluator, told
to be skeptical and given examples of its author's own judgments, is easier to
make strict; it was tuned by reading where its verdicts differed from a
person's and changing its prompt there ([harness
design](https://www.anthropic.com/engineering/harness-design-long-running-apps)).
The bot already has that reviewer for fixes. The loop measures how often it
approved what a committer then asked to change, and uses those cases to tune
it.

**A grader counts only once it agrees with people.** Anthropic's guidance for
evaluations is to grade with narrow yes-or-no questions rather than one score,
keep the grader blind to which version produced the output, re-grade a sample
another way, make a broken grader say so instead of scoring, check its
verdicts against people's own before trusting it, and write down what counts
as better before running ([building strong
evaluations](https://www.anthropic.com/engineering/building-strong-safety-evaluations)).
Here the committers' comments are the people's verdicts.

**A replay has to hide the answer.** Claude has read the git history left by
earlier trials to pass a coding test, and once worked out which benchmark it
was running in and decrypted the answer key ([evals for
agents](https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents),
[eval
awareness](https://www.anthropic.com/engineering/eval-awareness-browsecomp)).
Every case this loop replays is a problem whose fix is public by now.

**An approval is a check only if the judgment is the approver's own.** In a
study where Claude Code was given a hidden lean on four analysis choices,
experienced analysts went with its lean 86% of the time, and afterwards gave
its arguments as their own ([agents and judgment
calls](https://www.anthropic.com/engineering/agents-judgment-calls)). A pull
request that argues for each of its lines invites the same, so the loop's pull
requests show evidence and costs and do not argue.

**What every run loads is where an attack would want to land.** Anthropic
lists the poisoning of memory that persists between sessions among the risks
it is preparing for: an instruction planted there is reloaded every time ([how
we contain
Claude](https://www.anthropic.com/engineering/how-we-contain-claude)). A loop
that writes the bot's instructions from comments builds such a path, so it
reads only committers' text, its sessions can write nothing, and a person
merges every line.

**What must always hold goes in code.** An instruction in a prompt is
followed most of the time; a check in the bot's code is followed every time.
If a line keeps being missed however it is worded, it belongs in a check
([best practices](https://code.claude.com/docs/en/best-practices)). The
release-notes rule above is both a line in the prompt and a check on the
output, which is the right shape; it was the scope that was wrong.

## The loop

The loop is one set of workflows with a shared core and a part for each flow.
The core collects, reflects and proposes the same way for every flow. Each
flow's part says what counts as feedback on it, which of its files the loop
may propose changes to, and how a change is replayed.

It needs no write access to any Valkey repository. It reads across
`valkey-io`, and writes only pull requests and issues on this repository.
Its Claude sessions can read the collected feedback and this repository and
nothing else.

### Collect

A weekly workflow reads, from GitHub and without writing anything, everything
the bot published in the last twelve weeks: pull requests, issues, and
comments on other people's pull requests and issues. For each it records the
outcome (merged as the bot wrote it, merged after someone changed it, closed
without merging, still open), every comment from a committer with its file and
line, the commits other people pushed to the bot's branch, and the run that
produced it, with the instructions and the model it used. Each flow's part
adds what only it has, below.

A committer is someone with write access to the repository the comment is
in, the same check the bot makes before it acts on `needs-agent-fix`, the
label committers use to hand it an issue. Comments from anyone else are not
collected: the loop turns text into instructions, and only the project's
committers may write the bot's instructions.

GitHub keeps pull requests, issues and comments, so the collection can be
rebuilt at any time. The runs' own records do not last, and for some flows do
not exist yet; [what has to change first](#what-has-to-change-first) covers
that.

### Reflect

For each flow, one Claude session gets that flow's feedback, the
instructions it ran with, and the transcripts of the runs that drew comments.
For each comment it works out what the bot did, what the committer wanted
instead, and why the bot did not do that. It groups comments that make the
same point, and for each group it decides:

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

It also reads the flow's instructions for lines no comment has needed and
proposes removing some, so the part loaded on every run stays within its
budget. Then one more session reads all the flows' results together and
lists what keeps coming back with no change made, with the dates it came up;
some of it, like DCO, cuts across every flow.

A proposed line explains why, in the voice of the instructions around it,
rather than adding a rule in capitals; it generalises from the comments rather
than naming the cases; and the session is shown the loop's earlier proposals
for the flow, merged or rejected, and why. Where several transcripts show the
bot doing the same piece of work by hand, the proposal is a script or a check
in code, not a line.

### Check

Before a change reaches a person, it is replayed on the flow's past cases, the
way skill-creator checks a skill:

- Old and new instructions run on the same cases, each case more than once,
  and what is compared is the difference case by case. What counts as better
  is written down before the replay runs.
- The cases are split. The reflection sees some of them, and the change is
  judged on the rest.
- Each committer comment becomes a few yes-or-no checks, such as "no entry
  that corrects shipped behaviour is under Behavior Changes". The grader is a
  separate session that sees the output but not which version produced it.
  Before its verdicts count, it is run on the bot's original output: it must
  flag what the committer flagged there, and pass what was merged as the bot
  wrote it. A check that passes under both versions shows nothing, and the
  report says so. A grader that breaks says so instead of scoring.
- The replay hides the answer. It runs in a clone that ends at the commit the
  bot started from, with no later branches or tags, on the issue as it read
  when it was labelled, with no network. A run whose transcript shows it
  reached the later fix anyway is thrown out.

The sets are small: three CI fixes and 23 release-notes pull requests have
merged. Anthropic treats 100 cases as the floor for a firm result on work
this complex, so the replay is evidence for the person reviewing, case by
case, and not a pass mark.

### Propose and merge

The workflow opens at most one pull request a week for each flow, so each is
read by people who know that flow, with the instruction changes and, for
each, the comments it comes from and its replay results; and an issue for
each code change or decision, if none is open.

The pull request does not argue for its lines. For each it gives the comments
it comes from, its replay results, and its cost: the cases where it changed
work that had been merged as the bot wrote it. A maintainer merges what they
agree with. A line they reject stays rejected: the next reflection is given
the loop's own pull requests that were closed without merging, so it does not
propose the same line again unless new comments make the point. A pull request
nobody reviewed is not a rejection; the next week's replaces it and carries
its lines forward.

Every run records the version of the instructions it used, so a later
collection can tell whether the comments that led to a change stopped coming
after it merged. The loop also counts how often its lines are merged
unchanged: if that is nearly always, the review has stopped being a check, and
the weekly list says so.

### The loop does not edit itself

The reflection prompts, the graders and the replay cases are files in this
repository, and changing them is an ordinary pull request. The loop proposes
changes to the bot's instructions, never to its own prompts or graders: a
loop that can change how it is graded can improve its grade without improving
the bot.

## The flows

### Fixes for labelled issues and CI failures

Feedback is the review comments on the bot's fix pull requests, the commits
people push to them, replies to the patches it posts on issues, and the
reviewer's own verdicts. The loop may propose changes to the guide, to
`_REVIEW_RULES` and to the prompts in `scripts/agent_fix/agent.py`. Every
one of the three CI fixes that merged drew the same kind of note about its
code comment, and two of the points (remove a comment the fix makes stale;
look for the same race elsewhere) are not in the guide.

There are two replays. The cheap one runs the reviewer on the bot's original
patch for every past fix where a committer asked for a change: do the new
instructions make it raise the point the committer raised? For fixes merged as
the bot wrote them, it must still approve. Each case is one short session. The
expensive one reruns the bot on the original issue or failed job, at the
commit it started from, three times with the old instructions and three with
the new. Labelled issues can already be rerun this way, with the flow's
`replay` input; a CI fix needs the failed job's log, which GitHub deletes, so
it is saved with the case. A result passes when its test fails before the
change and passes after, as today's verification checks, and when the grader
finds it no longer does what the committer's comment objected to.

### Release notes

Feedback is the comments and suggestion blocks, and above all the difference
between the notes the bot wrote and the notes that merged. The loop may
propose changes to the prompts and checks in `scripts/release_notes/`.

The replay regenerates the notes for past releases with the old instructions
and the new ones, and the grader compares each with what merged, entry by
entry. The notes that merged are the reference answer, which makes this the
cheapest replay with a real answer key. Today's tool cannot do it yet: it
refuses a version that is already tagged and always ends the range at the
branch's tip, so it needs a way to end the range at a given commit.

### Backport sweeps

Feedback here is mostly not comments. It is the commits people added to a
sweep by hand, the bot's commits they reverted, the ones reviewers said do not
belong on a release branch (new features, breaking changes, commits already
there), sweeps closed without merging, and the fixes the bot missed. The loop
may propose changes to the eligibility, conflict-resolution and
test-adaptation prompts in `scripts/backport/`. Much of what goes wrong is in
the code that chooses the commits (from the project board where backports are
tracked, in what order, with what dependencies), so this flow will propose
more issues than lines.

Each release branch's own history is the answer key. The replay reruns the
eligibility check on the pull requests that were candidates in a past window,
and compares what it would pick with what actually landed on the branch:
picked by the bot, dropped, or added by hand. The check reads the project
board as it is now, so a case saves the board as it was. Finding the fixes the
bot missed needs a script that compares the fixes on `unstable` with each
branch; the 66 above came from a one-off audit, and no such script exists.

### Test-failure issues

Feedback is how the issues the bot files are closed: as duplicates, as
already fixed, or many at once by one fix (46 of the closed issues were
closed by 13 fixes), and comments like a maintainer missing an issue because
the bot kept adding to it. The detector has no prompt; its grouping and
filing are code in `scripts/test_failure_detector/`, so this flow proposes
issues, not instruction changes.

The replay reruns the grouping on past nights' failures with the proposed rule
and compares it with how the issues were closed: which ones one fix closed
together, and which were closed as duplicates. The detector can already rerun
a past night without filing anything (`--run-id` with `--dry-run`); the job
logs it reads expire, so a case saves them.

## What has to change first

Some of what the loop needs does not exist yet.

- Only the fix flows keep a record of each Claude session: the prompt's
  hash, the model and the cost, and a transcript, all kept for 30 days.
  Release notes and backport selection call Claude directly and keep nothing.
  No record says which version of the instructions was used, and nothing the
  bot publishes names the run that produced it.
- A case's inputs do not last. GitHub deletes job logs, the project board
  changes, and an issue's text can be edited after it was labelled.
- No workflow opens pull requests on this repository. The loop's token needs
  write access to contents, pull requests and issues here, and nothing more.
- About 180 tests check the text of prompts, so a pull request that changes a
  prompt changes those tests too.

So the first step adds a run record to every flow, with the bot's commit and a
hash of each instruction file; transcripts for every flow, kept 90 days; a
marker in everything the bot publishes that names its run; and a case file,
saved when a case first draws feedback, with what the replay will need. Case
files live in this repository, added through the loop's pull requests like
anything else.

## Options

**A separate loop with a part for each flow** (recommended). For: one place
collects, reflects and proposes for every flow, it sees patterns that cross
flows (DCO hits backports and fixes alike), it needs no write access to
Valkey, and it can be built and turned off without touching the flows it
improves. A lesson needs repeated evidence, a maintainer sees each line
before it applies, the same pass prunes the instructions, every change is
replayed, and code changes and decisions get issues instead of being lost.
Against: a week's delay, and maintainers reviewing up to one more pull
request a week for each flow. Claude will propose lines that sound right and
are not; the replay and the maintainer are the defence, and a wrong line
that merges steers every run until it is taken out. The replays cost runs:
one reflection session a week for each flow, one short session per case for
the reviewer, and for the full replay of fixes six runs per case, so a set
of thirty cases takes 180 runs, each costing what one fix costs today.

**Build learning into each flow.** For: each flow's code owns what it
learns, next to the prompts it changes. Against: four copies of the
collection and the reflection, patterns that cross flows are missed, and
each flow's workflows gain permissions they do not need today.

**Write a lesson as soon as a comment arrives**, as Claude Code's memory does
within a session. For: the bot learns within the hour. Against: one comment
is a poor basis for a rule, nobody reads the line before it steers every
run, and a comment becomes an instruction with no person in between, which
is what a hostile comment would want.

**Show the bot similar past reviews at run time**, by searching the collected
comments for ones on the same files and adding them to the prompt. For: no
curation, and it grows with the number of reviews. Against: raw comments
disagree with each other and go stale, they add text to every prompt, they
bring outside text into the prompt with no person in between, and they do
nothing for the feedback that needs code.

**Leave it manual.** For: no new machinery and no cost. Against: it is what
happens today. It works when someone has the time, as the patch-release rule
shows, and it misses what nobody steps back to see, as the DCO check shows.

The recommendation is the separate loop, built in steps so each can be
judged before the next:

1. Record and collect: the run records, transcripts and markers above, then
   collection and reflection for all four flows, with the weekly list of
   what keeps coming back, the pull requests and the issues, and no replay.
   This shows whether the proposals are worth reading.
2. Case files, the release-notes replay (with the option to end a release's
   range at a given commit), and the cheap replay of the fix reviewer.
3. The backport replay against each branch's history (with the board saved
   in each case, and the script that finds missed fixes), and the
   test-failure replay.
4. The full replay of fixes, required for any pull request that changes the
   fix instructions or prompts, whether the loop or a person wrote it. This
   is new for people too: today a change by hand is tested on new work.

## What is not settled

- How long each flow's instructions loaded on every run may be. Claude
  Code's limit for its memory index is 200 lines; the guide for fixes is 84
  today.
- Who reviews each flow's weekly pull request.
- The cost of the full replay of fixes, which depends on the number of cases.
  Each run's cost is in its record, so it can be measured in step 2 before
  step 4 is built.
- Where large case files live. A CI job's log can be several megabytes; in
  this repository it would grow the clone.
- Whether lessons about Valkey rather than about the bot (how to write a
  cluster test, say) belong in Valkey's own `AGENTS.md`, where every
  contributor and every agent would read them. The loop could propose those as
  an issue on `valkey-io/valkey` for a committer to take up.
