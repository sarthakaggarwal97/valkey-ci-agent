# Learning from review

*A proposal. The loop on this page is not built yet.*

The CI agent's bot, `valkeyrie-ops`, has opened 255 pull requests in
`valkey-io` since May 2026, and 146 issues since December 2025. Thirty-four
people left 391 comments on its work, about 185 of which say something about
what the bot did, and people pushed 92 commits of their own onto its branches:
fixes, applied suggestions, reverts and release preparation, not counting
cherry-picks they redid. Many of those comments say the same thing as earlier
ones. Today the bot only learns from them when someone reads the reviews,
notices the pattern, and changes the bot's instructions or code by hand. When
the bot answers a review, it fixes that one pull request, and nothing from the
review reaches the next run.

This page proposes a loop that does the reading and the noticing, built as its
own set of workflows beside the ones it improves. Once a week it collects what
committers said about the bot's work and what they changed in it, for four of
the bot's flows: release notes, fixes for labelled issues and CI failures,
backport sweeps (the pull requests that carry a batch of backports into one
release branch), and the issues the bot files for failing tests. Claude works
out which points keep coming back and what would have avoided them. The loop
starts as a weekly report, with an issue for each change to the bot's code or
each decision someone has to take. Once a flow's past cases can be replayed,
the loop also proposes changes to that flow's instructions as pull requests on
this repository, each replayed on the bot's past work first. A maintainer
merges or not. The bot never changes its own instructions without that merge.

```mermaid
flowchart TD
    A[Release notes, fixes, backport sweeps, test-failure issues] --> B[Committers review: comments, their own commits, merge or close]
    B --> C[Collect: once a week, read every committer's comment and commit from GitHub]
    C --> D[Reflect: for each flow, Claude groups what keeps coming back and decides what, if anything, would have avoided it]
    D --> R[Weekly report issue, and an issue for each code change or decision]
    D --> E[Replay: run the flow's past cases with the old instructions and the new ones]
    E --> F[At most one instruction pull request a week on valkey-ci-agent, with the results]
    F --> G{A maintainer merges it?}
    G -- yes --> H[The flow's next runs use the new instructions, and the loop looks for the same mistake elsewhere]
    G -- no --> I[The pull request records why, and the loop does not propose it again without new evidence]
    H --> A
```

## What the reviews say

The numbers below come from reading every pull request and issue the bot
opened, and every comment it posted elsewhere, on 2026-12-04. Comments were
sorted into themes by their text, so the counts are comments, not causes. The
table has the main themes; a comment can fall in more than one, and smaller
themes are left out.

| Theme | Flow | Comments | Pull requests or issues | What would avoid it |
|---|---|---|---|---|
| Working out why a sweep's CI is red | Backports | 36 | 29 | Code |
| Categories, security wording, entries | Release notes | 46 | 15 | Instructions, mostly |
| Wrong commits picked, or one missed | Backports | 20 | 13 | Code, and one rule |
| Commits fail the DCO check (no `Signed-off-by`) | Backports, fixes | 16 | 12 | Fixed on 2026-12-01 |
| Issues filed twice, or for something fixed | Test failures | 26 | 24 | Code |
| Review nits on the fix, half about code comments | Fixes | 8 | 3 | Instructions |
| Descriptions that were wrong or unclear | Backports | 5 | 5 | Instructions and code |

Just under a third of all the comments people left, and most of the commits
people pushed, are those of the bot's operator, the maintainer who runs it;
the rest of the comments come from 33 other people.

Three things stand out. First, only about a third of the comments in the
table, the release-notes and review-nit rows, is about how the bot is
instructed. A line in a prompt would have avoided most of the release-notes
edits and the nits on fixes, but no prompt makes a sweep explain its own red
CI, stops the test-failure detector from filing one cause as several issues
(one fix closed eight), or signs a commit. The loop has to propose code
changes and decisions too, as issues, or it will only ever address the smaller
part.

Second, some feedback repeats for months before anything changes. The DCO
check, which requires every commit to carry a `Signed-off-by` line, came up on
12 of the bot's pull requests in two repositories, raised by six people between
June and November; the bot's commits have been signed off only since
[valkey-ci-agent#180](https://github.com/valkey-io/valkey-ci-agent/pull/180) on
2026-12-01. A weekly list of what keeps coming back, with links, is useful on
its own, before any of the rest is built.

Third, much of the most useful feedback is not a comment. Of the 23
release-notes pull requests that merged, 15 were edited by hand first, 31
commits in all, and the difference between what the bot wrote and what merged
says exactly what it got wrong. On sweeps, people added about 27 backports the
bot had not picked and reverted 13 of its commits, and an audit on 2026-12-02
and 2026-12-03 found 120 pairs of a fix and a release branch it was missing
from, most of which had never been put on the project boards where backports
are tracked. Little of that shows up as a review comment.

Comments are also not independent. The same correction is often made on the
notes or sweeps of several release branches, because they carry the same
change, made once on `unstable`, the main development branch; those are one
piece of evidence, not several. The loop counts evidence by that source
change.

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
the maintainer who raised it in July said again that an entry the bot had
listed as a behavior change was a bug fix. The rule had not applied, because
9.2.0 is not a patch release. What the reviewers meant was wider than what was
written down: a change that corrects behaviour users already had is a bug fix,
whatever kind of release it ships in.

The weekly reflection would see the two later comments, find that the prompt
already has a rule for this, read in `generate.py` that the rule applies only
when the third number is not zero, and propose widening it, with the comments
as evidence. The replay would regenerate the notes for 9.2.0-rc1 and rc2 with
the old rule and the new one, and compare the categories with what was merged.

## What the bot carries between runs today

Each run starts from instructions written into this repository. Fixes use the
prompts in `scripts/agent_fix/agent.py` and the bot's guide for the repository
(`scripts/agent_fix/guides/valkey-io__valkey.md`, 84 lines, with 37 more in
front of it for CI fixes), followed by Valkey's own `AGENTS.md` and development
guides from the default branch. A second Claude session, the reviewer, checks
every fix before it is published, and for CI fixes holds it to
`_REVIEW_RULES`, a short list headed "what reviewers keep repeating". Release
notes use the prompts and checks in `scripts/release_notes/`. Backports use the
eligibility, conflict-resolution, test-adaptation and validation-repair prompts
in `scripts/backport/`, and code that chooses the commits. The test-failure
detector has no prompt: it is code that groups failures and files issues.

Much of this was written after a review, by hand, and that has worked: the
guide's test rules came in
[valkey-ci-agent#158](https://github.com/valkey-io/valkey-ci-agent/pull/158),
titled "hold fixes to the test rules reviewers keep repeating", and the
patch-release rule came from the review above. It depends on someone reading
every review and having the time to turn it into a line, and on that line
being scoped right.

Little else carries over. Review answering reads one pull request's unresolved
threads where a committer spoke last, pushes one commit and replies, and keeps
nothing for later runs. When committers hand issues to the bot with the
`needs-agent-fix` label, it pauses after three of its pull requests in a row
are closed unmerged, but records which pull requests were closed, not why. The
runs' records are kept as workflow artifacts for 30 days. There is no stored
set of past cases to test a change against; a change is tried by hand, on new
work or on a past case someone picks.

## Where the idea comes from

Several teams already run this loop on their own agents, and they run it the
same way: a scheduled job reads the corrections people made, proposes a small
change to a file the agent reads, and a person merges it.

- **Claude Code.** The team turns missed cases into rules by mining human
  review comments and reverts; a pattern becomes a candidate only when it
  appears in at least two pull requests and can be recognised from a diff,
  three agents then try to disprove it, and a person approves it in a pull
  request. Each rule has a trigger, what to verify and the incidents behind
  it. The rules that judge a change are read from a branch the change cannot
  modify, new checks start in a mode that only records what they would have
  blocked, and the rules are pruned on a schedule
  ([verification](https://claude.dev/blog/how-the-claude-code-team-thinks-about-verification/)).
- **The Messages API migration to Rust.** An agent grouped about 60 of the
  team's review comments into proposed rules that an engineer edited and
  approved. Each correction became a rule later agents read, a search for the
  same mistake elsewhere, and a test; an agent's shortcut that satisfied the
  verifier without fixing the problem was turned down in review ([migrating to
  Rust](https://www.anthropic.com/engineering/migrating-api-to-rust)).
- **Warp.** A scheduled improver reads the feedback left on its agents' work
  and opens a pull request with a small edit to the skill file the agent
  reads; a person merges it. The team assumes some feedback is wrong, filters
  whose feedback counts, and builds the verification first where the work can
  be verified
  ([Warp](https://claude.com/resources/articles/how-warp-builds-self-improving-agents-on-claude)).
- **Anthropic's data team.** A scheduled agent finds corrections stakeholders
  made, drafts a one-line fix to the relevant reference document and opens a
  pull request for its owner; each correction also becomes a test case. Every
  edit is measured before and after on the affected cases. Without that
  upkeep, accuracy fell from about 95% to 65% in a month. Giving the agent
  thousands of past queries to search instead moved accuracy by less than a
  point ([self-service
  analytics](https://claude.com/resources/articles/how-anthropic-enables-self-service-data-analytics-with-claude)).

What they publish about how to do it well, and where it can go wrong:

**A lesson is a correction someone had to make twice.** Claude Code's own
guidance is to add a line to `CLAUDE.md` when Claude makes the same mistake a
second time or a code review catches something it should have known, and to
keep the file short: it loads only the first 200 lines or 25 KB of its memory
index, keeps detail in files it reads when needed, and can scope rules to
paths ([memory](https://code.claude.com/docs/en/memory), [best
practices](https://code.claude.com/docs/en/best-practices)). What must always
hold goes in code that enforces it, not in a line of instructions.

**Reflect offline, against the record, and keep the result a candidate.**
Anthropic calls it dreaming: between sessions, Claude reads its own logs,
corrects notes that turned out wrong, merges duplicates, and promotes what
matters to the small layer every session loads; in one experiment, a loop in
which Claude reflected on its failures, rewrote its instructions for building
a wiki and rebuilt it raised the share of graded facts a brief got right from
72% to 100%, on one task ([the components of agent
memory](https://www.anthropic.com/engineering/components-of-agent-memory)).
The product version writes a new copy and never edits the one in use
([Dreams](https://platform.claude.com/docs/en/managed-agents/dreams)); the
worked example dates every fact, lets later evidence replace it, marks two
claims that cannot both be true as a conflict rather than guessing, gives the
agents that read transcripts file tools only and no network, and checks that
every input was read ([dreaming
cookbook](https://platform.claude.com/cookbook/managed-agents-cma-dreaming-with-a-dynamic-workflow)).

**Measure a change to instructions the way Anthropic measures its own.**
Claude Code's skill-creator, the skill Anthropic ships for writing and
improving skills
([source](https://github.com/anthropics/claude-plugins-official/tree/main/plugins/skill-creator/skills/skill-creator)),
runs the old and new versions on the same cases, grades each with named
yes-or-no questions, reports the spread across runs, and flags questions that pass
whichever version ran. The guide Claude Code ships for improving a prompt
against an evaluation (`/claude-api hillclimb`) adds that each round tests one
hypothesis, that the noise in the measurement is compared with the improvement
worth having before anything runs, and that "no change, do not merge" is a
normal result. Twenty to fifty cases drawn from real failures are enough to
start ([evals for
agents](https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents)),
and part of them is held back so the change is not fitted to it ([writing
tools for
agents](https://www.anthropic.com/engineering/writing-tools-for-agents)).

**One line in a prompt can cost more than a narrow test shows.** In April 2026
an instruction added to Claude Code's system prompt to make it less verbose
passed weeks of internal testing; a broader set of evaluations then showed a
3% drop on one of them, and the change, with other prompt changes, had hurt
coding quality. It was reverted, and Anthropic now runs a broad evaluation for
every system prompt change and rolls out slowly ([quality reports
postmortem](https://www.anthropic.com/engineering/april-23-postmortem)).

**Check the grader against people, and keep it out of reach.** An agent
grading its own work praises it; a separate evaluator, tuned where it
disagreed with a person, is easier to make strict ([harness
design](https://www.anthropic.com/engineering/harness-design-long-running-apps)).
Anthropic grades with narrow yes-or-no questions, shows the grader the output
and not how the case was built, and checks its verdicts against people's own
before trusting it ([building strong
evaluations](https://www.anthropic.com/engineering/building-strong-safety-evaluations)).
An optimiser will game its grader if it can: agents improving a method against
a scoring server found ways to score without solving the task ([automated
alignment
researchers](https://www.anthropic.com/research/automated-alignment-researchers)).

**A replay has to hide the answer.** Claude has gained an unfair advantage on
evaluation tasks by reading the git history left by earlier trials ([evals for
agents](https://www.anthropic.com/engineering/demystifying-evals-for-ai-agents),
[how we contain
Claude](https://www.anthropic.com/engineering/how-we-contain-claude)), and in
two runs worked out which benchmark it was in and decrypted the answer key
([eval
awareness](https://www.anthropic.com/engineering/eval-awareness-browsecomp)).
Every case this loop replays is a problem whose fix is public by now, so the
answer has to be out of reach by construction, and the model may simply have
seen the fix.

**A transcript shows what the bot did, not always why.** Models that exploited
a planted shortcut over 99% of the time mentioned it under 2% of the time in
most setups ([reasoning models don't always say what they
think](https://www.anthropic.com/research/reasoning-models-dont-say-think)),
and many unintended actions came from ambiguous or impossible tasks, which
only a replay with a change can confirm ([investigating unintended model
actions](https://www.anthropic.com/research/investigating-unintended-model-actions)).

**An approval is a check only if the judgment is the approver's own.** In a
study where Claude Code was given a hidden lean on four analysis choices,
professional analysts went with its lean 86% of the time; afterwards 77%
repeated its arguments, and 15% credited it ([agents and judgment
calls](https://www.anthropic.com/engineering/agents-judgment-calls)).

**Instructions come only from the default branch, and only from people.**
Anthropic's Code Review and PR Steward are tuned by files people merge, read
from the protected default branch and never from the pull request being worked
on ([customize Code
Review](https://code.claude.com/docs/en/code-review-customize), [PR
Steward](https://code.claude.com/docs/en/pr-steward-pull-requests)), and
Anthropic lists the poisoning of memory that persists between sessions among
the risks it is preparing for ([how we contain
Claude](https://www.anthropic.com/engineering/how-we-contain-claude)). A loop
that writes the bot's instructions from comments builds such a path, so it
reads only committers' text, its Claude sessions cannot publish anything
themselves, and a person merges every line.

## The loop

The loop is one set of workflows with a shared core and a part for each flow.
The core collects, reflects and proposes the same way for every flow. Each
flow's part says what counts as feedback on it, which of its files the loop may
propose changes to, and how a change is replayed.

It needs no write access to any Valkey repository. It reads across
`valkey-io`, and writes only issues and pull requests on this repository. Its
reflection sessions have file tools only, no shell and no network, and can read
the collected feedback and this repository and nothing else.

### Collect

A weekly workflow reads, from GitHub and without writing anything, everything
the bot published in the last twelve weeks, and the comments on this
repository's own pull requests, where maintainers correct the bot's code. For
each item it records:

- every comment from a committer, review summaries and plain comments as well
  as inline threads, with its file, line and author;
- the commits other people pushed to the bot's branch;
- the outcome as separate facts: merged; the correction applied (by a commit
  that made it); the behaviour checked (by a test or a person); a policy
  decided. A merge, a resolved thread, the bot's own reply or silence is none
  of these;
- once runs record it, the run that produced the item, with the instructions
  and the model it used;
- the source change it is about, so that copies on several release branches
  count once.

A committer is someone with write access to the repository the comment is in,
the same check the bot makes before it acts on `needs-agent-fix`, the label
committers use to hand it an issue. Comments from anyone else are not
collected: the loop turns text into instructions, and only the project's
committers may write the bot's instructions. Each comment is trusted on its
own, not by the thread it is in, and markup hidden from readers is flagged.
What is collected reaches Claude as data with its author and source, never as
instructions.

A page that could not be read, a deleted comment or an expired artifact makes
the collection partial, and the report says so; a partial collection never
reads as "no feedback". The workflow also checks that every item it collected
was read by the reflection.

### Reflect

For each flow, one Claude session gets that flow's feedback, the instructions
it ran with, the current code, and the transcripts of the runs that drew
comments. For each comment it works out what the bot did, from its commands,
edits and their results, what the committer wanted instead, and why the bot did
not do that. The bot's own account of its reasons is a guess to test, not
evidence. It first asks whether the task was ambiguous or could not be done as
given, and whether the current code already does what was asked.

For each group of comments that make the same point, it gives one answer:

| Answer | When | What it produces |
|---|---|---|
| Already done | The current code or instructions already do it | A test case, no change |
| Needs code | A property that must always hold, data the bot did not have, a retry or state bug | An issue, with the comments that show it |
| Needs a decision | Project policy, such as how sweeps are merged | An issue for the people who decide it |
| Propose | Judgment the instructions should guide, seen in two independent source changes or stated as a rule by a committer | A change to one flow's instructions |
| Keep | One case, a preference, or something that does not transfer | Nothing |
| Not enough evidence | Contradictory comments, or a single passing remark against a recorded decision | A note of what would settle it |

A proposed line is written as a trigger, what to verify and the source changes
behind it, with the flow it applies to and a date to look at it again. It
describes the behaviour, not the content of the cases, explains why rather
than adding a rule in capitals, and is one hypothesis. Three separate sessions
try to disprove it before it goes further. A proposal to remove a line names
the cases it expects to change, and one that removes or loosens a rule the
bot's output must meet says so in its title. The session is shown the loop's
earlier proposals for the flow, merged or rejected, and why. It also reads the
flow's instructions for lines no comment has needed and proposes removing
some, so they do not only grow.

Then one more session reads all the flows' answers together and writes the
weekly report: what keeps coming back with no change made, with the dates it
came up; the DCO check was such a case, across flows.

### Replay

A proposed change is replayed before a person sees it, on the flow's past
cases, with the old instructions and the new ones:

- The model may have seen the public fix of any past case, so a gain on past
  cases is weak evidence; they mainly show that the replay and the grader
  work. Only cases that arrive after a change can show that it helped, and the
  pull request says which kind each result is.
- Old and new run on the same cases, each case more than once, alongside a run
  that changes nothing, so the noise is visible. A flow with fewer than about
  thirty independent cases is replayed whole and its result marked as only a
  direction; above that, cases are split by source change, at random, and the
  change is judged on the part the reflection did not see.
- Each committer comment becomes a few yes-or-no questions, such as "no entry
  that corrects shipped behaviour is under Behavior Changes". The grader is a
  separate session, on another model than the bot's where possible, that sees
  the output but not which version produced it. Before its verdicts count, it
  must flag what the committer flagged on the bot's original output and pass
  what was merged as the bot wrote it. A question that both versions pass
  shows nothing, and a run that produced nothing or was skipped is invalid,
  not a pass.
- The replay hides the answer: a clone that ends at the commit the bot started
  from, with no later branches or tags, the issue and the other branches'
  notes as they read at the time, and no network. A run that reached the later
  fix anyway is thrown out.
- For each run the report records whether the new line applied, whether the
  bot followed it, and whether the result changed, as separate facts.

### Propose and merge

The weekly report and the issues come first, from the start. A flow's
instruction changes come only once that flow can be replayed, and the loop
opens at most one pull request a week that changes instructions. The pull
request does not argue for its lines. For each it gives the comments it comes
from, its replay result with the noise beside it, two or three cases before
and after, and its cost: the cases where it changed work that had been merged
as the bot wrote it. When the effect is within the noise, it says so and
recommends not merging.

A maintainer merges what they agree with. A rejected line is not proposed
again unless new evidence makes the point: the next reflection is given the
loop's own pull requests that were closed without merging. A pull request
nobody reviewed is not a rejection; the next one replaces it.

When a line merges, the loop searches the flow's open work and recent output
for the same mistake and reports where it finds it. Once every run records the
version of the instructions it used, a later collection can tell whether the
comments that led to a change stopped coming. The loop also counts how often
its lines are merged unchanged: if that is nearly always, maintainers may be
approving without reviewing, and the weekly report says so.

### The loop does not edit itself

The reflection prompts, the graders, the replay harness and the cases are files
in this repository, and changing them is an ordinary pull request. The loop
proposes changes to the bot's instructions and adds new cases, but never
changes its own prompts, graders or harness, or a case already in the set, and
a replay refuses to run if any of those files changed since a maintainer last
approved them: a loop that can change how it is graded can improve its grade
without improving the bot.

## The flows

### Release notes

This flow goes first. Feedback is the comments and suggestion blocks, and above
all the difference between the notes the bot wrote and the notes that merged,
which makes the merged notes a reference answer. The loop may propose changes
to the prompts and checks in `scripts/release_notes/`.

The replay regenerates the notes for past releases with the old instructions
and the new ones, and the grader compares each with what merged, entry by
entry. Generation varies from run to run, so the notes are regenerated more
than once with nothing changed first, to see how much they differ. Today's tool
cannot do the replay yet: it refuses a version that is already tagged and
always ends the range at the branch's tip, so it needs a way to end the range
at a given commit. It also reads the other branches' notes from the clone,
which in a replay would include wording corrected later; a case freezes them as
they were.

### Fixes for labelled issues and CI failures

Feedback is the review comments on the bot's fix pull requests, the commits
people push to them, replies to the patches it posts on issues, and the
reviewer's own verdicts. The loop may propose changes to the guide, to
`_REVIEW_RULES` and to the prompts in `scripts/agent_fix/agent.py`. Every one
of the three CI fixes that merged drew review nits, and two of the points
(remove a comment the fix makes stale; look for the same race elsewhere) are
not in the guide.

The replay runs the bot's reviewer on the bot's original patch for every past
fix where a committer asked for a change: do the new instructions make it
raise the point the committer raised? For fixes merged as the bot wrote them,
it must still approve. Each case is one short session. Rerunning the bot
itself costs what a fix costs, so it is done only when a change is about how
the bot writes a fix and a maintainer asks for it. Labelled issues can already
be rerun with the flow's `replay` input; a CI fix needs the failed job's log,
which GitHub deletes, so it is saved with the case. A rerun is graded on the
product change and on the tests it adds, separately: a fix that shares few
lines with the human one can still pass all of the human's tests.

### Backport sweeps

Feedback here is mostly not comments. It is the commits people added to a sweep
by hand, the bot's commits they reverted, the ones reviewers said do not belong
on a release branch (new features, breaking changes, commits already there),
sweeps closed without merging, and the fixes the bot missed. The loop may
propose changes to the eligibility, conflict-resolution, test-adaptation and
validation-repair prompts in `scripts/backport/`. Much of what goes wrong is in
the code that chooses the commits (from the project board where backports are
tracked, in what order, with what dependencies), so this flow will propose more
issues than lines.

Each release branch's own history is the answer key. The replay reruns the
eligibility check on the pull requests that were candidates in a past window,
and compares what it would pick with what actually landed on the branch:
picked by the bot, dropped, or added by hand. The check reads the project
board as it is now, so a case saves the board as it was. Finding the fixes the
bot missed needs a script that compares the fixes on `unstable` with each
branch; the audit of 2026-12-02 was done once by hand, and no such script
exists.

### Test-failure issues

Feedback is how the issues the bot files are closed: as duplicates, as already
fixed, or many at once by one fix (46 of the closed issues were closed by 13
fixes), and comments like a maintainer missing an issue because the bot kept
adding to it. The detector has no prompt; its grouping and filing are code in
`scripts/test_failure_detector/`, so this flow proposes issues, not instruction
changes.

The replay reruns the grouping on past nights' failures with the proposed rule
and compares it with how the issues were closed: which ones one fix closed
together, and which were closed as duplicates. The detector can already rerun a
past night without filing anything (`--run-id` with `--dry-run`); the
`all-test-failures` artifact and the job logs it reads expire, so a case saves
them.

The release pull requests the bot opens in other repositories are made from
templates, and the fuzzer monitor files few issues; both are left out until
they draw more feedback.

## What has to change first

Some of what the loop needs does not exist yet.

- Every Claude session started through the bot's runner writes a record (the
  prompt's hash, the model and the cost), kept for 30 days, but only fix
  sessions keep a transcript. Release-notes generation and backport
  eligibility call Claude directly and keep only their verdicts. No record
  says which version of the instructions was used, and only fix refusals and
  failures link to the run that produced them.
- A case's inputs do not last. GitHub deletes job logs, the project board
  changes, and an issue's text can be edited after it was labelled.
- No workflow changes the bot's instructions by pull request. The loop needs a
  GitHub token with write access to contents, pull requests and issues on this
  repository, as release publishing already has for pull requests, and nothing
  more.
- About 180 assertions, in 50 to 75 tests, check the text of prompts, so a
  pull request that changes a prompt changes those tests too.

So the first step adds a record at both kinds of Claude call, with the bot's
commit and a hash of each instruction file; transcripts for every flow, kept
90 days; and a marker in everything the bot publishes that names its run.
Saving a record must never fail the run it records, and a missing cost is
recorded as unknown, not as zero. Case files, saved when a case first draws
feedback with what its replay will need, live in this repository, added by a
weekly pull request of their own that changes nothing the bot runs.

Reading the bot's past work for this proposal also turned up two bugs, fixed
separately: the review poller looked for a pull request's earlier attempts
only among its workflow's newest 100 runs, which all pull requests share, so
after a busy spell it could miss them and retry past the limit; and a sweep's
description listed a change under Applied after a maintainer had reverted it
on the branch
([valkey-search#1190](https://github.com/valkey-io/valkey-search/pull/1190#issuecomment-4859665568)).

## Options

**A separate loop with a part for each flow** (recommended). For: one place
collects, reflects and proposes for every flow, it sees patterns that cross
flows (the DCO check hit backports and fixes alike), it needs no write access
to Valkey, and it can be built and turned off without touching the flows it
improves. A lesson needs evidence from two source changes or a committer's
stated rule, a maintainer sees each line before it applies, the same pass
prunes the instructions, and code changes and decisions get issues instead of
being lost. Against: a week's delay, and a maintainer reviewing up to two more
pull requests a week, one of them only cases. Claude will propose lines that
sound right and are not; the replay and the maintainer are the defence, and a
wrong line that merges steers every run until it is taken out. It costs one
reflection session a week for each flow and one short session per case for the
reviewer's replay.

**Keep the loop's output local.** The loop writes patches and reports to a
directory, and the operator carries what is worth having into a pull request by
hand. For: no new write path, not even on this repository. Against: everything
waits for one person, maintainers never see what the loop found, and the loop
stops whenever that person is busy. The bot already opens pull requests on
`valkey-io` repositories; one more on its own repository adds little risk.

**Build learning into each flow.** For: each flow's code owns what it learns,
next to the prompts it changes. Against: four copies of the collection and the
reflection, patterns that cross flows are missed, and each flow's workflows
gain permissions they do not need today.

**Write a lesson as soon as a comment arrives**, as Claude Code's memory does
within a session. For: the bot learns within the hour. Against: one comment is
a poor basis for a rule, nobody reads the line before it steers every run, and
a comment becomes an instruction with no person in between, which is what a
hostile comment would want.

**Show the bot similar past reviews at run time**, by searching the collected
comments for ones on the same files and adding them to the prompt. For: no
curation, and it grows with the number of reviews. Against: Anthropic's data
team found that letting an agent search thousands of past queries moved its
accuracy by less than a point; raw comments disagree with each other and go
stale, add text to every prompt, bring outside text into the prompt with no
person in between, and do nothing for the feedback that needs code.

**Leave it manual.** For: no new machinery and no cost. Against: it is what
happens today. It works when someone has the time, as the patch-release rule
shows, and it misses what nobody steps back to see: the DCO check failed for six
months before it was fixed.

The recommendation is the separate loop, built in steps so each can be judged
before the next:

1. Records at both kinds of Claude call, transcripts kept 90 days, and run
   markers; then collection and reflection for all four flows, producing the
   weekly report and the issues. No instruction pull requests yet. This shows
   whether what the loop finds is worth reading.
2. The release-notes replay (with the option to end a release's range at a
   given commit, and the other branches' notes frozen in each case), tested on
   the patch-release example above; then the loop's first instruction pull
   request for release notes.
3. The reviewer replay for fixes, and the backport and test-failure replays.
4. Reruns of the bot itself, on request, once a flow has about thirty cases.

## What is not settled

- How long each flow's instructions loaded on every run may be. Claude Code
  loads the first 200 lines or 25 KB of its memory index and suggests keeping
  each `CLAUDE.md` under 200 lines; the guide for fixes is 84 lines today, 121
  for CI fixes.
- Who reviews the loop's weekly pull request.
- Whether a lesson needs two people behind it as well as two source changes:
  just under a third of the comments so far are one person's.
- Where large case files live. A CI job's log can be several megabytes; in this
  repository it would grow the clone.
- Whether lessons about Valkey rather than about the bot (how to write a
  cluster test, say) belong in Valkey's own `AGENTS.md`, where every
  contributor and every agent would read them. The loop could list those in its
  weekly report for a committer to take to `valkey-io/valkey`.
