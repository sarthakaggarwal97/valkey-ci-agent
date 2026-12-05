# Fuzzer walk

Updated 2026-12-05T16:58+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2643 | 1 | #12477 (2023-08-14) | 67 | 17.3 |
| valkey-io/valkey-bloom | 112 | 0 | ce516d0ef6e3 (2024-04-26) | 7 | 1.0 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 1 | 0.1 |
| valkey-io/valkey-search | 727 | 0 | f8106e72e984 (2024-11-27) | 12 | 3.9 |

## Last runs

### valkey-io/valkey

[2026-12-05T16:58:44+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47534908661): 15 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#1482](https://github.com/valkey-io/valkey/pull/1482) ([tests](tests/valkey/1482-94a95cd36/)): Cleanup aof temp files in sigShutdownHandler before exiting (#1482): 0 of 4 test(s) reached the change, coverage 61%
- [valkey-io/valkey#2193](https://github.com/valkey-io/valkey/pull/2193) ([tests](tests/valkey/2193-c41ffc340/)): valkey-check-rdb: Fix truncated long aux fields (#2193): 1 of 3 test(s) reached the change, coverage 50%
- [valkey-io/valkey#2096](https://github.com/valkey-io/valkey/pull/2096) ([tests](tests/valkey/2096-8b0d952c2/)): Further improve performance of sdssplitargs (#2096): declined: The change is a performance-only refactor of sdssplitargs in src/sds.c: it replaces a per-token s_realloc of the result vector with geometric capacity growth (start at 8, double). Token parsing (sdsparsearg), token contents, token order, *argc, the empty-input path and the error path are a
- [valkey-io/valkey#2091](https://github.com/valkey-io/valkey/pull/2091) ([tests](tests/valkey/2091-8d686dd74/)): Fix minor memory leak in valkey-cli when command table hint fails due to NOAUTH (#2091): 0 of 3 test(s) reached the change, coverage 100%; [crash, shown by ASan on unstable, the one build with it](https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/266); crash, predates #2091, since fixed (recorded); [crash, shown by ASan on unstable, the one build with it](https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/81)
- [valkey-io/valkey#2087](https://github.com/valkey-io/valkey/pull/2087) ([tests](tests/valkey/2087-11a2b6c4c/)): Fix string embedding decision with keys (#2087): 3 of 3 test(s) reached the change, coverage 100%
- [valkey-io/valkey#2007](https://github.com/valkey-io/valkey/pull/2007) ([tests](tests/valkey/2007-249495a3f/)): Convert pubsub dicts to hashtables (#2007): 0 of 5 test(s) reached the change, coverage 86%; check, not reproduced (recorded); check, introduced and since fixed (recorded); check, fixed by #2007 (recorded); check, not reproduced (recorded); check, introduced and since fixed (recorded); check, fixed by #2007 (recorded); crash, predates #2007, since fixed (recorded)
- [valkey-io/valkey#1517](https://github.com/valkey-io/valkey/pull/1517) ([tests](tests/valkey/1517-921ba19ac/)): Incr expired_keys if the unix-time is already expired for EXPIREAT and other commands(#1517): 0 of 5 test(s) reached the change, coverage 0%
- [valkey-io/valkey#1414](https://github.com/valkey-io/valkey/pull/1414) ([tests](tests/valkey/1414-2d9240452/)): Avoid defragging scripts during EVAL command execution (#1414): 0 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#1265](https://github.com/valkey-io/valkey/pull/1265) ([tests](tests/valkey/1265-3672f9b2c/)): Revert "Decline unsubscribe related command in non-subscribed mode" (#1265): declined: no proposed test validated: Error: scenario validation failed: component 'valkey.action.commands' rejected 'unsub': commands[0]: UNSUBSCRIBE takes one channel: each is confirmed by a reply of its own
- [valkey-io/valkey#1140](https://github.com/valkey-io/valkey/pull/1140) ([tests](tests/valkey/1140-9b8a06137/)): Fix empty response for ACL CAT category subcommand for module defined categories (#1140): declined: no proposed test validated: Error: scenario validation failed: experiment.inputs.module must be an environment reference, got str
- [valkey-io/valkey#759](https://github.com/valkey-io/valkey/pull/759) ([tests](tests/valkey/759-959dd3485/)): Decline unsubscribe related command in non-subscribed mode (#759): declined: no proposed test validated: Error: scenario validation failed: component 'valkey.action.commands' rejected 'nosub': commands[0]: UNSUBSCRIBE takes one channel: each is confirmed by a reply of its own
- [valkey-io/valkey#874](https://github.com/valkey-io/valkey/pull/874) ([tests](tests/valkey/874-6dfb8203c/)): Add debug-context config (#874): 2 of 2 test(s) reached the change
- [valkey-io/valkey#13](https://github.com/valkey-io/valkey/pull/13) ([tests](tests/valkey/13-c120a4587/)): Sharded pubsub command execution within multi/exec (#13): 2 of 2 test(s) reached the change, coverage 100%
- [redis/redis#12924](https://github.com/redis/redis/pull/12924) ([tests](tests/valkey/12924-f7b1d0287/)): Fix possible corruption in sdsResize (CVE-2023-41056) (#12924): 0 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5461](https://github.com/valkey-io/valkey/pull/5461) ([tests](tests/valkey/5461-1fae4b43d/)): Remove the old RDB version forkless fallback (#5461): 2 of 4 test(s) reached the change

### valkey-io/valkey-bloom

[2026-12-05T16:55:46+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47544763447): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-05T16:49:33+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47544178495): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-05T12:33:22+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47520202563): 0 merge(s) tested, 0 without a code change.


## Totals

- Merges whose tests reached the change: 1067 of 1700 tested (63%)
- Changed-line coverage: median 100% of 1154 merge(s) measured, 75 under 50%
- Recall: 289 parents flagged of 442 fix merges
- Claude: $560.12 in the last 24 hours, $903.19 in the last 7 days, $12271.84 in all
- Issues filed: 87
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/100
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/101
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/102
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/103
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/104
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/105
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/106
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/107
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/108
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/109
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/110
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/111
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/112
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/113
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/114
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/115
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/117
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/122
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/125
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/126
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/127
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/128
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/129
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/145
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/146
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/147
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/153
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/156
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/157
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/162
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/164
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/165
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/166
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/167
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/168
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/259
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/266
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/40
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/41
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/42
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/43
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/44
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/45
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/47
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/48
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/49
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/50
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/53
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/54
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/55
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/56
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/57
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/58
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/59
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/60
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/61
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/62
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/63
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/64
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/65
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/66
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/67
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/68
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/70
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/72
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/73
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/75
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/76
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/78
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/79
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/80
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/81
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/82
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/83
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/84
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/85
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/86
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/87
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/89
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/90
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/91
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/92
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/93
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/94
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/95
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/96
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/98
- Model updates: 12 asked for, 12 with no model change, 0 rejected, 0 failed; 0 pull request(s)

## Retries

- [valkey-io/valkey#4962](https://github.com/valkey-io/valkey/pull/4962): refusal 1 of 5, next try after 2026-12-06T01:04:13+00:00, Claude Code failed (rc=1): API Error: Claude Code is unable to respond to this request, which appears to violate our Usage Policy (https://www.anthropic.com/legal/aup). This request triggered restrict

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
