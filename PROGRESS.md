# Fuzzer walk

Updated 2026-12-08T02:56+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2656 | 0 | #12477 (2023-08-14) | 19 | 17.7 |
| valkey-io/valkey-bloom | 113 | 0 | ce516d0ef6e3 (2024-04-26) | 2 | 1.1 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.1 |
| valkey-io/valkey-search | 727 | 1 | f8106e72e984 (2024-11-27) | 16 | 8.6 |

## Last runs

### valkey-io/valkey

[2026-12-08T02:56:10+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47960741280): 5 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#4636](https://github.com/valkey-io/valkey/pull/4636) ([tests](tests/valkey/4636-74d76a2cb/)): Reject bulk lengths that would overflow the bulk-size arithmetic (#4636): declined: no proposed test validated: Error: scenario validation failed: component 'valkey.action.commands' rejected 'seq': commands[1] needs one of command, raw, read, and restart
- [valkey-io/valkey#4792](https://github.com/valkey-io/valkey/pull/4792) ([tests](tests/valkey/4792-05b1a68e7/)): Fix protocol error log truncating the query buffer at null bytes (#4792): 0 of 4 test(s) reached the change, coverage 100%
- [valkey-io/valkey#4803](https://github.com/valkey-io/valkey/pull/4803) ([tests](tests/valkey/4803-14cc4fe50/)): Fix crash when disabling prefetching with I/O threads enabled (#4803): 0 of 2 test(s) reached the change, coverage 100%; [check, predates #4803](https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/269)
- [valkey-io/valkey#5342](https://github.com/valkey-io/valkey/pull/5342) ([tests](tests/valkey/5342-b28150832/)): Batch Path Hash fields during AOF rewrite (#5342): 0 of 3 test(s) reached the change, coverage 75%
- [valkey-io/valkey#5649](https://github.com/valkey-io/valkey/pull/5649) ([tests](tests/valkey/5649-9453530d4/)): Keep a selector's databases when a db= list is rejected (#5649): 2 of 2 test(s) reached the change, coverage 100%

### valkey-io/valkey-bloom

[2026-12-08T02:36:29+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47972113305): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-08T02:53:21+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47974319052): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-08T02:44:23+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47952498673): 6 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#633](https://github.com/valkey-io/valkey-search/pull/633) ([tests](tests/valkey-search/633-357043189/)): Allow local node to have no primary endpoint (#633): 0 of 3 test(s) reached the change; crash, predates #633, since fixed (recorded)
- [valkey-io/valkey-search#49](https://github.com/valkey-io/valkey-search/pull/49) ([tests](tests/valkey-search/49-ab244e1e2/)): Add ACL support to Valkey Search. (#49): 0 of 4 test(s) reached the change
- [valkey-io/valkey-search@1d8e30e25ae6](https://github.com/valkey-io/valkey-search/commit/1d8e30e25ae640522f809f839ed2a81fb191e5c1) ([tests](tests/valkey-search/1d8e30e25/)): fixing json data-type handling: 0 of 3 test(s) reached the change
- [valkey-io/valkey-search#64](https://github.com/valkey-io/valkey-search/pull/64) ([tests](tests/valkey-search/64-9304c8ccf/)): Fix parsing double/float from string (#64): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#63](https://github.com/valkey-io/valkey-search/pull/63) ([tests](tests/valkey-search/63-a332bc008/)): Enforce vector indexed attribute (#63): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#57](https://github.com/valkey-io/valkey-search/pull/57) ([tests](tests/valkey-search/57-964a49832/)): Ensure that Index names and Prefixes do not have a slot tag (#57): 0 of 3 test(s) reached the change

## Totals

- Merges whose tests reached the change: 1092 of 1742 tested (63%)
- Changed-line coverage: median 100% of 1165 merge(s) measured, 68 under 50%
- Recall: 300 parents flagged of 454 fix merges
- Claude: $187.72 in the last 24 hours, $1075.85 in the last 7 days, $12237.13 in all
- Issues filed: 89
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
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/267
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/268
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/269
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/40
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

- [valkey-io/valkey-search#1226](https://github.com/valkey-io/valkey-search/pull/1226): refusal 1 of 5, next try after 2026-12-08T09:09:15+00:00, Claude Code failed (rc=1): API Error: Claude Code is unable to respond to this request, which appears to violate our Usage Policy (https://www.anthropic.com/legal/aup). This request triggered restrict

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
