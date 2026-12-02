# Fuzzer walk

Updated 2026-12-02T02:13+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2615 | 0 | #12477 (2023-08-14) | 19 | 5.3 |
| valkey-io/valkey-bloom | 112 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 0.0 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.0 |
| valkey-io/valkey-search | 719 | 0 | f8106e72e984 (2024-11-27) | 3 | 1.0 |

## Last runs

### valkey-io/valkey

[2026-12-02T01:35:56+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/46776063382): 7 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#5369](https://github.com/valkey-io/valkey/pull/5369) ([tests](tests/valkey/5369-4d36002a1/)): Sanitize FUNCTION LIST error replies (#5369): 2 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5398](https://github.com/valkey-io/valkey/pull/5398) ([tests](tests/valkey/5398-386650d04/)): Free a stream node when XTRIM leaves it with no live entries (#5398): 4 of 4 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5492](https://github.com/valkey-io/valkey/pull/5492) ([tests](tests/valkey/5492-3eb5754f8/)): Reject invalid epochs in Sentinel hello messages and config (#5492): 2 of 2 test(s) reached the change, coverage 27%
- [valkey-io/valkey#5360](https://github.com/valkey-io/valkey/pull/5360) ([tests](tests/valkey/5360-d5c4b2803/)): Parse numkeys strictly in genericGetKeys (#5360): declined: no proposed test validated: Error: scenario validation failed: deployment mode 'cluster' is not supported by experiment 'proposed.numkeys-strict-getkeys'
- [valkey-io/valkey#5690](https://github.com/valkey-io/valkey/pull/5690) ([tests](tests/valkey/5690-41f873f02/)): Send tracking invalidation on SWAPDB (#5690): declined: no proposed test validated: Error: scenario validation failed: component 'valkey.action.commands' rejected 'swapdb-tracking': commands[8] needs one of command, raw, read, and restart
- [valkey-io/valkey#5611](https://github.com/valkey-io/valkey/pull/5611) ([tests](tests/valkey/5611-55eebf210/)): Propagate BITFIELD when OVERFLOW FAIL only creates or grows the key (#5611): 2 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#4941](https://github.com/valkey-io/valkey/pull/4941) ([tests](tests/valkey/4941-0110a6836/)): Skip post-snapshot keys when expediting for MOVE and COPY in forkless BGSAVE (#4941): 2 of 3 test(s) reached the change, coverage 100%; crash, fixed by #4941 (recorded)

### valkey-io/valkey-bloom

[2026-12-02T02:13:22+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/46790317543): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-02T01:20:07+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/46780599477): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-02T01:25:41+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/46786207587): 0 merge(s) tested, 0 without a code change.


## Totals

- Merges whose tests reached the change: 1033 of 1655 tested (62%)
- Changed-line coverage: median 100% of 1111 merge(s) measured, 81 under 50%
- Recall: 273 parents flagged of 425 fix merges
- Claude: $161.21 in the last 24 hours, $273.90 in the last 7 days, $12082.15 in all
- Issues filed: 86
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
- Model updates: 10 asked for, 10 with no model change, 0 rejected, 0 failed; 0 pull request(s)

## Retries

None.

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
