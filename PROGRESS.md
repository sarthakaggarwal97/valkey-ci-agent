# Fuzzer walk

Updated 2026-12-13T14:40+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2702 | 0 | #12477 (2023-08-14) | 20 | 12.4 |
| valkey-io/valkey-bloom | 114 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 0.4 |
| valkey-io/valkey-json | 67 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.1 |
| valkey-io/valkey-search | 740 | 0 | f8106e72e984 (2024-11-27) | 0 | 4.3 |

## Last runs

### valkey-io/valkey

[2026-12-13T14:26:42+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49115558262): 20 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#5283](https://github.com/valkey-io/valkey/pull/5283) ([tests](tests/valkey/5283-745775127/)): bgiteration: remove RO list commands as format changing (#5283): 0 of 3 test(s) reached the change
- [valkey-io/valkey#5120](https://github.com/valkey-io/valkey/pull/5120) ([tests](tests/valkey/5120-f9262571d/)): Free repeated register_function named arguments (#5120): 0 of 4 test(s) reached the change, coverage 0%
- [valkey-io/valkey#5208](https://github.com/valkey-io/valkey/pull/5208) ([tests](tests/valkey/5208-d80033654/)): Fix SENTINEL SIMULATE-FAILURE argument metadata (#5208): 1 of 1 test(s) reached the change
- [valkey-io/valkey#5118](https://github.com/valkey-io/valkey/pull/5118) ([tests](tests/valkey/5118-0bfc99f58/)): Read Lua error table fields without invoking metamethods (#5118): 2 of 2 test(s) reached the change, coverage 100%; crash, fixed by #5118 (recorded)
- [valkey-io/valkey#5114](https://github.com/valkey-io/valkey/pull/5114) ([tests](tests/valkey/5114-d20193819/)): Allow server.log() during FUNCTION LOAD (#5114): 2 of 2 test(s) reached the change, coverage 100%; crash, fixed by #5114 (recorded)
- [valkey-io/valkey#5109](https://github.com/valkey-io/valkey/pull/5109) ([tests](tests/valkey/5109-13d7ed2aa/)): Free Lua function name and description with ValkeyModule_FreeString (#5109): 1 of 1 test(s) reached the change, coverage 100%
- [valkey-io/valkey#3157](https://github.com/valkey-io/valkey/pull/3157) ([tests](tests/valkey/3157-60f3944c1/)): Increase valkey-benchmark max latency bucket to 60 seconds (#3157): 2 of 2 test(s) reached the change
- [valkey-io/valkey#4105](https://github.com/valkey-io/valkey/pull/4105) ([tests](tests/valkey/4105-c2b8c17a9/)): Send replica version on dual-channel RDB connection (#4105): 1 of 3 test(s) reached the change
- [valkey-io/valkey#4099](https://github.com/valkey-io/valkey/pull/4099) ([tests](tests/valkey/4099-db7193bbc/)): Fix DEBUG HELP typo and add missing subcommand entry (#4099): 2 of 2 test(s) reached the change
- [valkey-io/valkey#2648](https://github.com/valkey-io/valkey/pull/2648) ([tests](tests/valkey/2648-21f5000e7/)): Make commandlog-request-larger-than and commandlog-reply-larger-than become SIGNED_MEMORY_CONFIG (#2648): 2 of 2 test(s) reached the change
- [valkey-io/valkey#3964](https://github.com/valkey-io/valkey/pull/3964) ([tests](tests/valkey/3964-f3bdf50db/)): Omit alldbs rule in ACL SAVE/LIST and CONFIG REWRITE for compatibility (#3964): 3 of 3 test(s) reached the change; [check, introduced by #3964](https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/272)
- [valkey-io/valkey#3925](https://github.com/valkey-io/valkey/pull/3925) ([tests](tests/valkey/3925-2013e029c/)): Fix server crash on FUNCTION DELETE after case-only function name collision (#3925): 2 of 2 test(s) reached the change; crash, fixed by #3925 (recorded)
- [valkey-io/valkey#3678](https://github.com/valkey-io/valkey/pull/3678) ([tests](tests/valkey/3678-294680700/)): Restore ERR prefix and error-code preservation in Lua scripting (#3678): 4 of 4 test(s) reached the change, coverage 100%
- [valkey-io/valkey#3401](https://github.com/valkey-io/valkey/pull/3401) ([tests](tests/valkey/3401-1db8bab50/)): Big endian bitmap byte order mismatch fix (#3401): declined: The fix adds memrev64ifbe() byte swaps to the cluster slot-bitmap word iteration in clusterProcessPacket and clusterSendFailoverAuthIfNeeded. memrev64ifbe is defined in src/endianconv.h as a no-op ((void)(0)) when BYTE_ORDER == LITTLE_ENDIAN, and this CI runs on little-endian Linux (azure 
- [valkey-io/valkey#2934](https://github.com/valkey-io/valkey/pull/2934) ([tests](tests/valkey/2934-8a4a7b25d/)): CLUSTERSCAN Command (#2934): 4 of 6 test(s) reached the change, coverage 100%; crash, fixed by #2934 (recorded)
- [valkey-io/valkey#3046](https://github.com/valkey-io/valkey/pull/3046) ([tests](tests/valkey/3046-b7b11d77d/)): Avoid duplicate calculations of network-bytes-out in slot stats with copy-avoidance (#3046): 3 of 3 test(s) reached the change
- [valkey-io/valkey#2877](https://github.com/valkey-io/valkey/pull/2877) ([tests](tests/valkey/2877-a087cc113/)): Add psync offset range information to the failed psync log (#2877): 0 of 2 test(s) reached the change; crash, introduced and since fixed (recorded)
- [valkey-io/valkey#2836](https://github.com/valkey-io/valkey/pull/2836) ([tests](tests/valkey/2836-05540af40/)): Add script function flags in the module API (#2836): 3 of 3 test(s) reached the change
- [valkey-io/valkey#2229](https://github.com/valkey-io/valkey/pull/2229) ([tests](tests/valkey/2229-04353aea3/)): Ensure empty error tables in scripts don't crash Valkey (#2229): 2 of 2 test(s) reached the change; crash, fixed by #2229 (recorded)
- [valkey-io/valkey#2118](https://github.com/valkey-io/valkey/pull/2118) ([tests](tests/valkey/2118-36b51c9e1/)): Show more decimal digits for `avg chain length` field in `debug htstats` full output (#2118): 2 of 2 test(s) reached the change

### valkey-io/valkey-bloom

[2026-12-13T14:22:33+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49120920778): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-13T14:29:16+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49121646010): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-13T14:40:44+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49122827259): 0 merge(s) tested, 0 without a code change.


## Totals

- Merges whose tests reached the change: 1114 of 1767 tested (63%)
- Changed-line coverage: median 100% of 1195 merge(s) measured, 71 under 50%
- Recall: 307 parents flagged of 459 fix merges
- Claude: $79.63 in the last 24 hours, $664.30 in the last 7 days, $12614.66 in all
- Issues filed: 90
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
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/272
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
- Model updates: 22 asked for, 19 with no model change, 0 rejected, 1 failed; 2 pull request(s)
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/270
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/271

## Retries

None.

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey-search#49](https://github.com/valkey-io/valkey-search/pull/49): every test was dropped: runner execution failed during action.run: RunnerError: action 'acl' returned ERROR: the candidate build (/home/runner/work/valkey-ci-agent/valkey-ci- […] logs for more info. S
- [valkey-io/valkey-search@1d8e30e25ae6](https://github.com/valkey-io/valkey-search/commit/1d8e30e25ae640522f809f839ed2a81fb191e5c1): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftreturn' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#64](https://github.com/valkey-io/valkey-search/pull/64): every test was dropped: runner execution failed during action.run: RunnerError: action 'nan' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-ci-age […] logs for more info. S
- [valkey-io/valkey-search#63](https://github.com/valkey-io/valkey-search/pull/63): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#57](https://github.com/valkey-io/valkey-search/pull/57): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
