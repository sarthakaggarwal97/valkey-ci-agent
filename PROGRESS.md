# Fuzzer walk

Updated 2026-12-21T18:26+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2735 | 0 | #12477 (2023-08-14) | 41 | 10.4 |
| valkey-io/valkey-bloom | 127 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 1.9 |
| valkey-io/valkey-json | 74 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 1.0 |
| valkey-io/valkey-search | 753 | 0 | f8106e72e984 (2024-11-27) | 0 | 2.0 |

## Last runs

### valkey-io/valkey

[2026-12-21T18:15:05+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50861177824): 20 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#1138](https://github.com/valkey-io/valkey/pull/1138) ([tests](tests/valkey/1138-079f18ad9/)): Add io-threads-do-reads config to deprecated config table to have no effect. (#1138): 2 of 4 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#1025](https://github.com/valkey-io/valkey/pull/1025) ([tests](tests/valkey/1025-d090fbefd/)): Add the missing help output for new command: client capa redirect (#1025): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#988](https://github.com/valkey-io/valkey/pull/988) ([tests](tests/valkey/988-2d1eca577/)): Add SLOT-STATS under CLUSTER HELP string. (#988): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#913](https://github.com/valkey-io/valkey/pull/913) ([tests](tests/valkey/913-70624ea63/)): Change all the lazyfree configurations to yes by default (#913): 1 of 4 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#908](https://github.com/valkey-io/valkey/pull/908) ([tests](tests/valkey/908-1ff2a3b6a/)): Remove `dual-channel-replication` Feature Flag's Protection (#908): 1 of 4 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#953](https://github.com/valkey-io/valkey/pull/953) ([tests](tests/valkey/953-54c0f743d/)): Connection minor fixes (#953): declined: The socket.c hunk removes a redundant connIncrRefs/connDecrRefs pair in connSocketAccept: callHandler() already takes a reference and handles deferred close, and no accept handler reachable over plain TCP (clientAcceptHandler uses freeClientAsync, which defers; clusterConnAcceptHandler's c
- [valkey-io/valkey#911](https://github.com/valkey-io/valkey/pull/911) ([tests](tests/valkey/911-a1ac459ef/)): Set repl-backlog-size from 1mb to 10mb by default (#911): 1 of 3 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#874](https://github.com/valkey-io/valkey/pull/874) ([tests](tests/valkey/874-6dfb8203c/)): Add debug-context config (#874): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#700](https://github.com/valkey-io/valkey/pull/700) ([tests](tests/valkey/700-ad5704f80/)): Upstream the availability zone info string from KeyDB (#700): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#675](https://github.com/valkey-io/valkey/pull/675) ([tests](tests/valkey/675-5d2348cee/)): Update json file and sentinelCommand function for Valkey Sentinel  (#675): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#662](https://github.com/valkey-io/valkey/pull/662) ([tests](tests/valkey/662-b33f932c5/)): Add missing commas from debug command (#662): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#584](https://github.com/valkey-io/valkey/pull/584) ([tests](tests/valkey/584-2b97aa617/)): Introduce `enable-debug-assert` to enable/disable debug asserts at runtime (#584): 3 of 4 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code); crash, introduced and since fixed (recorded)
- [valkey-io/valkey#390](https://github.com/valkey-io/valkey/pull/390) ([tests](tests/valkey/390-05251c55d/)): Change default syslog-ident from redis to valkey (#390): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#349](https://github.com/valkey-io/valkey/pull/349) ([tests](tests/valkey/349-f0e1edc27/)): Updated modules examples and tests to use valkey vs redis (#349): 0 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code); [check, predates #349](https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/274); [check, predates #349](https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/275)
- [valkey-io/valkey#216](https://github.com/valkey-io/valkey/pull/216) ([tests](tests/valkey/216-4646d0825/)): Redis in HELP commands (#216): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#116](https://github.com/valkey-io/valkey/pull/116) ([tests](tests/valkey/116-ba8bda9cf/)): Fix shutdown syntax hint, following intention (#116): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [redis/redis#13000](https://github.com/redis/redis/pull/13000) ([tests](tests/valkey/13000-acd960522/)): Fix maxmemory-samples stack overflow crash in evictionPoolPopulate, limit its value to [1,64] (#13000): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [redis/redis#12969](https://github.com/redis/redis/pull/12969) ([tests](tests/valkey/12969-f9a0eb60f/)): update redis-check-rdb types (#12969): 0 of 1 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [redis/redis#12892](https://github.com/redis/redis/pull/12892) ([tests](tests/valkey/12892-5b1fe925f/)): Adjust redis-cli --cluster create arity from -2 to -1 (#12892): 1 of 1 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [redis/redis#7351](https://github.com/redis/redis/pull/7351) ([tests](tests/valkey/7351-3431b1f15/)): format cpu config as redis style (#7351): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)

### valkey-io/valkey-bloom

[2026-12-21T18:26:00+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50868901287): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-21T18:25:11+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50868732809): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-21T18:02:12+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50864345287): 0 merge(s) tested, 0 without a code change.


## Totals

- Merges whose tests reached the change: 1135 of 1794 tested (63%)
- Changed-line coverage: median 100% of 1215 merge(s) measured, 72 under 50%
- Recall: 314 parents flagged of 465 fix merges
- Claude: $122.26 in the last 24 hours, $382.09 in the last 7 days, $12830.70 in all
- Issues filed: 91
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
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/274
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/275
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
- Model updates: 29 asked for, 26 with no model change, 0 rejected, 0 failed; 3 pull request(s)
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/270
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/271
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/273

## Retries

None.

## Given up

- [valkey-io/valkey-search#49](https://github.com/valkey-io/valkey-search/pull/49): every test was dropped: runner execution failed during action.run: RunnerError: action 'acl' returned ERROR: the candidate build (/home/runner/work/valkey-ci-agent/valkey-ci- […] logs for more info. S
- [valkey-io/valkey-search@1d8e30e25ae6](https://github.com/valkey-io/valkey-search/commit/1d8e30e25ae640522f809f839ed2a81fb191e5c1): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftreturn' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#64](https://github.com/valkey-io/valkey-search/pull/64): every test was dropped: runner execution failed during action.run: RunnerError: action 'nan' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-ci-age […] logs for more info. S
- [valkey-io/valkey-search#63](https://github.com/valkey-io/valkey-search/pull/63): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#57](https://github.com/valkey-io/valkey-search/pull/57): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
