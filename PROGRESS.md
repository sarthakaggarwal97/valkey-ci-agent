# Fuzzer walk

Updated 2026-12-18T03:28+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2731 | 0 | #12477 (2023-08-14) | 12 | 10.4 |
| valkey-io/valkey-bloom | 127 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 1.9 |
| valkey-io/valkey-json | 73 | 1 | c1423d7e4b38 (2024-11-25) | 6 | 0.9 |
| valkey-io/valkey-search | 745 | 5 | f8106e72e984 (2024-11-27) | 1 | 1.3 |

## Last runs

### valkey-io/valkey

[2026-12-18T03:15:40+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50212319047): 4 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#5976](https://github.com/valkey-io/valkey/pull/5976) ([tests](tests/valkey/5976-3bd46d540/)): Open new INCR AOF files with O_APPEND (#5976): 0 of 5 test(s) reached the change, coverage 100%
- [valkey-io/valkey#6031](https://github.com/valkey-io/valkey/pull/6031) ([tests](tests/valkey/6031-b7f1d9686/)): Avoid quadratic work in HSETEX and HEXPIRE on small hashes (#6031): 2 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#6034](https://github.com/valkey-io/valkey/pull/6034) ([tests](tests/valkey/6034-760774d4b/)): Seek from the end of the stream node when the start ID is close to it (#6034): 0 of 4 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5839](https://github.com/valkey-io/valkey/pull/5839) ([tests](tests/valkey/5839-577523092/)): Configure jemalloc in the CMake build folder and not in the source tree (#5839): declined: This change touches only the CMake build system: it moves the jemalloc configure/make step from the source tree into a `jemalloc-objs` directory under the CMake build folder, and switches the imported jemalloc target from `INCLUDE_DIRECTORIES` to `INTERFACE_INCLUDE_DIRECTORIES` (adding exp
- model `persistence` for [valkey-io/valkey#5976](https://github.com/valkey-io/valkey/pull/5976): no model change: The rule checked is the model's write step: Flush (mapping flushAppendOnlyFile) appends aof_buf to the end of the current incremental file's content in one atomic step (Flushed, model.tla: content' = [content EXCEPT ![cur] = @ \o buf]), together with StartRewrite's step order (flush

### valkey-io/valkey-bloom

[2026-12-18T03:28:28+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50217329953): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-18T03:01:40+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50213756427): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-18T02:55:01+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50194078961): 1 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#1684](https://github.com/valkey-io/valkey-search/pull/1684): to retry, Claude Code failed (rc=1): timeout after 600s

## Totals

- Merges whose tests reached the change: 1126 of 1785 tested (63%)
- Changed-line coverage: median 100% of 1212 merge(s) measured, 71 under 50%
- Recall: 312 parents flagged of 464 fix merges
- Claude: $66.79 in the last 24 hours, $386.90 in the last 7 days, $12742.53 in all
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
- Model updates: 29 asked for, 25 with no model change, 0 rejected, 1 failed; 3 pull request(s)
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/270
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/271
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/pull/273

## Retries

- [valkey-io/valkey-json@17eb897f2c23](https://github.com/valkey-io/valkey-json/commit/17eb897f2c235d5a2d618ee6b112c90b2ae7ddae): miss 1 of 10, next try after 2026-12-18T05:22:09+00:00, `valkey-io` requires everyone in the organization to enable two-factor authentication with any of the following methods: Authenticator app, GitHub Mobile, Security Keys, and Passkeys. Only secure 2FA 
- [valkey-io/valkey-search#1853](https://github.com/valkey-io/valkey-search/pull/1853): miss 3 of 10, next try after 2026-12-18T04:50:06+00:00, `valkey-io` requires everyone in the organization to enable two-factor authentication with any of the following methods: Authenticator app, GitHub Mobile, Security Keys, and Passkeys. Only secure 2FA 
- [valkey-io/valkey-search#1765](https://github.com/valkey-io/valkey-search/pull/1765): miss 3 of 10, next try after 2026-12-18T04:50:06+00:00, `valkey-io` requires everyone in the organization to enable two-factor authentication with any of the following methods: Authenticator app, GitHub Mobile, Security Keys, and Passkeys. Only secure 2FA 
- [valkey-io/valkey-search#1808](https://github.com/valkey-io/valkey-search/pull/1808): miss 2 of 10, next try after 2026-12-18T04:50:06+00:00, `valkey-io` requires everyone in the organization to enable two-factor authentication with any of the following methods: Authenticator app, GitHub Mobile, Security Keys, and Passkeys. Only secure 2FA 
- [valkey-io/valkey-search#1814](https://github.com/valkey-io/valkey-search/pull/1814): miss 2 of 10, next try after 2026-12-18T04:50:06+00:00, `valkey-io` requires everyone in the organization to enable two-factor authentication with any of the following methods: Authenticator app, GitHub Mobile, Security Keys, and Passkeys. Only secure 2FA 
- [valkey-io/valkey-search#1684](https://github.com/valkey-io/valkey-search/pull/1684): attempt 1 of 3, Claude Code failed (rc=1): timeout after 600s

## Given up

- [valkey-io/valkey-search#49](https://github.com/valkey-io/valkey-search/pull/49): every test was dropped: runner execution failed during action.run: RunnerError: action 'acl' returned ERROR: the candidate build (/home/runner/work/valkey-ci-agent/valkey-ci- […] logs for more info. S
- [valkey-io/valkey-search@1d8e30e25ae6](https://github.com/valkey-io/valkey-search/commit/1d8e30e25ae640522f809f839ed2a81fb191e5c1): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftreturn' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#64](https://github.com/valkey-io/valkey-search/pull/64): every test was dropped: runner execution failed during action.run: RunnerError: action 'nan' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-ci-age […] logs for more info. S
- [valkey-io/valkey-search#63](https://github.com/valkey-io/valkey-search/pull/63): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#57](https://github.com/valkey-io/valkey-search/pull/57): every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
