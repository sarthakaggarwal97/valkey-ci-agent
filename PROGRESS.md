# Fuzzer walk

Updated 2026-12-21T19:22+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2735 | 0 | #12477 (2023-08-14) | 48 | 11.1 |
| valkey-io/valkey-bloom | 127 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 1.9 |
| valkey-io/valkey-json | 74 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 1.0 |
| valkey-io/valkey-search | 753 | 0 | f8106e72e984 (2024-11-27) | 0 | 2.0 |

## Last runs

### valkey-io/valkey

[2026-12-21T19:22:16+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50867003523): 7 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#5442](https://github.com/valkey-io/valkey/pull/5442) ([tests](tests/valkey/5442-97ff16e9e/)): Move forkless fallback counters to INFO debug (#5442): 3 of 3 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#5461](https://github.com/valkey-io/valkey/pull/5461) ([tests](tests/valkey/5461-1fae4b43d/)): Remove the old RDB version forkless fallback (#5461): 3 of 4 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#5366](https://github.com/valkey-io/valkey/pull/5366) ([tests](tests/valkey/5366-6357e3dc4/)): Fix double mutex unlock when shrinking IO threads (#5366): 0 of 3 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#4857](https://github.com/valkey-io/valkey/pull/4857) ([tests](tests/valkey/4857-cbade2960/)): Fix missing and incorrect options in valkey-cli help (#4857): 1 of 1 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#4502](https://github.com/valkey-io/valkey/pull/4502) ([tests](tests/valkey/4502-2e7b1c892/)): Add tls-groups to control TLS named groups (#4502): 1 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#5347](https://github.com/valkey-io/valkey/pull/5347) ([tests](tests/valkey/5347-0da2be59b/)): Update `CLUSTER HELP` command (#5347): 2 of 2 test(s) reached the change, coverage not measured (gcov counts none of the changed lines as code)
- [valkey-io/valkey#5010](https://github.com/valkey-io/valkey/pull/5010) ([tests](tests/valkey/5010-dbae7fc85/)): Fix valkey-benchmark --precision help text (#5010): declined: The change rewrites two lines of valkey-benchmark's --help text for the --precision option; no option parsing, default value, histogram precision handling, or any other runtime behaviour changes. It is documentation-only, equivalent to a comment fix, so there is no risky path to exercise a

### valkey-io/valkey-bloom

[2026-12-21T18:57:20+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50874674869): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-21T18:56:12+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50874517037): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-21T19:04:07+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/50876007210): 0 merge(s) tested, 0 without a code change.


## Totals

- Merges whose tests reached the change: 1134 of 1793 tested (63%)
- Changed-line coverage: median 100% of 1215 merge(s) measured, 72 under 50%
- Recall: 313 parents flagged of 464 fix merges
- Claude: $145.26 in the last 24 hours, $400.96 in the last 7 days, $12817.21 in all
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
