# Fuzzer walk

Updated 2026-12-09T07:44+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2677 | 0 | #12477 (2023-08-14) | 20 | 17.7 |
| valkey-io/valkey-bloom | 113 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 1.1 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.1 |
| valkey-io/valkey-search | 734 | 6 | f8106e72e984 (2024-11-27) | 5 | 9.0 |

## Last runs

### valkey-io/valkey

[2026-12-09T07:44:46+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48254482145): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-bloom

[2026-12-09T07:25:53+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48251804370): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-09T07:40:17+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48253874838): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-09T05:23:16+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48216555328): 7 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#1657](https://github.com/valkey-io/valkey-search/pull/1657) ([tests](tests/valkey-search/1657-cf8740c20/)): Require GCC 13 (#1657): declined: The change only raises the minimum GCC version from 12 to 13 in README.md, ci/install_deps.sh, and the CMake compiler check (because src/indexes/fp16.h uses _Float16, which GCC 12 rejects in C++ on AArch64). It is a build/CI requirement change with no modification to any runtime code: the 
- [valkey-io/valkey-search#1805](https://github.com/valkey-io/valkey-search/pull/1805) ([tests](tests/valkey-search/1805-c63f4b68a/)): chore(utils): remove the unused LRU utility (#1805): declined: The change only deletes an unused header-only LRU utility (src/utils/lru.h), its CMake interface-library target, and its unit test. Nothing in the module's source references the LRU class, so no runtime code path, command reply, or behaviour changes — it is pure dead-code removal with no t
- [valkey-io/valkey-search#49](https://github.com/valkey-io/valkey-search/pull/49): to retry, every test was dropped: runner execution failed during action.run: RunnerError: action 'seq' returned ERROR: the candidate build (/home/runner/work/valkey-ci-agent/valkey-ci- […] logs for more info. S
- [valkey-io/valkey-search@1d8e30e25ae6](https://github.com/valkey-io/valkey-search/commit/1d8e30e25ae640522f809f839ed2a81fb191e5c1): to retry, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftreturn' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#64](https://github.com/valkey-io/valkey-search/pull/64): to retry, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftnan' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-ci-a […] logs for more info. S
- [valkey-io/valkey-search#63](https://github.com/valkey-io/valkey-search/pull/63): to retry, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#57](https://github.com/valkey-io/valkey-search/pull/57): to retry, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S

## Totals

- Merges whose tests reached the change: 1099 of 1753 tested (63%)
- Changed-line coverage: median 100% of 1174 merge(s) measured, 69 under 50%
- Recall: 301 parents flagged of 456 fix merges
- Claude: $107.58 in the last 24 hours, $1025.06 in the last 7 days, $12348.99 in all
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
- Model updates: 16 asked for, 15 with no model change, 0 rejected, 1 failed; 0 pull request(s)

## Retries

- [valkey-io/valkey-search#1226](https://github.com/valkey-io/valkey-search/pull/1226): refusal 2 of 5, next try after 2026-12-09T13:02:31+00:00, Claude Code failed (rc=1): API Error: Claude Code is unable to respond to this request, which appears to violate our Usage Policy (https://www.anthropic.com/legal/aup). This request triggered restrict
- [valkey-io/valkey-search#49](https://github.com/valkey-io/valkey-search/pull/49): attempt 2 of 3, every test was dropped: runner execution failed during action.run: RunnerError: action 'seq' returned ERROR: the candidate build (/home/runner/work/valkey-ci-agent/valkey-ci- […] logs for more info. S
- [valkey-io/valkey-search@1d8e30e25ae6](https://github.com/valkey-io/valkey-search/commit/1d8e30e25ae640522f809f839ed2a81fb191e5c1): attempt 2 of 3, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftreturn' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#64](https://github.com/valkey-io/valkey-search/pull/64): attempt 2 of 3, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftnan' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-ci-a […] logs for more info. S
- [valkey-io/valkey-search#63](https://github.com/valkey-io/valkey-search/pull/63): attempt 2 of 3, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S
- [valkey-io/valkey-search#57](https://github.com/valkey-io/valkey-search/pull/57): attempt 2 of 3, every test was dropped: runner execution failed during action.run: RunnerError: action 'ftcreate' returned ERROR: the parent build (/home/runner/work/valkey-ci-agent/valkey-c […] logs for more info. S

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
