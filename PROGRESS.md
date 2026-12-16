# Fuzzer walk

Updated 2026-12-16T02:46+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2709 | 0 | #12477 (2023-08-14) | 2 | 8.7 |
| valkey-io/valkey-bloom | 127 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 2.0 |
| valkey-io/valkey-json | 67 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.1 |
| valkey-io/valkey-search | 745 | 0 | f8106e72e984 (2024-11-27) | 5 | 2.9 |

## Last runs

### valkey-io/valkey

[2026-12-16T01:00:25+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49688575765): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-bloom

[2026-12-16T02:33:38+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49702458104): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-16T02:33:11+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49702436074): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-16T02:46:27+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/49690823267): 4 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#1819](https://github.com/valkey-io/valkey-search/pull/1819) ([tests](tests/valkey-search/1819-76fc70d62/)): Make docs/ the source for the search command and topic pages (#1819): declined: The change is documentation-only: it adds a CC-BY-SA-4.0 license text, a REUSE.toml annotation, a docs/nav.yml navigation file, and a new search-monitoring.md topic page, and rewrites relative COMPATIBILITY.md links to absolute GitHub URLs plus a heading rename in existing markdown under d
- [valkey-io/valkey-search#1846](https://github.com/valkey-io/valkey-search/pull/1846) ([tests](tests/valkey-search/1846-d2c813ef2/)): perf(aggregate): read the record in place in Attribute::GetValue (#1846): declined: The change replaces an accidental by-value copy of the aggregate Record (`auto rec = reinterpret_cast<const Record&>(record)`) with an in-place const reference (`const auto &rec = static_cast<const Record&>(record)`) in Attribute::GetValue. Both versions return a copy of the same element `
- [valkey-io/valkey-search#1830](https://github.com/valkey-io/valkey-search/pull/1830) ([tests](tests/valkey-search/1830-b839c19d4/)): fix(expr): read non-ASCII characters in an attribute name (#1830): 2 of 2 test(s) reached the change
- [valkey-io/valkey-search#1827](https://github.com/valkey-io/valkey-search/pull/1827) ([tests](tests/valkey-search/1827-80cd0e80b/)): fix(aggregate): compute STDDEV with Welford's update (#1827): 2 of 2 test(s) reached the change

## Totals

- Merges whose tests reached the change: 1118 of 1772 tested (63%)
- Changed-line coverage: median 100% of 1200 merge(s) measured, 71 under 50%
- Recall: 309 parents flagged of 461 fix merges
- Claude: $14.00 in the last 24 hours, $418.66 in the last 7 days, $12637.44 in all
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
- Model updates: 23 asked for, 20 with no model change, 0 rejected, 1 failed; 2 pull request(s)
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
