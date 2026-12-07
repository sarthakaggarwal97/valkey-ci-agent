# Fuzzer walk

Updated 2026-12-07T09:13+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2647 | 0 | #12477 (2023-08-14) | 13 | 16.9 |
| valkey-io/valkey-bloom | 112 | 0 | ce516d0ef6e3 (2024-04-26) | 1 | 1.0 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.1 |
| valkey-io/valkey-search | 727 | 1 | f8106e72e984 (2024-11-27) | 16 | 8.9 |

## Last runs

### valkey-io/valkey

[2026-12-07T09:13:07+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47784883658): 1 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#2872](https://github.com/valkey-io/valkey/pull/2872) ([tests](tests/valkey/2872-51f871ae5/)): Strictly check CRLF when parsing querybuf (#2872): 3 of 3 test(s) reached the change, coverage 100%

### valkey-io/valkey-bloom

[2026-12-07T08:44:22+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47783030380): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-07T08:57:40+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47785086783): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-07T09:09:15+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47764919609): 17 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#1634](https://github.com/valkey-io/valkey-search/pull/1634) ([tests](tests/valkey-search/1634-7e7adf25e/)): FT.HYBRID: rescore mutated documents in a match-all SEARCH arm (#1634): 2 of 2 test(s) reached the change
- [valkey-io/valkey-search#1226](https://github.com/valkey-io/valkey-search/pull/1226): to retry, Claude Code failed (rc=1): API Error: Claude Code is unable to respond to this request, which appears to violate our Usage Policy (https://www.anthropic.com/legal/aup). This request triggered restrict
- [valkey-io/valkey-search#1046](https://github.com/valkey-io/valkey-search/pull/1046) ([tests](tests/valkey-search/1046-ada7859e8/)): Fix coordinator bytes-in counting before response mutation (#1046): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#1117](https://github.com/valkey-io/valkey-search/pull/1117) ([tests](tests/valkey-search/1117-ac4ced138/)): Fix GetTargetsForSlot to resolve slots in the middle/end of a range (#1117): declined: The change only alters ClusterMap::GetTargetsForSlot in valkey-search, whose sole caller is the FT.SEARCH/FT.AGGREGATE coordinator fanout path for hash-tagged (single-slot) indexes (src/commands/commands.cc:114), gated on UsingCoordinator(). The coordinator can only be enabled by the '--us
- [valkey-io/valkey-search#1019](https://github.com/valkey-io/valkey-search/pull/1019) ([tests](tests/valkey-search/1019-b668a7173/)): Fix allow_replace_deleted_ not set before LoadIndex (#1019): 0 of 3 test(s) reached the change; crash, predates #1019, since fixed (recorded)
- [valkey-io/valkey-search#1062](https://github.com/valkey-io/valkey-search/pull/1062) ([tests](tests/valkey-search/1062-fe65a492f/)): Fix ThreadPool Shutdown timing holes (#1062): 0 of 4 test(s) reached the change
- [valkey-io/valkey-search#1040](https://github.com/valkey-io/valkey-search/pull/1040) ([tests](tests/valkey-search/1040-7cb0d02c4/)): Use protobuf Arena for fanout response deserialization (#1040): declined: The change is an allocation refactor with no behavior change: ClientImpl::SearchIndexPartition now allocates the gRPC fanout response on a protobuf Arena owned by the same args struct whose lifetime is unchanged, the callback still receives the response by reference, and the sole consumer 
- [valkey-io/valkey-search#1029](https://github.com/valkey-io/valkey-search/pull/1029) ([tests](tests/valkey-search/1029-1b85d1acc/)): Fix RunByMain shutdown leak by draining pending one-shots (#1029): declined: no proposed test validated: Error: scenario validation failed: component 'valkey.workload.benchmark' rejected 'hset-load': components.hset-load.config.command[5] must be a string, got int
- [valkey-io/valkey-search#958](https://github.com/valkey-io/valkey-search/pull/958) ([tests](tests/valkey-search/958-541453bb0/)): Fix heap-use-after-free in PausePoint during server shutdown for mult… (#958): declined: The use-after-free is only reachable when a worker thread is spinning inside PausePoint(), which happens only after a pausepoint is populated in the global pause_point_waiters map. That map is populated solely by FT._DEBUG PAUSEPOINT SET, which is hard-gated behind search.debug-mode (ft_de
- [valkey-io/valkey-search#633](https://github.com/valkey-io/valkey-search/pull/633) ([tests](tests/valkey-search/633-357043189/)): Allow local node to have no primary endpoint (#633): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#624](https://github.com/valkey-io/valkey-search/pull/624) ([tests](tests/valkey-search/624-5a1f3ab61/)): Optimize all proximity queries and pure OR queries (#624): 0 of 5 test(s) reached the change
- [valkey-io/valkey-search#435](https://github.com/valkey-io/valkey-search/pull/435) ([tests](tests/valkey-search/435-c71e26a83/)): Cluster Map Implementation (#435): 4 of 4 test(s) reached the change
- [valkey-io/valkey-search#49](https://github.com/valkey-io/valkey-search/pull/49) ([tests](tests/valkey-search/49-ab244e1e2/)): Add ACL support to Valkey Search. (#49): 0 of 3 test(s) reached the change
- [valkey-io/valkey-search@1d8e30e25ae6](https://github.com/valkey-io/valkey-search/commit/1d8e30e25ae640522f809f839ed2a81fb191e5c1) ([tests](tests/valkey-search/1d8e30e25/)): fixing json data-type handling: 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#64](https://github.com/valkey-io/valkey-search/pull/64) ([tests](tests/valkey-search/64-9304c8ccf/)): Fix parsing double/float from string (#64): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#63](https://github.com/valkey-io/valkey-search/pull/63) ([tests](tests/valkey-search/63-a332bc008/)): Enforce vector indexed attribute (#63): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#57](https://github.com/valkey-io/valkey-search/pull/57) ([tests](tests/valkey-search/57-964a49832/)): Ensure that Index names and Prefixes do not have a slot tag (#57): 0 of 3 test(s) reached the change

## Totals

- Merges whose tests reached the change: 1089 of 1736 tested (63%)
- Changed-line coverage: median 100% of 1161 merge(s) measured, 68 under 50%
- Recall: 300 parents flagged of 452 fix merges
- Claude: $142.48 in the last 24 hours, $1065.74 in the last 7 days, $12180.57 in all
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
  - https://github.com/sarthakaggarwal97/valkey-fuzzer/issues/266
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
