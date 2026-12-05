# Fuzzer walk

Updated 2026-12-05T19:37+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2643 | 1 | #12477 (2023-08-14) | 64 | 17.3 |
| valkey-io/valkey-bloom | 112 | 0 | ce516d0ef6e3 (2024-04-26) | 7 | 1.0 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 1 | 0.1 |
| valkey-io/valkey-search | 727 | 0 | f8106e72e984 (2024-11-27) | 32 | 6.7 |

## Last runs

### valkey-io/valkey

[2026-12-05T19:37:08+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47558516639): 3 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#3848](https://github.com/valkey-io/valkey/pull/3848) ([tests](tests/valkey/3848-d7384b919/)): Fix cluster AUX-field control-character and delimiter injection (#3848): 2 of 2 test(s) reached the change, coverage 80%
- [valkey-io/valkey#1265](https://github.com/valkey-io/valkey/pull/1265) ([tests](tests/valkey/1265-3672f9b2c/)): Revert "Decline unsubscribe related command in non-subscribed mode" (#1265): 3 of 3 test(s) reached the change
- [valkey-io/valkey#759](https://github.com/valkey-io/valkey/pull/759) ([tests](tests/valkey/759-959dd3485/)): Decline unsubscribe related command in non-subscribed mode (#759): 1 of 3 test(s) reached the change, coverage 100%

### valkey-io/valkey-bloom

[2026-12-05T19:00:08+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47556922159): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-05T19:23:20+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47559252945): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-05T17:43:25+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47522915852): 20 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#1361](https://github.com/valkey-io/valkey-search/pull/1361) ([tests](tests/valkey-search/1361-1ce64680f/)): Skip orphan multi/exec keys in SaveIndexExtension instead of aborting (#1361): 2 of 2 test(s) reached the change; check, not reproduced (recorded); check, introduced and since fixed (recorded); crash, fixed by #1361 (recorded)
- [valkey-io/valkey-search#1507](https://github.com/valkey-io/valkey-search/pull/1507) ([tests](tests/valkey-search/1507-5ec61f4c4/)): Sync INFO SEARCH metrics doc with current App metrics (#1507): 2 of 2 test(s) reached the change
- [valkey-io/valkey-search#1487](https://github.com/valkey-io/valkey-search/pull/1487) ([tests](tests/valkey-search/1487-c24e74581/)): perf: Restore HNSW ingestion and search throughput to 1.2 levels (#1487): 0 of 4 test(s) reached the change; crash, predates #1487, since fixed (recorded)
- [valkey-io/valkey-search#1273](https://github.com/valkey-io/valkey-search/pull/1273) ([tests](tests/valkey-search/1273-6a5644a23/)): Fix FT.AGGREGATE alias re-use corrupting record state (#1251) (#1273): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#1168](https://github.com/valkey-io/valkey-search/pull/1168) ([tests](tests/valkey-search/1168-0f3c267cd/)): Hnswlib templatized vectors (#1168): 0 of 4 test(s) reached the change; crash, predates #1168, since fixed (recorded)
- [valkey-io/valkey-search#1265](https://github.com/valkey-io/valkey-search/pull/1265) ([tests](tests/valkey-search/1265-bb1f1c723/)): Fix replica reporting incorrect search_number_of_indexes after full sync (#1265): 2 of 2 test(s) reached the change
- [valkey-io/valkey-search#1226](https://github.com/valkey-io/valkey-search/pull/1226) ([tests](tests/valkey-search/1226-a9a8b9ad2/)): Handle kOneReplicaPerShard in GetTargetsForSlot for single-slot indexes (#1226): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#1015](https://github.com/valkey-io/valkey-search/pull/1015) ([tests](tests/valkey-search/1015-067b45462/)): Replace deque with flat hash map for tracked_vectors (#1015): 0 of 4 test(s) reached the change
- [valkey-io/valkey-search#1087](https://github.com/valkey-io/valkey-search/pull/1087) ([tests](tests/valkey-search/1087-417428561/)): Drain in-flight async query operations before shutting down in cancel/timeout tests (#1087): 2 of 2 test(s) reached the change
- [valkey-io/valkey-search#1046](https://github.com/valkey-io/valkey-search/pull/1046) ([tests](tests/valkey-search/1046-ada7859e8/)): Fix coordinator bytes-in counting before response mutation (#1046): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#1117](https://github.com/valkey-io/valkey-search/pull/1117) ([tests](tests/valkey-search/1117-ac4ced138/)): Fix GetTargetsForSlot to resolve slots in the middle/end of a range (#1117): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#1112](https://github.com/valkey-io/valkey-search/pull/1112) ([tests](tests/valkey-search/1112-e38a5d9c4/)): Update CME error message for MULTI/EXEC and Lua (#1112): declined: The change only rewords an error string (no logic change): the CME MULTI/EXEC/Lua rejection in QueryCommand::Execute gains '...unless the query targets a single-slot index on the local node.' That branch fires only when do_fanout is true, which requires the module's coordinator (UsingCoord
- [valkey-io/valkey-search#1019](https://github.com/valkey-io/valkey-search/pull/1019) ([tests](tests/valkey-search/1019-b668a7173/)): Fix allow_replace_deleted_ not set before LoadIndex (#1019): 0 of 1 test(s) reached the change
- [valkey-io/valkey-search#1062](https://github.com/valkey-io/valkey-search/pull/1062) ([tests](tests/valkey-search/1062-fe65a492f/)): Fix ThreadPool Shutdown timing holes (#1062): declined: no proposed test validated: Error: scenario validation failed: instances.valkey-0.server_config.loadmodule contains the reserved '$valkey_fuzzer_ref' serialization marker
- [valkey-io/valkey-search#1040](https://github.com/valkey-io/valkey-search/pull/1040) ([tests](tests/valkey-search/1040-7cb0d02c4/)): Use protobuf Arena for fanout response deserialization (#1040): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#1029](https://github.com/valkey-io/valkey-search/pull/1029) ([tests](tests/valkey-search/1029-1b85d1acc/)): Fix RunByMain shutdown leak by draining pending one-shots (#1029): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#958](https://github.com/valkey-io/valkey-search/pull/958) ([tests](tests/valkey-search/958-541453bb0/)): Fix heap-use-after-free in PausePoint during server shutdown for mult… (#958): 0 of 3 test(s) reached the change
- [valkey-io/valkey-search#941](https://github.com/valkey-io/valkey-search/pull/941) ([tests](tests/valkey-search/941-6362bc1b0/)): Fix RDB load memory leak (#941): declined: no proposed test validated: Error: scenario validation failed: instances.valkey-0.server_config.loadmodule contains the reserved '$valkey_fuzzer_ref' serialization marker
- [valkey-io/valkey-search#913](https://github.com/valkey-io/valkey-search/pull/913) ([tests](tests/valkey-search/913-4293fddfd/)): Mark ft info metrics as Dev configs (#913): 2 of 2 test(s) reached the change
- [valkey-io/valkey-search#855](https://github.com/valkey-io/valkey-search/pull/855) ([tests](tests/valkey-search/855-fa3ee82d3/)): raxMutate() optimization (#855): 0 of 2 test(s) reached the change; crash, predates #855, since fixed (recorded); crash, predates #855, since fixed (recorded)

## Totals

- Merges whose tests reached the change: 1075 of 1720 tested (62%)
- Changed-line coverage: median 100% of 1156 merge(s) measured, 75 under 50%
- Recall: 291 parents flagged of 450 fix merges
- Claude: $697.52 in the last 24 hours, $1061.38 in the last 7 days, $12281.04 in all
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
