# Fuzzer walk

Updated 2026-12-05T22:54+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2643 | 1 | #12477 (2023-08-14) | 59 | 17.1 |
| valkey-io/valkey-bloom | 112 | 0 | ce516d0ef6e3 (2024-04-26) | 7 | 1.0 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 1 | 0.1 |
| valkey-io/valkey-search | 727 | 0 | f8106e72e984 (2024-11-27) | 49 | 9.1 |

## Last runs

### valkey-io/valkey

[2026-12-05T22:54:33+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47575441612): 2 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#2661](https://github.com/valkey-io/valkey/pull/2661) ([tests](tests/valkey/2661-f39a80971/)): Fix module key memory usage accounting (#2661): declined: no proposed test validated: Error: scenario validation failed: experiment.inputs contains unknown fields: ['parent']; valid fields: ['module', 'resp']
- [valkey-io/valkey#1140](https://github.com/valkey-io/valkey/pull/1140) ([tests](tests/valkey/1140-9b8a06137/)): Fix empty response for ACL CAT category subcommand for module defined categories (#1140): declined: no proposed test validated: Error: scenario validation failed: experiment.inputs.module must be an environment reference, got str

### valkey-io/valkey-bloom

[2026-12-05T22:28:42+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47577048956): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-05T22:28:47+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47577053071): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-05T21:33:26+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47549498396): 17 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#806](https://github.com/valkey-io/valkey-search/pull/806) ([tests](tests/valkey-search/806-406e1e3eb/)): Add multi/lua integration tests with search commands (#806): declined: The diff is almost entirely new Python integration tests (test_multi_lua.py, utils.py), which need no fuzzer scenario. The one product change, in src/commands/commands.cc, makes FT.SEARCH/FT.AGGREGATE inside MULTI/EXEC or Lua return 'MULTI/EXEC or Lua script are not supported in CME mode.'
- [valkey-io/valkey-search#712](https://github.com/valkey-io/valkey-search/pull/712) ([tests](tests/valkey-search/712-945d29388/)): Ensure content is always retrieved on correct DB during search (#712): 0 of 3 test(s) reached the change
- [valkey-io/valkey-search#622](https://github.com/valkey-io/valkey-search/pull/622) ([tests](tests/valkey-search/622-69658d902/)): Introduce ShardedAtomic for zero-contention, high-concurrency counters (#622): 0 of 2 test(s) reached the change; crash, predates #622, since fixed (recorded); crash, predates #622, since fixed (recorded)
- [valkey-io/valkey-search#630](https://github.com/valkey-io/valkey-search/pull/630) ([tests](tests/valkey-search/630-06ea5f2a1/)): Add fulltext metrics to info (#630): 2 of 4 test(s) reached the change; crash, predates #630, since fixed (recorded)
- [valkey-io/valkey-search#633](https://github.com/valkey-io/valkey-search/pull/633) ([tests](tests/valkey-search/633-357043189/)): Allow local node to have no primary endpoint (#633): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#629](https://github.com/valkey-io/valkey-search/pull/629) ([tests](tests/valkey-search/629-016e983be/)): Avoid deadlock while processing  MULTI/EXEC mutations (#629): 0 of 9 test(s) reached the change; crash, predates #629, since fixed (recorded)
- [valkey-io/valkey-search#620](https://github.com/valkey-io/valkey-search/pull/620) ([tests](tests/valkey-search/620-143f2c61e/)): Add SeekForwardPosition API to TextIterator interface and all the derived iterators (#620): 0 of 4 test(s) reached the change; crash, predates #620, since fixed (recorded); crash, introduced and since fixed (recorded)
- [valkey-io/valkey-search#611](https://github.com/valkey-io/valkey-search/pull/611) ([tests](tests/valkey-search/611-5a230b259/)): Eliminate redundant mainthread filter invokations (#611): 0 of 4 test(s) reached the change
- [valkey-io/valkey-search#435](https://github.com/valkey-io/valkey-search/pull/435) ([tests](tests/valkey-search/435-c71e26a83/)): Cluster Map Implementation (#435): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#320](https://github.com/valkey-io/valkey-search/pull/320) ([tests](tests/valkey-search/320-022beaa64/)): End to end test for JSON backfill replication. Plus enhances to pytest environment. (#320): 2 of 4 test(s) reached the change
- [valkey-io/valkey-search#284](https://github.com/valkey-io/valkey-search/pull/284) ([tests](tests/valkey-search/284-fba1a3822/)): Add coordinator metadata health monitoring info field (#284): 0 of 2 test(s) reached the change
- [valkey-io/valkey-search#268](https://github.com/valkey-io/valkey-search/pull/268) ([tests](tests/valkey-search/268-0e8cc8c89/)): Handle OOM during search command fanout (#268): 0 of 3 test(s) reached the change
- [valkey-io/valkey-search#177](https://github.com/valkey-io/valkey-search/pull/177) ([tests](tests/valkey-search/177-221d4c602/)): Add coordinator port info metric (#177): declined: The change adds one read-only INFO field, coordinator_server_listening_port, emitted only inside `if (UsingCoordinator())` (src/valkey_search.cc:252). The coordinator is created at startup only when the `use-coordinator` option is set, and that option is registered with REDISMODULE_CONFIG_
- [valkey-io/valkey-search#107](https://github.com/valkey-io/valkey-search/pull/107) ([tests](tests/valkey-search/107-0a803337b/)): Support counting cores on aarch64 (#107): 0 of 2 test(s) reached the change; crash, predates #107, since fixed (recorded)
- [valkey-io/valkey-search#144](https://github.com/valkey-io/valkey-search/pull/144) ([tests](tests/valkey-search/144-cd26f4d1d/)): Fix GetRedisLocalPort function to support TLS (#144): declined: The fix only runs inside GetRedisLocalPort, which is called solely from ValkeySearch::Startup when the use-coordinator option is enabled. That option is hidden (never registered as a Valkey config) and can only be passed as the module load argument --use-coordinator, but the fuzzer loads m
- [valkey-io/valkey-search#159](https://github.com/valkey-io/valkey-search/pull/159) ([tests](tests/valkey-search/159-1a4e2db86/)): Use a managed pointer for thread safe context in coordinator (#159): declined: The change is a leak fix with no externally visible behaviour change: the coordinator's gRPC SearchIndexPartition handler previously leaked a thread-safe context per content-carrying remote FT.SEARCH reply, and now frees it via a managed pointer (plus a deleter rename, pure refactor). Repl
- [valkey-io/valkey-search#77](https://github.com/valkey-io/valkey-search/pull/77) ([tests](tests/valkey-search/77-902b8fa19/)): fixing rdb load to use a detached context (#77): declined: no proposed test validated: Error: scenario validation failed: instances.valkey-0.server_config.loadmodule contains the reserved '$valkey_fuzzer_ref' serialization marker

## Totals

- Merges whose tests reached the change: 1077 of 1733 tested (62%)
- Changed-line coverage: median 100% of 1156 merge(s) measured, 75 under 50%
- Recall: 291 parents flagged of 450 fix merges
- Claude: $758.05 in the last 24 hours, $1134.45 in the last 7 days, $12224.92 in all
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
