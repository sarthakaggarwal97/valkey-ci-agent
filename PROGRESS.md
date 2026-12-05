# Fuzzer walk

Updated 2026-12-05T15:13+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2643 | 1 | #12477 (2023-08-14) | 52 | 15.1 |
| valkey-io/valkey-bloom | 112 | 0 | ce516d0ef6e3 (2024-04-26) | 7 | 1.0 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 1 | 0.1 |
| valkey-io/valkey-search | 727 | 0 | f8106e72e984 (2024-11-27) | 12 | 3.9 |

## Last runs

### valkey-io/valkey

[2026-12-05T15:13:00+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47521041817): 20 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#5065](https://github.com/valkey-io/valkey/pull/5065) ([tests](tests/valkey/5065-9b4dcf617/)): Cap the length of inbound cluster bus packets (#5065): 0 of 5 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5128](https://github.com/valkey-io/valkey/pull/5128) ([tests](tests/valkey/5128-41fb27b2f/)): Propagate PFADD elements applied before an INVALIDOBJ error (#5128): 2 of 2 test(s) reached the change, coverage 100%; check, fixed by #5128 (recorded)
- [valkey-io/valkey#5210](https://github.com/valkey-io/valkey/pull/5210) ([tests](tests/valkey/5210-1f88b16b2/)): Mark sorted-set increments and weights as doubles (#5210): 2 of 2 test(s) reached the change
- [valkey-io/valkey#4852](https://github.com/valkey-io/valkey/pull/4852) ([tests](tests/valkey/4852-d379883ae/)): Optimize B+tree ZPOP by detaching edge items (#4852): 0 of 4 test(s) reached the change, coverage 100%
- [valkey-io/valkey#4190](https://github.com/valkey-io/valkey/pull/4190) ([tests](tests/valkey/4190-01857eb35/)): Reclaim dead client IDs from the tracking table (#4143) (#4190): 3 of 9 test(s) reached the change, coverage 96%
- [valkey-io/valkey#4567](https://github.com/valkey-io/valkey/pull/4567) ([tests](tests/valkey/4567-329309165/)): Fix valkey-benchmark spin on would-block writes (#4567): 4 of 4 test(s) reached the change, coverage 68%
- [valkey-io/valkey#4342](https://github.com/valkey-io/valkey/pull/4342) ([tests](tests/valkey/4342-ee7f28805/)): Fix malformed AOF after a short read in MULTI (#4342): 3 of 3 test(s) reached the change, coverage 100%; crash, fixed by #4342 (recorded)
- [valkey-io/valkey#4376](https://github.com/valkey-io/valkey/pull/4376) ([tests](tests/valkey/4376-2fa20454a/)): Fix re-entry into processPendingCommandAndInputBuffer on blocked clients (#4376): 2 of 2 test(s) reached the change, coverage 100%; crash, fixed by #4376 (recorded)
- [valkey-io/valkey#4072](https://github.com/valkey-io/valkey/pull/4072) ([tests](tests/valkey/4072-debe5c500/)): Share pubsub pattern and watched key across clients (#4072): 0 of 4 test(s) reached the change, coverage 100%
- [valkey-io/valkey#4055](https://github.com/valkey-io/valkey/pull/4055) ([tests](tests/valkey/4055-3c1233c21/)): Validate cluster-announce-ip is an IP address or hostname (#4055): 1 of 1 test(s) reached the change, coverage 100%
- [valkey-io/valkey#3843](https://github.com/valkey-io/valkey/pull/3843) ([tests](tests/valkey/3843-2253589b2/)): Increase max proctitle length from 255 to 1024 (#3843): declined: The change only raises SPT_MAXTITLE, the size of a local stack buffer used to format the process title shown in ps. All writes remain bounded after the change: vsnprintf is capped at sizeof buf and the copy into the argv region is clamped to spt_min(sizeof buf, SPT.end - SPT.base) - 1, so 
- [valkey-io/valkey#3848](https://github.com/valkey-io/valkey/pull/3848) ([tests](tests/valkey/3848-d7384b919/)): Fix cluster AUX-field control-character and delimiter injection (#3848): declined: no proposed test validated: Error: scenario validation failed: component 'valkey.action.commands' rejected 'nodename': commands[0]: CONFIG SET is refused: cluster-announce-human-nodename is an option the harness manages
- [valkey-io/valkey#3625](https://github.com/valkey-io/valkey/pull/3625) ([tests](tests/valkey/3625-c7c92db43/)): Delay full sync during yielding Lua scripts to prevent use-after-free (CVE-2026-23631) (#3625): 0 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#3548](https://github.com/valkey-io/valkey/pull/3548) ([tests](tests/valkey/3548-a3e44a55d/)): Fix lua-enable-insecure-api default value cannot be changed to yes (#3548): 3 of 3 test(s) reached the change, coverage 100%
- [valkey-io/valkey#2915](https://github.com/valkey-io/valkey/pull/2915) ([tests](tests/valkey/2915-2a9a1731e/)): Fix CLUSTER SLOTS crash when called from module timer callback (#2915): 0 of 4 test(s) reached the change, coverage 0%
- [valkey-io/valkey#2661](https://github.com/valkey-io/valkey/pull/2661) ([tests](tests/valkey/2661-f39a80971/)): Fix module key memory usage accounting (#2661): declined: no proposed test validated: Error: scenario validation failed: experiment.inputs is missing required field 'module'
- [valkey-io/valkey#2358](https://github.com/valkey-io/valkey/pull/2358) ([tests](tests/valkey/2358-c039b691c/)): Fix module context object re-usage in scripting engines (#2358): declined: The fix only changes behaviour for scripting engines registered by a module: engineSetupModuleCtx/engineTeardownModuleCtx are no-ops when e->module is NULL, and the only engine present without a module is the built-in Lua engine, registered with module=NULL (src/lua/engine_lua.c:388), whic
- [valkey-io/valkey#2431](https://github.com/valkey-io/valkey/pull/2431) ([tests](tests/valkey/2431-7a9ef29f1/)): Change the same shard failover assert to if condition to avoid crash (#2431): 0 of 5 test(s) reached the change, coverage 100%
- [valkey-io/valkey#2452](https://github.com/valkey-io/valkey/pull/2452) ([tests](tests/valkey/2452-cc465383c/)): Adding backup directory check for valkey-cli --cluster backup (#2452): 1 of 1 test(s) reached the change, coverage 100%
- [valkey-io/valkey#2365](https://github.com/valkey-io/valkey/pull/2365) ([tests](tests/valkey/2365-663dac97a/)): Prevent calling `lookupkey` twice in some module functions that use `setkey` (#2365): declined: This is a performance-only refactor with no observable behaviour change. The change adds SETKEY_DOESNT_EXIST to the setKey calls in VM_StringSet, VM_StringTruncate and VM_ModuleTypeSetValue so setKey skips a redundant lookupKeyWrite (db.c:418-419) and goes straight to dbAdd. In all three f

### valkey-io/valkey-bloom

[2026-12-05T15:02:46+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47528278423): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-05T14:48:37+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47526532105): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-05T12:33:22+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47520202563): 0 merge(s) tested, 0 without a code change.


## Totals

- Merges whose tests reached the change: 1062 of 1689 tested (63%)
- Changed-line coverage: median 100% of 1145 merge(s) measured, 74 under 50%
- Recall: 287 parents flagged of 438 fix merges
- Claude: $443.04 in the last 24 hours, $786.12 in the last 7 days, $12224.34 in all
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
- Model updates: 12 asked for, 12 with no model change, 0 rejected, 0 failed; 0 pull request(s)

## Retries

- [valkey-io/valkey#4962](https://github.com/valkey-io/valkey/pull/4962): refusal 1 of 5, next try after 2026-12-06T01:04:13+00:00, Claude Code failed (rc=1): API Error: Claude Code is unable to respond to this request, which appears to violate our Usage Policy (https://www.anthropic.com/legal/aup). This request triggered restrict

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
