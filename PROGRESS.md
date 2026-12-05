# Fuzzer walk

Updated 2026-12-05T02:22+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2641 | 1 | #12477 (2023-08-14) | 38 | 12.0 |
| valkey-io/valkey-bloom | 112 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 0.0 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.0 |
| valkey-io/valkey-search | 727 | 0 | f8106e72e984 (2024-11-27) | 1 | 2.1 |

## Last runs

### valkey-io/valkey

[2026-12-05T02:22:55+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47458875267): 20 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#5185](https://github.com/valkey-io/valkey/pull/5185) ([tests](tests/valkey/5185-679b404d3/)): Replace line breaks in server.log() messages with spaces (#5185): 0 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#4759](https://github.com/valkey-io/valkey/pull/4759) ([tests](tests/valkey/4759-026d29167/)): Fix inline protocol parser stalling on an embedded '\0' (#4759): 0 of 4 test(s) reached the change, coverage 0%
- [valkey-io/valkey#2846](https://github.com/valkey-io/valkey/pull/2846) ([tests](tests/valkey/2846-130befc81/)): Dual-channel-replication announces itself at replica-announce-ip if configured (#2846): declined: no proposed test validated: Error: scenario validation failed: component 'valkey.action.commands' rejected 'announce': commands[4]: CONFIG SET is refused: replica-announce-ip is an option the harness manages
- [valkey-io/valkey#3155](https://github.com/valkey-io/valkey/pull/3155) ([tests](tests/valkey/3155-666472c76/)): Fix arr bound err in test-sanitizer-undefined (gcc) (#3155): declined: This is a build/CI diagnostic fix: it moves the BIO_TLS_RELOAD entries of bio_job_to_worker[] and bio_workers[] out of a USE_OPENSSL guard so gcc's array-bounds check in the test-sanitizer-undefined CI job stops flagging the dead, unreachable indexing in bioCreateTlsReloadJob() on non-TLS 
- [valkey-io/valkey#2983](https://github.com/valkey-io/valkey/pull/2983) ([tests](tests/valkey/2983-9c5d004bf/)): Fix chained replica crash when doing dual channel replication (#2983): 0 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#2872](https://github.com/valkey-io/valkey/pull/2872) ([tests](tests/valkey/2872-51f871ae5/)): Strictly check CRLF when parsing querybuf (#2872): 0 of 4 test(s) reached the change, coverage 0%
- [valkey-io/valkey#2659](https://github.com/valkey-io/valkey/pull/2659) ([tests](tests/valkey/2659-a06cf15b2/)): Allow dual channel full sync in plain failover (#2659): 0 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#2829](https://github.com/valkey-io/valkey/pull/2829) ([tests](tests/valkey/2829-331a85282/)): Change DEFAULT_WAIT_BEFORE_RDB_CLIENT_FREE from 60s to 5s (#2829): 0 of 3 test(s) reached the change
- [valkey-io/valkey#2287](https://github.com/valkey-io/valkey/pull/2287) ([tests](tests/valkey/2287-fc7c04e4f/)): Fix missing response when AUTH is errored inside a transaction (#2287): 0 of 4 test(s) reached the change, coverage 0%
- [valkey-io/valkey#2131](https://github.com/valkey-io/valkey/pull/2131) ([tests](tests/valkey/2131-0b11d347a/)): Correct VM_Yield timing and deflake blockedclient.tcl (#2131): declined: The change only alters the cadence of VM_Yield's event processing for a busy (non-loading) module command: after the first yield, the next-yield interval becomes busy_reply_threshold instead of 1/hz (the initial yield time and the loading-mode hz cadence are reproduced unchanged by the ext
- [valkey-io/valkey#1850](https://github.com/valkey-io/valkey/pull/1850) ([tests](tests/valkey/1850-aa8845344/)): Fix RANDOMKEY infinite loop during CLIENT PAUSE (#1850): 0 of 4 test(s) reached the change, coverage 0%
- [valkey-io/valkey#1779](https://github.com/valkey-io/valkey/pull/1779) ([tests](tests/valkey/1779-221ff441d/)): defrag: remove assert on defrag_later (#1779): 0 of 2 test(s) reached the change; crash, predates #1779, since fixed (recorded)
- [valkey-io/valkey#1171](https://github.com/valkey-io/valkey/pull/1171) ([tests](tests/valkey/1171-247a8f23c/)): Fix FUNCTION KILL error message being displayed as SCRIPT KILL (#1171): 0 of 4 test(s) reached the change, coverage 0%
- [redis/redis#12958](https://github.com/redis/redis/pull/12958) ([tests](tests/valkey/12958-da727ad44/)): Fix redis-check-aof incorrectly considering data in manifest format as MP-AOF (#12958): 0 of 3 test(s) reached the change, coverage 0%
- [redis/redis#12986](https://github.com/redis/redis/pull/12986) ([tests](tests/valkey/12986-3c8d15f8c/)): Pick random slot for a node to distribute operation across slots in redis-benchmark (#12986): 0 of 2 test(s) reached the change, coverage 0%
- [redis/redis#13092](https://github.com/redis/redis/pull/13092) ([tests](tests/valkey/13092-763827c98/)): Fix redis-cli --count (for --scan, --bigkeys, etc) was ignored unless --pattern was also used (#13092): 1 of 1 test(s) reached the change, coverage 100%
- [redis/redis#13017](https://github.com/redis/redis/pull/13017) ([tests](tests/valkey/13017-74a6e48a3/)): Fix module unblock crash due to no timeout_callback (#13017): 1 of 3 test(s) reached the change, coverage 50%; crash, fixed by redis/redis#13017 (recorded)
- [redis/redis#10609](https://github.com/redis/redis/pull/10609) ([tests](tests/valkey/10609-76adbf6ff/)): Adds connection timeout option to redis-cli (#10609): 2 of 2 test(s) reached the change, coverage 86%
- [redis/redis#13004](https://github.com/redis/redis/pull/13004) ([tests](tests/valkey/13004-492021db9/)): Fix blocking commands timeout is reset due to re-processing command (#13004): 2 of 10 test(s) reached the change, coverage 50%
- [redis/redis#12969](https://github.com/redis/redis/pull/12969) ([tests](tests/valkey/12969-f9a0eb60f/)): update redis-check-rdb types (#12969): 0 of 1 test(s) reached the change

### valkey-io/valkey-bloom

[2026-12-05T00:29:34+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47454674592): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-05T00:31:23+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47454873085): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-05T00:23:20+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/47453904760): 0 merge(s) tested, 0 without a code change.


## Totals

- Merges whose tests reached the change: 1048 of 1672 tested (63%)
- Changed-line coverage: median 100% of 1129 merge(s) measured, 72 under 50%
- Recall: 282 parents flagged of 433 fix merges
- Claude: $225.20 in the last 24 hours, $522.03 in the last 7 days, $12184.73 in all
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
- Model updates: 11 asked for, 11 with no model change, 0 rejected, 0 failed; 0 pull request(s)

## Retries

- [valkey-io/valkey#4962](https://github.com/valkey-io/valkey/pull/4962): refusal 1 of 5, next try after 2026-12-06T01:04:13+00:00, Claude Code failed (rc=1): API Error: Claude Code is unable to respond to this request, which appears to violate our Usage Policy (https://www.anthropic.com/legal/aup). This request triggered restrict

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
