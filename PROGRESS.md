# Fuzzer walk

Updated 2026-12-09T00:11+00:00.

| Repository | Done | Remaining | Backlog cursor | Last 24 hours | Last 7 days (per day) |
|---|---|---|---|---|---|
| valkey-io/valkey | 2674 | 0 | #12477 (2023-08-14) | 24 | 18.6 |
| valkey-io/valkey-bloom | 113 | 0 | ce516d0ef6e3 (2024-04-26) | 0 | 1.1 |
| valkey-io/valkey-json | 66 | 0 | c1423d7e4b38 (2024-11-25) | 0 | 0.1 |
| valkey-io/valkey-search | 731 | 1 | f8106e72e984 (2024-11-27) | 10 | 8.9 |

## Last runs

### valkey-io/valkey

[2026-12-08T22:33:53+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48163728289): 10 merge(s) tested, 0 without a code change.

- [valkey-io/valkey#5821](https://github.com/valkey-io/valkey/pull/5821) ([tests](tests/valkey/5821-e60e71e21/)): Reject a negative HSETEX field count (CVE-2026-125946) (#5821): 2 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5822](https://github.com/valkey-io/valkey/pull/5822) ([tests](tests/valkey/5822-3e73f8137/)): Reject hash payloads that repeat an already-expired field (CVE-2026-125940) (#5822): 2 of 2 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5824](https://github.com/valkey-io/valkey/pull/5824) ([tests](tests/valkey/5824-9c977542f/)): Disallow CLUSTER REPLICATE inside scripts (CVE-2026-125947) (#5824): 1 of 2 test(s) reached the change
- [valkey-io/valkey#5804](https://github.com/valkey-io/valkey/pull/5804) ([tests](tests/valkey/5804-d2066cb1b/)): Preserve importing slots and keys during RESP AOF rewrite (#5804): 0 of 5 test(s) reached the change, coverage 86%
- [valkey-io/valkey#5809](https://github.com/valkey-io/valkey/pull/5809) ([tests](tests/valkey/5809-2e072a813/)): Preserve expired hash fields during replica RESP AOF rewrite (#5809): 4 of 5 test(s) reached the change, coverage 100%
- [valkey-io/valkey#5810](https://github.com/valkey-io/valkey/pull/5810) ([tests](tests/valkey/5810-c027d14f4/)): Fail closed on non-ENOENT stat/fstat errors during AOF startup (#5810): declined: no proposed test validated
- [valkey-io/valkey#5808](https://github.com/valkey-io/valkey/pull/5808) ([tests](tests/valkey/5808-20dc8206d/)): Fix event loop busy-spin when slot migration target disconnects (#5808): 0 of 6 test(s) reached the change, coverage 57%
- [valkey-io/valkey#5812](https://github.com/valkey-io/valkey/pull/5812) ([tests](tests/valkey/5812-4f651a88f/)): Fsync truncated AOF on load and never mutate non-final files (#5812): 2 of 6 test(s) reached the change, coverage 65%
- [valkey-io/valkey#5802](https://github.com/valkey-io/valkey/pull/5802) ([tests](tests/valkey/5802-1aa3ecb80/)): Fix recursive SIGSEGV when logging OBJ_ENCODING_INT client argv (#5802): declined: The change hardens two crash-report helpers in src/debug.c (_serverAssertPrintClientInfo and logCurrentClient) so that logging an OBJ_ENCODING_INT client argv no longer causes a recursive SIGSEGV: it replaces sdslen((sds)objectGetVal(...)) with stringObjectLen(...) and guards the auth-stri
- [valkey-io/valkey#5803](https://github.com/valkey-io/valkey/pull/5803) ([tests](tests/valkey/5803-ee7771725/)): Defer IO-thread write offload in processClientIOWriteDone when appendfsync is always (#5803): 0 of 3 test(s) reached the change, coverage 100%
- model `slot-migration` for [valkey-io/valkey#5804](https://github.com/valkey-io/valkey/pull/5804): no model change: Rules checked: the TEstablish guard (view[T].owner = S), RApply's unconditional apply of ESTABLISH, Promote's key handling, and the exclusion "A restart of a crashed node from its RDB file, AOF or nodes.conf." 1. TEstablish models clusterCommandSyncSlotsEstablish on the migration co
- model `persistence` for [valkey-io/valkey#5810](https://github.com/valkey-io/valkey/pull/5810): no model change: Rule checked — the model's file-existence abstraction and the restart/load it drives. The model represents a file as binary membership in `present` ("the AOF files that exist"), with `content` giving each present file's data. Loading is a total function of `present`, `content` and `
- model `persistence` for [valkey-io/valkey#5812](https://github.com/valkey-io/valkey/pull/5812): no model change: The rule checked is the model's restart-load definition, `LoadAof`/`Restore` used by `Crash` (model.tla lines 81-86, 267-296), which models loadAppendOnlyFiles/loadDataFromDisk as: a restart concatenates the base and each incremental file the manifest names, whole and in order, and 

### valkey-io/valkey-bloom

[2026-12-08T23:43:12+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48189242091): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-json

[2026-12-08T23:57:55+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48191532255): 0 merge(s) tested, 0 without a code change.


### valkey-io/valkey-search

[2026-12-09T00:11:14+00:00](https://github.com/sarthakaggarwal97/valkey-ci-agent/actions/runs/48180607659): 1 merge(s) tested, 0 without a code change.

- [valkey-io/valkey-search#1785](https://github.com/valkey-io/valkey-search/pull/1785) ([tests](tests/valkey-search/1785-6c8f27238/)): Remove obsolete TSAN source patches for valkey-server (#1785): declined: The change is a CI/build-script cleanup only: it removes three obsolete sed patches in scripts/common.rc that valkey-search's sanitizer CI applied to valkey-server sources when building a TSAN server (the fixes are now upstream in Valkey core). No module source, command behaviour, reply, i

## Totals

- Merges whose tests reached the change: 1098 of 1752 tested (63%)
- Changed-line coverage: median 100% of 1173 merge(s) measured, 69 under 50%
- Recall: 301 parents flagged of 456 fix merges
- Claude: $171.08 in the last 24 hours, $1064.13 in the last 7 days, $12337.80 in all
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
- Model updates: 15 asked for, 15 with no model change, 0 rejected, 0 failed; 0 pull request(s)

## Retries

- [valkey-io/valkey-search#1226](https://github.com/valkey-io/valkey-search/pull/1226): refusal 2 of 5, next try after 2026-12-09T13:02:31+00:00, Claude Code failed (rc=1): API Error: Claude Code is unable to respond to this request, which appears to violate our Usage Policy (https://www.anthropic.com/legal/aup). This request triggered restrict

## Given up

- [valkey-io/valkey-search#68](https://github.com/valkey-io/valkey-search/pull/68): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#3362](https://github.com/valkey-io/valkey/pull/3362): Claude Code failed (rc=1): timeout after 600s
- [valkey-io/valkey#2146](https://github.com/valkey-io/valkey/pull/2146): Claude Code failed (rc=1): API Error: Claude's response exceeded the 64000 output token maximum. To configure this behavior, set the CLAUDE_CODE_MAX_OUTPUT_TOKENS environment variable.
