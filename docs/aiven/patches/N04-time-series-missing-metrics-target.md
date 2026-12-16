---
description: 'Dropped: null check for a missing TimeSeries metrics target on ATTACH; upstream removed the check that dereferenced it'
sidebarTitle: 'N04: Missing TimeSeries metrics target (dropped)'
slug: '/aiven/patches/N04-time-series-missing-metrics-target'
title: 'Patch N04: Do not dereference a missing TimeSeries metrics target on ATTACH (dropped)'
doc_type: 'reference'
aiven_identity: 'N04'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch N04 — Do not dereference a missing TimeSeries metrics target on ATTACH (dropped) {#patch-N04-time-series-missing-metrics-target}

## Summary {#summary}

On 26.3 the `StorageTimeSeries` constructor checked that an external `METRICS` table had no
`LowCardinality` columns. It looked the table up with `tryGetTable(...)->getInMemoryMetadataPtr()` without a
null check, so the server crashed on startup or replica recovery when the target was missing. N04 skipped the
check on `ATTACH` and added the null check. Upstream removed the check itself before 26.8, so there is
nothing left to fix.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | `df489c6c1bc` (cherry-pick of `56c7c8743dc`) | new; gate on `mode < ATTACH` and null-check; test `test_aiven_time_series_recovery` |
| 26.8 | `patch-drop(N04)` | dropped, `irrelevant-by-upstream` |

## Background (ClickHouse) {#background}

Upstream `63aeaea7e6c` ("Remove check for low cardinality in the metrics table because it works now",
part of [#99083](https://github.com/ClickHouse/ClickHouse/pull/99083), merge `d7cc235dda8`) removed the
`LowCardinality` check. On 26.8 the constructor builds its targets in `buildTargets` from table ids only and
does not look the external tables up.

## Problem {#problem}

Dropping the external metrics table and restarting the server crashed 26.3 with `SIGSEGV` while the
`TimeSeries` table was loaded.

## Decisions {#decisions}

### Drop the patch {#decision-drop}

- **Chosen:** do not carry it. The code it guarded is gone.
- **Rejected:** porting `test_aiven_time_series_recovery` alone. The scenario was run by hand instead (below);
  upstream has no code path left that would regress into this crash.

## Customer impact {#customer-impact}

None. A `TimeSeries` table whose external target is gone still loads; queries on it fail with a normal error.

## Tests {#tests}

- **Paths:** none carried.
- **Proves:** the 26.3 test scenario does not crash 26.8.
- **Run:** the steps of `test_aiven_time_series_recovery` by hand: create `DATA`, `TAGS` (with
  `allow_dimensions_outside_sorting_key = 1`, which 26.8 needs for that table) and `METRICS` tables and a
  `TimeSeries` table over them, drop the metrics table, restart.
- **Evidence:** on the EA parent build and on the lane build the server restarts with no `Received signal`
  in the log, the `TimeSeries` table is listed, `system.columns` works on it, and
  `timeSeriesMetrics(...)` fails with an error instead of crashing.

## Retirement {#retirement}

Retired with this drop.
