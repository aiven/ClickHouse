---
description: 'Dropped: TimeSeries external targets as referential dependencies, a backport of upstream PR 108388 that 26.8 already contains'
sidebarTitle: 'N03: TimeSeries referential dependencies (dropped)'
slug: '/aiven/patches/N03-time-series-referential-dependencies'
title: 'Patch N03: Register TimeSeries external targets as referential dependencies (dropped)'
doc_type: 'reference'
aiven_identity: 'N03'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch N03 — Register TimeSeries external targets as referential dependencies (dropped) {#patch-N03-time-series-referential-dependencies}

## Summary {#summary}

A `TimeSeries` table can point at external `DATA`, `TAGS` and `METRICS` tables. On 26.3 those tables were
not recorded as dependencies of the `TimeSeries` table, so replica recovery could create both at once and a
target could be dropped while still in use. N03 was a backport of upstream
[#108388](https://github.com/ClickHouse/ClickHouse/pull/108388). 26.8 contains that PR, so the patch is not
carried.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | `9bb4a145c28` (cherry-pick of `f05c455539e`) | new; backport of #108388 with `Kind::Samples` renamed to `Kind::Data`, test renamed to `04410` |
| 26.8 | `patch-drop(N03)` | dropped, `irrelevant-by-upstream` |

## Background (ClickHouse) {#background}

`DDLDependencyVisitor` records which tables a `CREATE` depends on. The dependency graph orders table
creation in `DatabaseReplicated::recoverLostReplica` and, with `check_referential_table_dependencies = 1`,
blocks `DROP` of a table something still references.

## Problem {#problem}

On 26.3 external `TimeSeries` targets were missing from the graph: recovery could race the `TimeSeries`
constructor against a target that did not exist yet, and a target could be dropped from under its
`TimeSeries` table.

## Decisions {#decisions}

### Drop the patch {#decision-drop}

- **Chosen:** do not carry it. Upstream #108388 (merge `34efeff34c3`) is in the 26.8 base:
  `DDLDependencyVisitor::visitCreateQuery` handles `Samples`, `Tags` and `Metrics` targets. Upstream
  [#115944](https://github.com/ClickHouse/ClickHouse/pull/115944) (merge `f377c044bbe`) adds the
  `RECENT SAMPLES` target, which 26.3 does not have.
- **Rejected:** porting the 26.3 commit. It is the same change, and the test would duplicate upstream's
  `04409_time_series_referential_dependencies`.

## Customer impact {#customer-impact}

None. The behaviour is the same as on 26.3 with the patch.

## Tests {#tests}

- **Paths:** `tests/queries/0_stateless/04409_time_series_referential_dependencies.sql` (upstream).
- **Proves:** each external target is protected from `DROP` while the `TimeSeries` table exists.
- **Run:** `tests/clickhouse-test 04409_time_series_referential_dependencies`.
- **Evidence:** passes on the 26.8 lane build.

## Retirement {#retirement}

Retired with this drop.
