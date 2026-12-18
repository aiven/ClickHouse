---
description: 'Allow projections on small background pools when the parent table has valid merge and mutation thresholds'
sidebarTitle: 'N16: Projections on small background pools'
slug: '/aiven/patches/N16-projection-background-pool-validation'
title: 'Patch N16: Allow projections on servers with small background pools'
doc_type: 'reference'
aiven_identity: 'N16'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch N16 — Allow projections on servers with small background pools {#patch-n16-projection-background-pool-validation}

## Summary {#summary}

ClickHouse checks background pool thresholds on the parent `MergeTree` table, not on each
projection. Aiven carries this fix because small services use lower thresholds than the built-in
defaults, which ClickHouse 26.8 incorrectly checked when creating a projection. Users can create
tables with projections and add projections to existing tables without increasing the pool size.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.8 | `patch-new(N16)`, backport of [`68ee1c7470c`](https://github.com/ClickHouse/ClickHouse/commit/68ee1c7470c0c50a870dd9885de5b574d9b4976b) from [#127945](https://github.com/ClickHouse/ClickHouse/pull/127945) | New on this line; restores the 26.3 behaviour |

## Background (ClickHouse) {#background}

A projection stores an alternative ordering or aggregation of the data in each table part.
The parent table merges its projections as part of its own merges. A projection cannot set
the `number_of_free_entries_in_pool_to_*` thresholds that govern merges and mutations.

## Component tour {#component-tour}

- `src/Storages/ProjectionsDescription.cpp`: `ProjectionDescription::getProjectionFromAST`
  validates a new projection definition, including its `WITH SETTINGS` clause.
- `src/Storages/MergeTree/MergeTreeSettings.h` and `MergeTreeSettings.cpp`: `MergeTreeSettings`
  exposes the validation entry points. `MergeTreeSettingsImpl` implements the pool checks and
  the checks shared by tables and projections.

## Problem {#problem}

Since [#101170](https://github.com/ClickHouse/ClickHouse/pull/101170) in 26.6, projection
validation compared built-in thresholds with the server's pool capacity. It did not see lower
values from the server's `merge_tree` section or the parent table's `SETTINGS`.

For example, `background_pool_size = 8` and `background_merges_mutations_concurrency_ratio = 2`
give 16 task slots. The table's mutation threshold of 15 fits. Adding a projection nevertheless
failed with `BAD_ARGUMENTS` because ClickHouse compared the built-in value of 20 with 16.
This also prevented replaying valid table definitions during a restore.

## Decisions {#decisions}

### Validate pool capacity only on the parent table {#decision-parent-table}

- **Chosen:** backport the upstream fix (rung 2). The parent table already validates the
  effective thresholds against the pool it uses.
- **Rejected:** enlarging the pool or raising its concurrency ratio changes scheduling for
  every table just to satisfy a check on unused defaults.
- **Rejected:** initializing projection settings from the server's `merge_tree` section
  still misses overrides supplied only in the parent table's `SETTINGS`.

## Approach {#approach}

`MergeTreeSettings::sanityCheck` keeps all three pool checks, then calls
`sanityCheckWithoutBackgroundPool`. Projections call only the latter after checking the
allowed settings and user constraints. Invalid values such as `index_granularity = 0`
still fail. No pool defaults or configuration files change.

## Concept {#concept}

Validate a shared resource against the effective settings of the object that schedules the work.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-and-applies`

The 26.8.34.13 base still has [#115119](https://github.com/ClickHouse/ClickHouse/issues/115119).
The production changes match upstream. The regression test explicitly passes `--merge_tree=`
to `clickhouse-local` because `MergeTreeSettings::loadFromConfig` checks for the parent key
before reading nested overrides. Without it even a plain table sees the built-in defaults.

## Customer impact {#customer-impact}

As in 26.3, a user with permission to create tables can run the following on a server with
`background_pool_size = 2`, a concurrency ratio of 2 and all three thresholds set to 2 in
`merge_tree`:

```sql
CREATE TABLE t (id UInt64, ts DateTime, PROJECTION by_ts (SELECT id, ts ORDER BY ts)) ENGINE = MergeTree ORDER BY id;
-- Before: BAD_ARGUMENTS (mutation threshold 20 exceeds the pool capacity of 4).
-- After: the table and projection are created.
```

`ALTER TABLE ... ADD PROJECTION` also succeeds. A table whose own thresholds exceed the
explicitly configured capacity still fails with `BAD_ARGUMENTS`.

## Security review {#security-review}

n/a — the patch changes a capacity check, not access rights. The projection settings
allowlist and user constraints still apply, and projections cannot override pool thresholds.

## Tests {#tests}

- **Run:** `./tests/clickhouse-test 05456_projection_settings_sanity_check_server_merge_tree 03715_projection_settings 04068_projection_index_settings`
- **Regression:** `tests/queries/0_stateless/05456_projection_settings_sanity_check_server_merge_tree.sh`
  exercises both server and table overrides, inline projections, `ADD PROJECTION` with and
  without `WITH SETTINGS`, and an insert. A table without lower thresholds must still fail.
- **Evidence (2026-12-18):** both override cases failed on an unpatched 26.8 build and matched
  the upstream reference on a local patched Debug build. The invalid table failed on both.
  The existing `03715` and `04068` tests matched their references.
- **Server check:** at pool sizes 8, 12, 13 and 16 with a concurrency ratio of 2, both forms
  of projection creation succeeded. After inserting two rows, including a null grouping key,
  `system.projection_parts` reported two rows for the added projection.

## Rollback {#rollback}

Reverting introduces no format change and requires no data cleanup. Existing projection
definitions and parts persist. Before rolling back, check whether the previous binary can
recreate those tables from their DDL at the configured pool size. There is no runtime switch.

## Retirement {#retirement}

Drop this backport when the target LTS includes the upstream fix or an equivalent. Verify both
override cases and the invalid-table control on the unpatched target before retiring it.
