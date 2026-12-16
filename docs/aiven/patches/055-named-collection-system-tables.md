---
description: 'Dossier for the Aiven patch that adds a named_collection column to system.tables'
sidebarTitle: '055: system.tables.named_collection'
slug: '/aiven/patches/055-named-collection-system-tables'
title: 'Patch 055: named_collection column in system.tables'
doc_type: 'reference'
aiven_identity: '055'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 055 — named_collection column in system.tables {#patch-055-named-collection-system-tables}

## Summary {#summary}

`system.tables` gets a `named_collection` column: the name of the named collection a table was
created from (`ENGINE = MySQL(nc)`, `PostgreSQL(nc)`, `S3(nc)`, ...), empty otherwise. The control
plane uses it to find the tables that depend on the collections it manages. Like `engine_full`
it is empty for users without `CREATE TABLE` on the table (patch `011`).

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `d6d957fd418` (Tilman Moeller, Aliaksei Khatskevich) | original |
| 26.3 | `patch-port(055)` `2af0f8e858d`; `patch-fix(055)` `9eb786c5de7` | port; the fix dropped a duplicate `NamedCollection::getName` |
| 26.8 | `patch-port(055)` | `still-needed-but-rewrite`: smaller mechanism, visibility gated by `011`, more engines |

## Background (ClickHouse) {#background}

Storages read a named collection once, at creation, and keep only the values; the name is
lost. `system.tables` (`src/Storages/System/StorageSystemTables.cpp`) renders one row per table.
Aiven `011` empties `create_table_query`, `engine_full` and `as_select` there for users without
`CREATE TABLE`, because the engine clause may carry infrastructure details.

## Problem {#problem}

Without the name the control plane cannot tell which tables use a collection, e.g. before
changing or dropping it.

## Decisions {#decisions}

### A virtual on IStorage {#decision-virtual}

- **Chosen:** `IStorage::getNamedCollection()` returns `nullopt`; the storages that keep the name
  override it. MySQL and PostgreSQL store it from their configuration; object storages take it
  from `StorageObjectStorageConfiguration`, set once in its shared `initialize`.
- **Rejected:** 26.3's extra `IStorage` constructor argument and member, which touched about 25
  constructors that pass `nullopt`.

### Gate it like engine_full {#decision-gate}

- **Chosen:** the value needs what `engine_full` needs under `011`: `SHOW TABLES` plus
  `CREATE TABLE` on the table (and on an alias's target).
- **Rejected:** showing it to everyone, as on 26.3: it names part of the engine clause that `011`
  hides. Operators have the privilege.

### Rung {#decision-rung}

Edit to upstream code (rung 5); a generic observability addition, upstream candidate (rung 2).

## Approach {#approach}

- `IStorage::getNamedCollection()`, overridden by `StorageMySQL`, `StoragePostgreSQL`,
  `StorageObjectStorage` and `StorageObjectStorageQueue`.
- `processNamedCollectionResult` of MySQL and PostgreSQL record the name in their
  `Configuration`; the engine registration and the `mysql`/`postgresql` table functions pass it
  to the storage.
- `StorageObjectStorageConfiguration::initialize` records the name after `fromNamedCollection`
  (S3, Azure, HDFS, local, web, data lakes).
- The column is the last of `system.tables`; temporary tables get the default.

## Concept {#concept}

A table that reads its connection from a named collection depends on it; that dependency should
be visible.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- 26.8 has `NamedCollection::getName` upstream; 26.3's addition is gone.
- MySQL and PostgreSQL configurations changed (TLS, `TableNameOrQuery`); object storage builds
  every configuration through one `initialize`, so all object storages are covered instead of S3
  and Azure only.
- New: the `011` gate, which is in the base now.

## Customer impact {#customer-impact}

- `SELECT name, named_collection FROM system.tables` shows the collection for tables from a
  collection, to users with `CREATE TABLE`; empty for others.
- Upstream test `02117_show_create_table_system` lists the new column (reference updated).
- Collections used by other engines (Kafka, URL, MongoDB, ...) are not shown, as before.

```sql
CREATE TABLE t (a UInt64) ENGINE = MySQL(nc);
SELECT named_collection FROM system.tables WHERE name = 't';
-- Before: Code: 47. Unknown expression identifier `named_collection`.
-- After:  nc   (empty without CREATE TABLE on t)
```

## Security review {#security-review}

The column exposes a collection name, which is part of the engine clause; it carries the same
privilege as `engine_full` (`011`). The collection's contents are not exposed.

## Tests {#tests}

- **Paths:** `tests/queries/0_stateless/aiven_055_named_collection_system_tables.sh`,
  `tests/queries/0_stateless/02117_show_create_table_system.reference`
- **Proves:** MySQL, PostgreSQL and S3 tables from collections show the collection name, a
  MergeTree table shows nothing; a user with `CREATE TABLE` sees the names, one without sees empty
  values.
- **Run:** `./tests/clickhouse-test aiven_055_named_collection_system_tables 02117_show_create_table_system`
- **Evidence:** local arm64 debug build, 2026-12-01: both pass, with `aiven_011_*` and
  `aiven_035_*`; on the parent build the new test fails (no such column).

## Rollback {#rollback}

- **Revert:** the column disappears; queries that select it fail.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream exposing table-to-collection dependencies, or the control plane tracking them itself.
