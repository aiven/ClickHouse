---
description: 'A CMake option that removes the disk setting of data lake engines, table functions and catalog databases, independently of the server configuration'
sidebarTitle: 'N09: Data lake disk setting gate'
slug: '/aiven/patches/N09-data-lake-disk-setting-gate'
title: 'Patch N09: Build-time gate for the data lake disk setting'
doc_type: 'reference'
aiven_identity: 'N09'
aiven_absorbs: []
aiven_changelog_category: 'Build/Testing/Packaging Improvement'
aiven_settings: []
---

# Patch N09 — Build-time gate for the data lake disk setting {#patch-n09-data-lake-disk-setting-gate}

## Summary {#summary}

The patch adds the CMake option `REGISTER_DATA_LAKE_DISK_SETTING`. It defaults to `ON`, so a default build
behaves as upstream. With `-DREGISTER_DATA_LAKE_DISK_SETTING=0`, the `disk` setting throws
`SUPPORT_IS_DISABLED` wherever it is set:
- data lake table engines (`Iceberg`, `DeltaLake`, `Paimon` and their variants);
- data lake table functions, including the cluster variants;
- `DataLakeCatalog` databases.

The `disk` setting points a data lake at a server disk and reads and writes that disk's raw object
storage with the disk's credentials, bypassing the disk's metadata. Upstream already limits it with
the `allowed_disks_for_table_engines` server setting, which allows no disk by default. Aiven carries
this patch as a second layer: the managed disks stay out of reach even if that server setting is
changed.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | `patch-new(N09)` | new patch |
| 26.8.34.13 | `patch-port(N09)` | `still-needed-but-rewrite`: also rejects the setting on catalog databases at `CREATE` and `ALTER`; the define moves to `config_register.h` |

## Background (ClickHouse) {#background}

- **`disk` setting.** `SETTINGS disk = '<name>'` on a data lake engine or table function builds the
  configuration from the disk (`fromDisk`) and uses the disk's object storage client directly.
- **`allowed_disks_for_table_engines`.** A server setting with a comma-separated list of disks.
  `DataLakeConfiguration::fromDisk` refuses any disk not in the list. The default is empty, so no
  disk is allowed.
- **`DataLakeStorageSettings`.** The settings object of every data lake engine, table function and
  catalog table. It is filled only through `loadFromQuery`, `loadFromSettingsChanges` and
  `deserialize`.
- **`DatabaseDataLakeSettings`.** The settings of a `DataLakeCatalog` database. They include every data
  lake storage setting, and the database passes them to each of its tables.

## Component tour {#component-tour}

- `src/configure_config.cmake`, `src/Common/config_register.h.in`: the option and its define.
- `src/Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.cpp`: the check for engines, table
  functions and catalog tables.
- `src/Databases/DataLake/DatabaseDataLakeSettings.cpp`: the check for catalog databases.
- `src/Storages/System/StorageSystemBuildOptions.cpp.in`: exposes the option.

## Problem {#problem}

With the `disk` setting a query can read and write the raw objects of a server disk, whatever the
disk's metadata says. Only the `allowed_disks_for_table_engines` server setting stops this. A
deployment whose disks hold data the user must not reach directly, such as tiered storage, needs the
setting gone regardless of how that server setting is configured.

## Decisions {#decisions}

### Check where settings are loaded {#decision-loader}

- **Chosen:** check in the three methods that fill `DataLakeStorageSettings`.
- **Rejected:** checking each reader of `disk`. 26.8 reads it in about fifteen engine registrations,
  in `TableFunctionObjectStorage` and in `StorageObjectStorageConfiguration`, and every new data lake
  engine adds another reader. A new engine still has to load its settings through one of the three
  methods.
- **Rung:** 3, build-time gate.

### Reject catalog databases at `CREATE` and `ALTER`, not on `ATTACH` {#decision-catalog}

- **Chosen:** `CREATE DATABASE ... ENGINE = DataLakeCatalog(...) SETTINGS disk = ...` and
  `ALTER DATABASE ... MODIFY SETTING disk = ...` fail. An existing database still attaches, and each
  of its tables is refused when it is loaded.
- **Why:** upstream does not validate `disk` when a catalog database is created, so such a database
  can exist. A database that fails to attach would stop the server from starting; upstream validates
  `auth_header` on `CREATE` only for the same reason.

### Keep it next to the upstream allow-list {#decision-defence-in-depth}

- **Chosen:** keep the patch although the default `allowed_disks_for_table_engines` already refuses
  every disk.
- **Why:** the allow-list is a server setting, so a configuration change opens the managed disks
  again. The gate makes that impossible in the binary.

## Approach {#approach}

- A static `checkDiskSettingAllowed` in `DataLakeStorageSettings.cpp` throws `SUPPORT_IS_DISABLED`
  when the gate is off and `disk` is changed. `loadFromQuery`, `loadFromSettingsChanges` and
  `deserialize` call it after applying their values.
- `DatabaseDataLakeSettings` has the same check in `applyChanges` (`ALTER DATABASE`) and in
  `loadFromQuery` when the query is not an `ATTACH`.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- **The settings classes changed.** The `Impl` structs no longer have named members, so the check uses
  `isChanged("disk")`.
- **New on 26.8:** the `Paimon` engines and functions, and `ALTER DATABASE ... MODIFY SETTING` for
  catalog databases. `Paimon` loads its settings through `DataLakeStorageSettings`, so the existing
  check covers it. The catalog check is new.
- **No `ALTER TABLE` path:** data lake tables still accept only column alters, so `ALTER TABLE ...
  MODIFY SETTING` is not a way in.

## Downstream contract {#downstream-contract}

- The package build passes `-DREGISTER_DATA_LAKE_DISK_SETTING=0`.
- The patch assumes that inline disks are compiled out (`REGISTER_CUSTOM_DISK=0`, patch 045), so
  every disk is one from the server configuration.

## Customer impact {#customer-impact}

- **Who:** users who set `disk` on a data lake engine, table function or catalog database.
- **What they see:** `SUPPORT_IS_DISABLED`. With the default server configuration these queries
  already failed, because no disk was allowed.
- **Example:**

```text
SELECT * FROM icebergLocal('lake/', SETTINGS disk = 'local_disk');
Before: Disk local_disk is not allowed for usage in storage engines ... (BAD_ARGUMENTS)
After:  The `disk` setting of data lake tables is not supported in this build. (SUPPORT_IS_DISABLED)
```

## Security review {#security-review}

- **Threat model:** an authenticated user with `CREATE TABLE`, `CREATE DATABASE` or table function
  privileges who tries to reach a server disk's object storage.
- **Ways in:**

| Path | Upstream (allow-list) | With the gate off |
|---|---|---|
| Data lake engines | refused unless the disk is allowed | refused |
| Data lake table functions, cluster variants | refused unless the disk is allowed | refused |
| `DataLakeCatalog` database | created; tables refused unless the disk is allowed | `CREATE` and `ALTER` refused; tables refused |

- **Default:** open (`ON`); the gate closes only in a package that passes `=0`.
- **Persistent state:** a data lake table that sets `disk` fails to attach on a gated build. A catalog
  database that sets `disk` attaches, and its tables fail to load.

## Tests {#tests}

- `aiven_N09_data_lake_disk_setting`: reads the gate from `system.build_options` and sets
  `disk = 'default'` on the `Iceberg`, `DeltaLake` and `Paimon` engines, the `iceberg`, `deltaLake`,
  `paimonLocal` and `icebergCluster` table functions, and a `DataLakeCatalog` database.
  - **Gate off:** every probe fails with the gate message.
  - **Gate on:** no probe fails with the gate message. Each engine and table function probe fails
    with the upstream allow-list message, because no configuration allows `default`.
  - **Allowed disk:** the probes run again with the first disk listed in
    `allowed_disks_for_table_engines`, if the configuration lists one. With the gate off they must
    still fail with the gate message, which shows that the gate does not depend on the allow-list.

  The reference is the same for a default and a gated build.
- Not covered by the test:
  - a table of an existing catalog database (needs a reachable catalog);
  - `deserialize`, which has no caller in 26.8.

### Evidence {#evidence}

Local Debug build, aarch64, 2026-12-11. Two server configurations: one with no allowed disk, and
one that allows a local disk.

- **Parent:** `aiven_N09_data_lake_disk_setting` fails, because the parent has no
  `REGISTER_DATA_LAKE_DISK_SETTING` row in `system.build_options`.
- **Patched, gate on:** the test passes with both configurations. With the allowed disk, the engines
  and table functions pass the allow-list and fail later on the path.
- **Patched, package flags:** the test passes with both configurations. With the allowed disk, every
  probe fails with the gate message.
- **Existing catalog database:** a `DataLakeCatalog` database with `disk` in its metadata attaches on
  the gated build, and the server starts.
- **Upstream tests:** `04009_iceberg_local_safety_check` passes on the parent and with the patch.

## Rollback {#rollback}

- **Revert:** safe for a default build. For a gated package, re-opening the gate is a packaging change.

## Retirement {#retirement}

Retire if upstream offers a way to remove the `disk` setting that does not depend on the server
configuration.
