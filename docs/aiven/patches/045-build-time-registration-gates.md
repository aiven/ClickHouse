---
description: 'CMake options that compile out individual dictionary sources, table engines, table functions and features such as executable UDFs, BACKUP and inline custom disks'
sidebarTitle: '045: Build-time gates'
slug: '/aiven/patches/045-build-time-registration-gates'
title: 'Patch 045: Build-time registration gates'
doc_type: 'reference'
aiven_identity: '045'
aiven_absorbs: ['051', '052', '070', '071', '075', 'N01', 'N06']
aiven_changelog_category: 'Build/Testing/Packaging Improvement'
aiven_settings: []
---

# Patch 045 — Build-time registration gates {#patch-045-build-time-registration-gates}

## Summary {#summary}

The patch adds 55 `REGISTER_*` CMake options. Each one compiles out one dictionary source, the SSD
cache layout, one table or database engine (or a small family), one table function, or one feature
that is not a single registry entry:
- WebAssembly UDFs;
- executable UDFs;
- `BACKUP`/`RESTORE`, together with the `Backup` database engine;
- inline custom disks.

Every option defaults to `ON`, so a default build behaves as upstream. A package turns a gate off with
`-DREGISTER_<NAME>=0`. A gated engine, function or source is not registered at all, so a query that
names it fails with the usual "unknown" error. A gated feature throws `SUPPORT_IS_DISABLED`. Aiven
carries this patch so that the service binary does not contain doors to the local filesystem, local
processes or arbitrary network endpoints. Removing the code is more robust than restricting it with
settings or grants.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `1b1ecc216dd` (dictionary sources), `f995991828d` (engines and functions), `37033cae5fe` (newer engines and functions) | original carry |
| 26.3 | `patch-port(045)`, `patch-port(051)`, `patch-port(052)`, `patch-port(070)`, `patch-port(071)`, `patch-port(075)` (YTsaurus and ArrowFlight), `patch-new(N01)` (WebAssembly UDFs), `patch-new(N06)` (`BACKUP`, custom disks, executable UDFs) | eight patches |
| 26.8.34.13 | `patch-port(045,051,052,070,071,075,N01,N06)`, one commit | `still-needed-but-rewrite`: merged into one patch; the new doors (`Remote` table and database engines, `filesystem`, executable UDF drivers) are gated; dead flags dropped |

## Background (ClickHouse) {#background}

- **Registries.** `registerStorages`, `registerDatabases`, `registerTableFunctions` and
  `registerDictionaries` add every engine, table function and dictionary source to a factory at
  startup. A name that is not in the factory is unknown to SQL: `UNKNOWN_STORAGE`, "Unknown database
  engine", `UNKNOWN_FUNCTION`, or "Unknown dictionary source type".
- **Generated configuration headers.** `src/configure_config.cmake` turns CMake variables into
  defines through `configure_file` and `#cmakedefine01`. `#cmakedefine01` always defines the macro,
  to `0` or `1`. With `-Wundef` a missing include is a compile error rather than a silent `0`.
- **`system.build_options`.** It is generated from `StorageSystemBuildOptions.cpp.in` and lists the
  CMake values the binary was built with.

## Component tour {#component-tour}

- `src/configure_config.cmake`: the `REGISTER_*` options.
- `src/Common/config_register.h.in`: the `#cmakedefine01` lines, generated to `config_register.h`.
- `src/Storages/registerStorages.cpp`, `src/Storages/StorageDistributed.cpp`,
  `src/Storages/ObjectStorage/registerStorageObjectStorage.cpp`: engine gates.
- `src/Databases/DatabaseRemote.cpp`, `src/Databases/registerDatabases.cpp`: database engine gates.
- `src/TableFunctions/registerTableFunctions.cpp`, `src/TableFunctions/TableFunctionRemote.cpp`:
  table function gates.
- `src/Dictionaries/registerDictionaries.cpp`, `src/Dictionaries/registerCacheDictionaries.cpp`:
  dictionary source and SSD layout gates.
- `src/Interpreters/Context.cpp`, `src/Interpreters/InterpreterCreateFunctionQuery.cpp`: executable
  and WebAssembly UDF gates.
- `src/Backups/BackupsWorker.cpp`, `src/Disks/DiskFromAST.cpp`: `BACKUP`/`RESTORE` and custom disk
  gates.
- `src/Storages/System/StorageSystemBuildOptions.cpp.in`: exposes the gates.

## Problem {#problem}

Upstream registers every engine, table function and dictionary source that the build supports. Some
of them read local files (`File`, `file`, `filesystem`, the `file` source), start local processes
(`Executable`, executable UDFs and their drivers), or connect to an arbitrary address chosen in the
query (`remote`, the `Remote` table and database engines, `Redis`, `MongoDB`, `ODBC`, ...). Access control can restrict them, but
every new upstream entry is available until someone notices it.

## Decisions {#decisions}

### One patch for the family {#decision-one-patch}

- **Chosen:** one commit with all 55 options.
- **Why:** the eight 26.3 patches all edit the same option block, the same registries and the same
  package flag list. Most of them were follow-ups that added flags for engines introduced in later
  releases.
- **Rung:** 4, build-time change in the fork.

### A separate generated header {#decision-header}

- **Chosen:** the defines live in `config_register.h`, not in `config.h`.
- **Why:** `config.h` is included almost everywhere, so changing a gate would rebuild most of the
  tree. With a separate header only the dozen files that use a gate are recompiled.

### Expose the gates in `system.build_options` {#decision-build-options}

- **Chosen:** every option appears in `system.build_options`.
- **Why:** an operator can see which doors a binary has, and one functional test can check both a
  default and a gated build against the same reference.

### Gate the new 26.8 doors {#decision-new-doors}

- **`Remote` table engine:** 26.8 registers `Remote` as an alias of `Distributed` that takes the
  address in the engine arguments, which is the engine form of `remote()`. It is gated with
  `REGISTER_REMOTE_TABLE_ENGINE`. `RemoteSecure` stays, like `remoteSecure`.
- **`Remote` database engine:** it creates a `Distributed` table over the given addresses for every
  table of the remote database, which is another form of `remote()`. It is gated with
  `REGISTER_REMOTE_DATABASE_ENGINE`; `RemoteSecure` stays.
- **`Backup` database engine:** it attaches an existing backup as a read-only database. It reads
  backups like `RESTORE` does, so it is gated with `REGISTER_BACKUP_RESTORE`.
- **`filesystem` table function:** it lists files and their content under the user files
  directory. It is gated with `REGISTER_FILESYSTEM_FUNCTION`.
- **Executable UDF drivers:** `CREATE FUNCTION ... ENGINE = <driver>()` writes a definition that the
  executable UDF loader picks up from a directory. It is folded into `REGISTER_EXECUTABLE_UDF`. With
  the gate off, no configuration repository is registered for either source, the driver registry
  stays empty, and a driver `CREATE FUNCTION` throws `SUPPORT_IS_DISABLED` whatever
  `allow_experimental_executable_udf_drivers` says.
- **Covered by existing gates:** the `Filesystem` database engine creates its tables through the
  `file` table function, so `REGISTER_FILE_FUNCTION` closes it as well.
- **Not gated:** `QueryRunner`, `BigQuery`, `Paimon`, `eval`, `mergeTreeCodecBlockCounts` and
  `NaiveBayes`. They do not open new access to the host or to arbitrary endpoints beyond what the
  existing gates and access control already cover.

### Drop dead flags {#decision-dead-flags}

- **Dropped:** `REGISTER_EXTERNAL_DISTRIBUTED_TABLE_ENGINE` (the engine no longer exists upstream),
  `REGISTER_S3_TABLE_ENGINE`, `REGISTER_S3_FUNCTION`, `REGISTER_AZURE_BLOB_FUNCTION` and
  `REGISTER_HDFS_FUNCTION` (no code read them), and `REGISTER_DICTIONARY_SOURCE_LIBRARY` (the source
  was removed upstream).
- **Rewired:** `REGISTER_ARROWFLIGHT_FUNCTION` now gates the `arrowFlight` table function. Before,
  the function was gated by the engine flag.

## Approach {#approach}

- Each `REGISTER_*` option wraps its registration call, together with any static helper that only
  that call uses, in `#if REGISTER_<NAME>`. If the gated code also needs an optional library, the
  condition is `USE_<LIB> && REGISTER_<NAME>`.
- The feature gates keep the entry point and throw `SUPPORT_IS_DISABLED`:
  - `BackupsWorker::start`;
  - `createCustomDisk`;
  - the driver branch of `CREATE FUNCTION`.
- With executable UDFs or WebAssembly UDFs gated off, `Context` skips their loaders. The loaders are
  `loadOrReloadUserDefinedExecutableFunctions`, `loadUserDefinedExecutableFunctionDrivers` and
  `initWasmModuleManager`.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- The 26.3 commits do not apply: the registries were reordered, and `Paimon` and `Hudi` moved next to
  `Iceberg` and `S3Queue`. They are split out of those gates and stay registered.
- 26.8 adds the `Remote` table and database engines, the `filesystem` function and executable UDF
  drivers; see
  [the new doors](#decision-new-doors).
- The library dictionary source and the external distributed engine are gone upstream, and their
  flags are dropped.

## Downstream contract {#downstream-contract}

- The package build passes `-DREGISTER_<NAME>=0` for every gate that the service closes.
- An option that is removed or renamed in a later uplift must be removed from the package flag list
  in the same uplift, because CMake ignores an unknown `-D` value without failing.
- Every uplift diffs `system.table_engines`, `system.database_engines`, `system.table_functions`
  and the dictionary sources
  of a default and a gated build. A new upstream entry is open until a gate is added for it.

## Customer impact {#customer-impact}

- **Who:** users of a gated engine, function, dictionary source or feature.
- **What they see:** the usual "unknown" error for a gated name, `SUPPORT_IS_DISABLED` for a gated
  feature.
- **Example:**

```text
SELECT * FROM filesystem('');
Before: the file list
After:  Code: 46. ... Unknown table function filesystem. (UNKNOWN_FUNCTION)
```

## Security review {#security-review}

- **Threat model:** an authenticated user with `CREATE` or `SELECT` privileges who tries to reach
  the host filesystem, start a process, or connect to an endpoint of their choice.
- **Ways in:**

| Path | Before | After (gate off) |
|---|---|---|
| Local file engines, functions and sources | registered | unknown |
| `Executable` engines, function, sources, UDFs and drivers | registered | unknown or `SUPPORT_IS_DISABLED` |
| `remote()`, the `Remote` table and database engines | registered | unknown; `remoteSecure` and `RemoteSecure` stay |
| Inline custom disks, `BACKUP`/`RESTORE` | available | `SUPPORT_IS_DISABLED` |
| `Backup` database engine | registered | unknown |

- **Default:** every gate is open (`ON`); a gate closes only in a package that passes `=0`.
- **Persistent state:** none. A table whose engine is gated fails to load on startup, so a gate must
  not be closed on a service that has such tables.

## Tests {#tests}

- `aiven_045_register_gates`: reads each gate from `system.build_options`. For each table engine,
  database engine and table function it checks that the name is registered when the gate is on and missing when it is off. For
  each dictionary source, the SSD layout, `BACKUP`, inline custom disks and executable UDF drivers it
  checks that the query fails with the gate error when the gate is off, and with a different error
  or none when it is on. It also checks that the `RemoteSecure` table and database engines,
  `remoteSecure`, `cluster` and `clusterAllReplicas` stay registered. The reference is the same for a default and a gated build.
- Not covered by the functional test:
  - the WebAssembly UDF gate;
  - the configuration-file path of executable UDFs.

  Under the default test configuration neither one differs between the two builds. They are
  verified by the gated build compiling without their loaders, and by a staging check of the
  managed service.

### Evidence {#evidence}

Local Debug build, aarch64, 2026-12-11.

- **Parent:** `aiven_045_register_gates` fails, because the parent has no `REGISTER_*` rows in
  `system.build_options`.
- **Patched, all options on:**
  - `aiven_045_register_gates` passes;
  - every gate shows `1`;
  - the related upstream tests give the same result per test as on the parent:
    `03286_backup_to_memory`, `03286_backup_to_null`, `04241_executable_udf_driver`,
    `04242_executable_udf_driver_errors`, `04201_filesystem_symlink_cycle`,
    `05217_custom_disk_local_path_alter`, the SSD cache dictionary tests and the shard tests that
    use `remote()`. Several of them need the full test configuration (test clusters, an S3 disk, the
    UDF driver directory) and fail on both binaries locally; CI runs them with that configuration.
- **Patched, package flags:**
  - `aiven_045_register_gates` passes with the same reference;
  - 37 gates show `0`;
  - compared with the all-on build, these are missing:
    - engines `ArrowFlight`, `Executable`, `ExecutablePool`, `File`, `FileLog`, `JDBC`, `Log`,
      `MongoDB`, `NATS`, `ODBC`, `Redis`, `Remote`, `StripeLog`, `TinyLog` and `YTsaurus`;
    - database engines `Remote` and `Backup`;
    - table functions `arrowFlight` (and its alias `arrowflight`), `executable`, `file`, `fileCluster`, `filesystem`, `hive`,
      `jdbc`, `mongodb`, `odbc`, `redis`, `remote` and `ytsaurus`.

## Rollback {#rollback}

- **Revert:** safe for a default build. For a gated package, re-opening a gate is a packaging change.

## Retirement {#retirement}

Retire if upstream offers a supported way to compile out or disable individual registry entries.
