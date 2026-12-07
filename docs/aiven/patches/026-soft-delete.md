---
description: 'Object storage disks with soft_delete record removed blobs in a local marker store instead of deleting them'
sidebarTitle: '026: soft delete on object storage disks'
slug: '/aiven/patches/026-soft-delete'
title: 'Patch 026: soft delete on object storage disks'
doc_type: 'reference'
aiven_identity: '026'
aiven_absorbs: []
aiven_changelog_category: 'New Feature'
aiven_settings: ['soft_delete', 'soft_delete_markers_path', 'soft_delete_merge_threshold_rows']
---

# Patch 026 — soft delete on object storage disks {#patch-026-soft-delete}

## Summary {#summary}

An object storage disk with `soft_delete = 1` never deletes a blob. A removal records the blob key
in a local marker store, and the backup system decides later which blobs no backup references and
deletes them. Aiven carries it because backups of tiered storage reference the blobs the service
already has instead of copying them: a blob that ClickHouse no longer needs can still belong to a
kept backup. The managed configuration sets the flag on the tiered storage disk from 26.3 on.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `backup` disk type, a wrapper disk on top of the object storage disk | original carry |
| 26.3 | `patch-port(026)` and `patch-fix(026)` for the wrapper, then its replacement by the `soft_delete` flag, the compact marker store and the `fromDisk` check | the wrapper could not stop every deletion and was retired on 26.3 |
| 26.8 | `patch-port(026)`: the final 26.3 shape only | the wrapper and its fixes are not ported |

## Background (ClickHouse) {#background}

A `DiskObjectStorage` keeps file metadata locally and the data as blobs in an object storage. Since
26.3 a disk can have several locations; an `ObjectStorageRouter` hands the object storage of a
location to every consumer: transactions, the background `BlobKillerThread` that drains deferred
removals, the `BlobCopierThread` and metadata storages such as `plain_rewritable` that remove
objects themselves. Upstream has no way to keep a removed blob.

## Component tour {#component-tour}

- **`SoftDeleteObjectStorage`** (`Disks/DiskObjectStorage/ObjectStorages/SoftDelete/`). A decorator
  of the object storage. Removals add the keys to the marker store; `exists`, `listObjects` and
  `iterate` hide them; everything else is forwarded. A background task merges the store and moves
  per-key marker files of earlier versions into it.
- **`SoftDeleteMarkerStore`** (same directory). Fixed-width records `key | u32 deleted_at` in
  `<soft_delete_markers_path>/store/`: an append-only `delta.log`, a sorted `main.dat` searched
  through `mmap`, and `delta.merging` during a merge. Every file starts with the magic `CHSDMK01`
  and the key width. A `flock` keeps a second process out.
- **`RegisterDiskObjectStorage`** (`Disks/DiskObjectStorage/`). Wraps the object storage as it is
  created, before the router exists, and rejects the configurations below.
- **`DiskFactory::create`** (`Disks/`). Rejects `soft_delete` on every disk type whose creator does
  not read it.
- **`fromDisk`** of the S3 and Azure table engines (`Storages/ObjectStorage/{S3,Azure}/Configuration.cpp`).
  Refuses a disk whose object storage is not a plain S3 or Azure storage.

## Problem {#problem}

Without the patch, ClickHouse deletes a blob as soon as no part references it. A backup that still
references the blob can no longer be restored. On 26.8 without the patch, the `soft_delete` key in
the managed configuration is ignored.

## Decisions {#decisions}

### Decorate at construction {#decision-construction}

- **Chosen:** wrap the object storage in `RegisterDiskObjectStorage`, so no component of the disk
  holds the undecorated storage.
- **Rejected:** the `backup` wrapper disk of 25.8. It wrapped a finished disk whose raw object
  storage was already held by the inner disk, its blob killer and copier, and by metadata storages,
  so blobs were still deleted.

### Reject what cannot soft-delete {#decision-reject}

- **Chosen:** `BAD_ARGUMENTS` for `soft_delete` on a non object storage disk (for example `cache` or
  `encrypted`), on a disk with several locations, with `key_template`, and with a `metadata_type`
  other than `local`.
- **Why `local` only:** `plain` and `plain_rewritable` derive blob keys from file
  paths. A key can be removed and written again, and its marker would then hide the new blob. Only
  `local` metadata gives every blob a fresh random key.

### Keep the marker store of a query-defined disk under the disks directory {#decision-query-disk}

- **Chosen:** a disk defined in a query with `disk(...)` cannot set `soft_delete_markers_path`, and its
  default path must stay under `<path>/disks/`; otherwise `BAD_ARGUMENTS`.
- **Why:** the disk opens the store and moves old marker files into it at that path, so only the
  server configuration chooses where that happens.

### Fail when the marker store cannot be opened {#decision-fail-closed}

- **Chosen:** creating the disk throws.
- **Rejected:** continuing with one marker file per blob. The keys already in the store would read
  as existing again.

### Keep the decorator out of `getUnderlying` {#decision-get-underlying}

- **Chosen:** `SoftDeleteObjectStorage` does not override `getUnderlying`, and `fromDisk` throws
  `BAD_ARGUMENTS` when the unwrapped storage is not a plain S3 or Azure storage.
- **Why:** upstream `fromDisk` unwraps decorators and builds a new client from the inner storage. A
  table built that way would delete blobs of the disk physically.

## Approach {#approach}

The marker store is unchanged from 26.3, so a store written by
26.3 is read by 26.8. `SoftDeleteObjectStorage` follows the 26.8 interface: it forwards
`prepareRead` (reads go straight to the inner storage), `readSmallObjectAndGetObjectMetadata`,
`getDiskName`, `getRootPrefix`, `supportsObjectGenerationComparison`, the Azure connection
parameters and the credential refresh hooks. Disk types are registered through one helper that also
marks them soft-delete capable.

## Concept {#concept}

To stop an effect, intercept it where the capability is created, not where it is used. Once a raw
handle has been handed out, a wrapper added later cannot reach it.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- `IObjectStorage` gained `prepareRead`, `getUnderlying`, the `readObject` arguments
  `use_external_buffer` and `restrict_seek`, `getAzureBlobStorageConnectionParams` and the
  credential refresh hooks.
- Upstream `fromDisk` unwraps decorators through `getUnderlying` (#89300).
- `DiskFactory::registerDiskType` takes the documentation of the type.
- The 26.3 `supportsLayers` hook and its `MergeTreeData::loadDataParts` change belonged to the
  wrapper and are not ported; `DiskEncrypted::supportsCache` already covers an encrypted disk on top
  of a cache.

## Customer impact {#customer-impact}

- **Who:** services with tiered storage.
- **What they see:** nothing in SQL. Dropped and merged data is gone from ClickHouse as before; the
  blobs stay in the bucket until the backup system deletes them.
- **Also:** a misconfigured `soft_delete` fails at startup or at `CREATE TABLE` instead of being
  ignored.

## Security review {#security-review}

The patch must not open a path that deletes blobs of the disk physically. Every consumer of the
disk gets the decorated storage, and the only API that exposes an inner storage (`getUnderlying`)
is closed for this decorator. The marker store lives in the server data directory with the
permissions of the server.

## Tests {#tests}

- **Paths:** `tests/integration/test_aiven_soft_delete/` (local object storage),
  `tests/integration/test_aiven_soft_delete_object_storage/` (S3 and Azure),
  `tests/integration/test_aiven_soft_delete_zero_copy/` (two replicas with zero-copy replication on S3),
  `src/Disks/tests/gtest_soft_delete_marker_store.cpp`.
- **Proves:**
  - for `DROP TABLE`, `DROP DATABASE`, `TRUNCATE`, `DROP PARTITION`, `DROP DETACHED PARTITION`, merges,
    `ALTER DELETE`, `ALTER UPDATE`, `DROP COLUMN`, lightweight `DELETE`, TTL, `REPLACE PARTITION`,
    `UNFREEZE`, `MOVE PARTITION` to another disk and a removal after `SYSTEM RELOAD CONFIG`, the
    orphaned keys are in the marker store, no blob that is still referenced carries a marker, and no
    blob that existed before is gone;
  - blobs shared by two tables (`ATTACH PARTITION FROM`) or by two replicas (zero-copy) are marked only
    by the last table or replica that releases them;
  - the tiered stack (encrypted on top of a cache) on local storage, S3 and Azure;
  - the store keeps its format and default path across a restart, and per-key marker files of
    earlier versions move into it, except keys of another width;
  - a corrupt store header, or two disks on one markers path, stop the server from starting;
  - the rejected configurations, including a query-defined disk that sets the markers path or whose
    name leaves the disks directory, fail with `BAD_ARGUMENTS` and create nothing.
- **Run:** `python -m ci.praktika run "integration" --test test_aiven_soft_delete test_aiven_soft_delete_object_storage test_aiven_soft_delete_zero_copy --path "$PWD/build/programs/clickhouse"`
- **Evidence (2026-12-07):** without the patch all 35 cases fail: every removal path, including the
  tiered stack on S3 and Azure and both zero-copy cases, fails with `blobs were physically deleted`
  or unmarked blobs, the data lake functions reach the Iceberg metadata, the rejected
  configurations are accepted, and the server starts with a corrupt or shared store. With the patch
  all 35 pass, and the 5 marker store gtests pass.

## Rollback {#rollback}

- **Revert:** not supported (forward compatibility only).
- **Persistent state:** the marker store under `soft_delete_markers_path`.
- **Disable without rebuild:** remove `soft_delete` from the disk; blobs are then deleted again.

## Retirement {#retirement}

When the backup system no longer references blobs of the service, or upstream offers deferred
deletion with an external owner.
