---
description: 'FREEZE on object storage disks rewrites each local metadata file once and in place, instead of twice with truncation'
sidebarTitle: 'N07: FREEZE rewrites metadata in place'
slug: '/aiven/patches/N07-freeze-in-place-metadata'
title: 'Patch N07: FREEZE rewrites local metadata in place'
doc_type: 'reference'
aiven_identity: 'N07'
aiven_absorbs: []
aiven_changelog_category: 'Performance Improvement'
aiven_settings: []
---

# Patch N07 — `FREEZE` rewrites local metadata in place {#patch-n07-freeze-in-place-metadata}

## Summary {#summary}

On a disk with local metadata (an object storage disk such as `s3` or `azure_blob_storage`),
`ALTER TABLE ... FREEZE` rewrote every metadata file of a part twice: once to set `read_only`, and
once to increment `ref_count` for the new hardlink. Each rewrite opened the file with `O_TRUNC`.
Truncating a file to zero frees its blocks, which is slow on filesystems mounted with online
`discard`. The patch rewrites each file once, in place, and skips writes that do not change the
content.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | `patch-new(N07)` `ed02efe9b0fd` | new on this line |
| 26.8 | `patch-port(N07)` | `still-needed-and-applies`; three files with shifted context, resolved by the three-way merge |

## Background (ClickHouse) {#background}

On a disk with local metadata, each file of a part is a small text file on the local disk that
lists the remote objects holding its bytes, a `ref_count` (the number of hardlinks to it) and a
`read_only` flag. `FREEZE` hardlinks each file into `shadow/`; the live part and the frozen copy
then share one inode, so a metadata write is visible through both names.

Metadata writes go through `MetadataStorageFromDiskTransaction`, whose operations
(`WriteFileOperation`, `CreateHardlinkOperation`, ...) keep the previous content so a failed
transaction can be undone.

## Component tour {#component-tour}

- **`BackupImpl`** (`Storages/MergeTree/Backup.cpp`). Walks the part and, for `FREEZE`
  (`make_source_readonly`), sets each source file read-only and hardlinks it.
- **`WriteFileOperation`** (`MetadataStorageFromDiskTransactionOperations.cpp`). Writes a metadata
  file and keeps the previous content for `undo`.
- **`CreateHardlinkOperation`** (same file). Increments `ref_count` with a `WriteFileOperation` and
  creates the hardlink.
- **`setReadOnlyAndCreateHardLink`** (new) on `IDisk`, `IDiskTransaction` and
  `IMetadataTransaction`. The default calls `setReadOnly` and `createHardLink`; the local metadata
  transaction and the object storage disk do both in one `CreateHardlinkOperation`.

## Problem {#problem}

A `FREEZE` of a table with many parts wrote each metadata file twice and freed and reallocated its
block each time. With online `discard`, every freed block also issues a discard to the device, so
`FREEZE`, and the backups taken from it, took much longer than the amount of data justifies.

## Decisions {#decisions}

### Rewrite in place on local metadata disks {#decision-in-place}

- **Chosen:** when the metadata disk is a `DiskLocal`, an existing file is opened without
  `O_TRUNC`, written, and then truncated to the new length, so no block is freed.
- **Rejected:** write a temporary file and rename it. The file is hardlinked, and a rename would
  replace it under one name only.
- **Kept as before:** other metadata disks still use `writeFile`.

### Skip unchanged writes {#decision-skip}

- **Chosen:** `WriteFileOperation` does not write when the new content equals the current one, for
  example `setReadOnly` on a part that is already frozen; `undo` then has nothing to restore.

### One metadata write per file {#decision-combined}

- **Chosen:** `setReadOnlyAndCreateHardLink` sets `read_only` and increments `ref_count` in the
  same write. Implementations without it keep the two calls through the default.
- **Not done:** an upstream contribution. The cost appears only with online `discard`.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-and-applies`

- `WriteFileOperation`, `CreateHardlinkOperation`, `BackupImpl` and
  `WriteBufferFromFileDescriptor::truncate` are unchanged since 26.3, and upstream has no
  equivalent.
- `DiskObjectStorageTransaction.{h,cpp}` and `IDiskTransaction.h` moved neighbouring declarations;
  the new methods go next to `setReadOnly` and `createHardLink` as before.
- New in 26.8, `MetadataStorageFromMemory` uses the default, like the plain and plain-rewritable
  metadata storages and `MetadataStorageWithPathWrapper`.
- The format of the local metadata files is unchanged.

## Customer impact {#customer-impact}

- **Who:** services with object storage disks, through `FREEZE` and the backups taken from it.
- **What they see:** faster `FREEZE` where the metadata disk uses online `discard`; the frozen
  files and their metadata are the same as before.
- **Upstream tests edited:** none.

## Security review {#security-review}

n/a — the patch changes how a metadata file is written, not what is written, which files, or who
can trigger it.

## Tests {#tests}

- **Path:** `src/Disks/tests/gtest_metadata_local_disk.cpp`,
  `MetadataLocalDiskTest.TestSetReadOnlyAndCreateHardLink`. A unit test, because the effect (no
  truncation, no rewrite of unchanged content) is not visible from SQL.
- **Proves:** after `setReadOnlyAndCreateHardLink` both names share the inode, have `ref_count`
  1 and `read_only`; an already read-only file is not rewritten; a metadata file that shrinks
  leaves no stale tail; the inode stays the same.
- **Path:** `MetadataLocalDiskTest.TestSetReadOnlyAndCreateHardLinkRollback`, added on this
  uplift. A transaction whose second operation fails is undone: the in-place rewrite is reverted,
  the inode is kept and the hardlink is removed. Without the restore in `WriteFileOperation::undo`
  the file keeps `ref_count` 1 and `read_only` (2026-12-02).
- **Changed on this uplift:** the check that an already read-only file is not rewritten compared
  `getLastModified`, which has a resolution of seconds, so it also passed without the patch. It
  compares the full `st_mtim` now.
- **Regression:** the `FREEZE` cases of `test_merge_tree_s3` and
  `test_merge_tree_azure_blob_storage`; after `UNFREEZE` and `DROP` the remote objects are
  removed, so `ref_count` stays consistent.
- **Evidence (2026-12-02):** with the rewrite and the skip removed from `WriteFileOperation`, the
  test fails (the file is rewritten 0.3 ms later, within the same second); with the patch all 41
  `MetadataLocalDiskTest` cases pass. `test_merge_tree_s3` `test_freeze_unfreeze`,
  `test_freeze_system_unfreeze`, `test_move_replace_partition_to_another_table` and
  `test_merge_tree_azure_blob_storage` `test_freeze_unfreeze` pass, with and without the patch.
  The three `test_merge_tree_s3` cases need the object counts that patch 056 implies (frozen
  parts keep `metadata_version.txt`); without them they fail the same way with and without N07.
- **Run:** `build/src/unit_tests_dbms --gtest_filter='MetadataLocalDiskTest.*'`;
  `python -m ci.praktika run "integration" --test test_merge_tree_s3`

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none; the metadata files have the same format.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream rewrites local metadata without truncation, or stores `ref_count` and `read_only`
outside the hardlinked file. Re-check on every uplift.
