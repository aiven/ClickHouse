---
description: 'Dossier for the Aiven patch that propagates ALTER NAMED COLLECTION to other servers when collections are stored in ZooKeeper'
sidebarTitle: '080: ALTER NAMED COLLECTION on ZooKeeper'
slug: '/aiven/patches/080-named-collection-alter-propagation'
title: 'Patch 080: ALTER NAMED COLLECTION propagation on ZooKeeper'
doc_type: 'reference'
aiven_identity: '080'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch 080 — ALTER NAMED COLLECTION propagation on ZooKeeper {#patch-080-named-collection-alter-propagation}

## Summary {#summary}

With named collections stored in ZooKeeper, `ALTER NAMED COLLECTION` on one server was never seen
by the other servers of the service: they kept the old keys and values until a restart or an
unrelated `CREATE`/`DROP` of a collection. The patch makes every in-place change wake the other
servers.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `05fe09e9b19` (Joe Lynch), test `01add3b46fd` | original |
| 26.3 | `patch-port(080)` `54387f7e1cf` | as-is, test moved to an Aiven directory |
| 26.8 | `patch-port(080)` | `still-needed`, as-is |

## Background (ClickHouse) {#background}

`named_collections_storage` of type `zookeeper` keeps each SQL-created collection as a child znode
of one root (`src/Common/NamedCollections/NamedCollectionsMetadataStorage.cpp`,
`ZooKeeperStorage`). A background task on every server waits on a children watch of the root and
compares the root's `cversion`, then reloads all collections. `ALTER NAMED COLLECTION` rewrites
the child with `createOrUpdate`, which is a `set`.

## Problem {#problem}

A `set` on a child znode neither fires the parent's children watch nor changes the parent's
`cversion` in ZooKeeper, so the other servers never reload. A changed password or host in a
collection keeps the old value there; queries through those servers use stale connection
details.

## Decisions {#decisions}

### Bump the root's data version {#decision-bump-root}

- **Chosen:** after an in-place write, `set` the root znode (its data is unused), and have the
  watchers also watch and compare the root's data `version`.
- **Rejected:** rewriting `ALTER` as delete plus create of the child; a reader in between would
  see the collection missing.
- **Rung:** edit to upstream code (rung 5); a plain bug fix, upstream candidate (rung 2).

## Approach {#approach}

- `write(..., replace = true)` calls `bumpRootVersion()` (`set(root_path, "")`).
- `list()` also reads the root with the same watch event and records its `version`;
  `waitUpdate` treats a changed `version` like a changed `cversion`.

## Concept {#concept}

ZooKeeper watches are per znode and per kind: a children watch says nothing about the children's
data.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- `ZooKeeperStorage` and `createOrUpdate` (a `set` on an existing znode) are unchanged since
  26.3; applies cleanly.

## Customer impact {#customer-impact}

- Multi-server services with collections in ZooKeeper: `ALTER NAMED COLLECTION` takes effect
  everywhere within `update_timeout_ms` (default 5 s).
- Single-server or local storage: unchanged. Each `ALTER` writes the root znode once more.

## Security review {#security-review}

n/a — no new data in Keeper; the root's data stays empty.

## Tests {#tests}

- **Paths:** `tests/integration/test_aiven_named_collection_alter_propagation/`
- **Proves:** against real Apache ZooKeeper (`use_keeper=False`), a `SET` and a `DELETE` on one
  server are seen by the other, in both directions; the root keeps its children.
- **Run:** `python -m ci.praktika run "integration" --test test_aiven_named_collection_alter_propagation`
- **Evidence:** needs Docker, runs on Buildkite. Locally (2026-12-01) two servers on ClickHouse
  Keeper see each other's `ALTER` with and without the patch, as the test notes for Keeper; the
  patched build behaves the same there.

## Rollback {#rollback}

- **Revert:** in-place `ALTER` stops propagating on ZooKeeper again.
- **Persistent state:** none; the root's data version only grows.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream watching child data or bumping the root on `ALTER` (offer this patch).
