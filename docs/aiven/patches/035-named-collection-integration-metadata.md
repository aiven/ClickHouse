---
description: 'Dossier for the Aiven patch that lets named collections carry integration metadata keys'
sidebarTitle: '035: Integration metadata in named collections'
slug: '/aiven/patches/035-named-collection-integration-metadata'
title: 'Patch 035: Integration metadata keys in named collections'
doc_type: 'reference'
aiven_identity: '035'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 035 — integration metadata keys in named collections {#patch-035-named-collection-integration-metadata}

## Summary {#summary}

The Aiven control plane marks the named collections it creates for service integrations with two
keys, `integration_id` and `integration_hash`. Storages and table functions reject keys they do
not know, so a table built from such a collection would fail to create. The patch makes the
shared validator accept these two keys everywhere.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `65248bdd346` (Tilman Moeller, Aris Tritas) | original |
| 26.3 | `patch-port(035)` `7f825d8a795` | as-is |
| 26.8 | `patch-port(035)` | `still-needed`, as-is |

## Background (ClickHouse) {#background}

A named collection is a server-level set of key/value pairs (connection details, credentials)
that `ENGINE = S3(nc)`, `url(nc)`, `MySQL(nc)` and others read instead of inline arguments. Each
consumer calls `validateNamedCollection` (`src/Storages/NamedCollectionsHelpers.h`) with its
required and optional keys; any other key throws `BAD_ARGUMENTS`.

## Problem {#problem}

`CREATE NAMED COLLECTION nc AS url = '...', integration_id = 'abc'` followed by
`CREATE TABLE t (c String) ENGINE = URL(nc)` fails with "Unexpected key `integration_id`".

## Decisions {#decisions}

### Accept the keys in the shared validator {#decision-shared-validator}

- **Chosen:** skip `integration_id` and `integration_hash` in `validateNamedCollection`, so every
  consumer accepts them and none uses them.
- **Rejected:** listing them as optional keys in each consumer; dozens of call sites.
- **Rung:** edit to an upstream hot path (rung 5); a general "metadata keys" feature could go
  upstream (rung 2).

## Approach {#approach}

One check in `validateNamedCollection`, before the duplicate and regex checks.

## Concept {#concept}

The control plane owns the collections it creates and needs to recognise them; the keys are
inert for ClickHouse.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- `validateNamedCollection` is unchanged since 26.3; applies cleanly. No other validator of
  named-collection keys was added in 26.8.

## Customer impact {#customer-impact}

- Collections with the two keys work with every engine and table function.
- A user's own collection may use these two key names; they are ignored by every consumer.

```sql
CREATE NAMED COLLECTION nc AS url = 'http://localhost:8123/', format = 'CSV', integration_id = 'abc';
CREATE TABLE t (c String) ENGINE = URL(nc);
-- Before: Code: 36. DB::Exception: Unexpected key `integration_id` in named collection.
-- After:  Ok.
```

## Security review {#security-review}

n/a — the keys are ignored; no new access path or secret handling.

## Tests {#tests}

- **Paths:** `tests/queries/0_stateless/aiven_035_named_collection_integration_metadata.sh`
- **Proves:** a `URL` table builds from a collection with both keys; fails with `BAD_ARGUMENTS`
  without the patch.
- **Run:** `./tests/clickhouse-test aiven_035_named_collection_integration_metadata`
- **Evidence:** local arm64 debug build, 2026-12-01: passes; on the parent build fails with `BAD_ARGUMENTS`, "Unexpected key `integration_hash`".

## Rollback {#rollback}

- **Revert:** tables using such collections fail to load; drop the keys from the collections first.
- **Persistent state:** none of its own.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream supporting metadata keys in named collections, or the control plane storing the
integration markers elsewhere.
