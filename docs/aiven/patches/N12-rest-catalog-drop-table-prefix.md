---
description: 'DROP TABLE in a DataLakeCatalog database reaches REST catalogs that serve the Iceberg API under a prefix'
sidebarTitle: 'N12: REST catalog DROP TABLE prefix'
slug: '/aiven/patches/N12-rest-catalog-drop-table-prefix'
title: 'Patch N12: REST catalog DROP TABLE carries the catalog prefix'
doc_type: 'reference'
aiven_identity: 'N12'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch N12 — REST catalog `DROP TABLE` carries the catalog prefix {#patch-n12-rest-catalog-drop-table-prefix}

## Summary {#summary}

`DROP TABLE` in a `DataLakeCatalog` database with `catalog_type = 'rest'` now sends its request
under the catalog prefix, with the namespace encoded, and accepts the catalog's `204 No Content`
answer as success. Aiven carries it because REST catalogs such as Lakekeeper or Unity Catalog serve
the Iceberg API under a per-warehouse prefix, and upstream fixed this only after 26.8. Without it,
`DROP TABLE` against such a catalog fails with `DATALAKE_DATABASE_ERROR` and the table stays in the
catalog.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | untagged `205b8e5023ae` (backport of upstream [#98162](https://github.com/ClickHouse/ClickHouse/pull/98162): `CREATE TABLE` and `INSERT` under the prefix, plus Iceberg metadata fixes) | carried without an identity; `DROP TABLE` was not covered |
| 26.8 | `patch-new(N12)`, backport of upstream `f5b2e0f9a30` ([#123631](https://github.com/ClickHouse/ClickHouse/pull/123631)) | the 26.3 commit is `obsoleted-by-upstream` (#98162 is in 26.8); `DROP TABLE` is new on this line |

## Background (ClickHouse) {#background}

A `DataLakeCatalog` database lists the tables of an Iceberg catalog. With `catalog_type = 'rest'`
it talks to the catalog over the Iceberg REST API. At start, `RestCatalog` reads `GET /v1/config`,
whose `defaults` or `overrides` may hold a `prefix`; every later request goes to
`<base_url>/<prefix>/namespaces/...`. A namespace with several levels is joined with the unit
separator (`encodeNamespaceForURI`).

## Component tour {#component-tour}

- **`StorageObjectStorage::drop`** (`Storages/ObjectStorage/StorageObjectStorage.cpp`). The storage
  side of `DROP TABLE`; for a table of a catalog database it calls `catalog->dropTable`.
- **`RestCatalog::dropTable`** (`Databases/DataLake/RestCatalog.cpp`). Builds the `DELETE`
  request for the REST catalog. The other request builders in this file already use
  `base_url / config.prefix / NAMESPACES_ENDPOINT` and `encodeNamespaceForURI`.
- **`assertResponseIsOk`** (`IO/HTTPCommon.cpp`). The status check shared by the HTTP clients of
  the server; it decides which status codes count as success.

## Problem {#problem}

`RestCatalog::dropTable` built its URL as `"{}/namespaces/{}/tables/{}"` from `base_url`. Against a
catalog with a prefix the request reaches a path the catalog does not serve, which answers
`404 Not Found`. Even with the right URL, the catalog answers a successful drop with
`204 No Content`, which `assertResponseIsOk` rejected: the server retried, and the retry failed
because the table was already gone. Either way `DROP TABLE` fails, and the first case leaves the
table in the catalog.

## Decisions {#decisions}

### Backport only the DropTable commit of the upstream pull request {#decision-scope}

- **Chosen:** `f5b2e0f9a30` alone: the `dropTable` URL, the `204` status and its upstream test.
- **Rejected:** all five commits of #123631. The others change namespace creation, the write order
  and table properties in `CreateTable`; they are separate behaviour changes, and the upstream case
  for a namespace with several levels passes without them.
- **Rung:** 2, an upstream fix. It retires when the line carries #123631.

### Accept 204 for every HTTP client {#decision-204}

- **Chosen:** as upstream, `assertResponseIsOk` treats `204 No Content` as success for all callers.
- **Rejected:** accepting it only in `RestCatalog`. That would diverge from upstream for no gain:
  `204` means success without a body.
- **Checked:** the signature delegation clients (`015`, `016`) parse a JSON body after the check,
  so an empty `204` answer still throws there.

## Approach {#approach}

`dropTable` builds the endpoint like the other request builders, then appends
`?purgeRequested=False`; the data files stay where they are, as before. `assertResponseIsOk` lists
`HTTP_NO_CONTENT` with the other success codes.

## Concept {#concept}

A REST client with several request builders needs one URL constructor. When each builder formats
its own path, a fix to one (here the prefix for `CREATE TABLE`) leaves the others broken.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-and-applies`

- `f5b2e0f9a30` applies cleanly to 26.8; `v26.8.32.14` to `v26.8.34.13` still have the old
  `dropTable`.
- Later upstream work (#125469) sends `purgeRequested` from the `delete_data` argument. Not
  needed here: 26.8 ignores that argument and keeps the data files.

## Customer impact {#customer-impact}

- **Who:** users of `DataLakeCatalog` databases on REST catalogs that use a prefix.
- **What they see:** `DROP TABLE` removes the table from the catalog instead of failing.
- **Also:** an HTTP source that answers `204 No Content`, such as the `url` table function, now
  reads as empty data instead of throwing.
- **Upstream tests edited:** none; `test_database_iceberg` gains the upstream case
  `test_drop_table_in_multi_level_namespace`.

```sql
DROP TABLE demo.`ns.t`;
-- Before: Code: 736. DB::Exception: Failed to drop table ... HTTP status code: 404 'Not Found'
-- After:  Ok.
```

## Security review {#security-review}

n/a — the request goes to the same catalog with the same credentials; only its path changes. The
`204` change is covered in Decisions: callers that need a body still fail without one.

## Tests {#tests}

- **Paths:** `tests/integration/test_aiven_rest_catalog_prefix/` (Lakekeeper, which serves each
  warehouse under a prefix), and the upstream case
  `test_database_iceberg/test.py::test_drop_table_in_multi_level_namespace`.
- **Proves:** a table created in a prefixed catalog is gone from the catalog after `DROP TABLE` in
  ClickHouse. The test first asserts that the catalog's config returns a prefix.
- **Run:** `python -m ci.praktika run "integration" --test test_aiven_rest_catalog_prefix --path "$PWD/build/programs/clickhouse"`
- **Evidence (2026-12-02):** without the patch, `404 Not Found` on `/catalog/v1/namespaces/...`;
  with the URL fix but without the `204` change, `403` on the retry because the table was already
  dropped; with the patch it passes. `test_database_iceberg` `test_drop_table` and
  `test_drop_table_in_multi_level_namespace` and all of `test_database_iceberg_lakekeeper_catalog`
  pass.

## Rollback {#rollback}

- **Revert:** safe; no state changes.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

The line carries upstream #123631 (on upstream `master` since 2026-10-03, after `v26.10`). Then drop the patch and keep the test if
upstream has none for a prefixed catalog.
