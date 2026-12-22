---
description: 'Require named collections for PostgreSQL and MySQL dictionaries and reuse the PostgreSQL table engine parser'
sidebarTitle: '036: PostgreSQL and MySQL dictionary sources'
slug: '/aiven/patches/036-postgresql-dictionary-named-collection'
title: 'Patch 036: PostgreSQL and MySQL dictionary sources via named collections'
doc_type: 'reference'
aiven_identity: '036'
aiven_absorbs: []
aiven_changelog_category: 'Backward Incompatible Change'
aiven_settings: []
---

# Patch 036 — PostgreSQL and MySQL dictionary sources via named collections {#patch-036-postgresql-dictionary-named-collection}

## Summary {#summary}

`PostgreSQL` and `MySQL` dictionary sources must use named collections. Aiven provisions both
integrations as named collections. The `PostgreSQL` source also shares the table engine's
parser; the `MySQL` source keeps its own parser.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `d293fbe109d` (Tilman Moeller, Joe Lynch) | original |
| 26.3 | `patch-port(036)` `f94d5997660` | port |
| 26.8 | `patch-port(036)` and `patch-fix(036)` | `still-needed-but-rewrite`: restore the `MySQL` rule previously carried in `021` alongside the `PostgreSQL` rule |

## Background (ClickHouse) {#background}

`src/Dictionaries/PostgreSQLDictionarySource.cpp` builds a dictionary source from
`SOURCE(POSTGRESQL(...))` in `CREATE DICTIONARY`, from a named collection (`NAME nc`), or from a
server configuration file, with optional `replica` priority lists. It validates a collection
against its own key list. The table engine parses collections in
`StoragePostgreSQL::processNamedCollectionResult`, which also knows `addresses_expr` (failover
hosts), `hostname`/`username` aliases, `on_conflict` and the engine settings.

## Problem {#problem}

- A collection written for the table engine fails for a dictionary: e.g. `addresses_expr` or
  `on_conflict` give `BAD_ARGUMENTS` "Unexpected key".
- Any user who can create a dictionary can give the connection details inline, bypassing the
  collections the platform manages.

## Decisions {#decisions}

### Collections only, through the engine's parser {#decision-shared-parser}

- **Chosen:** no collection, no dictionary (`UNSUPPORTED_METHOD`); the collection goes through
  `processNamedCollectionResult`, with the dictionary's own keys (`query`, `where`,
  `invalidate_query`, `update_field`, `update_lag`, `background_reconnect`) added as optional
  keys via a new argument. The pool is built from the resulting configuration, with failover over
  its addresses.
- **Rejected:** keeping inline and configuration-file sources; the platform does not use them and
  they bypass the collections.
- **Rung:** edit to upstream code (rung 5). The parser reuse could go upstream (rung 2); the
  enforcement is Aiven policy.

## Approach {#approach}

- `registerDictionarySourcePostgreSQL`: `checkNoSSLPaths` (upstream) first, then require a
  collection, parse it, check every address against `remote_url_allow_hosts`, build the pool.
- `StoragePostgreSQL::processNamedCollectionResult` takes `additional_optional_arguments`.
- Removed: the dictionary's key list and `validateConfigKeys`.
- `registerDictionarySourceMysql`: keep `checkNoSSLPaths` for DDL overrides and require a
  collection before constructing a connection pool. Remove the direct configuration and
  replica paths. Keep the collection's key validation, address checks and TLS handling.

## Concept {#concept}

Connection details of a managed service come from the platform's named collections; every
consumer reads them the same way.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- Upstream added TLS to this source (`sslmode`, `sslrootcert`, ... and `_pem` contents) and the
  rule that DDL may not name certificate files (`checkNoSSLPaths`). 26.3's TLS plumbing is
  obsolete; the TLS keys come with the shared parser.
- The table engine's parser now takes `PostgreSQLSettings` and a query instead of a table; the
  dictionary passes no settings and reads `table`/`query` itself.
- Patch `021` landed first on this line. Its earlier key names (`ssl_mode`, `ssl_root_cert`) come
  through the shared parser. Its inline and configuration-file branches of this source are removed
  with the rest of those branches, and the dictionary calls `StoragePostgreSQL::applySSLSettings`
  so that `postgresql_connection_pool_ssl_mode` and `_ssl_root_cert` still apply. `021`'s
  `test_postgres_dictionary` created inline dictionaries; it now uses named collections, with the
  same three cases.
- On 26.3, `021` also required named collections for `MySQL` dictionaries. Its 26.8 rewrite
  left that rule to `036`, whose initial port covered only `PostgreSQL`. Upstream 26.8.68.13
  still accepts inline sources: `dictionaries_external_source_queries_select_only` restricts
  the SQL a dictionary runs, not where its connection details come from.

## Customer impact {#customer-impact}

- `SOURCE(POSTGRESQL(NAME nc ...))` works with any collection that works for a `PostgreSQL` table.
- Breaking: dictionaries with inline connection arguments or from server configuration files fail
  to load with `UNSUPPORTED_METHOD` "PostgreSQL dictionary source configuration must use a named
  collection". Same as on 25.8 and 26.3.
- For `MySQL`, use `SOURCE(MYSQL(NAME nc))` in `CREATE DICTIONARY`. The collection itself may
  be defined in the server configuration. An inline source or a dictionary defined directly
  in the server configuration fails to load with `UNSUPPORTED_METHOD` and
  `MySQL dictionary source configuration must use a named collection`, as on 26.3.
- The embedded documentation of the source still shows the upstream forms.
- Upstream integration tests with XML-configured PostgreSQL dictionaries fail by design; the
  fork's lanes run only `aiven_*` suites.

```sql
CREATE DICTIONARY d (id UInt32, v UInt32) PRIMARY KEY id
SOURCE(POSTGRESQL(host 'pg' port 5432 user 'u' password 'p' db 'd' table 't')) LIFETIME(0) LAYOUT(HASHED());
SYSTEM RELOAD DICTIONARY d;
-- Before: loads.  After: Code: 1. UNSUPPORTED_METHOD ... must use a named collection.
```

## Security review {#security-review}

Narrows what a user can do: a dictionary can only connect where a named collection points. The
host filter (`remote_url_allow_hosts`) now checks every failover address. Secrets stay in the
collection; no new exposure.

## Tests {#tests}

- **Paths:** `tests/integration/test_aiven_postgres_dict_named_collection/`; `test_postgres_dictionary`
  in `tests/integration/test_aiven_external_db_ssl/` (TLS through a named collection)
- **MySQL:** `test_mysql_dictionary_requires_named_collection` in `test_aiven_external_db_ssl`
  checks the exact rejection reason for inline DDL and a configuration-file dictionary.
  `test_mysql_dictionary` reads the same table via `mysql_managed` and checks TLS failures
  through `mysql_ssl` for an untrusted CA, wrong host name, disabled TLS and invalid mode.
- **Proves:** a dictionary from a server configuration file and one with inline arguments are
  refused with the message above; one collection with `addresses_expr` and `on_conflict` serves a
  `PostgreSQL` table and a dictionary that returns the rows.
- **Run:** `python -m ci.praktika run "integration" --test test_aiven_external_db_ssl test_aiven_postgres_dict_named_collection`
- **MySQL evidence (2026-12-22):** on the unpatched local 26.8 debug binary, `SYSTEM RELOAD DICTIONARY`
  succeeded for the inline source. After relinking with the rebuilt `MySQLDictionarySource`
  object, both suites passed (23 tests), including both rejections and the managed read.
- **PostgreSQL evidence:** by hand on a local arm64 debug build without a
  PostgreSQL server (2026-12-01): parent build — inline source tries to connect (code 614), the
  shared collection is refused (36, `BAD_ARGUMENTS`); patched — inline refused (1,
  `UNSUPPORTED_METHOD`), the collection gets to the connection attempt (614). Upstream
  `04820_postgresql_tls_credentials` passes.

## Rollback {#rollback}

- **Revert:** inline and configuration-file sources load again; collections with table-engine
  keys fail for dictionaries.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Retire the collection checks only when both sources require named collections by another
mechanism. The shared `PostgreSQL` parser can be upstreamed independently.
