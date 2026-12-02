---
description: 'Keeps the TLS keys and settings of the previous Aiven release for connections to external PostgreSQL and MySQL servers, and adds the MySQL `ssl_mode` key'
sidebarTitle: '021: External database TLS'
slug: '/aiven/patches/021-external-db-ssl'
title: 'Patch 021: TLS of connections to external PostgreSQL and MySQL'
doc_type: 'reference'
aiven_identity: '021'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: ['postgresql_connection_pool_ssl_mode', 'postgresql_connection_pool_ssl_root_cert']
---

# Patch 021 — TLS of connections to external PostgreSQL and MySQL {#patch-021-external-db-ssl}

## Summary {#summary}

ClickHouse 26.8 configures TLS of PostgreSQL connections with the libpq keys `sslmode`,
`sslrootcert`, `sslcert`, `sslkey` and their `*_pem` contents forms, and of MySQL connections with
`ssl_ca`, `ssl_cert`, `ssl_key` and their `*_pem` forms. The previous Aiven release used other
names, and MySQL had a TLS mode that 26.8 does not have. Named collections, tables, databases,
dictionaries, profiles and backups made on the previous release use those names, so 26.8 must
accept them with the same meaning. This patch:

- accepts `ssl_mode` and `ssl_root_cert` as the earlier names of `sslmode` and `sslrootcert` for
  PostgreSQL;
- restores the settings `postgresql_connection_pool_ssl_mode` and
  `postgresql_connection_pool_ssl_root_cert`, as defaults for what a source does not set;
- adds the MySQL key `ssl_mode` (`disable`, `prefer`, `verify-full`) and accepts `ssl_root_cert` as
  the earlier name of `ssl_ca`;
- restores `postgresql_connection_pool_max_tries` and `postgresql_connection_pool_connect_timeout`
  as the earlier names of `postgresql_connection_pool_retries` and
  `postgresql_connection_attempt_timeout`.

A lock (`overridable="false"`) on a key under one name also protects it under the other name.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `934b35cc7d5` | carried: TLS settings, PostgreSQL and MySQL modes, connector fork |
| 26.3 | `patch-port(021)` `64324b44e2d` | `still-needed`; integration test added |
| 26.8 | `patch-port(021)` | `still-needed-but-rewrite`: compatibility layer over the upstream TLS keys |

## Background (ClickHouse) {#background}

26.8 has TLS keys for both engines. `StoragePostgreSQL::getSSLParams` and
`StorageMySQL::getSSLParams` read them from a named collection. A certificate or key path is
accepted only from a collection defined in the server configuration file, and a query cannot
override it; the `*_pem` forms are accepted anywhere and are masked like passwords. The
PostgreSQL keys are passed to libpq, so every libpq `sslmode` is available. MySQL has no mode:
mariadb-connector-c then verifies the server certificate only if TLS is negotiated, and accepts a
server without TLS.

An override in a query is checked against the stored keys by `checkNamedCollectionOverride`,
which treats some pairs of keys as the same key (`areEquivalentKeys`), for example `sslrootcert`
and `sslrootcert_pem`.

## Problem {#problem}

- A collection, table or dictionary that uses `ssl_mode` or `ssl_root_cert` is rejected with an
  unexpected key error, so it does not load or restore.
- A profile or a query that sets `postgresql_connection_pool_ssl_mode` fails with an unknown
  setting.
- A query or profile that sets `postgresql_connection_pool_max_tries` or
  `postgresql_connection_pool_connect_timeout` fails with an unknown setting. The managed
  configuration sets the first one when it creates a `PostgreSQL` database, so the database is not
  created.
- A MySQL source cannot require TLS or verify the server's host name.

## Decisions {#decisions}

### Earlier names are aliases, not new keys {#decision-aliases}

- **Chosen:** `ssl_mode` and `ssl_root_cert` are read in place of `sslmode` and `sslrootcert` by
  `getUsedKeyName`. A collection that stores both names of a key is rejected. A query may pass a
  value under either name, which replaces the stored value under the other name.
- **Chosen:** the pairs are added to `areEquivalentKeys`. A lock on `ssl_mode` therefore also
  refuses `sslmode` in a query, and a lock on `ssl_root_cert` also refuses `sslrootcert_pem` (and,
  for MySQL, `ssl_ca_pem`).
- **Rejected:** translating the names when a collection is created. Collections defined in the
  configuration file and restored from backups do not go through creation.

### The settings fill in only what the source leaves unset {#decision-settings}

- **Chosen:** `StoragePostgreSQL::applySSLSettings` sets the mode if the source has no `sslmode`,
  and the CA path if it has neither `sslrootcert` nor `sslrootcert_pem`. Each setting applies only
  if it is changed from its default, so libpq keeps its own default otherwise. It is called for
  the `PostgreSQL` table engine, the table function, the `PostgreSQL` and `MaterializedPostgreSQL`
  database engines, the `MaterializedPostgreSQL` table engine and the dictionary source.
- **Chosen:** the names stay as they were, without an `aiven_` prefix, because existing profiles
  and queries use them.
- **Kept as before:** `postgresql_connection_pool_ssl_root_cert` is a path that a session can set.
  The keys of a named collection are the durable and lockable form; the settings are a session
  default.
- **Chosen:** `postgresql_connection_pool_max_tries` and
  `postgresql_connection_pool_connect_timeout` are declared as aliases (`DECLARE_WITH_ALIAS`) of
  `postgresql_connection_pool_retries` and `postgresql_connection_attempt_timeout`, as in the
  previous release. Both names of a setting set the same value, so they cannot disagree. The
  managed configuration uses the earlier names.

### MySQL `ssl_mode` {#decision-mysql-mode}

- **Chosen:** `mysqlxx::SSLParams::Mode` with three values. `disable` does not set any TLS option,
  so the connection is not encrypted. `prefer` keeps the connector's behaviour. `verify-full`
  sets `MYSQL_OPT_SSL_VERIFY_SERVER_CERT`, which makes the connector require TLS and verify the
  certificate chain and the host name, against the CA if one is given and against the system CA
  store otherwise.
- **Chosen:** the values are parsed exactly; any other value is rejected with the list of
  possible values.
- **Chosen:** every MySQL source reads the mode, including dictionaries that do not use a named
  collection (defined in the server configuration file or with DDL). Their pools are built by
  `mysqlxx::Pool` from the configuration, which also reads `ssl_root_cert` as `ssl_ca` there, and
  `mysqlxx::PoolFactory` keeps sources with different modes in different shared pools.

### Out of scope {#out-of-scope}

- The managed collections also carry the metadata keys `integration_id` and `integration_hash`,
  which patch 035 accepts. The two patches are independent, but managed collections need both.

- The rule that MySQL dictionaries are defined through a named collection belongs with the
  PostgreSQL dictionary rule of patch 036.
- The fork of mariadb-connector-c is not used. The connector version that 26.8 pins (3.4) has the
  host name fix the fork carried.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- Upstream added the PostgreSQL TLS keys and the MySQL `*_pem` keys, so the previous `SSLMode` and
  `MySQLSSLMode` plumbing through the connection pools is replaced by the upstream structures.
- The PostgreSQL setting type is renamed to `PostgreSQLSSLMode`, with the same values.
- A path passed in a SQL-defined collection or a query is rejected under the earlier name too,
  like under the upstream name.

## Customer impact {#customer-impact}

- **Who:** services with PostgreSQL or MySQL integrations, and users who set the TLS keys or
  settings themselves.
- **What they see:** existing objects and settings keep working with the same TLS behaviour.
  MySQL sources can use `ssl_mode = 'verify-full'`, and a MySQL dictionary with `verify-full`
  is refused when the server fails the verification.
- **Behaviour change:** a path under `ssl_root_cert` in a SQL-defined collection or a query is
  rejected, as for `sslrootcert` and `ssl_ca`; the `*_pem` forms carry the contents instead.
- **Upstream tests edited:** none.

## Security review {#security-review}

- The aliases cannot bypass a lock: the override check treats both names as one key, and the
  value lookup accepts a query value only after that check.
- Path restrictions apply to the earlier names as to the upstream names.
- `verify-full` for MySQL fails closed: a server without TLS, with a certificate from another CA,
  or with another host name is refused.

## Tests {#tests}

- **Path:** `tests/integration/test_aiven_external_db_ssl/`. PostgreSQL and MySQL are reconfigured
  to require TLS with a certificate from a test CA generated per run (not committed). The
  collections `pg_managed` and `mysql_managed` use the earlier key names with every key locked.
- **Cases:** the settings from a query and from a profile; the earlier names in configuration and
  SQL collections; overrides of locked keys under either name; both names in one collection;
  host name mismatch under `verify-full`; a `PostgreSQL` database keeps `verify-full` across
  restarts; MySQL `verify-full` with and without a CA, and `disable` against a server that
  requires TLS; PostgreSQL and MySQL dictionaries created with DDL, MySQL dictionaries from the
  server configuration file with the earlier CA name, and the `MySQL` database engine.
- **Evidence:** on the parent (2026-12-01), the server does not start with the profile that sets
  `postgresql_connection_pool_ssl_mode` (`UNKNOWN_SETTING`). Without that profile, 13 of 15 cases
  fail: unknown setting, `Unexpected key 'ssl_mode' in named collection`, and overrides under the
  other name of a locked key are accepted. The two cases that pass on the parent override a locked
  key under its own name. With the patch all 15 pass. The dictionary and database engine cases
  were added later (2026-12-01); the MySQL dictionary cases fail when built without the reading of
  the TLS keys in `mysqlxx::Pool`. With the patch all 20 cases pass.
- **Path:** `tests/queries/0_stateless/aiven_021_postgresql_pool_setting_aliases.sql`. Both aliases
  are listed in `system.settings` and set their target setting with `SET` and in a query
  `SETTINGS` clause. Without the aliases (2026-12-02) the test fails with an unknown setting for
  each of them; with them the test passes.

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none beyond the objects that use the keys.

## Retirement {#retirement}

The aliases and settings can go when no collection, object, profile, backup or managed
configuration uses the earlier names. The MySQL mode can go if upstream adds an equivalent key. Re-check on every uplift.
