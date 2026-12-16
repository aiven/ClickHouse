---
description: 'Dossier for the Aiven patch that keeps PostgreSQL network I/O out of the PostgreSQL database engine mutex'
sidebarTitle: '034: Unlock PostgreSQL database'
slug: '/aiven/patches/034-unlock-postgresql-database'
title: 'Patch 034: No PostgreSQL I/O under the PostgreSQL database mutex'
doc_type: 'reference'
aiven_identity: '034'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch 034 — no PostgreSQL I/O under the PostgreSQL database mutex {#patch-034-unlock-postgresql-database}

## Summary {#summary}

A database with the `PostgreSQL` engine holds its mutex while it connects to and queries
PostgreSQL. The same mutex guards the database's name and comment, so when the PostgreSQL server
is unreachable, `SELECT ... FROM system.databases` waits for the connection timeout behind any
query that touches that database. The patch does all PostgreSQL I/O without the mutex.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `b1a99ca92b` (Tilman Moeller, Kevin Michel) | original |
| 26.3 | `patch-port(034)` `039b2c80f9e` | rewrite: the file gained thread-safety annotations |
| 26.8 | `patch-port(034)` | `still-needed-but-rewrite`, smaller than 26.3's; fixes two 26.3 defects and a third found in review (a table detached during its fetch was cached) |

## Background (ClickHouse) {#background}

`DatabasePostgreSQL` (`src/Databases/PostgreSQL/DatabasePostgreSQL.{h,cpp}`) maps the tables of
a PostgreSQL schema to `PostgreSQL` table engines. It keeps `detached_or_dropped` (tables hidden
by `DETACH`/`DROP`) and, with `cached` tables, `cached_tables`; both live under the base
`IDatabase::mutex`, which also guards `database_name` and `comment`. `system.databases` reads the
comment under that mutex. A background cleaner (`removeOutdatedTables`) runs every minute and
reconciles both sets with the table list in PostgreSQL.

## Problem {#problem}

`empty`, `getTablesIterator`, `isTableExist`, `tryGetTable`, `attachTable`, `detachTable`,
`dropTable`, `getCreateTableQueryImpl` and the cleaner take the mutex, then call `pool->get()`
and query PostgreSQL. If the host drops packets, each connect waits for the full connection
timeout times the retries, and everything else that needs the mutex — monitoring reads of
`system.databases` among them — waits too. On a local 26.8 build with a 2 s timeout and 3
retries, `SELECT name, comment FROM system.databases` took 5.7 s while a `SHOW TABLES` from the
database was connecting.

## Decisions {#decisions}

### Keep the helpers as members {#decision-members}

- **Chosen:** `configuration` and `pool` are set once in the constructor and not guarded, so
  the helpers (`checkPostgresTable`, `getTableNameForLogs`, ...) can stay members and run without
  the lock. `fetchTable` loses its `TSA_REQUIRES(mutex)`: it only builds the storage, and a new
  `getCheckedTable` handles `cached_tables` under short locks.
- **Rejected:** 26.3's free functions that take every value as an argument; more code for the
  same result.
- **Rung:** edit to an upstream hot path (rung 5); upstream candidate (rung 2).

## Approach {#approach}

- Every method copies what it needs from the guarded state under the lock (`database_name`, the
  table's entry in `cached_tables`, `detached_or_dropped`), talks to PostgreSQL without it, and
  takes it again to update the sets. `detachTable` and `dropTable` re-check `detached_or_dropped`
  after the PostgreSQL check. `getCheckedTable` re-checks it before caching a fetched table, so
  a `DETACH` that ran while it was fetching cannot leave the old structure in the cache for the
  next `ATTACH`.
- `getTablesIterator` reuses cached tables, fetches the others and caches them.
- The cleaner does not connect when there is nothing to reconcile, and fetches the table list
  without the lock.

## Concept {#concept}

Never hold a mutex across network I/O to a remote system when other, local readers need it.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- The problem is unchanged on 26.8. Upstream added TLS, `remote_url_allow_hosts` checks, queries
  instead of table names (`TableNameOrQuery`) and log-level demotion for unreachable servers
  (`toleratedConnectionFailureLogLevel`); all kept.
- Two 26.3 defects are not carried:
  - its `getTablesIterator` cleanup loop dropped every cached table it should have kept
    (inverted condition, noted in the 26.3 dossier), so the cache never served `SHOW TABLES`;
  - its `getCreateTableQueryImpl` returned nothing for a detached table. `ATTACH TABLE` reads the
    definition of a detached table from there, so the port keeps upstream's behaviour.

## Customer impact {#customer-impact}

- `system.databases`, `SHOW DATABASES` and `DROP DATABASE` no longer wait for an unreachable
  PostgreSQL server behind other queries on that database.
- Queries that do need PostgreSQL still wait for its timeout, as before.
- With `cached` tables, `SHOW TABLES` reuses the cache, as upstream does.

```sql
CREATE DATABASE pg ENGINE = PostgreSQL('10.255.255.1:5432', 'db', 'user', 'pass');  -- unreachable
-- session 1:
SHOW TABLES FROM pg;              -- waits for the connection timeout
-- session 2, meanwhile:
SELECT name FROM system.databases;
-- Before: waits as long as session 1.  After: returns at once.
```

## Security review {#security-review}

n/a — locking only. No new input, access check or secret.

## Tests {#tests}

- **Paths:** `tests/integration/test_aiven_postgres_unlock/`
- **Proves:** a `system.databases` read finishes within 3 s while `SHOW TABLES` from a database
  pointing at a blackhole address is connecting (about 6 s), and `DROP DATABASE` of such a
  database is prompt; the first check fails without the patch. Against a real PostgreSQL, with
  and without the table cache: `SHOW TABLES`, `INSERT`, `DETACH`, `ATTACH` (which picks up a new
  column), `DROP`, the errors for a repeated `DETACH`, `DROP` or `ATTACH`, and a table dropped in
  PostgreSQL disappearing.
- **Run:** `python -m ci.praktika run "integration" --test test_aiven_postgres_unlock`
- **Evidence:** the blackhole scenario by hand on a local arm64 debug build (2 s timeout, 3
  retries): `system.databases` took 5.67 s while `SHOW TABLES` was connecting before the patch,
  0.04–0.07 s with it; `DROP DATABASE` 0.03–0.29 s. The real-PostgreSQL cases need Docker and run
  on Buildkite only.

## Rollback {#rollback}

- **Revert:** the wider lock returns; no persistent state.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream doing PostgreSQL I/O outside the database mutex (offer this patch).
