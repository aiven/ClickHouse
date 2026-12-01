---
description: 'Dossier for the Aiven patch that changes the clickhouse dictionary source: addresses_expr, mandatory TLS for remote sources, and the user of local sources'
sidebarTitle: '061: clickhouse dictionary source'
slug: '/aiven/patches/061-clickhouse-dictionary-source-changes'
title: 'Patch 061: clickhouse dictionary source changes'
doc_type: 'reference'
aiven_identity: '061'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: ['dictionary_user -> aiven_dictionary_user']
---

# Patch 061 — clickhouse dictionary source changes {#patch-061-clickhouse-dictionary-source-changes}

## Summary {#summary}

Three changes to dictionaries with a `clickhouse` source:

- a named collection may list several servers in `addresses_expr` (failover), as for `remote`;
- a remote source must use TLS (`secure 1`);
- a local source runs its queries as the user named by the server setting
  `aiven_dictionary_user`, without a password, because Aiven services have no `default` user.

`remote` also accepts and ignores `secure` in a named collection, so one collection serves both.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `285e6fde0fe` (Tilman Moeller, Joe Lynch) | original |
| 26.3 | `patch-port(061)` `e6753901886` | as-is |
| 26.8 | `patch-port(061)` | `still-needed`; setting renamed `dictionary_user` → `aiven_dictionary_user`; `remote` key moved to `parseRemoteFunctionArguments.cpp` |

## Background (ClickHouse) {#background}

`src/Dictionaries/ClickHouseDictionarySource.cpp` reads a dictionary from a ClickHouse server: over
TCP for a remote one, in-process for the local server (`is_local`). For a local source upstream
authenticates `user`/`password` (default user `default`) in a new session. Named collections are
validated against a key list; `addresses_expr` is an accepted alias of `host` but ignored.

## Problem {#problem}

- Aiven services have no `default` user, and users do not know the password of the account that
  should run dictionary queries, so local dictionaries could not load.
- A dictionary could read another ClickHouse server over plain TCP.
- A collection with several hosts in `addresses_expr` silently used `localhost`.

## Decisions {#decisions}

### Carry as on 26.3 {#decision-carry}

- **Chosen:** keep the 25.8/26.3 behaviour; only the setting is renamed under the fork's
  `aiven_*` rule (`porting-doctrine.md`, setting naming). No alias: the startup check rejects the
  old name, so the platform's server configuration must switch to the new name with this binary.
- **Rejected:** keeping `dictionary_user`; the doctrine's reasons (enumerable fork surface,
  collisions) apply.
- **Rung:** edit to upstream code (rung 5). `addresses_expr` support could go upstream (rung 2);
  the TLS rule and the local user are Aiven policy.

## Approach {#approach}

- `addresses_expr` is parsed with `parseRemoteDescriptionForExternalDatabase`; one connection pool
  per address. All addresses must be local or all remote.
- After the configuration is built, a non-local source without `secure` throws `BAD_ARGUMENTS`
  "supports only secure connections".
- For a local source the user defaults to `aiven_dictionary_user`, must equal it, and the query
  context is set to that user directly instead of authenticating.
- Every remote address goes through `remote_url_allow_hosts`.
- `parseRemoteFunctionArguments`: `secure` is an accepted optional key.

## Concept {#concept}

In a managed service, which account runs background queries is the operator's choice, not the
dictionary author's.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- The dictionary source applies cleanly; upstream's new check that the source and invalidate
  queries are `SELECT` (#119848) is kept and still applies to the local path.
- `TableFunctionRemote` moved its named-collection parsing to
  `src/Storages/Distributed/parseRemoteFunctionArguments.cpp`; the `secure` key moved there.
- Setting renamed to `aiven_dictionary_user` (new in this port).

## Customer impact {#customer-impact}

- Local `clickhouse` dictionaries run as `aiven_dictionary_user`; naming another user fails with
  "does not match the user specified by the setting aiven_dictionary_user".
- Remote `clickhouse` dictionaries need `secure 1`.
- Operators: the server configuration must set `aiven_dictionary_user` instead of
  `dictionary_user` from 26.8 on; with the old key the server refuses to start.
- Upstream tests with local `clickhouse` sources that pass no user keep working (default
  `aiven_dictionary_user` is `default`).

## Security review {#security-review}

- A local source runs its `SELECT` as `aiven_dictionary_user` without a password, so any user who
  can create a dictionary can read what that user can read. Unchanged from 25.8 and 26.3; it
  relies on the platform giving that user only the access dictionaries need. Upstream's
  `SELECT`-only check limits the statements.
- Remote sources must use TLS, and every failover address is checked against
  `remote_url_allow_hosts`.

## Tests {#tests}

- **Paths:** `tests/queries/0_stateless/aiven_061_clickhouse_dict_addresses_expr.sh`,
  `tests/queries/0_stateless/aiven_061_clickhouse_dict_enforce_secure.sh`,
  `tests/integration/test_aiven_dictionary_user/`
- **Proves:** a mixed local/remote `addresses_expr` is parsed and refused; a remote source without
  `secure` is refused; with `aiven_dictionary_user` set, a local dictionary loads as that user and
  one naming another user is refused.
- **Run:** `./tests/clickhouse-test aiven_061_`;
  `python -m ci.praktika run "integration" --test test_aiven_dictionary_user`
- **Evidence:** local arm64 debug build, 2026-12-01: both stateless tests pass and fail on the
  parent build; upstream `05218_dictionary_invalidate_query_access_checks` passes. The 297
  upstream stateless tests with `clickhouse` sources give the same results on both builds
  (failures are environment-only: datasets, SSD cache paths, test clusters). The integration
  suite runs on Buildkite.

## Rollback {#rollback}

- **Revert:** local dictionaries need `default` again; remote ones may use plain TCP. The
  `aiven_dictionary_user` key must be removed from the configuration first.
- **Persistent state:** none.
- **Disable without rebuild:** none; `aiven_dictionary_user` = `default` gives upstream's user.

## Retirement {#retirement}

Upstream support for `addresses_expr` here (offer it), and upstream ways to choose the account
of local dictionary queries and to require TLS.
