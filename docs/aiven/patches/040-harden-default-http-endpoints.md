---
description: 'Do not register the unauthenticated replicas_status endpoint and the optional web UIs by default on the HTTP and interserver ports'
sidebarTitle: '040: Default HTTP endpoints'
slug: '/aiven/patches/040-harden-default-http-endpoints'
title: 'Patch 040: Harden the default HTTP endpoints'
doc_type: 'reference'
aiven_identity: '040'
aiven_absorbs: ['N05']
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 040 — Harden the default HTTP endpoints {#patch-040-harden-default-http-endpoints}

## Summary {#summary}

Without an `<http_handlers>` section the server registers a set of default endpoints. This patch
removes `/replicas_status`, `/binary`, `/merges`, `/jemalloc`, `/clickstack`, `/schema` and
`/processors-profile` from that set, on the HTTP, HTTPS and interserver ports. `/`, `/ping`, `/play`,
`/dashboard`, `/js/`, `/docs` and `/webterminal` stay. Every removed endpoint can still be enabled
with an explicit `<http_handlers>` rule; `clickstack` and `processors_profile` become rule types for
that. Aiven carries it because `/replicas_status` answers without authentication with the names and
replication lag of every replicated table, and the optional web UIs are not needed by the service.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `1151af44bb8` (`/replicas_status`) | original carry |
| 26.3 | `patch-port(040)` (`/replicas_status`), `patch-new(N05)` (optional web UIs) | two patches |
| 26.8.34.13 | `patch-port(040,N05)`, one commit | `still-needed-but-rewrite`: merged into one patch; new endpoints `/schema` and `/processors-profile` |

## Background (ClickHouse) {#background}

- **Default handlers.** `addCommonDefaultHandlersFactory` registers the default endpoints. It is used
  for the HTTP and HTTPS ports when the configuration has no `<http_handlers>` section, or has one
  with `<defaults/>`, and always for the interserver port.
- **`/replicas_status`.** `ReplicasStatusHandler` iterates over every `ReplicatedMergeTree` table. It
  answers `Ok.` or, with `?verbose=1` or when a replica lags, lists each table with its delay; a
  lagging replica gets status 503. It does not authenticate the request.
- **Web UIs.** Static pages served from the binary. They run queries only with credentials the user
  enters, but they share the origin of the HTTP interface.
- **Rule types.** An `<http_handlers>` rule names a handler type (`replicas_status`, `binary`,
  `merges`, `jemalloc`, `schema`, `play`, ...) and a URL; this is how an endpoint is enabled
  explicitly.

## Component tour {#component-tour}

- `src/Server/HTTPHandlerFactory.cpp`: `addCommonDefaultHandlersFactory` and the rule types in
  `createHandlersFactoryFromConfig`.
- `src/Server/NotFoundHandler.cpp`: the text of the 404 response.
- `programs/server/index.html`: the landing page shown to browsers at `/`.

## Problem {#problem}

Upstream 26.8 registers `/replicas_status` by default on every HTTP port, including the interserver
port, so anyone who can reach the port can list the replicated tables and learn whether a replica
lags. It also registers seven optional web UIs, two more than 26.3 had (`/schema`,
`/processors-profile`), and the landing page and the 404 text advertise them.

## Decisions {#decisions}

### One patch for 040 and N05 {#decision-one-patch}

- **Chosen:** remove `/replicas_status` and the optional web UIs in one commit.
- **Why:** both change the same registration function, the same landing page and the same tests,
  and the decision for each endpoint is made in one place.
- **Rung:** 4, runtime change in the fork.

### Remove in code, not through configuration {#decision-code}

- **Chosen:** do not register the endpoints by default.
- **Rejected:** a managed `<http_handlers>` section that lists only the wanted endpoints. It does not
  reach the interserver port, which always uses the defaults, and every new upstream default would
  appear until the list is updated.
- **Rejected:** `enable_verbose_replicas_status = false`. It hides the table names only; the
  unauthenticated health signal stays.

### Keep `/docs` and `/webterminal` {#decision-keep}

- **Chosen:** keep both default endpoints.
- **Why:** `/docs` is static reference content. `/webterminal` authenticates the user like the HTTP
  interface; whether it is enabled is decided by the managed configuration (`enable_webterminal`).

### Rule types for every removed UI {#decision-rule-types}

- **Chosen:** add the `clickstack` and `processors_profile` rule types.
- **Why:** every removed endpoint stays available through an explicit rule, so enabling one is a
  configuration change, not a code change.

## Approach {#approach}

`addCommonDefaultHandlersFactory` no longer registers the seven endpoints or adds them to the path
hints of the 404 response. `createHandlersFactoryFromConfig` accepts `clickstack` and
`processors_profile`. The 404 text no longer suggests `/replicas_status`; its first line is
unchanged. The landing page drops the links to the removed UIs.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- 26.8 adds the default endpoints `/schema`, `/processors-profile` and `/docs`, and enables
  `/webterminal` by default. `/schema` and `/processors-profile` are removed, `/docs` and
  `/webterminal` kept.
- Upstream tests that exercise the removed defaults are deleted (`02952_binary`, `03256_merges`,
  `03916_clickstack`, `04257_schema_route`, `04305_clickstack_dynamic_routes`) or lose those cases
  (`04502_http_static_compression`, the defaults case of `test_http_handlers_config`).

## Downstream contract {#downstream-contract}

- The control plane relies on `/` and `/ping` answering `Ok.`, `/play` and `/dashboard` being
  served, and `/replicas_status` answering 404 with `There is no handle /replicas_status`, on the
  HTTP and the interserver port.
- The managed configuration sets `enable_webterminal`.

## Customer impact {#customer-impact}

- **Who:** users and tools that call the removed endpoints.
- **What they see:** 404 for `/replicas_status`, `/binary`, `/merges`, `/jemalloc`, `/clickstack`,
  `/schema` and `/processors-profile`; the landing page links only to the kept UIs.
- **How to get an endpoint back:** an `<http_handlers>` rule with `<defaults/>` and the handler type.
- **Example:**

```text
$ curl -s -o /dev/null -w '%{http_code}\n' http://localhost:8123/replicas_status
Before: 200
After:  404
```

## Security review {#security-review}

- **Threat model:** a client that reaches an HTTP port without credentials.
- **Ways in:**

| Path | Before | After |
|---|---|---|
| `/replicas_status` on the HTTP, HTTPS and interserver ports | table names, delays, lag signal | 404 |
| Optional web UIs | static pages on the API origin | 404 |
| 404 text and landing page | advertise the endpoints | advertise only the kept ones |

- **Default:** always on; no setting.
- **Persistent state:** none.

## Tests {#tests}

- `aiven_040_default_http_endpoints`: on the HTTP port the removed endpoints answer 404, the kept ones
  200, and the 404 text does not mention `/replicas_status`.
- `test_aiven_default_http_endpoints`: on the interserver port the removed endpoints answer 404 with
  the unchanged first line, `/replicas_status?verbose=1` does not list delays, and `/`, `/ping`,
  `/play` and `/dashboard` are served; the `clickstack` and `processors_profile` rule types serve
  their UI.
- `test_http_handlers_config::test_headers_in_response`: explicit `replicas_status`, `binary` and
  `merges` rules still work.

### Evidence {#evidence}

Local Debug build, aarch64, 2026-12-11.

- **Parent:** `aiven_040_default_http_endpoints` fails: the seven endpoints answer 200 and the 404
  text mentions `/replicas_status`. On the interserver port all eight removal cases fail. The opt-in
  node does not start, because the `clickstack` and `processors_profile` rule types are unknown.
- **Patched:** both tests pass, as do `04502_http_static_compression` and `test_http_handlers_config`.

## Rollback {#rollback}

- **Revert:** safe; only the default endpoint set changes.

## Retirement {#retirement}

Retire if upstream stops registering these endpoints by default.
