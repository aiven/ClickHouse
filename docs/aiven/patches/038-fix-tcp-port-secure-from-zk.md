---
description: 'Dossier for the Aiven patch that takes the secure TCP port from the ports the server listens on'
sidebarTitle: '038: tcp_port_secure from ZooKeeper'
slug: '/aiven/patches/038-fix-tcp-port-secure-from-zk'
title: 'Patch 038: tcp_port_secure from the registered server ports'
doc_type: 'reference'
aiven_identity: '038'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch 038 — tcp_port_secure from the registered server ports {#patch-038-fix-tcp-port-secure-from-zk}

## Summary {#summary}

`Context::getTCPPortSecure()` returns the secure port the server registered when it started
listening, instead of reading `tcp_port_secure` from the configuration. Aiven's configuration takes
the port from ZooKeeper (`from_zk`), which the configuration does not always have when the port is
read. Also, asking `getServerPort` for an unknown port gives `BAD_GET` instead of
`CLUSTER_DOESNT_EXIST`.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `a498627944a` (Tilman Moeller, Kevin Michel) | original |
| 26.3 | `patch-port(038)` `002895d98c5` | as-is |
| 26.8 | `patch-port(038)` | `still-needed-but-rewrite`: upstream added the `server_ports` lock |

## Background (ClickHouse) {#background}

The server registers each port it listens on (`Context::registerServerPort`, from
`Server::createServer`); `getServerPort` (also the SQL function) reads that map.
`getTCPPortSecure` is used for the default port of secure `remote`, `Replicated` database host
ids, `ON CLUSTER` local-host detection, cluster discovery and `clickhouse` dictionaries.

## Problem {#problem}

With `tcp_port_secure` coming from ZooKeeper, reading it from the configuration could give no port,
so those callers fell back to 9440.

## Decisions {#decisions}

### Read the registry {#decision-registry}

- **Chosen:** `getTCPPortSecure` returns `tryGetServerPort("tcp_port_secure")`; `getServerPort`
  uses the same helper.
- **Rejected:** a configuration fallback when the port is not registered yet; not in production
  on 25.8/26.3.
- **Rung:** edit to upstream code (rung 5).

## Approach {#approach}

`Context::tryGetServerPort` (new) reads `server_ports` under upstream's `server_ports_mutex`;
`getTCPPortSecure` and `getServerPort` use it; the unknown-port error is `BAD_GET`.

## Concept {#concept}

Ask the server which port it listens on, not the configuration that may not be complete.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- Upstream added `server_ports_mutex` and `insert_or_assign`; 26.3's locking is dropped.
  `getTCPPortSecure` still reads the configuration.

## Customer impact {#customer-impact}

- `getServerPort('unknown')` fails with `BAD_GET` (code 170) instead of `CLUSTER_DOESNT_EXIST`.
- Before the TCP servers start, the secure port is unknown: code that runs while databases load
  at startup sees none and uses 9440, e.g. the host id of a `Replicated` database with
  `cluster_secure_connection`. Same order and behaviour on 26.3.

## Security review {#security-review}

n/a.

## Tests {#tests}

- **Paths:** `tests/queries/0_stateless/aiven_038_fix_tcp_port_secure_from_zk.sql`
- **Proves:** `getServerPort` of a registered port works and of an unknown one throws `BAD_GET`.
  The `from_zk` case needs Aiven's configuration; with a static port both reads agree.
- **Run:** `./tests/clickhouse-test aiven_038_fix_tcp_port_secure_from_zk`
- **Evidence:** local arm64 debug build, 2026-12-01: passes; fails on the parent build with code
  189 (`CLUSTER_DOESNT_EXIST`).

## Rollback {#rollback}

- **Revert:** the secure port is read from the configuration again.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream reading the bound port.
