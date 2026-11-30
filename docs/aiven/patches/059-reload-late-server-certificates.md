---
description: 'A server certificate whose files appear after startup is loaded and hot-reloaded on configuration reload'
sidebarTitle: '059: Reload late server certificates'
slug: '/aiven/patches/059-reload-late-server-certificates'
title: 'Patch 059: Reload late server certificates'
doc_type: 'reference'
aiven_identity: '059'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch 059 — Reload late server certificates {#patch-059-reload-late-server-certificates}

## Summary {#summary}

A server may start with `openSSL.server.certificateFile` and `privateKeyFile` set but the files
not written yet, and enable its secure ports later through a configuration reload. With this
patch, the server certificate is then registered for hot reload on the next configuration
reload, so later certificate rotations are served without a restart. Aiven carries it because
the managed configuration starts every node this way: the certificate paths are present from
the start, the key material and the secure ports arrive later, and the node is never restarted
for it.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `6cdaaf6a775` | the reload handler calls `tryLoad` instead of `tryReloadAll`; `tryLoadImpl` skips server certificates when neither `tcp_port_secure` nor `https_port` is set |
| 26.3 | `patch-port(059)` `8608b978531` | the reload handler calls `tryLoad` before `tryReloadAll`; the skip is kept and scoped to the server prefix |
| 26.8 | `patch-port(059)` | `still-needed-but-rewrite`: `tryReloadAll` registers the server certificate when it is missing; the skip is dropped |

The 26.3 commit message says the `Server.cpp` change was dropped, but the commit contains it.
That change is the part that keeps certificate rotation working; the skip only removes one log
message at startup.

## Background (ClickHouse) {#background}

`CertificateReloader` keeps one entry per configuration prefix (`openSSL.server.`,
`openSSL.client.`, and the prefixes of contexts that register themselves, such as Keeper's
Raft TLS). An entry holds the certificate and key that a callback on the `SSL_CTX` serves, and
is refreshed when the files change. At startup the server calls `tryLoad` for the server and
client prefixes; on every configuration reload it calls `tryReloadAll`, which only visits
registered entries.

Registering the server prefix needs the default server context from
`SSLManager::defaultServerContext()`. Creating that context loads the configured certificate
and key, and throws when the files do not exist.

## Problem {#problem}

When the server starts before its certificate files exist, `defaultServerContext()` throws
inside `findOrInsert`, before the server prefix is added to the index. The error is logged
(`Error loading private key from file ...`) and the prefix stays unregistered. Later
configuration reloads go through `tryReloadAll`, which never visits it.

Once the files exist and a secure port is added, the port's listener creates the default
context itself, so HTTPS and the secure native port work. But no reload callback is installed:
every later certificate rotation is ignored, and the server keeps serving the certificate it
first found until it is restarted. Nothing is logged.

## Decisions {#decisions}

### Register the server certificate in `tryReloadAll` {#decision-register-in-reload-all}

- **Chosen:** `tryReloadAll` first loads the server prefix when it is not registered yet, then
  reloads every registered entry as before. Once the files exist the default context can be
  created, the prefix is registered, and all later reloads find it.
- **Rejected:** call `tryLoad` in the configuration reload handler, as 25.8 and 26.3 do. It fixes
  only that one caller and loads the server certificate twice on every reload.

### Drop the startup skip {#decision-drop-skip}

- **Chosen:** keep loading the server certificate at startup even without secure ports. The
  startup error is logged once, and once per configuration reload until the files exist.
- **Rejected:** skip the server prefix when neither `tcp_port_secure` nor `https_port` is set.
  On 26.8 the server prefix also carries the reloadable CA certificates and Keeper's Raft TLS
  context, which uses `keeper_server.tcp_port_secure`; the skip would leave both without
  reload. It only removed a log message.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- 26.8 still registers the server prefix only through a successful `findOrInsert`, and the
  reload handler still calls only `tryReloadAll`.
- `tryLoadImpl` now loads CA certificates first (`tryLoadCAImpl`), which the 26.3 skip at its top
  would bypass.
- Embedded Keeper now registers its Raft TLS contexts under the server prefix.

## Customer impact {#customer-impact}

- **Who:** services whose node starts before its certificate files are written, which is every
  managed node.
- **What they see:** a renewed certificate is served after the configuration reload that
  installs it. Without the patch the old certificate is served until the next restart, and the
  service presents an expired certificate once the old one runs out.
- **Behaviour change:** a server with certificate paths but no files logs the
  `Error loading private key` message on each configuration reload until the files appear,
  instead of once at startup.
- **Upstream tests edited:** none.

## Security review {#security-review}

n/a — loads the certificate the configuration already names, at a later time; no new input.

## Tests {#tests}

- **Path:** `tests/integration/test_aiven_late_server_certificates/`. The node starts with
  certificate paths and no files or secure ports. The test installs a certificate, adds
  `https_port` and changes a configuration value, waits until that certificate is served, then
  installs a second certificate, changes the value again and waits for the second one. A
  control test does the same with the certificate present at startup.
- **Evidence:** on the parent, the control test passes and the late-certificate test fails at
  the rotation: the first certificate is still served (2026-11-30). With the patch both pass.
  The upstream tests `test_reload_certificate`, `test_reload_ca_certificate`,
  `test_reload_client_certificate` and `test_keeper_raft_cert_reload` pass.

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none.

## Retirement {#retirement}

Upstream registers the server certificate for reload even when it cannot be loaded at startup,
or retries the registration on configuration reload. A candidate for an upstream contribution:
the problem reproduces with a plain configuration.
