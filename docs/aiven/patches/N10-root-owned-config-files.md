---
description: 'A CMake option that makes clickhouse-server refuse to run as root and refuse config files that anyone but root can modify'
sidebarTitle: 'N10: Root-owned config files'
slug: '/aiven/patches/N10-root-owned-config-files'
title: 'Patch N10: Build-time gate requiring root-owned config files'
doc_type: 'reference'
aiven_identity: 'N10'
aiven_absorbs: []
aiven_changelog_category: 'Build/Testing/Packaging Improvement'
aiven_settings: []
---

# Patch N10 — Build-time gate requiring root-owned config files {#patch-n10-root-owned-config-files}

## Summary {#summary}

The patch adds the CMake option `ALLOW_NON_ROOT_WRITABLE_CONFIG`. It defaults to `ON`, so a default build
behaves as upstream. With `-DALLOW_NON_ROOT_WRITABLE_CONFIG=0`:
- `clickhouse-server` refuses to start as root;
- `ConfigProcessor` refuses to read a config file unless the file and every directory on its path are on a
  read-only mount, or owned by root and not writable by group or others.

Anyone who can write a file that the server reads as config can add a user, change a password or allowed
hosts, add an HTTP handler with a fixed user, or change any other setting, most of it on the next automatic
reload. A setting that prevented this would live in the config it protects, so the policy is compiled into
the binary.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | `patch-new(N10)` | new patch |
| 26.8.34.13 | `patch-port(N10)` | `still-needed-port-as-is`: the define moves to `config_register.h` and is listed in `system.build_options`; an integration test replaces manual checks |

## Background (ClickHouse) {#background}

- **`ConfigProcessor`.** Loads the main config, merges the `config.d` / `conf.d` files, resolves
  `include_from` and writes the preprocessed copy. The users config, dictionary configs and the executable
  UDF configs go through it too. Every file is opened in `ConfigProcessor::parseConfig`, except the
  preprocessed fallback used when `from_zk` includes fail. That fallback reads a copy the server writes into
  its data directory; on 26.8 the server does not reach it at startup, and stops on the ZooKeeper error
  instead.
- **`ConfigReloader`.** Re-reads the main and users configs every few seconds and on `SYSTEM RELOAD CONFIG`
  / `SYSTEM RELOAD USERS`. When loading fails, it keeps the previous config; the `SYSTEM` queries return the
  error.
- **`clickhouse su`.** Sets the user and group and executes the rest of the command line, for starting the
  server without root inside a container.

## Component tour {#component-tour}

- `src/configure_config.cmake`, `src/Common/config_register.h.in`: the option and its define.
- `programs/server/Server.cpp`: the root refusal and the escape variable, before anything else runs.
- `src/Common/Config/ConfigProcessor.{h,cpp}`: `setRequireRootOwnedConfigFiles` and the ownership check.
- `src/Storages/System/StorageSystemBuildOptions.cpp.in`: exposes the option.

## Problem {#problem}

The server process owns its data directory and can write anything there. If it, or anyone else who is not
root, can also write a file that the server reads as config, a single file write becomes full control of
the server's users and settings, and it survives restarts. A managed deployment writes the config as root
and runs the server as an unprivileged user; nothing in upstream ClickHouse checks that this still holds.

## Decisions {#decisions}

### Refuse to run as root {#decision-root}

- **Chosen:** with the gate off, `clickhouse-server` exits with status 1 when its effective uid is 0.
- **Why:** root can rewrite root-owned files, so for a root process the ownership check protects nothing.
  Inside a container this includes the container's uid 0.

### Check every file in `parseConfig` {#decision-parse-config}

- **Chosen:** check in `ConfigProcessor::parseConfig` and before the preprocessed fallback.
- **Why:** every config reader goes through these two places, including readers added later. The 26.8
  validator for unknown server settings re-reads the same files through `parseConfig` and is covered too.
- **What is checked:** the file and every parent directory, for both the path as given and its canonical
  path, so a symlink cannot lead into, or sit in, a writable directory. A POSIX ACL that grants write access
  shows up in the group bits and is refused too.
- **Rung:** 3, build-time gate.

### Escape for test harnesses {#decision-escape}

- **Chosen:** `CLICKHOUSE_ALLOW_NON_ROOT_WRITABLE_CONFIG=1` in the server's environment turns both checks
  off, and prints a warning to stderr.
- **Why:** test harnesses run the server as root or with configs they own. The variable is set by whoever
  starts the process, so it cannot be enabled through the config files the check protects.

## Approach {#approach}

- `mainEntryClickHouseServer` reads the escape variable. Without it, it refuses root and calls
  `ConfigProcessor::setRequireRootOwnedConfigFiles(true)`.
- `checkConfigFileWritableOnlyByRoot` walks the path with `statvfs` (a read-only mount is accepted) and
  `stat` (owner must be root, no group or other write bit), and throws `CANNOT_LOAD_CONFIG` otherwise.
- `clickhouse-client`, `clickhouse-local` and `clickhouse-keeper` never turn the check on.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-port-as-is`

- **Conflicts:** only context in `ConfigProcessor.cpp`, and `config.h.in`, because 26.8 keeps the Aiven
  gates in `config_register.h`. The logic is unchanged.
- **New readers on 26.8:** the validator for unknown server settings in `ServerSettings.cpp` re-reads the
  main config, the merged files and the `include_from` sources. It uses `ConfigProcessor::parseConfig`, so
  the check applies there too, and those files have already passed it when the server loaded them.
- **New on 26.8:** `ALLOW_NON_ROOT_WRITABLE_CONFIG` is listed in `system.build_options`, so tests can read
  the build's behaviour.

## Downstream contract {#downstream-contract}

- The package build passes `-DALLOW_NON_ROOT_WRITABLE_CONFIG=0`.
- The control plane starts the server as an unprivileged user and writes every config file, and every
  directory above it, owned by root and not writable by group or others.
- The production service never sets `CLICKHOUSE_ALLOW_NON_ROOT_WRITABLE_CONFIG`.

## Customer impact {#customer-impact}

- **Who:** none directly; customers cannot write server config files.
- **What changes:** a node whose config ownership is wrong does not start, instead of running on a config
  it could have rewritten. A config change written with the wrong ownership is refused on reload, and the
  server keeps the previous config.
- **Example:**

```text
$ clickhouse server --config-file=/etc/clickhouse-server/config.xml    # as root
This build of clickhouse-server must not run as root. Use `clickhouse su` or the container's `--user`.

SYSTEM RELOAD CONFIG   -- after a config.d file was written by a non-root user
Code: 347. DB::Exception: Refusing to load configuration file '.../config.d/planted.xml':
'.../config.d/planted.xml' must be owned by root and not writable by group or others. (CANNOT_LOAD_CONFIG)
```

## Security review {#security-review}

- **Threat model:** a process running as the server's user, or as any other non-root user on the node,
  that can write files, and tries to change the server's config.
- **Ways in:**

| Path | Upstream | With the gate off |
|---|---|---|
| New file in `config.d` / `users.d`, applied on reload | applied | refused, previous config kept |
| Main config or merged file not owned by root | loaded | server does not start |
| Group- or world-writable directory on the path | loaded | refused |
| Root-owned symlink into a writable directory | followed | refused |
| Server started as root | runs | refuses to start |

- **Default:** open (`ON`); the gate closes only in a package that passes `=0`.
- **Not covered:** `from_zk` substitutions, which come from ZooKeeper rather than files, and environment
  variables, which are set by whoever starts the server.

## Tests {#tests}

- `test_aiven_root_owned_config` (integration). The harness's own server reads configs owned by the host
  user, so it runs with the escape variable. Each test lays out a config tree owned by root inside the
  container, starts a second server as a non-root user with `clickhouse su`, and reads the gate from
  `system.build_options`:
  - root refusal and the escape variable (`clickhouse server --version` as root);
  - a root-owned tree starts;
  - refused at startup: a group-writable `config.d`, a merged file owned by the server's user, a main config
    owned by the server's user, a world-writable `users.xml`, a parent directory owned by the server's user;
  - refused on reload, previous config kept: a planted `config.d` file (`SYSTEM RELOAD CONFIG`), a planted
    `users.d` user (`SYSTEM RELOAD USERS`, the user cannot log in), a root-owned target file reached through
    a symlink into a writable directory;
  - `clickhouse-local` still reads a config the user owns;
  - with a `from_zk` include and ZooKeeper unreachable, the server does not start from the preprocessed
    copy, which the server's user can write. Upstream does not fall back to it either, so both builds fail
    to start; the case fails on a default build if upstream starts using the copy.

  With the gate on, every case checks upstream behaviour instead, so the test passes on both builds.
- `ConfigProcessorRequireRootOwnedConfigFiles` (gtest): the check itself, which is compiled into every
  build, refuses a merged file in a world-writable directory whatever user runs the test.
- Not covered: a read-only mount (the test container cannot mount).

### Evidence {#evidence}

Local Debug build, aarch64, 2026-12-11.

- **Parent:** `test_aiven_root_owned_config` fails 11 of 12 tests, because the parent has no
  `ALLOW_NON_ROOT_WRITABLE_CONFIG` row in `system.build_options`.
- **Patched, gate on:** 13 of 13 pass; the gtests `ConfigProcessor*` pass.
- **Patched, package flags:** 13 of 13 pass (36 of 36 with `--count 3` before the ZooKeeper case was
  added); the gtests `ConfigProcessor*` pass.
- **Unreachable ZooKeeper:** a server with a `from_zk` include fails to start on both builds; the default
  build stops on the ZooKeeper connection error and never loads the preprocessed copy.
- **Upstream tests, gate on:** `test_config_reloader_interval`, `test_config_substitutions`,
  `test_config_yaml_main`, `test_config_hide_in_preprocessed` and `test_dictionaries_config_reload` pass.

## Rollback {#rollback}

- **Revert:** safe for a default build. For a gated package, re-opening the gate is a packaging change.

## Retirement {#retirement}

Retire if upstream offers a config ownership check that does not depend on the config it protects.
