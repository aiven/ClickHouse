---
description: 'Dossier for the Aiven patch that compiles out the ThreadFuzzer pthread wrappers'
sidebarTitle: '039: Disable thread fuzzer'
slug: '/aiven/patches/039-disable-thread-fuzzer'
title: 'Patch 039: Disable the ThreadFuzzer pthread wrappers'
doc_type: 'reference'
aiven_identity: '039'
aiven_absorbs: []
aiven_changelog_category: 'Build/Testing/Packaging Improvement'
aiven_settings: []
---

# Patch 039 — disable the ThreadFuzzer pthread wrappers {#patch-039-disable-thread-fuzzer}

## Summary {#summary}

ClickHouse wraps `pthread_mutex_lock` and `pthread_mutex_unlock` in every Linux build so its
ThreadFuzzer test tool can inject delays. The wrappers find the real functions through glibc
private symbols, which has broken with newer glibc. The patch compiles the wrappers out; the
fuzzer itself is a test tool and off in production.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `32e9abc1599` (Tilman Moeller, Kevin Michel) | original |
| 26.3 | `patch-port(039)` `631458c7a99` | as-is |
| 26.8 | `patch-port(039)` | `still-needed`, as-is |

## Background (ClickHouse) {#background}

`src/Common/ThreadFuzzer.cpp` defines its own `pthread_mutex_lock`/`unlock` when
`THREAD_FUZZER_WRAP_PTHREAD` is set (Linux without TSan/MSan). They forward to glibc's
`__pthread_mutex_lock@GLIBC_2.2.5` (or `dlsym(RTLD_NEXT)` under ASan), and add a delay only if
the `THREAD_FUZZER_*` environment variables are set.

## Problem {#problem}

Every mutex operation of the server goes through the wrapper, which depends on versioned glibc
internals; the code's own comments describe the glibc 2.36 breakage it works around. Aiven gains
nothing from the wrappers in production.

## Decisions {#decisions}

### Compile the wrappers out {#decision-compile-out}

- **Chosen:** `THREAD_FUZZER_WRAP_PTHREAD` is always 0. The rest of ThreadFuzzer (signal-based
  yields in tests) stays.
- **Rejected:** a build option; nothing else selects it.
- **Rung:** build-time change (rung 3).

## Approach {#approach}

Replace the platform condition with `#define THREAD_FUZZER_WRAP_PTHREAD 0`.

## Concept {#concept}

Test instrumentation should not interpose libc functions in production binaries.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- The condition and the glibc workarounds are unchanged since 26.3; applies cleanly.

## Customer impact {#customer-impact}

None visible. Mutex calls go straight to glibc. `THREAD_FUZZER_pthread_mutex_*` environment
variables have no effect (they are for upstream's stress tests).

## Security review {#security-review}

n/a.

## Tests {#tests}

- **Paths:** none.
- **Proves:** n/a — a build-level change with no SQL surface.
- **Run:** `nm -C ThreadFuzzer.cpp.o | grep pthread_mutex_lock`
- **Evidence:** local arm64 debug build, 2026-12-01: the object has 20 `pthread_mutex_lock` /
  `pthread_mutex_unlock` symbols on the parent and none with the patch; the server builds.

## Rollback {#rollback}

- **Revert:** the wrappers come back.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream making the wrappers opt-in at build time.
