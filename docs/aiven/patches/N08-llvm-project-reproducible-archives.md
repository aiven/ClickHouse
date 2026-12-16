---
description: 'Dossier for the Aiven patch that points the llvm-project submodule at an Aiven fork whose GitHub source archives are reproducible'
sidebarTitle: 'N08: Reproducible llvm-project archives'
slug: '/aiven/patches/N08-llvm-project-reproducible-archives'
title: 'Patch N08: Use the Aiven fork of llvm-project with reproducible source archives'
doc_type: 'reference'
aiven_identity: 'N08'
aiven_absorbs: []
aiven_changelog_category: 'Build/Testing/Packaging Improvement'
aiven_settings: []
---

# Patch N08 — Use the Aiven fork of llvm-project with reproducible source archives {#patch-N08-llvm-project-reproducible-archives}

## Summary {#summary}

The Aiven RPM downloads each submodule as a GitHub-generated archive and checks it against a pinned
SHA512. llvm-project's `.gitattributes` makes GitHub rewrite one file in that archive on every
download, so the checksum can change without any change to the source. The submodule now points at
`aiven/llvm-project`, branch `aiven/clickhouse-v26.8.34.13`: the commit 26.8 pins plus the removal
of that attribute.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | `patch-new(N08)` `6a9ab458edc` (Joe Lynch); fork branch `aiven/clickhouse-v26.3.42.3` = `1e8c7547d52` + `88bd16b574c` | new |
| 26.8 | `patch-port(N08)`; fork branch `aiven/clickhouse-v26.8.34.13` = `c7f5fc7904a` + cherry-pick of `88bd16b574c` (`5394aae754e`) | `still-needed`, new fork branch for the 26.8 pin |

## Background (ClickHouse) {#background}

`contrib/llvm-project` is ClickHouse's copy of LLVM (`ClickHouse/llvm-project`). Its `.gitattributes`
marks `clang/bindings/python/.git_archival.txt` as `export-subst`, so GitHub fills in `git describe`
output when it builds an archive.

## Problem {#problem}

The `describe-name` line depends on the nearest tag GitHub sees and on the length of the abbreviated
hash. For 26.8's pin it is `llvmorg-16-init-134236-gc7f5fc7904a38e` today. A new tag in the
repository or a longer abbreviation changes the archive's SHA512 but not its size, and the RPM
build then fails its source check. This happened on 26.3. On 2026-12-10 the 26.8 archive still
matched the checksum pinned in aiven-core, so the risk has not materialized on 26.8 yet.

## Decisions {#decisions}

### Fork branch per pin {#decision-fork}

- **Chosen:** the 26.3 approach: a branch in `aiven/llvm-project` with one commit removing the
  `export-subst` line, on top of the exact commit ClickHouse pins.
- **Rejected:** building the tarball with `git archive` and storing it in the lookaside cache. It
  would cover every submodule, but changes how the packaging fetches sources; out of scope here.
- **Rung:** build-time change (rung 3).

## Approach {#approach}

`.gitmodules` points `contrib/llvm-project` at `https://github.com/aiven/llvm-project` with
`branch = aiven/clickhouse-v26.8.34.13`, and the submodule moves from `c7f5fc7904a` to
`5394aae754e`. The trees differ only in `.gitattributes`, so the build is unchanged.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`. 26.8 pins a newer LLVM commit, so the 26.3 fork branch cannot be reused;
the one-line commit was cherry-picked onto the new pin. The attribute is still present upstream
(ClickHouse and llvm/llvm-project).

## Customer impact {#customer-impact}

None. The compiled code is identical.

## Security review {#security-review}

The build now trusts `aiven/llvm-project` instead of `ClickHouse/llvm-project`. The fork branch is
the upstream commit plus one change to `.gitattributes`, which `git diff c7f5fc7904a 5394aae754e`
shows.

## Tests {#tests}

- **Paths:** none.
- **Proves:** the build and test lanes check out the submodule from the fork and pass.
- **Run:** Buildkite clickhouse-7629.
- **Evidence:** `git diff --stat c7f5fc7904a 5394aae754e` is `.gitattributes | 2 --`. The fork's
  archive URL serves the commit. Buildkite on this commit (see the PR).

## Rollback {#rollback}

Revert the commit; the submodule goes back to `ClickHouse/llvm-project` at `c7f5fc7904a`.

## Retirement {#retirement}

When the RPM stops using GitHub-generated archives, or when upstream llvm-project drops the
`export-subst` attribute. Each LLVM bump in ClickHouse needs a new fork branch until then.

## Packaging {#packaging}

The RPM reads the source URL from the spec, not from `.gitmodules`. `deps/clickhouse268/clickhouse268.spec`
in aiven-core must download `https://github.com/aiven/llvm-project/archive/5394aae754e56bbf56e4342edae85be6cf0fb6ef.tar.gz`,
with its SHA512 in `sources`, for the fix to take effect.
