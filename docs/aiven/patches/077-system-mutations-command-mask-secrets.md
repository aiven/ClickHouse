---
description: 'Dossier for the Aiven patch that hides secret arguments in mutation commands shown to users and written to logs'
sidebarTitle: '077: Mask secrets in mutation commands'
slug: '/aiven/patches/077-system-mutations-command-mask-secrets'
title: 'Patch 077: Hide secrets in system.mutations.command'
doc_type: 'reference'
aiven_identity: '077'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 077 — Hide secrets in `system.mutations.command` {#patch-077-hide-secrets-in-system-mutations-command}

## Summary {#summary}

A mutation such as `ALTER TABLE … UPDATE … = encrypt(…, 'key')` keeps its full
text, secrets included, because the server has to execute it later. Upstream
shows that text unchanged in `system.mutations.command` and in two server log
lines, while the same query in `system.query_log` is masked. The patch renders
mutation commands with secrets hidden wherever they are shown or logged. The
persisted text, which the mutation runs from, is unchanged.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | `patch-port(077): Hide secrets in system.mutations.command column`, first at `33351f9519e` (2026-09-08), latest at `69ad6c45f6c` on 26.3.77.6 | ported |
| 26.8 | `patch-port(077): Hide secrets in system.mutations.command column`, one commit on 26.8.34.13 | `still-needed-but-rewrite` |

Originally written by Joe Lynch.

## Background (ClickHouse) {#background}

ClickHouse masks **secret arguments** (passwords, keys, credentials in table
functions and in functions such as `encrypt`) when it formats an AST for
display: `formatForLogging` and `formatForErrorMessage` always hide them, and
`SHOW CREATE` hides them unless the user holds `displaySecretsInShowAndSelect`.
Masking works on the AST, so text has to be parsed before it can be masked.

A mutation is stored as text. `MutationCommand::ast_text` holds the output of
`formatWithSecretsOneLine`, and `MutationCommands::writeText` persists it to
the table's mutation files or to Keeper. The AST is not cached:
`MutationCommand::ast` parses `ast_text` again on each call.

## Component tour {#component-tour}

- `src/Storages/System/StorageSystemMutations.cpp`: `fillData` builds one row
  per mutation command from `MergeTreeData::getMutationsStatus`. The
  `command` column used to be copied from `MergeTreeMutationStatus::command`,
  which is `ast_text`.
- `src/Storages/MutationCommands.cpp`: `writeText` persists commands and, if
  they fail to parse back, adds them to the exception message; `toString`
  formats commands for messages. Its callers are the `Mutating part … with
  mutation commands` trace line in `MutateFromLogEntryTask`, the
  `Executing lightweight update with commands` debug line in `MergeTreeData`,
  and an exception message in `StorageSystemWasmModules`.
- `src/Interpreters/InterpreterKillQueryQuery.cpp`: `KILL MUTATION` reads
  `system.mutations.command` and parses it to compute the access rights needed
  to kill the mutation. So the displayed text must stay parseable.

## Problem {#problem}

A user who can read `system.mutations` for a table sees every pending and
finished mutation command on it in full, including key and credential
arguments that `system.query_log` masks for the same query. The server log
carries the same text at trace and debug level. Anyone who reads logs or
`system.text_log` therefore reads the secrets as well.

## Decisions {#decisions}

### Mask at display time, not at storage time {#decision-mask-at-display}

- **Chosen:** keep `ast_text` with secrets and format a masked copy where the
  text leaves the server: the `system.mutations.command` column, log lines and
  exception messages.
- **Rejected:** storing the masked text. The mutation executes from
  `ast_text`, so a masked key would change what the mutation computes.
- **Rung:** 4, one funnel per output.

### Always mask, regardless of grants {#decision-always-mask}

- **Chosen:** `system.mutations.command` is always masked, like
  `system.query_log.query`.
- **Rejected:** showing secrets to users with `displaySecretsInShowAndSelect`
  via `canDisplaySecrets`. That privilege is meant for `SHOW CREATE` in
  backups, and backup tools do not read `system.mutations`. Admin users of the
  managed configuration hold it, and the control plane expects them to see the
  masked text as well.
- **Rung:** n/a, policy.

### Mask in `fillData`, not in `getMutationsStatus` {#decision-mask-in-fill-data}

- **Chosen:** `formatMutationCommandForDisplay` is called per row in
  `StorageSystemMutations::fillData`.
- **Rejected:** masking in the two `getMutationsStatus` implementations.
  `ServerAsynchronousMetrics` also calls them on each update and never reads
  `command`, so masking there would parse every mutation command on every
  metrics cycle.
- **Rung:** n/a, mechanism.

### Reparse with the default parser limits {#decision-default-parser-limits}

- **Chosen:** parse with `DBMS_DEFAULT_MAX_PARSER_DEPTH` and
  `DBMS_DEFAULT_MAX_PARSER_BACKTRACKS`. A parse failure propagates.
- **Why it is safe:** `MutationCommands::writeText` refuses to persist commands
  that do not parse back with exactly these limits, and `readText` loads them
  with the same limits. Every command reachable through `getMutationsStatus`
  has passed that check.
- **Rejected:** returning the unmasked text if parsing fails. That would leak
  the secret on the error path.
- **Rung:** n/a, mechanism.

### `MutationCommands::toString` always hides secrets {#decision-to-string-hides}

- **Chosen:** change `toString` from `formatWithSecretsOneLine` to
  `formatForLogging`, and use it in the `writeText` exception message.
- **Why:** all three callers are log lines or exception messages; persistence
  goes through `writeText`, which keeps formatting with secrets.
- **Rejected:** a second masked method next to an unmasked `toString`. That
  leaves the unmasked one as the obvious choice for the next log line.
- **Rung:** n/a, mechanism.

## Approach {#approach}

`formatMutationCommandForDisplay` in `MutationCommands.cpp` parses one
`ast_text` with the shared `parseAlterCommand` and returns
`formatForLogging`; an empty input gives an empty string. `fillData` inserts
its result into the `command` column. `MutationCommands::toString` returns
`ast()->formatForLogging()`. The `writeText` exception message prints
`toString` instead of the persisted string.

Masking follows upstream's rules for each function: it replaces the secret
arguments with the string literal `'[HIDDEN]'`, and for some functions, such
as `encrypt`, every argument after the first. The text still parses. The
command type and the assigned column names are never masked, and they are all
`InterpreterAlterQuery::getRequiredAccessForCommand` reads, so `KILL MUTATION`
computes the same required access rights. A command without secrets renders
exactly as before, because `formatForLogging` and `formatWithSecretsOneLine`
differ only in hiding secrets.

`latest_fail_reason` needs no change: the expression names in a failed
mutation's exception already carry `[HIDDEN id: N]` in place of secret
arguments.

Non-goals:

- The persisted mutation files and Keeper mutation nodes keep the text with
  secrets; the mutation executes from them. Reading Keeper through
  `system.zookeeper` needs its own grant.
- `system.part_log` and `system.query_log` are unchanged; the query log is
  masked upstream.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- `MutationCommand` no longer stores an AST. `getMutationsStatus` copies
  `ast_text`, so the 26.3 hunks in `ReplicatedMergeTreeQueue.cpp` and
  `StorageMergeTree.cpp` no longer apply. The masking moved to the column.
- On this line the patch also covers `MutationCommands::toString`, which
  feeds the trace and debug log lines, and the `writeText` exception message.

## Customer impact {#customer-impact}

- **Who:** anyone reading `system.mutations`, the server log or
  `system.text_log`.
- **What they see:** secret arguments as `'[HIDDEN]'` in
  `system.mutations.command` and in the mutation log lines. Mutation results
  are unchanged.
- **Example:**

```sql
ALTER TABLE t UPDATE payload = hex(encrypt('aes-128-ecb', toString(id), 'key-of-16-bytes!')) WHERE id < 5;
SELECT command FROM system.mutations WHERE table = 't';
-- Before: (UPDATE payload = hex(encrypt('aes-128-ecb', toString(id), 'key-of-16-bytes!')) WHERE id < 5)
-- After:  (UPDATE payload = hex(encrypt('aes-128-ecb', '[HIDDEN]')) WHERE id < 5)
```

- **Exact-text filters:** a filter such as `KILL MUTATION WHERE command = '…'`
  with the full original text no longer matches a command that contains a
  secret; use `mutation_id` or `LIKE`.

## Security review {#security-review}

- **Threat model:** a user who can read mutation metadata or logs, but not the
  queries that created the mutations, learns keys or credentials passed to
  those mutations.
- **Ways in:**

| Path | Kind | Covered by |
|---|---|---|
| `system.mutations.command` | `system.*` table | `formatMutationCommandForDisplay` in `fillData` |
| `Mutating part … with mutation commands` | server log, `system.text_log` | `MutationCommands::toString` |
| `Executing lightweight update with commands` | server log, `system.text_log` | `MutationCommands::toString` |
| `writeText` parse-back failure | exception message | `MutationCommands::toString` |
| `system.query_log.query` | `system.*` table | upstream masking |
| `KILL MUTATION` result `command` column | statement result | reads `system.mutations`, so masked |
| `system.mutations.latest_fail_reason` | `system.*` table | upstream masking of expression names |

- **Default:** always on; no setting.
- **Over-blocking:** none. Only the displayed text changes; `KILL MUTATION`
  still parses it.
- **Untrusted input:** the text is reparsed with the default limits, which
  every persisted command already satisfies.

## Tests {#tests}

- **Path:** `tests/queries/0_stateless/aiven_077_system_mutations_command_mask_secrets.sql`
  and its reference file.
- **Proves:** with `encrypt` and a literal key, the key is absent and
  `[HIDDEN]` is present in `system.mutations.command` for `MergeTree` and
  `ReplicatedMergeTree`, in the `MutateFromLogEntryTask` trace line and in the
  lightweight update debug line. `KILL MUTATION` succeeds on the masked row. A
  command without secrets is rendered exactly as before.

### Evidence {#evidence}

Local Debug build, aarch64, 2026-12-07. Without the patch, all four checks
show the key and no `[HIDDEN]`. With the patch, the test passes. 191 upstream
tests matching `mutation`, `kill_mutation` and `system_mutations` ran with the
patch on the minimal local server configuration. Every failure traced to that
configuration: no `system.part_log`, `system.transactions` or
`system.query_log`, missing storage policies, the `user_files` path, or
replicas that cannot fetch from each other. `04238_kill_mutation_subquery_multi_block`,
`01900_kill_mutation_parallel_long` and
`01045_zookeeper_system_mutations_with_parts_names` pass.

## Rollback {#rollback}

- **Revert:** safe. No persisted format changes; `ast_text` is written as
  before.

## Retirement {#retirement}

Retire if upstream masks `system.mutations.command` and the mutation log
lines. Re-check on every uplift for new outputs of `ast_text` or
`MutationCommands`.
