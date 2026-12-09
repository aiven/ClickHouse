---
description: 'Dossier for the Aiven patch that sends console logs to the systemd journal as structured entries when running under systemd'
sidebarTitle: '068: systemd journal logging'
slug: '/aiven/patches/068-systemd-logging'
title: 'Patch 068: Console logging to the systemd journal'
doc_type: 'reference'
aiven_identity: '068'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 068 — console logging to the systemd journal {#patch-068-systemd-logging}

## Summary {#summary}

When the server runs under systemd (`JOURNAL_STREAM` is set) and the journal socket is reachable,
the console log goes to the journal through its native protocol instead of stdout: one entry per
log message, stack traces included, with the syslog priority and ClickHouse fields
(`CLICKHOUSE_QUERY_ID`, `CLICKHOUSE_SOURCE`, `CLICKHOUSE_TIMESTAMP`, `TID`, `CODE_FILE`,
`CODE_LINE`). Otherwise nothing changes.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `fc8f70cca6d` (Joe Lynch) | original |
| 26.3 | `patch-port(068)` `e77b3dc6fcb` | as-is |
| 26.8 | `patch-port(068)` | `still-needed`; two fixes, see Drift |

## Background (ClickHouse) {#background}

`Loggers::buildLoggers` (`src/Loggers/Loggers.cpp`) builds the log channels; the console one is
`OwnFormattingChannel` around `Poco::ConsoleChannel`. Since 26.3 logging is asynchronous by
default (`logger.async`): `OwnSplitChannel` queues `ExtendedLogMessage`s (text plus the query id,
thread and time of the logging call) and a background thread formats and writes them. systemd
turns every stdout line into a separate journal entry with one priority.

## Problem {#problem}

Through stdout a stack trace becomes dozens of journal entries, all at the same priority, without
the query id as a field, so journal queries and alerts by priority or query do not work.

## Decisions {#decisions}

### A journal channel behind the console channel {#decision-journal-channel}

- **Chosen:** `SystemdJournalChannel` speaks the journal's native datagram protocol and replaces
  `ConsoleChannel` for the console log only when `JOURNAL_STREAM` is set and
  `/run/systemd/journal/socket` connects. `OwnFormattingChannel` passes it the original
  `ExtendedLogMessage`, so the fields describe the logging call.
- **Rejected:** linking `libsystemd`; the protocol is a few lines.
- **Rung:** edit to upstream code (rung 5); an upstream candidate (rung 2).

## Approach {#approach}

- `src/Loggers/SystemdJournalChannel.{h,cpp}` (new): connects once; `MESSAGE` in the binary form
  (newlines kept), `PRIORITY` mapped from the Poco level, the ClickHouse fields; send errors are
  ignored.
- `Loggers::buildLoggers`: uses it for the console channel under systemd, else the console.
- `OwnFormattingChannel` (upstream file): if its channel is the journal one, hands it the formatted
  text with the original message (`logFormatted`) instead of a plain `Poco::Message`.

## Concept {#concept}

Under systemd, logs should be journal entries with fields, not lines of text.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- Poco in 26.8 has a `PRIO_END` level; the priority switch maps it like the debug levels (it
  failed to compile).
- Fixed on this port: with asynchronous logging, the default since 26.3, the journal channel took
  the query id, thread and time from the logging thread, so `CLICKHOUSE_QUERY_ID` was never set and
  `TID`/`CLICKHOUSE_TIMESTAMP` described the logging thread. `OwnFormattingChannel` now passes the
  original message.

## Customer impact {#customer-impact}

- Services under systemd: the console log is in the journal as one entry per message; it no
  longer appears on stdout. `journalctl CLICKHOUSE_QUERY_ID=<id>` finds a query's log.
- The file logs (`logger.log`, `logger.errorlog`) are unchanged.
- Elsewhere: no change.

## Security review {#security-review}

The same log text goes to the journal instead of stdout, which systemd already sent to the
journal. No new data.

## Tests {#tests}

- **Paths:** none in the tree: a test would need a journal socket at the fixed path.
- **Proves:** n/a.
- **Run:** start the server with `JOURNAL_STREAM` set and console logging on, run a failing query,
  `journalctl --all CLICKHOUSE_QUERY_ID=<id>`.
- **Evidence:** by hand on a local arm64 debug build against the VM's journald (2026-12-01): the
  query's error is one entry with `PRIORITY=3`, the full stack trace in `MESSAGE`, the right
  `CLICKHOUSE_SOURCE`, `CODE_FILE`/`CODE_LINE`, and `TID` matching the text; 28 entries carry the
  query id; nothing goes to stdout. Before the metadata fix no entry carried a query id. The parent
  build writes these lines to stdout.

## Rollback {#rollback}

- **Revert:** the console log goes to stdout again, one journal entry per line.
- **Persistent state:** none.
- **Disable without rebuild:** unset `JOURNAL_STREAM` in the service, or disable console logging.

## Retirement {#retirement}

Upstream journal support (offer this patch).
