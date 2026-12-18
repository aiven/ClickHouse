---
description: 'Dossier for the Aiven patch that lets a Kafka table have zero consumers, so consumption can be paused without dropping the table'
sidebarTitle: '030: Kafka zero consumers'
slug: '/aiven/patches/030-kafka-num-consumers-zero'
title: 'Patch 030: Allow kafka_num_consumers = 0'
doc_type: 'reference'
aiven_identity: '030'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 030 — allow `kafka_num_consumers = 0` {#patch-030-kafka-num-consumers-zero}

## Summary {#summary}

The patch lowers the minimum of the `Kafka` engine setting `kafka_num_consumers` from 1
to 0. Aiven uses 0 to pause consumption of a Kafka integration table without dropping
it, and without relying on SQL a tenant could undo. A paused table starts no consumers
or streaming tasks. Producing messages with `INSERT` is independent of consumption.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.3 | `51b4ef1de3e` | accepts zero consumers |
| 25.8 | `37b61f443b`, `00c97bd77eb` | also guards `StorageKafka2` |
| 26.3 | `patch-port(030)` `9eea1c9341a` | `still-needed`, clean cherry-pick |
| 26.8 | `patch-port(030)` `f3189241c56`, `patch-fix(030)` | keep the upper bound; skip streaming tasks and reject direct reads at zero |

## Background (ClickHouse) {#background}

A `Kafka` table is a stream, not storage. It has `kafka_num_consumers` consumer
slots in one consumer group; background tasks poll them and push blocks
into the materialized views attached to the table. There are two engines behind
`ENGINE = Kafka`: `StorageKafka` (offsets committed to Kafka) and `StorageKafka2`
(offsets kept in Keeper, chosen when `kafka_keeper_path` is set). Both read the same
settings and validate them in `registerStorageKafka`.

## Component tour {#component-tour}

- `src/Storages/Kafka/StorageKafkaUtils.cpp`, `registerStorageKafka` — the factory
  lambda that validates engine settings at `CREATE` and `ATTACH`. Upstream rejects
  `kafka_num_consumers < 1` here; on 26.8 it also rejects values above
  `MAX_KAFKA_NUM_CONSUMERS`.
- `src/Storages/Kafka/StorageKafka.cpp` and `StorageKafka2.cpp`, `getMaxBlockSize` —
  the default block size is `max_insert_block_size / num_consumers`, used when a
  consumer's configuration is built.
- `StorageKafka` creates consumer slots and streaming tasks in its constructor.
  `StorageKafka::startup` schedules the tasks and registers the table.
- `StorageKafka2` creates streaming tasks in its constructor and consumer slots in
  `StorageKafka2::startup`. Replica activation is independent of the slots.

## Problem {#problem}

Without the patch the only ways to stop a Kafka integration from consuming are
`DETACH`/`DROP` of the table or its views, or changing the broker side. Those are
per-table statements that a tenant can run too, and they change what the tenant sees in
the schema. The control plane needs a lever it owns that keeps the table and its views
in place: set the table's consumer count to zero, and back to the real count later.
Upstream refuses that with `Number of consumers can not be lower than 1`.

Accepting zero at creation was not sufficient. With the default
`kafka_thread_per_consumer = 0`, `StorageKafka` still scheduled one shared task.
With a materialized view attached, each retry built a pipeline without sources and
raised `Cannot resize an empty Pipe`. This also affected 25.3, 25.8 and 26.3.
Without a view, an enabled direct read could instead raise
`Can't initialize pipeline with empty pipe`.

## Decisions {#decisions}

### Keep the setting name {#decision-keep-name}

- **Chosen:** use zero on the existing `kafka_num_consumers` setting.
- **Rejected:** a separate `aiven_` pause switch. It would need its own plumbing in both
  engines and would not change stored DDL the control plane already writes.
- **Rung:** edit to an upstream hot path (rung 5). Config (rung 1)
  cannot pause one table; this is a candidate for upstream (rung 2), since "0 means
  paused" is generic.

## Approach {#approach}

Remove the `< 1` check in `registerStorageKafka` and keep upstream's new upper bound.
Guard the division in both `getMaxBlockSize` implementations by treating 0 as 1. With 0
consumers no consumer is built, so that division is not reached today; the guard keeps a
later caller from dividing by zero.

At zero, `StorageKafka` finishes metadata initialization but skips streaming tasks,
consumer slots and the consumer cleanup thread. `StorageKafka2` creates one streaming
task per slot, including none at zero, and keeps its Keeper activation task. It already
requires `kafka_thread_per_consumer = 1` for more than one slot. Both engines reject
direct reads before constructing a pipeline with no sources.

## Concept {#concept}

Zero consumers means zero streaming tasks, even with a view attached. The table and
its views remain available. Pausing does not advance offsets or change broker retention.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-and-applies`

- 26.8 added `MAX_KAFKA_NUM_CONSUMERS` right after the removed check; it stays.
- `StorageKafka2` pre-sizes its slots. A missing consumer in a configured slot is
  distinct from a paused table with no slots.

## Customer impact {#customer-impact}

- `CREATE TABLE ... ENGINE = Kafka SETTINGS kafka_num_consumers = 0` succeeds instead of
  failing with `BAD_ARGUMENTS`. The table consumes nothing until its count is positive
  again.
- A direct `SELECT` from either paused engine fails with `QUERY_NOT_ALLOWED`.
- Positive consumer counts retain their existing scheduling. Upstream tests edited: none.

```sql
CREATE TABLE t (key UInt64) ENGINE = Kafka
SETTINGS kafka_broker_list = '127.0.0.1:9092', kafka_topic_list = 't',
         kafka_group_name = 'g', kafka_format = 'CSV', kafka_num_consumers = 0;
-- Before: Code: 36. DB::Exception: Number of consumers can not be lower than 1. (BAD_ARGUMENTS)
-- After:  Ok.
```

## Security review {#security-review}

n/a — the patch widens a numeric range on an existing setting; it reads no new input and
grants nothing.

## Tests {#tests}

- `tests/queries/0_stateless/aiven_030_kafka_num_consumers_zero.sql` checks creation
  on both engines and the Keeper-backed direct read. Without the original patch both
  `CREATE` statements fail with `BAD_ARGUMENTS`.
- `tests/queries/0_stateless/aiven_030_kafka_paused_streaming.sql` checks both
  threading modes with attached views, direct reads without views, and positive
  controls with two consumers. `system.background_schedule_pool` includes delayed
  tasks, so the test does not depend on the retry interval or a live broker.
- **Run:** `./tests/clickhouse-test aiven_030_kafka`
- **Evidence:** on a local 26.8 debug build before the fix, the paused tables had
  one shared task and both read paths raised logical exceptions. After the fix,
  the two stateless tests passed; the paused tables had no streaming tasks and
  the positive controls had one and two. With a two-partition Kafka broker, offsets
  stayed unchanged while paused and consumption resumed from the committed offsets.
  This does not guarantee immediate consumer group reassignment.

## Rollback {#rollback}

- **Revert:** reverting only `patch-fix(030)` restores the empty-pipeline exceptions.
  Before removing the entire patch, set every paused table back to a positive count
  or it will fail to attach.
- **Persistent state:** the value in stored DDL.
- **Disable without rebuild:** none needed; the patch does nothing unless 0 is used.

## Retirement {#retirement}

Upstream accepting 0 (or adding a pause switch the control plane switches to).
