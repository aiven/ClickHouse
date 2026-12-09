---
description: 'Dossier for the Aiven patch that counts swapped-out memory against the server memory limit'
sidebarTitle: '041: Swap drift'
slug: '/aiven/patches/041-swap-drift'
title: 'Patch 041: Count swapped-out memory against the memory limit'
doc_type: 'reference'
aiven_identity: '041'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch 041 — count swapped-out memory against the memory limit {#patch-041-swap-drift}

## Summary {#summary}

The global memory tracker learns the process's memory from its resident size (RSS), which excludes
pages moved to swap. With swap enabled, pages drift there, RSS drops, the tracker allows more
allocations, and more pages go to swap, until swap runs out while the server believes it is under
its limit. The patch feeds the tracker RSS plus the swapped-out size and adds a `MemorySwap`
asynchronous metric.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `a05665ce57c` (Tilman Moeller, Kevin Michel) | original |
| 26.3 | `patch-port(041)` `1caf99817c0` | conflict resolved in `MemoryWorker` |
| 26.8 | `patch-port(041)` | `still-needed-but-rewrite`: `MemoryWorker` reserves speculative RSS headroom now |

## Background (ClickHouse) {#background}

`MemoryTracker` (`src/Common/MemoryTracker.cpp`) enforces `max_server_memory_usage`. The
background `MemoryWorker` (`src/Common/MemoryWorker.cpp`) reads the process's memory (jemalloc,
cgroup or `/proc`) every tick, publishes it as the tracker's RSS (`updateRSS`), may correct the
tracked amount (`updateAllocated`), sizes the page cache and drives jemalloc purging.
`AsynchronousMetrics` also publishes RSS. `MemoryStatisticsOS` reads `/proc/self/statm`.

## Problem {#problem}

The limit is enforced on RSS only, so memory in swap is free from the tracker's point of view.

## Decisions {#decisions}

### Count swap where the tracker is fed {#decision-feed}

- **Chosen:** add the process's `VmSwap` to the value given to `updateRSS` and `updateAllocated`,
  in `MemoryWorker` (including its speculative reservation) and `AsynchronousMetrics`. Page cache
  sizing and jemalloc purging keep using RSS.
- **Rejected:** 26.3's `updateRSSPlusSwap` and `updateAllocatedPlusSwap`; they were copies of
  `updateRSS` and `updateAllocated`.
- **Rung:** edit to an upstream hot path (rung 5); upstream candidate (rung 2).

## Approach {#approach}

- `MemoryStatisticsOS` (Linux) reads `/proc/self/status`, the only file with `VmSwap`, mapping
  the `statm` fields to their `status` names; new field `swap`.
- `MemoryWorker::updateResidentMemoryThread`: `resident_and_swap = resident + VmSwap`, used for
  the speculative RSS, its growth delta, `updateRSS` and `updateAllocated`.
- `AsynchronousMetrics`: `MemorySwap`; `updateRSS(resident + swap)`.
- `memory_worker_correct_memory_tracker` documentation mentions swap.

## Concept {#concept}

A memory limit must count all of the process's memory, wherever the kernel put it.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- `MemoryWorker` gained a speculative RSS reservation from the growth of resident memory; it works
  on resident plus swap, so swapping out does not look like a drop in usage.
- `MemoryStatisticsOS` and `MemoryTracker` are as on 26.3; the copied tracker functions are
  dropped. The read buffer is 4 kB (26.3: 2 kB), as `status` lines grow with the CPU count.

## Customer impact {#customer-impact}

- Hosts with swap: `MEMORY_LIMIT_EXCEEDED` comes earlier, at RSS plus swap; the server stops
  pushing itself into swap.
- Without swap: no change.
- `system.asynchronous_metrics.MemorySwap`. `MemoryShared` and `MemoryCode` now come from
  `status` (`RssFile + RssShmem`, `VmExe + VmLib`) and differ slightly from the `statm` values.

## Security review {#security-review}

n/a.

## Tests {#tests}

- **Paths:** `tests/queries/0_stateless/aiven_041_swap_drift.sql`
- **Proves:** the `MemorySwap` metric exists. Swap drift itself needs a host with swap under
  memory pressure.
- **Run:** `./tests/clickhouse-test aiven_041_swap_drift`
- **Evidence:** local arm64 debug build (no swap), 2026-12-01: passes; `MemoryVirtual`,
  `MemoryResident`, `MemoryShared`, `MemoryCode`, `MemoryDataAndStack` and the tracked memory are
  within a few percent of the parent build's and of `/proc/<pid>/status`.

## Rollback {#rollback}

- **Revert:** swapped memory is not counted again; `MemorySwap` disappears.
- **Persistent state:** none.
- **Disable without rebuild:** none; disabling swap on the host avoids the drift.

## Retirement {#retirement}

Upstream counting swap in the memory limit (offer this patch), or running without swap.
