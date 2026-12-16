---
description: 'Dossier for the Aiven patch that adds zk_uptime to the mntr four-letter command of ClickHouse Keeper'
sidebarTitle: '069: zk_uptime in Keeper mntr'
slug: '/aiven/patches/069-zk-uptime-keeper-mntr'
title: 'Patch 069: zk_uptime in Keeper mntr'
doc_type: 'reference'
aiven_identity: '069'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 069 — zk_uptime in Keeper mntr {#patch-069-zk-uptime-keeper-mntr}

## Summary {#summary}

ClickHouse Keeper's `mntr` reports `zk_uptime`: milliseconds since the Keeper server started or
last changed its Raft role (became leader or follower), on every server. Aiven's monitoring uses
it to see restarts and elections.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `1502b77d882` (Joe Lynch) | original |
| 26.3 | `patch-port(069)` `58075bf1021` | as-is |
| 26.8 | `patch-port(069)` | `still-needed`; context conflicts with upstream's new `zk_leader_uptime` |

## Background (ClickHouse) {#background}

`mntr` (`src/Coordination/FourLetterCommand.cpp`) prints `Keeper4LWInfo`, filled by
`KeeperServer::getPartiallyFilled4LWInfo`. Raft role changes arrive as NuRaft callbacks
(`BecomeLeader`, `BecomeFollower`) in `KeeperServer::callbackFunc`.

## Problem {#problem}

Without an uptime, monitoring cannot tell a Keeper that restarted or changed role.

## Decisions {#decisions}

### Keep zk_uptime next to upstream's zk_leader_uptime {#decision-keep}

- **Chosen:** keep the Aiven field. Upstream 26.8 added `zk_leader_uptime`, printed only on the
  leader and counting only leadership; followers and standalone servers have nothing.
- **Rejected:** dropping it in favour of `zk_leader_uptime`; followers would lose the metric and
  the monitoring would need changes.
- **Rung:** edit to upstream code (rung 5); upstream candidate (rung 2).

## Approach {#approach}

`KeeperServer::role_start_time` is set at construction, on `BecomeLeader` and on
`BecomeFollower`; `getPartiallyFilled4LWInfo` turns it into `uptime_ms`; `mntr` prints
`zk_uptime` after `zk_server_state`.

## Concept {#concept}

A server-level uptime should be visible on every server.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- Upstream added `zk_leader_uptime` and election metrics next to the patched lines; the patch
  applies around them unchanged.

## Customer impact {#customer-impact}

Keeper `mntr` has one more line, `zk_uptime`.

## Security review {#security-review}

n/a.

## Tests {#tests}

- **Paths:** `tests/integration/test_keeper_four_word_command/test.py` (`test_cmd_mntr` asserts
  `zk_uptime > 0`; upstream suite, not run by the fork's lanes).
- **Proves:** `mntr` reports a positive, growing `zk_uptime`.
- **Run:** `python -m ci.praktika run "integration" --test test_keeper_four_word_command`
- **Evidence:** standalone `clickhouse keeper` from a local arm64 debug build (2026-12-01):
  `zk_uptime` 3727, then 5831 two seconds later; the parent build has no such line.

## Rollback {#rollback}

- **Revert:** the line disappears.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Upstream reporting an uptime on every server, and the monitoring moved to it.
