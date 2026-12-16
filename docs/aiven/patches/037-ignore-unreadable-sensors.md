---
description: 'Dossier for the Aiven patch that stops opening EDAC and hwmon sensors at server start'
sidebarTitle: '037: Ignore unreadable sensors'
slug: '/aiven/patches/037-ignore-unreadable-sensors'
title: 'Patch 037: Ignore unreadable sensors'
doc_type: 'reference'
aiven_identity: '037'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 037 — ignore unreadable sensors {#patch-037-ignore-unreadable-sensors}

## Summary {#summary}

The server no longer opens EDAC (memory error counters) and hwmon (hardware monitor) sensors at
start. It was added to stop warnings on developer laptops whose GPU drivers advertise sensors that
cannot be read. As a side effect the `EDAC*` and hwmon `Temperature*` asynchronous metrics are
never reported.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `7a7058eba87` (Tilman Moeller, Kevin Michel) | original |
| 26.3 | `patch-port(037)` `511ca70a4ff` | as-is |
| 26.8 | `patch-port(037)` | `still-needed`, as-is; drop proposed below |

## Background (ClickHouse) {#background}

`AsynchronousMetrics` (`src/Common/AsynchronousMetrics.cpp`) opens `/sys` files at start and
reads them every second. `openEDAC` and `openSensorsChips` find EDAC controllers and hwmon chips;
a sensor that exists but cannot be read is skipped with one warning at start. The update loop
re-opens them only after a read failure.

## Problem {#problem}

On some laptops every start logs warnings for broken hwmon sensors.

## Decisions {#decisions}

### Carry as-is, propose a drop {#decision-carry}

- **Chosen:** remove the two calls from the constructor, as on 26.3, so production keeps the
  behaviour of the current fleet.
- **Proposed for the next review:** drop it. The noise is one warning per broken sensor at start
  and only on developer machines; the cost is losing EDAC memory-error metrics on servers.
- **Rung:** edit to upstream code (rung 5); not an upstream candidate.

## Approach {#approach}

`openEDAC()` and `openSensorsChips()` are not called in the constructor. Their calls in the update
loop only run after a read failure, which cannot happen with no sensors open.

## Concept {#concept}

n/a — a local convenience.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- The constructor and the probe-at-open logic are unchanged since 26.3; applies cleanly.

## Customer impact {#customer-impact}

- `system.asynchronous_metrics` has no `EDAC*` or hwmon `Temperature*` rows. Thermal-zone
  temperatures are unaffected.
- No warnings about unreadable hwmon or EDAC sensors.

## Security review {#security-review}

n/a.

## Tests {#tests}

- **Paths:** none.
- **Proves:** n/a — needs a machine with broken sensors; `/sys` cannot be faked in a test.
- **Run:** n/a.
- **Evidence:** local arm64 debug build, 2026-12-01: builds; the server starts and reports no
  `EDAC*` or hwmon metrics (the VM has neither device, so the parent build reports none either).

## Rollback {#rollback}

- **Revert:** EDAC and hwmon metrics come back; broken sensors log one warning at start.
- **Persistent state:** none.
- **Disable without rebuild:** none.

## Retirement {#retirement}

Dropping it as proposed above, or upstream making the startup warning a debug message.
