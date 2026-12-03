---
description: 'Dropped: IPv6 literal hosts in S3 endpoint URLs; the AWS SDK handles the brackets itself since the SDK version ClickHouse 26.3 pins'
sidebarTitle: '023: IPv6 S3 endpoint host (dropped)'
slug: '/aiven/patches/023-fix-ipv6-s3-object-storage-host'
title: 'Patch 023: IPv6 S3 endpoint host (dropped)'
doc_type: 'reference'
aiven_identity: '023'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch 023 — IPv6 S3 endpoint host (dropped) {#patch-023-fix-ipv6-s3-object-storage-host}

## Summary {#summary}

The patch made S3 endpoints with an IPv6 literal host, such as `http://[::1]:9000/bucket/`, usable
by changing the host validation in the Aiven fork of the AWS SDK. Upstream fixed the same problem
in the SDK itself, and the SDK version that ClickHouse pins since 26.3 already contains that fix.
It is not carried on 26.8; IPv6 S3 endpoints keep working.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `abd678347b9`, a `contrib/aws` bump to the fork commit `30c8374334b` | carried |
| 26.3 | no own commit; the fork commit `c930cb8e8c5` came in with `patch-port(015)` `49530d4db52` | `already-applied` through `015`'s submodule pointer |
| 26.8 | `patch-drop(023)` | dropped, `obsoleted-by-upstream` |

## Background (ClickHouse) {#background}

S3 clients are built on the AWS SDK. Before each request, `AWSClient::AttemptExhaustively`
checks the endpoint host with `Aws::Utils::IsValidHost` and fails the request with
`Invalid DNS Label found in URI host` when the check fails. An IPv6 literal appears in a URL in
brackets (`[::1]`), and `IsValidHost` accepts a bare IPv6 address but not the bracketed form.

## Problem {#problem}

Older SDK versions passed the URI authority, brackets included, to `IsValidHost`. Every request to
an S3 endpoint with an IPv6 literal host failed with `Invalid DNS Label found in URI host` before
it reached the network.

## Decisions {#decisions}

### Drop {#decision-drop}

- **Chosen:** drop. Upstream AWS SDK commit `66712fa8190` ("handle brackets in ipv6 authority
  string") makes `AWSClient` validate `URI::GetHost`, which strips the brackets, so the bare
  address reaches the IPv6 check that `IsValidHost` already has. The ClickHouse SDK pin
  `22f694afbdc` on 26.3 and 26.8 contains it; the 25.8 pin does not.
- **Rejected:** keep the fork commit. It only accepts the bracketed form in `IsValidHost`, which
  no longer receives it, and it adds POSIX-only includes to an SDK source file on every rebase of
  the fork.
- **Not affected:** the SDK clients on the Smithy code path still validate the authority. None of
  the SDK libraries ClickHouse builds (`core`, `s3`, `kms`, `glue`) uses that path.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `obsoleted-by-upstream`

- On 26.3 this patch was recorded as `already-applied` because `015` pinned the fork branch tip,
  which also carried this commit. That was true, but the commit had already become redundant
  there.
- The Aiven AWS SDK fork branch for 26.8 carries only the commit for `015`.

## Customer impact {#customer-impact}

none — same as 26.3. S3 endpoints with an IPv6 literal host work for disks and for the `s3`
table function.

## Security review {#security-review}

n/a — removes a fork change to host validation; upstream validation applies unchanged.

## Tests {#tests}

Checked on 26.8 with the upstream SDK pin and without this patch: the `s3` table function reads
from a plain HTTP server bound to `[::1]`, and writes and reads with SigV4 signing against an
object store bound to `[::1]`. A request to a closed IPv6 port fails with `Connection refused`,
the same as for IPv4, not with `Invalid DNS Label found in URI host`. No test is ported; the 26.3
line had none for this patch.

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none.

## Retirement {#retirement}

Dropped. Fixed upstream in the AWS SDK before the 26.3 pin.
