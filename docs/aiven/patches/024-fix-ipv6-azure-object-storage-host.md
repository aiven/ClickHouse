---
description: 'Azure Blob Storage disks accept a storage account URL with an IPv6 literal host'
sidebarTitle: '024: IPv6 Azure storage host'
slug: '/aiven/patches/024-fix-ipv6-azure-object-storage-host'
title: 'Patch 024: IPv6 Azure storage host'
doc_type: 'reference'
aiven_identity: '024'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch 024 — IPv6 Azure storage host {#patch-024-fix-ipv6-azure-object-storage-host}

## Summary {#summary}

An Azure Blob Storage disk accepts a `storage_account_url` with an IPv6 literal host, such as
`http://[::1]:10000/devstoreaccount1`, and its requests reach that host. Aiven carries it because
managed services and their tests reach storage over IPv6. Without it the server refuses such a
disk at startup.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `1abdc712c0` | carried; URL check and a `contrib/azure` bump |
| 26.3 | `patch-port(024)` `02b344788f9` | URL check; the SDK change came in with `016` |
| 26.8 | `patch-port(016,024)` | carried in one change with `016`, which shares the fork of `contrib/azure` |

## Background (ClickHouse) {#background}

`processEndpoint` checks `storage_account_url` against a regular expression in
`validateStorageAccountUrl` before any client is built. The URL then goes to the Azure SDK, whose
`Azure::Core::Url` splits it into scheme, host, port and path, and builds it again for every
request.

## Problem {#problem}

Two places break on a bracketed IPv6 host:

- the regular expression allows only letters, digits, `-`, `.` and `:` in the host, so `[::1]` is
  refused with `Blob Storage URL is not valid`;
- the SDK's `Url` takes the first `:` after the scheme as the start of the port, so
  `http://[::1]:10000/...` fails with `stoi`.

## Decisions {#decisions}

### Fix both places {#decision-both-places}

- **Chosen:** the regular expression accepts a bracketed IPv6 host or a DNS name, followed by an
  optional port, and still matches the whole URL. The fork commit "Support IPv6 hosts in Url"
  parses the bracketed host, stores it without brackets, adds them back when the URL is built,
  and throws `std::invalid_argument` when the closing bracket is missing.
- **Rejected:** a host-name workaround in the managed configuration. Test and production
  storage is reached over IPv6 literals.

### One change with 016 {#decision-one-change}

- **Chosen:** port it together with `016`. Both need the fork of `contrib/azure`, and the
  integration test of `016` reaches its storage over an IPv6 URL, so it covers this patch end to
  end.
- **Rejected:** a separate stateless test of the URL check alone. It would only cover the
  regular expression, not the SDK.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- `validateStorageAccountUrl` and the SDK's `Url` are unchanged between 26.3 and 26.8.
- The fork commit drops a change to the SDK's curl transport, which ClickHouse does not build, and
  adds the closing-bracket check.

## Customer impact {#customer-impact}

- **Who:** services with an Azure disk whose `storage_account_url` has an IPv6 literal host.
- **What they see:** the disk works. Without the patch the server does not start:
  `Blob Storage URL is not valid, should follow the format: ...`.
- **Behaviour change:** a host followed by a port that is not a number, which matched the old
  expression, is now refused at startup instead of failing at the first request.
- **Upstream tests edited:** none.

## Security review {#security-review}

n/a — accepts one more URL form for a disk; the URL comes from the same places as before and
reaches the same client.

## Tests {#tests}

- **Path:** `tests/integration/test_aiven_azure_signature_delegation/` (patch `016`). Every disk
  of the test uses `http://[::1]:10000/devstoreaccount1`, forwarded to Azurite.
- **Evidence:** with the patch the test passes (2026-11-30). On the parent the server exits at
  startup with `Blob Storage URL is not valid ... got: http://[::1]:10000/devstoreaccount1`. With
  the SDK pin's `Url`, parsing that URL throws `stoi`.

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none.

## Retirement {#retirement}

Upstream accepts IPv6 hosts in `validateStorageAccountUrl` and the Azure SDK parses bracketed
hosts. Re-check on every uplift, together with the fork of `contrib/azure`.
