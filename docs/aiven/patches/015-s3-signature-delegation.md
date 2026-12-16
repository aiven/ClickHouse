---
description: 'An S3 disk from the server configuration can have its requests signed by a separate signing service instead of holding the secret key'
sidebarTitle: '015: S3 signature delegation'
slug: '/aiven/patches/015-s3-signature-delegation'
title: 'Patch 015: S3 signature delegation'
doc_type: 'reference'
aiven_identity: '015'
aiven_absorbs: []
aiven_changelog_category: 'New Feature'
aiven_settings: []
---

# Patch 015 — S3 signature delegation {#patch-015-s3-signature-delegation}

## Summary {#summary}

An S3 disk defined in the server configuration accepts `<signature_delegation_url>`. Its
requests are then signed by the signing service at that URL, so the server never holds the
secret key of the bucket. Aiven carries it for the tiered-storage disk of managed services. An
operator sees no difference while the service answers; when it does not, every request of that
disk fails and none is sent unsigned.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `d3b5e9016f` | carried; `contrib/aws` on the Aiven fork |
| 26.3 | `patch-port(015)` `49530d4db52` | `still-needed-but-rewrite`; new `S3Client` constructor, first integration test |
| 26.8 | `patch-port(015)` | `still-needed-but-rewrite`; upstream constructor kept, signer provider replaced afterwards, disk-only setting |

## Background (ClickHouse) {#background}

The S3 disk talks to the object store through `S3::Client`, a subclass of the SDK's
`Aws::S3::S3Client`. Each request is signed with AWS Signature Version 4 (SigV4): the SDK builds a
*canonical request* (method, path, query, signed headers and payload hash), hashes it into a
*string to sign* together with the date and the credential scope, and computes an HMAC over it
with a key derived from the secret. The signer is looked up by name from the client's
*signer provider* for every request.

The `contrib/aws` submodule points to the Aiven fork of the SDK. Its only change on 26.8 is a
protected virtual `AWSAuthV4Signer::GenerateSignature` that turns the canonical request into the
final signature. Without an override it computes exactly what the SDK computed before. An empty
result makes signing fail: the client returns `CLIENT_SIGNING_FAILURE`, which is not retried,
and the request is never sent.

## Component tour {#component-tour}

- **`AWSAuthV4DelegatedSigner`** (`IO/S3/AWSAuthV4DelegatedSigner.{h,cpp}`). A SigV4 signer whose
  `GenerateSignature` posts the canonical request to the signing service and returns its answer.
  The rest of SigV4 (canonical request, headers, `Authorization` header) is the SDK's.
- **`S3::Client`** (`IO/S3/Client.{h,cpp}`). `ClientSettings::signature_delegation_url`; both
  constructors, the main one and the one used to clone a client, call
  `delegateSigningIfConfigured`, which replaces `m_signerProvider` when the URL is set.
- **`S3Settings`** (`IO/S3Settings.h`). A `signature_delegation_url` member. It is not read by
  `loadFromConfig*`, so neither `<s3>` endpoint sections nor table functions can set it, and
  `applyNewSettings` keeps it because it starts from a copy of the current settings.
- **S3 object storage creator** (`Disks/DiskObjectStorage/ObjectStorages/ObjectStorageFactory.cpp`,
  `registerS3ObjectStorage`). Reads `<signature_delegation_url>` from the disk section and
  refuses it unless the disk comes from the server configuration.
- **`getClient`** (`Disks/DiskObjectStorage/ObjectStorages/S3/diskSettings.cpp`). Passes the URL
  from `S3Settings` to `ClientSettings`.

## Problem {#problem}

Without the patch the server must be configured with the secret key of every bucket it writes
to. Whoever can read the server's configuration or memory holds a credential that is valid for
the whole bucket until it is rotated, and the bucket owner cannot decide per request what the
server may do.

## Decisions {#decisions}

### Keep the upstream client constructor {#decision-upstream-constructor}

- **Chosen:** construct `S3::Client` exactly as upstream does and replace the protected
  `m_signerProvider` in the constructor body when the URL is set.
- **Rejected:** a constructor that takes a signer provider, as on 26.3. It changes the
  constructor of a class with many callers, and the replacement covers the clone constructor
  with one call.

### Accept the setting only from the server configuration {#decision-server-config-only}

- **Chosen:** the creator throws `ACCESS_DENIED` when the disk section has
  `signature_delegation_url` and the disk was defined in a query, including such a disk loaded
  from existing metadata at startup. There is no fallback to local signing.
- **Rejected:** warning and ignoring the setting when loading existing metadata, as the remote
  host filter does. A disk that silently signs differently than it was defined is worse than a
  table that fails to load, and no managed service has such metadata.

### Read the URL once {#decision-read-once}

- **Chosen:** the URL is read when the disk is created. A configuration reload rebuilds the
  client with the same URL; a new URL needs a restart.
- **Rejected:** re-reading it in `applyNewSettings`. The managed configuration never changes the
  URL of an existing disk, and `applyNewSettings` also merges `<s3>` endpoint sections, which
  must not reach this setting.

### No S3 Express {#decision-no-s3-express}

- **Chosen:** the delegating provider has only the SigV4 signer. An S3 Express bucket asks for a
  signer the provider does not have, so its requests fail.
- **Rejected:** a delegating S3 Express signer. No managed disk uses S3 Express.

## Approach {#approach}

```cpp
void Client::delegateSigningIfConfigured()
{
    if (client_settings.signature_delegation_url.empty())
        return;

    auto signer = std::make_shared<AWSAuthV4DelegatedSigner>(
        client_settings.signature_delegation_url,
        credentials_provider,
        Aws::Region::ComputeSignerRegion(client_configuration.region),
        sign_payloads);
    m_signerProvider = std::make_shared<Aws::Auth::DefaultAuthSignerProvider>(signer);
}
```

The signer uses service `s3`, the region and payload policy of the provider it replaces, and
`urlEscapePath = false`, so the path is encoded once in the canonical request, as S3 expects.
`DefaultAuthSignerProvider` also keeps the null signer for requests that are not signed.

The protocol is one `POST` per signed request:

- request: `{"canonicalRequest": "<canonical request>"}`, `Content-Type: application/json`;
- response: `200` with `{"signature": "<64 lowercase hex characters>"}`.

The service computes the string to sign itself, from the `x-amz-date` header in the canonical
request and its own region and service. Anything else — a connection error, a timeout (30
seconds), a non-`200` status, a redirect, a body that is not JSON or a value that is not a
signature — is logged at `ERROR` and returned as an empty signature, which fails the request
before it is sent. The access key ID still comes from the disk configuration, because it is part
of the `Authorization` header; the secret key is never used.

Connections to the service are not kept alive, because it may close an idle connection at any
time. The `Host` header carries the port, and an IPv6 address in brackets.

## Concept {#concept}

A credential that lives in a separate process can only be used through it, so a leak of the
server's configuration no longer leaks the bucket. The signer then is the credential, so who may
configure it matters as much as who could read the key.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- The fork of `contrib/aws` is rebased on the 26.8 pin: only the `GenerateSignature` hook and a
  signer-provider constructor of `S3Client`, which ClickHouse does not use. Header signing now
  checks for an empty signature too.
- `S3::Client` keeps its upstream constructors and `sign_payloads`; `PocoHTTPClientConfiguration`
  is unchanged.
- The setting is read by the object storage creator, where the origin of the disk (server
  configuration, query, or existing metadata) is known. Each `locations` child of a disk goes
  through the same creator.

## Customer impact {#customer-impact}

- **Who:** services whose server configuration defines a disk with `signature_delegation_url`.
- **What they see:** nothing while the service answers. When it does not, operations on that disk
  fail with `SDK failed to sign the request` and the server log shows
  `Signature delegation failed, the request is not sent`.
- **A disk defined in a query** with `signature_delegation_url` is refused:

```sql
CREATE TABLE t (id Int64) ENGINE = MergeTree ORDER BY id
SETTINGS disk = disk(type = s3, endpoint = '...', access_key_id = '...',
    secret_access_key = '...', signature_delegation_url = '...');
-- Code: 497. DB::Exception: Setting `signature_delegation_url` of disk `...` is only accepted
-- from the server configuration. (ACCESS_DENIED)
```

- **Limitation:** a disk whose bucket needs a region redirect fails, because the service signs
  for its own region; the disk has to name the region of the bucket.
- **Upstream tests edited:** none.

## Security review {#security-review}

- **Threat model:** a SQL user who wants requests signed with the server's identity. The signing
  service does not know who asked; a signature it returns is as good as the secret key for that
  request.
- **Identity:** the signature is made with the identity of the service, chosen by whoever writes
  the server configuration. Nothing a SQL user sends selects it.
- **Ways in:**

| Path | Kind | Covered by |
|---|---|---|
| disk in `storage_configuration` | config | allowed; written by the control plane |
| `disk(...)` in a table definition | SQL | `ACCESS_DENIED` in the creator; tested |
| query-defined disk loaded at startup | metadata | same check, `ACCESS_DENIED` |
| `locations` children of a disk | config or SQL | each child goes through the creator |
| `<s3>` endpoint sections, named collections, `s3` table function | config or SQL | not read by `S3Settings` |
| using a configured disk by name from SQL | SQL | the server's disk access rules |

- **Default:** off; nothing delegates without the key in a disk section.
- **Lifecycle:** the URL is fixed at disk creation and kept across configuration reloads and
  client rebuilds, including the clone used for per-request client changes.
- **Fail closed:** every failure ends in `CLIENT_SIGNING_FAILURE` before the request is sent,
  never in local signing; the test checks that nothing reaches the bucket.
- **Untrusted input:** the canonical request is written as a JSON string with
  `writeJSONString`; the response is validated as 64 lowercase hex characters before it reaches
  the `Authorization` header.
- **Accepted risks:** none in this patch.

## Tests {#tests}

- **Path:** `tests/integration/test_aiven_s3_signature_delegation/`
- **Signing proxy:** it validates every canonical request the way a policy-enforcing signing
  service does: required signed headers, payload hash, clock skew, an allow-list of S3
  operations, bucket and key prefix, and a `Host` header with port. It decodes and re-encodes the
  canonical request before signing, so the signature only matches if ClickHouse encodes the path
  once.
- **Proves:** a disk without a usable secret, calling the proxy over IPv6, goes through a move
  to the disk, a merge, a mutation, multipart uploads, moves back and forth and `DROP`, under a key
  prefix with a space, and the proxy rejects none of its requests. A wrong signature is rejected
  by MinIO. A signing service that answers with an error fails the write without any object
  reaching the bucket. A disk defined in a query is refused with `ACCESS_DENIED` and the proxy is
  not called.
- **Run:** `python -m ci.praktika run "integration" --test test_aiven_s3_signature_delegation`
- **Evidence:** on the parent the positive, fail-closed and query cases fail: requests are signed
  locally with the unusable secret and rejected by MinIO, and the query-defined disk is accepted.
  The wrong-signature case passes on both. Without the port and brackets in the `Host` header the
  proxy refuses `Host: ::1`; with the path encoded twice it refuses the key as outside the prefix.
  With the patch all four pass (2026-11-30).

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none. The URL lives in the server configuration only.
- **Disable without rebuild:** remove `signature_delegation_url` and configure the secret key on
  the disk, then restart.

## Retirement {#retirement}

Upstream gains a way to delegate signing to an external process, or the managed configuration
gives the server credentials of its own for the tiered-storage bucket. Re-check on every uplift,
together with the fork of `contrib/aws`.
