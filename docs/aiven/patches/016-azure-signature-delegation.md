---
description: 'An Azure Blob Storage disk from the server configuration can have its requests signed by a separate signing service instead of holding the account key'
sidebarTitle: '016: Azure signature delegation'
slug: '/aiven/patches/016-azure-signature-delegation'
title: 'Patch 016: Azure signature delegation'
doc_type: 'reference'
aiven_identity: '016'
aiven_absorbs: []
aiven_changelog_category: 'New Feature'
aiven_settings: []
---

# Patch 016 — Azure signature delegation {#patch-016-azure-signature-delegation}

## Summary {#summary}

An Azure Blob Storage disk defined in the server configuration accepts
`<signature_delegation_url>`. Its requests are then signed by the signing service at that URL, so
the server never holds the account key. Aiven carries it for the tiered-storage disk of managed
services, the Azure counterpart of patch `015`. An operator sees no difference while the service
answers; when it does not, every request of that disk fails and none is sent unsigned.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `38e54d35892` | carried; `contrib/azure` on the Aiven fork |
| 26.3 | `patch-port(016)` `e05c541ad72` | `still-needed-but-rewrite`; first integration test |
| 26.8 | `patch-port(016,024)` | `still-needed-but-rewrite`; delegation is a property of the container client, disk-only setting, blob-by-blob deletes |

## Background (ClickHouse) {#background}

The Azure disk talks to Blob Storage through the Azure SDK. With an account key, each request is
signed with *Shared Key*: the SDK's `SharedKeyPolicy` builds a *string to sign* (method, standard
headers, `x-ms-*` headers, canonicalized resource and query) and puts the base64 HMAC-SHA256 of it,
keyed with the account key, into the `Authorization` header. Policies run in a pipeline in order,
and the SDK appends its own `SharedKeyPolicy` after the policies of the client options.

The `contrib/azure` submodule points to the Aiven fork of the SDK. On 26.8 it has two changes:

- `SharedKeyPolicy` is no longer `final`; the request overload of `GetSignature` builds the string
  to sign and calls a protected virtual `GetSignature(const std::string & string_to_sign)`, whose
  default is the previous HMAC. `Send` throws `AuthenticationException` when the signature is
  empty.
- `Azure::Core::Url` parses a bracketed IPv6 host (patch `024`).

## Component tour {#component-tour}

- **`AzureDelegatedKeyPolicy`** (`Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureDelegatedKeyPolicy.{h,cpp}`).
  A `SharedKeyPolicy` whose `GetSignature` posts the string to sign to the signing service and
  returns its answer. The rest of Shared Key (string to sign, `Authorization` header) is the SDK's.
- **`ConnectionParams`** (`AzureBlobStorageCommon.{h,cpp}`). A `signature_delegation_url` member.
  When it is set, `createForContainer` builds the container client without a credential and with
  the delegating policy, and `createForService` throws `LOGICAL_ERROR`.
- **`getSignatureDelegationUrl`** (`AzureBlobStorageCommon.cpp`). Reads the URL from the disk
  section and checks that the disk can use it.
- **Azure object storage creator** (`ObjectStorageFactory.cpp`, `registerAzureObjectStorage`).
  Refuses the setting unless the disk comes from the server configuration, and sets the URL in
  the connection parameters.
- **`AzureObjectStorage`** (`AzureObjectStorage.cpp`). `applyNewSettings` sets the URL again when
  it rebuilds the client of a disk; `removeObjectsIfExist` deletes blob by blob when the
  signature is delegated.

## Problem {#problem}

Without the patch the server must be configured with the key of every storage account it writes
to. Whoever can read the server's configuration or memory holds a credential that is valid for
the whole account until it is rotated, and the account owner cannot decide per request what the
server may do.

## Decisions {#decisions}

### One signer per request {#decision-one-signer}

- **Chosen:** a delegating disk's container client is built from the URL alone, without a
  credential, and the delegating policy is its only signer.
- **Rejected:** adding the delegating policy to a client that also has a credential. The SDK's own
  `SharedKeyPolicy` runs after it and overwrites the `Authorization` header with a signature made
  from the placeholder key.

### Accept the setting only from the server configuration {#decision-server-config-only}

- **Chosen:** the creator throws `ACCESS_DENIED` when the disk section has
  `signature_delegation_url` and the disk was defined in a query, including such a disk loaded
  from existing metadata at startup. The check is the same as in `015`.
- **Rejected:** warning and ignoring the setting when loading existing metadata. A disk that
  silently signs differently than it was defined is worse than a table that fails to load.

### Refuse configurations that would sign another way {#decision-refuse-combinations}

- **Chosen:** `BAD_ARGUMENTS` when the URL is combined with a connection string or a SAS token,
  when `account_name` is missing, when `container_already_exists` is not true, or for an ADLS
  Gen2 endpoint. The container is never created or probed, because only blob requests are
  delegated; the ADLS Gen2 path builds its own clients from the credential.
- **Rejected:** ignoring the URL in these cases, which falls back to another way of signing.

### Delete blob by blob {#decision-delete-blob-by-blob}

- **Chosen:** a delegating disk deletes each blob with its own request, as an ADLS Gen2 disk does.
- **Rejected:** the batch delete used otherwise. The batch is a container request, and the SDK
  removes `x-ms-version` from its subrequests after the policies have signed them, so their
  signatures cannot match. It costs one request per blob instead of one per 256.

### Delegation for disks only {#decision-disks-only}

- **Chosen:** `applyNewSettings` reads the URL only when it rebuilds the client of a disk. Table
  engines rebuild their client from a section of the server configuration through the same
  function, and must not pick it up there.
- **Rejected:** a `RequestSettings` member. Request settings are also loaded per endpoint and
  for table functions, where the setting has no meaning.

## Approach {#approach}

```cpp
if (isSignatureDelegated())
{
    BlobClientOptions options = client_options;
    options.PerRetryPolicies.emplace_back(
        std::make_unique<AzureDelegatedKeyPolicy>(endpoint.account_name, Poco::URI(signature_delegation_url)));
    RawContainerClient raw_client{endpoint.getContainerEndpoint(), options};
    return std::make_unique<ContainerClient>(std::move(raw_client), endpoint.prefix);
}
```

The protocol is one `POST` per signed request:

- request: `{"stringToSign": "<string to sign>"}`, `Content-Type: application/json`;
- response: `200` with `{"signature": "<base64 of a 32-byte HMAC>"}`.

Anything else — a connection error, a timeout (30 seconds), a non-`200` status, a redirect, a
body that is not JSON or a value that is not 44 base64 characters ending in `=` — throws from the
policy, before the request is sent. The SDK does not retry it. The account name comes from
`account_name`; the account key is never used.

Connections to the service are not kept alive, because it may close an idle connection at any
time. The `Host` header carries the port, and an IPv6 address in brackets.

## Concept {#concept}

A credential that lives in a separate process can only be used through it, so a leak of the
server's configuration no longer leaks the account. In a policy pipeline the last policy to
write a header wins, so the delegating policy must be the only one that signs.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- The fork of `contrib/azure` is rebased on the 26.8 pin as two commits; the signing hook
  also checks for an empty signature.
- The URL lives in `ConnectionParams` instead of `RequestSettings`, and the account name comes
  from the endpoint, so the policy is added only where the container client is built.
- The Azure disk deletes in batches and has an ADLS Gen2 write path; both are handled above.
- The table function's connection parameters are not touched; their request settings never carry
  the URL.
- A configuration reload that adds the URL to an existing disk rebuilds its client, but deletes
  keep the batch until the next restart, because the connection parameters of the object storage
  are fixed at creation. The batch then fails; nothing is sent unsigned. The managed configuration
  sets the URL when it creates the disk.

## Customer impact {#customer-impact}

- **Who:** services whose server configuration defines an Azure disk with
  `signature_delegation_url`.
- **What they see:** nothing while the service answers. When it does not, operations on that disk
  fail with the error of the call to the service, for example
  `Received error from remote server ... HTTP status code: 404`, or
  `The signing service at ... returned a value that is not a Shared Key signature`.
- **A disk defined in a query** with `signature_delegation_url` is refused:

```sql
CREATE TABLE t (id Int64) ENGINE = MergeTree ORDER BY id
SETTINGS disk = disk(type = azure_blob_storage, storage_account_url = '...', container_name = '...',
    account_name = '...', account_key = '...', signature_delegation_url = '...');
-- Code: 497. DB::Exception: Setting `signature_delegation_url` of disk `...` is only accepted
-- from the server configuration. (ACCESS_DENIED)
```

- **Limitation:** a delegating disk needs `container_already_exists` set to true, and does not
  support `use_native_copy`.
- **Upstream tests edited:** none.

## Security review {#security-review}

- **Threat model:** a SQL user who wants requests signed with the server's identity. The signing
  service does not know who asked; a signature it returns is as good as the account key for that
  request.
- **Identity:** the signature is made with the identity of the service, chosen by whoever writes
  the server configuration. Nothing a SQL user sends selects it.
- **Ways in:**

| Path | Kind | Covered by |
|---|---|---|
| disk in `storage_configuration` | config | allowed; written by the control plane |
| `disk(...)` in a table definition | SQL | `ACCESS_DENIED` in the creator; tested |
| query-defined disk loaded at startup | metadata | same check, `ACCESS_DENIED` |
| configuration reload of a disk | config | `applyNewSettings`, disks only |
| `azureBlobStorage` table function and engine, named collections, `AzureQueue`, backups | config or SQL | their connection parameters never get the URL |
| using a configured disk by name from SQL | SQL | the server's disk access rules |

- **Default:** off; nothing delegates without the key in a disk section.
- **Fail closed:** every failure throws before the request is sent, never in local signing; the
  test checks that nothing reaches the storage.
- **Untrusted input:** the string to sign is written as a JSON string with `writeJSONString`; the
  response is validated as base64 of 32 bytes before it reaches the `Authorization` header.
- **Accepted risks:** none in this patch.

## Tests {#tests}

- **Path:** `tests/integration/test_aiven_azure_signature_delegation/`
- **Signing proxy:** it validates every string to sign the way a policy-enforcing signing service
  does: `x-ms-date` format and clock skew, account, container and prefix, an allow-list of blob
  operations that refuses container requests and batches, and a `Host` header with port. It
  serializes the string to sign again before signing, so the signature only matches if ClickHouse
  builds it in canonical form. The same process forwards `[::1]:10000` to Azurite, so the disks use
  an IPv6 storage URL.
- **Proves:** a disk without a usable key, calling the proxy over IPv6, goes through a move to the
  disk, a merge, a configuration reload, a mutation, single and block uploads, moves back and forth
  and `DROP`, which removes all its blobs, and the proxy rejects none of its requests. A wrong
  signature is rejected by Azurite. A signing service that answers with an error or with a value
  that is not a signature fails the write without any blob reaching the storage. A disk defined in
  a query is refused with `ACCESS_DENIED` and the proxy is not called.
- **Run:** `python -m ci.praktika run "integration" --test test_aiven_azure_signature_delegation`
- **Evidence:** with the patch all five pass (2026-11-30). On the parent the server does not start,
  because the IPv6 storage URL is refused (patch `024`). With the batch delete kept for delegating
  disks, `DROP` leaves every blob behind and the proxy refuses the batch; without the signature
  check, the malformed value reaches Azurite; without the configuration check, the query-defined
  disk is accepted.

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none. The URL lives in the server configuration only.
- **Disable without rebuild:** remove `signature_delegation_url` and configure the account key on
  the disk, then restart.

## Retirement {#retirement}

Upstream gains a way to delegate Shared Key signing to an external process, or the managed
configuration gives the server credentials of its own for the tiered-storage account. Re-check on
every uplift, together with the fork of `contrib/azure`.
