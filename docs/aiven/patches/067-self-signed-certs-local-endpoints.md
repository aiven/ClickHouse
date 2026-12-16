---
description: 'DeltaLake reads through delta-kernel accept a self-signed certificate from an HTTPS endpoint on localhost or 127.0.0.1'
sidebarTitle: '067: Self-signed local DeltaLake endpoints'
slug: '/aiven/patches/067-self-signed-certs-local-endpoints'
title: 'Patch 067: Self-signed certificates for local DeltaLake endpoints'
doc_type: 'reference'
aiven_identity: '067'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch 067 — Self-signed certificates for local DeltaLake endpoints {#patch-067-self-signed-certs-local-endpoints}

## Summary {#summary}

When a DeltaLake table is read through delta-kernel from an HTTPS endpoint whose host is exactly
`localhost` or `127.0.0.1`, the kernel's S3 client accepts a certificate it cannot verify. Every
other endpoint keeps full certificate verification. Aiven carries it for its test environments,
which serve S3 over HTTPS on localhost with a private CA that the kernel cannot be told about.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `d0a99ce495` | carried; host matched as a substring of the endpoint |
| 26.3 | `patch-port(067)` `b8c81c269cb` | `still-needed-but-rewrite`: exact parsed-host match; integration test added |
| 26.8 | `patch-port(067)` | `still-needed`, applied as on 26.3 |

## Background (ClickHouse) {#background}

With `allow_delta_kernel_rs` (default on), DeltaLake tables are read by delta-kernel, which builds
its own S3 client (the Rust `object_store` crate). `S3KernelHelper::createBuilder` passes the
endpoint, bucket, region and credentials to it as string options through the kernel FFI.
ClickHouse's `openSSL` configuration does not reach that client: it trusts the system roots, or
the file named by `SSL_CERT_FILE` / `SSL_CERT_DIR`.

## Problem {#problem}

A test S3 server on localhost with a certificate from a private CA is trusted by ClickHouse's own
S3 client through `openSSL.client.caConfig`, but not by the kernel. The read fails when the
snapshot is opened: `DELTA_KERNEL_ERROR` ... `ObjectStoreError` ... `error sending request`.
`object_store` keeps extra root certificates in its client options, but no string option sets
them, so ClickHouse cannot pass its CA through the FFI.

## Decisions {#decisions}

### Accept invalid certificates on loopback hosts only {#decision-loopback-only}

- **Chosen:** set `allow_invalid_certificates` when the URL is HTTPS and the parsed endpoint host
  is exactly `localhost` or `127.0.0.1`. The host is compared after parsing, so a host such as
  `localhost.example.com` keeps verification.
- **Rejected:** a setting to turn verification off. It would let any endpoint skip verification.
- **Rejected for now:** trusting the test CA through `SSL_CERT_FILE` in the test environment.
  It retires this patch, but needs a change to the test environment, and the file must also
  contain the system roots, because ClickHouse's own default CA loading follows the same variable.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed`

- `S3KernelHelper::createBuilder` is unchanged around the insertion point; 26.8 has no option to
  give the kernel a CA.
- `allow_delta_kernel_rs` is on by default on 26.8, so DeltaLake reads go through the kernel.

## Customer impact {#customer-impact}

- **Who:** nobody in production uses a DeltaLake endpoint on the server's own loopback address;
  the consumers are test environments.
- **What they see:** reads from a local HTTPS endpoint with a self-signed or privately signed
  certificate succeed.
- **Behaviour change:** none for any other endpoint.
- **Upstream tests edited:** none.

## Security review {#security-review}

- **Scope:** loopback hosts only, HTTPS only, only on the delta-kernel S3 path. Traffic to a
  loopback address does not leave the host, so the certificate adds little protection there.
- **Not covered:** `[::1]` keeps verification.

## Tests {#tests}

- **Path:** `tests/integration/test_aiven_delta_self_signed/`. MinIO serves HTTPS with a
  self-signed certificate generated per run (not committed). A forwarder inside the node container
  relays `https://127.0.0.1:9100` to MinIO, so the kernel connects to a loopback host while TLS
  stays end to end. The ClickHouse S3 client accepts the certificate in both runs
  (`configs/client_ssl.xml`), so only the kernel's behaviour changes.
- **Evidence:** on the parent, reading the table through `127.0.0.1` fails with
  `DELTA_KERNEL_ERROR` ... `error sending request` (2026-11-30); with the patch it returns the
  rows. Reading the same table through the non-local `minio1` host is rejected on both.

## Rollback {#rollback}

- **Downgrade:** not supported; services only move forward.
- **Persistent state:** none.

## Retirement {#retirement}

Either the test environment trusts its CA through `SSL_CERT_FILE` for the server process, or the
kernel FFI gains a way to pass root certificates, so ClickHouse can forward `caConfig`. Re-check on
every uplift.
