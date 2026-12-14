---
description: 'Keep the bundled OpenSSL sources, build instructions and version header in sync with upstream'
sidebarTitle: 'N15: Bundled OpenSSL'
slug: '/aiven/patches/N15-bundled-openssl'
title: 'Patch N15: Update bundled OpenSSL'
doc_type: 'reference'
aiven_identity: 'N15'
aiven_absorbs: []
aiven_changelog_category: 'Build/Testing/Packaging Improvement'
aiven_settings: []
---

# Patch N15 — Update bundled OpenSSL {#patch-n15-bundled-openssl}

## Summary {#summary}

This patch updates the bundled `OpenSSL` from `3.5.8` to `3.5.9`. It carries
[upstream's maintenance update](https://github.com/ClickHouse/ClickHouse/pull/124278)
so that moving to the 26.8 LTS does not downgrade the library. Operators can check
`OPENSSL_VERSION` in `system.build_options` after deploying the new binary.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 25.8 | `6b2f6527ad1` | Updated from `3.5.7` to `3.5.9` |
| 26.3 | `patch-new(N11)` `b4a028c539a` | Backported upstream `7f1da28b450` |
| 26.8 | `patch-port(N15)` | `still-needed-and-applies`; `N11` already identifies `GRANT ... EXCEPT` on this line |

## Background {#background}

ClickHouse compiles the bundled library from an explicit list of source files.
Updating the host's `OpenSSL` package does not replace this code in an existing binary.

## Component tour {#component-tour}

- `contrib/openssl` pins the source tree in `ClickHouse/openssl`.
- `contrib/openssl-cmake/CMakeLists.txt` builds `crypto` and `ssl` from `CRYPTO_SRC`
  and `SSL_SRC`. It also reads `OPENSSL_VERSION_STR` from the common header.
- `contrib/openssl-cmake/common/include/openssl/opensslv.h` supplies the version
  macros used by the build and its consumers.

## Problem {#problem}

The 26.8 base pins `3.5.8`, while the maintained 26.3 line already bundles `3.5.9`.
Changing only the source pin would leave the build referring to a deleted file and
reporting the old version.

## Decisions {#decisions}

Use the exact revision selected by upstream, `e20d8f40abc`, rather than the tip
of a dependency branch. The update needs no separate fork, runtime setting or
change to `.gitmodules`.

## Approach {#approach}

Update the pin and common version header together. Add `crypto/rbtree/rbtree.c`
and replace `ssl/quic/quic_sf_list.c` with `ssl/quic/quic_strm_reas.c`.

## Concept {#concept}

`system.build_options` reports the header version. Check the source pin and the
build instructions independently; the version string alone cannot prove which
sources were compiled.

## Drift on this uplift {#drift-on-this-uplift}

`still-needed-and-applies`. The 26.8 build adds portable C implementations for
`OPENSSL_NO_ASM`, including MSan builds. Applying only the two source-list changes
preserves that logic.

## Customer impact {#customer-impact}

The new binary uses the same bundled library version as the maintained 26.3 line.
No SQL or configuration changes are required.

## Security review {#security-review}

This backport includes upstream's certificate processing fix for `CVE-2026-35189`.
It updates the library used for both incoming and outgoing TLS connections.
Certificate trust, client identity checks and the configured TLS endpoints remain
under the existing ClickHouse policy. No user input selects the library version.
The change applies to debug and release builds and takes effect when the new
binary starts, not on `SYSTEM RELOAD CONFIG`.

## Tests {#tests}

Compare the three build inputs with upstream `7f1da28b450`, rebuild `clickhouse`
and check the result:

```sql
SELECT value FROM system.build_options WHERE name = 'OPENSSL_VERSION';
```

Expect `3.5.9` instead of `3.5.8`. A permanent test should exercise the library's
behavior rather than pin a maintenance version. Use these existing tests:

```bash
./tests/clickhouse-test 01318_encrypt 02124_encrypt_decrypt_nullable \
    04327_encrypt_decrypt_constant_key_no_iv 04337_encrypt_decrypt_block_modes
python -m ci.praktika run integration --path "$PWD/build/programs/clickhouse" \
    --test test_ssl_cert_authentication test_aiven_external_db_ssl \
    test_postgresql_ssl test_grpc_protocol_ssl
```

On 26.8, all four encryption tests passed, as did the native and HTTPS certificate,
external database and gRPC suites. In `test_postgresql_ssl`, 28 cases passed and
four inline dictionary cases failed with both `3.5.8` and `3.5.9`: patch `036`
requires a named collection before the dictionary opens a TLS connection.
The named-collection cases passed with `3.5.9`.

## Forward compatibility {#forward-compatibility}

This change introduces no persistent state or metadata migration. Each node
uses its own bundled library during a rolling upgrade.

## Retirement {#retirement}

Drop the backport when the target LTS bundles `3.5.9` or a later release with
the fix and matching build integration.
