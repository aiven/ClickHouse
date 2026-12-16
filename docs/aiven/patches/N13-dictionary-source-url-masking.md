---
description: 'Backport of the upstream fix that hides the url and endpoint of an HTTP dictionary source and the password of a MongoDB uri'
sidebarTitle: 'N13: Dictionary source URL masking'
slug: '/aiven/patches/N13-dictionary-source-url-masking'
title: 'Patch N13: Hide credentials in the URL of a dictionary source'
doc_type: 'reference'
aiven_identity: 'N13'
aiven_absorbs: []
aiven_changelog_category: 'Bug Fix'
aiven_settings: []
---

# Patch N13 — Hide credentials in the URL of a dictionary source {#patch-n13-dictionary-source-url-masking}

## Summary {#summary}

The `url` and `endpoint` of an `HTTP` dictionary source are shown as `'[HIDDEN]'` in the
dictionary definition and in the query text, a MongoDB `uri` with a password is masked in the query
text as it already is in the definition, and `system.dictionaries.source` hides the user and
password of an HTTP or MongoDB URL. Aiven carries it because a dictionary URL often carries
credentials, and any user who can see the dictionary reads its definition. It is a backport of
upstream [#133045](https://github.com/ClickHouse/ClickHouse/pull/133045), which is not in 26.8.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.3 | upstream [#133045](https://github.com/ClickHouse/ClickHouse/pull/133045) on the upstream 26.3 branch: `d375921f34e`, `807b4995203`, `ef750c3de79` | upstream |
| 26.8 | `patch-new(N13)`, one commit with the net change of the three | backport |

Written upstream by George Larionov.

## Background (ClickHouse) {#background}

A dictionary source is written as key-value pairs, for example
`SOURCE(HTTP(url '...' format 'CSV'))`. The parser keeps each pair as an `ASTPair`, and
`ASTPair::formatImpl` masks the values of a fixed list of keys (`isSecretKey`) when secrets are not
shown. The query log decides whether to format the query with masking by asking
`IAST::hasSecretParts` first; if that returns false, the text is logged as written.

A loaded dictionary reports where it reads from in `system.dictionaries.source`. That text comes
from `IDictionarySource::toString`, which formats the loaded configuration, not the query.

## Component tour {#component-tour}

- `src/Parsers/ASTFunctionWithKeyValueArguments.cpp`: `isSecretKey` and `ASTPair::hasSecretParts`.
- `src/Dictionaries/HTTPDictionarySource.cpp`: `toString` and the `loadUpdatedAll` trace line.
- `src/Dictionaries/MongoDBDictionarySource.cpp`: `toString`.

## Problem {#problem}

Upstream 26.8 shows the `url` and `endpoint` of an `HTTP` source in `SHOW CREATE DICTIONARY`,
`system.tables.create_table_query` and the query text. Both can carry credentials in the userinfo,
the path or the query string. A MongoDB `uri` password is masked by `formatImpl`, but
`hasSecretParts` does not look at `uri`, so a definition whose only secret is that password is
logged unmasked. `system.dictionaries.source` prints the URL of HTTP and MongoDB sources as
configured.

## Decisions {#decisions}

### Backport the upstream fix as one commit {#decision-backport}

- **Chosen:** apply the net change of the three upstream commits. The first commit adds a
  query-parameter masker that the last one removes again, so the net change is smaller and has no
  dead code.
- **Rejected:** backporting upstream [#123364](https://github.com/ClickHouse/ClickHouse/pull/123364),
  which moves secret-argument declarations next to each engine. It is a large refactor that
  touches many files with Aiven changes.
- **Rung:** 2, upstream backport.

### Hide `url` and `endpoint` whole {#decision-hide-whole}

- **Chosen:** as upstream, hide the whole value of `url` and `endpoint` in the definition.
- **Why:** credentials can sit in the userinfo, the path or any query parameter, and a secret can be
  split between `url` and `endpoint`. Hiding the whole value needs no parsing of the URL.
- **Rung:** n/a, upstream decision.

## Approach {#approach}

`isSecretKey` gains `url` and `endpoint` next to the keys 26.8 already masks. `hasSecretParts`
returns true for a `uri` whose formatted value has a password, so it agrees with `formatImpl`.
`HTTPDictionarySource::toString` and the `loadUpdatedAll` trace line pass the URL through
`maskURICredentials`, and `MongoDBDictionarySource::toString` through `maskURIPassword`.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `still-needed-but-rewrite`

- On 26.8 `isSecretKey` also lists the TLS keys `ssl_ca_pem`, `ssl_cert_pem`, `ssl_key_pem`,
  `sslrootcert_pem`, `sslcert_pem` and `sslkey_pem`. The conflict is textual; `url` and `endpoint`
  are added to that list.
- `MongoDBDictionarySource.cpp` on 26.8 no longer includes `Interpreters/Context.h`; only the
  `maskURIPassword.h` include is added.

## Customer impact {#customer-impact}

- **Who:** users who read dictionary definitions, the query log or `system.dictionaries`.
- **What they see:** `URL '[HIDDEN]'` and `ENDPOINT '[HIDDEN]'` in the definition of an `HTTP`
  dictionary, including dictionaries without credentials in the URL. The masked MongoDB `uri` in
  the query log. `system.dictionaries.source` with the user and password of a URL replaced by
  `[HIDDEN]`.
- **How to see the full value:** a user with the `displaySecretsInShowAndSelect` grant and
  `format_display_secrets_in_show_and_select` enabled still sees the definition as written.
- **Example:**

```sql
CREATE DICTIONARY d (id UInt64, v String) PRIMARY KEY id
SOURCE(HTTP(url 'http://user:pass@example.com/data.csv' format 'CSV'))
LAYOUT(FLAT()) LIFETIME(0);
SHOW CREATE DICTIONARY d;
-- Before: ... SOURCE(HTTP(URL 'http://user:pass@example.com/data.csv' FORMAT 'CSV')) ...
-- After:  ... SOURCE(HTTP(URL '[HIDDEN]' FORMAT 'CSV')) ...
```

## Security review {#security-review}

- **Threat model:** a user who may see a dictionary but not its credentials.
- **Ways in:**

| Path | Kind | Covered by |
|---|---|---|
| `SHOW CREATE DICTIONARY`, `system.tables.create_table_query` | definition | `isSecretKey` (`url`, `endpoint`) |
| `system.query_log`, `system.processes`, query cache | query text | `isSecretKey`; `hasSecretParts` for `uri` |
| `system.dictionaries.source` (HTTP, MongoDB) | runtime text | `toString` masking of the userinfo |
| `loadUpdatedAll` trace line | server log | `maskURICredentials` |

- **Default:** always on; no setting.
- **Persistent state:** none changes; metadata files keep the definition with its secrets.

## Tests {#tests}

- **Paths:** upstream `05317_http_dictionary_source_hides_url_password`,
  `05814_http_dictionary_url_secrets_hidden`, `05815_mongodb_dictionary_uri_password_hidden`,
  the updated reference of `05141_http_dictionary_hide_header_values`, and the updated
  `test_mask_sensitive_info` integration test.

### Evidence {#evidence}

Local Debug build, aarch64, 2026-12-07. On the parent, all four stateless tests fail on exactly the
lines that expect `[HIDDEN]`. With the patch they pass.

## Rollback {#rollback}

- **Revert:** safe; only rendering changes.

## Retirement {#retirement}

Retire when the base LTS contains upstream #133045 or an equivalent.
