---
description: 'Hide the values of credential-like query parameters wherever the server prints an HTTP or S3 URL for display'
sidebarTitle: 'N14: URL query parameter masking'
slug: '/aiven/patches/N14-url-query-parameter-masking'
title: 'Patch N14: Hide credentials in the query string of a displayed URL'
doc_type: 'reference'
aiven_identity: 'N14'
aiven_absorbs: []
aiven_changelog_category: 'Improvement'
aiven_settings: []
---

# Patch N14 — Hide credentials in the query string of a displayed URL {#patch-n14-url-query-parameter-masking}

## Summary {#summary}

When the server prints an HTTP or S3 URL for display, the values of query parameters whose name
marks a secret (`token`, `password`, `key`, `secret`, `signature`, ...) become `[HIDDEN]`, as the
userinfo and the presigned-URL parameters already do. This covers `system.dictionaries.source`,
`last_exception` of a dictionary, `system.schema_inference_cache.source`, HTTP error messages and
the message of the `remote_url_allow_hosts` check. Aiven carries it because a token in the query
string is as much a credential as a password in the userinfo, and these texts reach users who
may see the object but not its credentials.

## Lineage {#lineage}

| LTS | Commits | Outcome |
|---|---|---|
| 26.8.34.13 | `patch-new(N14):` | **origin** |

## Background (ClickHouse) {#background}

- **`maskURICredentials`.** The helper for a whole HTTP or S3 URL. It hides the userinfo
  (`maskURIUserinfo`) and the values of presigned-URL parameters (`maskPresignedURLParameters`).
  Every caller uses the result for display only: messages, logs and system tables.
- **`maskSensitiveQueryParametersInURI`.** Hides the value of every query parameter whose
  percent-decoded name contains `secret`, `password`, `passwd`, `token`, `credential`, `signature`
  or `key`, case-insensitively, or is exactly `sig`. Upstream uses it only for the request logging
  of the server's own HTTP interface.
- **`RemoteHostFilter::checkURL`.** Rejects a URL whose host is not in `remote_url_allow_hosts`;
  the message carried the URL as written.

## Component tour {#component-tour}

- `src/Common/maskURIPassword.h`: `maskURICredentials`.
- `src/Common/maskSensitiveQueryParameters.cpp`: the parameter-name rules.
- `src/Common/RemoteHostFilter.cpp`: `checkURL`.
- Callers of `maskURICredentials`: `HTTPDictionarySource` (`toString`, the `loadUpdatedAll` trace
  line), `ReadWriteBufferFromHTTP`, `WriteBufferFromHTTP`, `HTTPCommon`, `PocoHTTPClient`,
  `StorageURL` and `StorageSystemSchemaInferenceCache`.

## Problem {#problem}

`maskURICredentials` hid the userinfo and the presigned-URL parameters only. A URL such as
`https://api.example.com/data.csv?access_token=...` was printed with its token in
`system.dictionaries.source`, in the `last_exception` of a dictionary that failed to load, in
`system.schema_inference_cache.source`, in HTTP error messages and in server logs.
`RemoteHostFilter::checkURL` printed the URL without any masking, userinfo included. These texts
are shown to users who hold `SHOW DICTIONARIES`, to the owner of the object without the privilege
to display secrets, and to readers of the query log.

## Decisions {#decisions}

### Mask in the shared helper {#decision-shared-helper}

- **Chosen:** `maskURICredentials` also applies `maskSensitiveQueryParametersInURI`.
- **Why:** every display path for a whole URL already goes through it, so one change covers all
  of them, and a future caller gets the same masking.
- **Rejected:** masking at each call site. It repeats the same code in many places and misses new
  callers.
- **Rung:** 3, new Aiven patch.

### Reuse the upstream parameter-name rules {#decision-name-rules}

- **Chosen:** the rules of `maskSensitiveQueryParametersInURI` as they are.
- **Why:** the server already applies them to its own request logs, so a URL is masked the same
  way in both places.
- **Cost:** the `key` substring also matches parameters such as `keyword`; their values are hidden
  in display text too. Display text loses detail, but no request changes.

### One message in `RemoteHostFilter` {#decision-remote-host-filter}

- **Chosen:** mask only the message of `checkURL`.
- **Why:** `checkHostAndPort` prints a parsed host and port, which cannot carry a userinfo or a
  query string.

## Approach {#approach}

`maskURICredentials` runs the userinfo and presigned-URL masking as before, then
`maskSensitiveQueryParametersInURI`, and reports whether anything changed. `checkURL` formats the
URL, passes it through `maskURICredentials` and puts the result in the message.

## Drift on this uplift {#drift-on-this-uplift}

Conclusion: `new`

- `maskSensitiveQueryParametersInURI` exists in 26.8 for request logging; the patch adds a caller.

## Downstream contract {#downstream-contract}

- The control plane reads definitions (`system.tables.create_table_query`, `SHOW CREATE`) with
  secrets displayed; this patch changes no definition, so backups and restores are unaffected.
- No runtime display text is a source of truth for the control plane.

## Customer impact {#customer-impact}

- **Who:** users who read `system.dictionaries`, `system.schema_inference_cache`, error messages,
  the query log or server logs.
- **What they see:** `[HIDDEN]` instead of the value of credential-like query parameters in
  those texts, for every user, including administrators.
- **How to see the full value:** the definition, read with the `displaySecretsInShowAndSelect`
  grant and `format_display_secrets_in_show_and_select` enabled.
- **Example:**

```sql
SELECT source FROM system.dictionaries WHERE name = 'rates';
-- Before: http://api.example.com/rates.tsv?access_token=abc123&region=eu
-- After:  http://api.example.com/rates.tsv?access_token=[HIDDEN]&region=eu
```

## Security review {#security-review}

- **Threat model:** a user who may see an object, its status or an error message, but not the
  credentials in its URL.
- **Ways in:**

| Path | Kind | Covered by |
|---|---|---|
| `system.dictionaries.source` of an `HTTP` dictionary | runtime text | `maskURICredentials` in `toString` |
| `system.dictionaries.last_exception`, query exceptions, `system.query_log` | error message | `maskURICredentials` in `HTTPCommon` and `ReadWriteBufferFromHTTP` |
| `system.schema_inference_cache.source` | runtime text | `maskURICredentials` |
| `remote_url_allow_hosts` rejection | error message | `checkURL` |
| Server logs of HTTP reads, writes and redirects | server log | `maskURICredentials` |

- **Default:** always on; no setting.
- **Persistent state:** none changes.

## Tests {#tests}

- `09061_url_query_parameter_credentials_hidden`: an `HTTP` dictionary that loads from the
  server's own HTTP interface with `password` in the query string, and one that fails to load.
  A user with only `SHOW DICTIONARIES` and the owner of the dictionaries, who has no privilege to
  display secrets, read `source` and `last_exception`; the owner's failing `dictGet` and
  `system.schema_inference_cache.source` of a `url` call are checked as well.
- `test_allowed_url_from_config::test_rejected_url_credentials_hidden`: the `remote_url_allow_hosts`
  message hides the userinfo and the token.
- `04070_url_base_setting`: two expectations of the logged URL change to `?token=[HIDDEN]`.
- `test_mask_sensitive_info`: unchanged, still passes; the definitions with secrets displayed
  are not affected.

### Evidence {#evidence}

Local Debug build, aarch64, 2026-12-10. On the parent, `09061` shows the password in every
checked text, `04070` lacks both `?token=[HIDDEN]` lines, and
`test_rejected_url_credentials_hidden` finds the password in the message. With the patch all
three pass.

## Rollback {#rollback}

- **Revert:** safe; only display text changes.

## Retirement {#retirement}

Retire when the base LTS masks credential-like query parameters in `maskURICredentials` or an
equivalent.
