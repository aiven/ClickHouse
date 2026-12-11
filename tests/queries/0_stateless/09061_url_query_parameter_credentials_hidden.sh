#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A credential in the query string of a URL (here the `password` parameter of the HTTP interface) is
# hidden wherever the server prints the URL for display: `system.dictionaries.source` and
# `last_exception` of an `HTTP` dictionary, and `system.schema_inference_cache.source` of `url`.
# The dictionaries are read by a user that only holds `SHOW DICTIONARIES` and by the owner of the
# dictionaries, who holds no privilege to display secrets.

source_user="source_${CLICKHOUSE_DATABASE}"
reader="reader_${CLICKHOUSE_DATABASE}"
owner="owner_${CLICKHOUSE_DATABASE}"
secret="url_query_password_9f3c"

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${source_user}, ${reader}, ${owner}"
$CLICKHOUSE_CLIENT -q "CREATE USER ${source_user} IDENTIFIED WITH plaintext_password BY '${secret}'"
$CLICKHOUSE_CLIENT -q "CREATE USER ${reader} IDENTIFIED WITH plaintext_password BY 'reader_password'"
$CLICKHOUSE_CLIENT -q "CREATE USER ${owner} IDENTIFIED WITH plaintext_password BY 'owner_password'"
$CLICKHOUSE_CLIENT -q "GRANT SHOW DICTIONARIES ON ${CLICKHOUSE_DATABASE}.* TO ${reader}"
$CLICKHOUSE_CLIENT -q "GRANT CREATE DICTIONARY, DROP DICTIONARY, SHOW DICTIONARIES, dictGet ON ${CLICKHOUSE_DATABASE}.* TO ${owner}"
$CLICKHOUSE_CLIENT -q "GRANT READ ON URL TO ${owner}"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.dictionaries TO ${reader}, ${owner}"

base="http://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/?user=${source_user}"
query="query=SELECT+number,toString(number)+FROM+numbers(2)+FORMAT+TabSeparated"

owner_client() { $CLICKHOUSE_CLIENT --user "${owner}" --password owner_password "$@"; }
reader_client() { $CLICKHOUSE_CLIENT --user "${reader}" --password reader_password "$@"; }

owner_client -q "CREATE DICTIONARY dict_loaded (key UInt64, value String) PRIMARY KEY key SOURCE(HTTP(URL '${base}&password=${secret}&${query}' FORMAT 'TabSeparated')) LIFETIME(0) LAYOUT(FLAT())"
owner_client -q "CREATE DICTIONARY dict_failed (key UInt64, value String) PRIMARY KEY key SOURCE(HTTP(URL '${base}&password=${secret}_wrong&${query}' FORMAT 'TabSeparated')) LIFETIME(0) LAYOUT(FLAT())"

echo "loaded"
owner_client -q "SELECT dictGet('dict_loaded', 'value', 1)"
owner_client -q "SELECT dictGet('dict_failed', 'value', 1)" 2>&1 | grep -c -F "${secret}"

check="SELECT name, source != '', countSubstrings(source, '${secret}'), countSubstrings(source, 'password=[HIDDEN]'),
    last_exception != '', countSubstrings(last_exception, '${secret}'), countSubstrings(last_exception, 'password=[HIDDEN]')
    FROM system.dictionaries WHERE database = currentDatabase() ORDER BY name"

echo "reader"
reader_client -q "${check}"
echo "owner"
owner_client -q "${check}"

echo "schema inference cache"
$CLICKHOUSE_CLIENT -q "DESC url('${base}&password=${secret}&query=SELECT+1+AS+x+FORMAT+TabSeparatedWithNames', TabSeparatedWithNames)" > /dev/null
$CLICKHOUSE_CLIENT -q "SELECT count(), countIf(source LIKE '%${secret}%'), countIf(source LIKE '%password=[HIDDEN]%')
    FROM system.schema_inference_cache WHERE storage = 'URL' AND source LIKE '%user=${source_user}&%'"

owner_client -q "DROP DICTIONARY dict_loaded"
owner_client -q "DROP DICTIONARY dict_failed"
$CLICKHOUSE_CLIENT -q "DROP USER ${source_user}, ${reader}, ${owner}"
