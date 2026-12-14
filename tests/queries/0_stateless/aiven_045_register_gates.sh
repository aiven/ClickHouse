#!/usr/bin/env bash
# Aiven patches 045, 051, 052, 070, 071, 075, N06: every `REGISTER_*` build-time gate reported by
# `system.build_options` matches what SQL can reach. The output is the same for a default build (every gate on)
# and for a package that turns gates off, so the test runs on both.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

query()
{
    $CLICKHOUSE_CLIENT -q "$1"
}

flag()
{
    query "SELECT if(value IN ('ON', '1'), 'on', 'off') FROM system.build_options WHERE name = '$1'"
}

# check_registered FLAG TABLE DEPENDENCY NAMES...
# Off: none of NAMES is registered. On: all of them are, unless DEPENDENCY (a `USE_*` build option, `-` for none,
# `?` for one that `system.build_options` does not report) is missing from this build.
check_registered()
{
    local flag_name=$1 table=$2 dependency=$3
    shift 3
    local names
    names=$(printf "'%s'," "$@")
    names=${names%,}
    local state registered available=1
    state=$(flag "REGISTER_$flag_name")
    registered=$(query "SELECT count() FROM system.$table WHERE name IN ($names)")
    if [ "$dependency" = "?" ]; then
        available=0
    elif [ "$dependency" != "-" ]; then
        available=$(query "SELECT count() FROM system.build_options WHERE name = '$dependency' AND value IN ('ON', '1')")
    fi
    if [ "$state" = "off" ] && [ "$registered" = 0 ]; then
        echo "$flag_name ok"
    elif [ "$state" = "on" ] && { [ "$available" = 0 ] || [ "$registered" = "$#" ]; }; then
        echo "$flag_name ok"
    else
        echo "$flag_name FAIL: gate '$state', $registered of $# registered"
    fi
}

# check_rejected FLAG MESSAGE QUERY
# Off: QUERY fails with MESSAGE. On: it does not fail with MESSAGE (it may fail for other reasons).
check_rejected()
{
    local flag_name=$1 message=$2 probe=$3
    local state output
    state=$(flag "REGISTER_$flag_name")
    output=$(query "$probe" 2>&1)
    if [ "$state" = "off" ] && grep -qF -- "$message" <<< "$output"; then
        echo "$flag_name ok"
    elif [ "$state" = "on" ] && ! grep -qF -- "$message" <<< "$output"; then
        echo "$flag_name ok"
    else
        echo "$flag_name FAIL: gate '$state': $output"
    fi
}

echo "table engines"
check_registered LOG_TABLE_ENGINE table_engines - Log StripeLog TinyLog
check_registered FILE_TABLE_ENGINE table_engines - File
check_registered URL_TABLE_ENGINE table_engines - URL
check_registered EXECUTABLE_TABLE_ENGINE table_engines - Executable ExecutablePool
check_registered TIMESERIES_TABLE_ENGINE table_engines - TimeSeries
check_registered ODBC_TABLE_ENGINE table_engines - ODBC JDBC
check_registered REDIS_TABLE_ENGINE table_engines - Redis
check_registered KEEPER_MAP_TABLE_ENGINE table_engines - KeeperMap
check_registered REMOTE_TABLE_ENGINE table_engines - Remote
check_registered YTSAURUS_TABLE_ENGINE table_engines - YTsaurus
check_registered AZURE_BLOB_QUEUE_TABLE_ENGINE table_engines USE_AZURE_BLOB_STORAGE AzureQueue
check_registered AZURE_BLOB_TABLE_ENGINE table_engines USE_AZURE_BLOB_STORAGE AzureBlobStorage
check_registered ICEBERG_TABLE_ENGINE table_engines USE_AVRO Iceberg
check_registered S3_QUEUE_TABLE_ENGINE table_engines USE_AWS_S3 S3Queue
check_registered OBJECT_STORAGE_TABLE_ENGINE table_engines USE_AWS_S3 S3
check_registered MYSQL_TABLE_ENGINE table_engines USE_MYSQL MySQL
check_registered FILELOG_TABLE_ENGINE table_engines USE_FILELOG FileLog
check_registered MONGODB_TABLE_ENGINE table_engines ? MongoDB
check_registered NATS_TABLE_ENGINE table_engines ? NATS
check_registered ARROWFLIGHT_TABLE_ENGINE table_engines ? ArrowFlight
echo "RemoteSecure registered: $(query "SELECT count() FROM system.table_engines WHERE name = 'RemoteSecure'")"

echo "database engines"
check_registered REMOTE_DATABASE_ENGINE database_engines - Remote
check_registered BACKUP_RESTORE database_engines - Backup
echo "RemoteSecure registered: $(query "SELECT count() FROM system.database_engines WHERE name = 'RemoteSecure'")"

echo "table functions"
check_registered REMOTE_FUNCTION table_functions - remote
check_registered FILE_FUNCTION table_functions - file fileCluster
check_registered FILESYSTEM_FUNCTION table_functions - filesystem
check_registered EXECUTABLE_FUNCTION table_functions - executable
check_registered URL_FUNCTION table_functions - url
check_registered URL_CLUSTER_FUNCTION table_functions - urlCluster
check_registered REDIS_FUNCTION table_functions - redis
check_registered ODBC_FUNCTION table_functions - odbc jdbc
check_registered YTSAURUS_FUNCTION table_functions - ytsaurus
check_registered OBJECT_STORAGE_FUNCTION table_functions USE_AWS_S3 s3
check_registered DATALAKE_FUNCTION table_functions USE_AVRO iceberg
check_registered MONGODB_FUNCTION table_functions ? mongodb
check_registered HIVE_FUNCTION table_functions ? hive
check_registered ARROWFLIGHT_FUNCTION table_functions ? arrowFlight
echo "remoteSecure and cluster registered: $(query "SELECT count() FROM system.table_functions WHERE name IN ('remoteSecure', 'cluster', 'clusterAllReplicas')")"

echo "dictionary sources"
check_source()
{
    local flag_name=$1 source=$2
    check_rejected "$flag_name" "unknown dictionary source type" \
        "CREATE DICTIONARY aiven_gate_dictionary (id UInt64, value String) PRIMARY KEY id SOURCE($source) LAYOUT(FLAT()) LIFETIME(0)"
    query "DROP DICTIONARY IF EXISTS aiven_gate_dictionary"
}
check_source DICTIONARY_SOURCE_FILE "FILE(PATH 'aiven_gate.tsv' FORMAT 'TabSeparated')"
check_source DICTIONARY_SOURCE_MYSQL "MYSQL(HOST 'localhost' PORT 3306 USER 'u' PASSWORD '' DB 'd' TABLE 't')"
check_source DICTIONARY_SOURCE_CLICKHOUSE "CLICKHOUSE(TABLE 'aiven_gate_missing')"
check_source DICTIONARY_SOURCE_MONGODB "MONGODB(HOST 'localhost' PORT 27017 USER 'u' PASSWORD '' DB 'd' COLLECTION 'c')"
check_source DICTIONARY_SOURCE_REDIS "REDIS(HOST 'localhost' PORT 6379 STORAGE_TYPE 'simple' DB_INDEX 0)"
check_source DICTIONARY_SOURCE_CASSANDRA "CASSANDRA(HOST 'localhost' PORT 9042 KEYSPACE 'k' COLUMN_FAMILY 'c')"
check_source DICTIONARY_SOURCE_XDBC "ODBC(CONNECTION_STRING 'DSN=aiven_gate' TABLE 't')"
check_source DICTIONARY_SOURCE_JDBC "JDBC(CONNECTION_STRING 'jdbc:aiven_gate' TABLE 't')"
check_source DICTIONARY_SOURCE_POSTGRESQL "POSTGRESQL(HOST 'localhost' PORT 5432 USER 'u' PASSWORD '' DB 'd' TABLE 't')"
check_source DICTIONARY_SOURCE_EXECUTABLE "EXECUTABLE(COMMAND 'aiven_gate' FORMAT 'TabSeparated')"
check_source DICTIONARY_SOURCE_EXECUTABLEPOOL "EXECUTABLE_POOL(COMMAND 'aiven_gate' FORMAT 'TabSeparated')"
check_source DICTIONARY_SOURCE_HTTP "HTTP(URL 'http://localhost:1/' FORMAT 'TabSeparated')"
check_source DICTIONARY_SOURCE_YTSAURUS "YTSAURUS(HTTP_PROXY_URLS 'http://localhost:1' CYPRESS_PATH '//t' OAUTH_TOKEN 't')"
check_rejected DICTIONARY_LAYOUT_SSD "Unknown dictionary layout type" \
    "CREATE DICTIONARY aiven_gate_dictionary (id UInt64, value String) PRIMARY KEY id SOURCE(CLICKHOUSE(TABLE 'aiven_gate_missing')) LAYOUT(SSD_CACHE(PATH 'aiven_gate')) LIFETIME(0)"
query "DROP DICTIONARY IF EXISTS aiven_gate_dictionary"

echo "features"
query "CREATE TABLE aiven_gate_table (x UInt8) ENGINE = MergeTree ORDER BY x"
check_rejected BACKUP_RESTORE "BACKUP and RESTORE are not supported in this build" \
    "BACKUP TABLE aiven_gate_table TO Memory('aiven_gate_${CLICKHOUSE_DATABASE}') FORMAT Null"
check_rejected CUSTOM_DISK "Inline custom disk definitions are not supported in this build" \
    "CREATE TABLE aiven_gate_disk (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS disk = disk(type = local, path = '/aiven_gate/${CLICKHOUSE_DATABASE}/')"
query "DROP TABLE IF EXISTS aiven_gate_disk"
check_rejected EXECUTABLE_UDF "Executable user-defined functions are not supported in this build" \
    "CREATE FUNCTION aiven_gate_driver_${CLICKHOUSE_DATABASE} ARGUMENTS (x UInt64) RETURNS UInt64 ENGINE = Python() AS 'x'"
query "DROP TABLE aiven_gate_table"
