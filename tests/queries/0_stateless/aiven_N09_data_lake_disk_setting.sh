#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the data lake engines and table functions need Avro and Parquet.
# Aiven patch N09: with `REGISTER_DATA_LAKE_DISK_SETTING` off, the `disk` setting is refused by every data lake engine,
# table function and catalog database, even for a disk listed in `allowed_disks_for_table_engines`. With the gate on,
# upstream's `allowed_disks_for_table_engines` check decides. The output is the same for both builds.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# shellcheck disable=SC2016
GATE_MESSAGE='The `disk` setting of data lake tables is not supported in this build'
ALLOW_LIST_MESSAGE='is not allowed for usage in storage engines'

query()
{
    $CLICKHOUSE_CLIENT --allow_experimental_paimon_storage_engine=1 -q "$1"
}

gate=$(query "SELECT if(value IN ('ON', '1'), 'on', 'off') FROM system.build_options WHERE name = 'REGISTER_DATA_LAKE_DISK_SETTING'")

# A disk the server allows for table engines, if the configuration lists one; only the gate can refuse it.
allowed_disk=$(query "
    SELECT name FROM system.disks
    WHERE has(splitByChar(',', (SELECT value FROM system.server_settings WHERE name = 'allowed_disks_for_table_engines')), name)
    ORDER BY name LIMIT 1")

# check NAME DISK QUERY_TEMPLATE
# QUERY_TEMPLATE uses {disk} for the disk name. Gate off: the query fails with the gate message. Gate on: it does not, and
# for `default`, which no configuration allows, it fails with the allow-list message unless EXPECT is `-`.
check()
{
    local name=$1 disk=$2 expect=$3 template=$4
    local output
    output=$(query "${template//\{disk\}/$disk}" 2>&1)
    query "DROP TABLE IF EXISTS aiven_n09_table SYNC; DROP DATABASE IF EXISTS aiven_n09_${CLICKHOUSE_DATABASE}_catalog SYNC" 2>/dev/null
    if [ "$gate" = "off" ] && grep -qF -- "$GATE_MESSAGE" <<< "$output"; then
        echo "$name ok"
    elif [ "$gate" = "on" ] && ! grep -qF -- "$GATE_MESSAGE" <<< "$output" \
        && { [ "$expect" = "-" ] || [ "$disk" != "default" ] || grep -qF -- "$ALLOW_LIST_MESSAGE" <<< "$output"; }; then
        echo "$name ok"
    else
        echo "$name FAIL: gate '$gate', disk '$disk': $output"
    fi
}

probes=(
    "engine Iceberg|+|CREATE TABLE aiven_n09_table ENGINE = Iceberg('aiven_n09/') SETTINGS disk = '{disk}'"
    "engine DeltaLake|+|CREATE TABLE aiven_n09_table ENGINE = DeltaLake('aiven_n09/') SETTINGS disk = '{disk}'"
    "engine Paimon|+|CREATE TABLE aiven_n09_table ENGINE = Paimon('aiven_n09/') SETTINGS disk = '{disk}'"
    "function iceberg|+|SELECT * FROM iceberg('aiven_n09/', SETTINGS disk = '{disk}')"
    "function deltaLake|+|SELECT * FROM deltaLake('aiven_n09/', SETTINGS disk = '{disk}')"
    "function paimonLocal|+|SELECT * FROM paimonLocal('aiven_n09/', SETTINGS disk = '{disk}')"
    "function icebergCluster|+|SELECT * FROM icebergCluster('test_shard_localhost', 'aiven_n09/', SETTINGS disk = '{disk}')"
    "database DataLakeCatalog|-|CREATE DATABASE aiven_n09_${CLICKHOUSE_DATABASE}_catalog ENGINE = DataLakeCatalog('http://localhost:1/') SETTINGS catalog_type = 'rest', disk = '{disk}'"
)

echo "disk 'default'"
for probe in "${probes[@]}"; do
    IFS='|' read -r name expect template <<< "$probe"
    check "$name" default "$expect" "$template"
done

echo "allowed disk"
for probe in "${probes[@]}"; do
    IFS='|' read -r name expect template <<< "$probe"
    if [ -n "$allowed_disk" ]; then
        check "$name" "$allowed_disk" "$expect" "$template"
    else
        echo "$name ok"
    fi
done
