#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires the Kafka engine omitted from the fast build.

# Patch 031: the alias `kafka_format_avro_schema_registry_url` replaces a named collection's
# `format_avro_schema_registry_url`, so like the canonical name it needs the privilege
# SHOW NAMED COLLECTIONS SECRETS and respects NOT OVERRIDABLE.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

nc="${CLICKHOUSE_TEST_UNIQUE_NAME}"
nc_locked="${nc}_locked"
user="${nc}_user"
table="${nc}_table"

function cleanup()
{
    ${CLICKHOUSE_CLIENT} --multiquery --query "
        DROP TABLE IF EXISTS ${table};
        DROP USER IF EXISTS $user;
        DROP NAMED COLLECTION IF EXISTS ${nc};
        DROP NAMED COLLECTION IF EXISTS ${nc_locked};
    "
}
trap cleanup EXIT
cleanup

${CLICKHOUSE_CLIENT} --multiquery --query "
    CREATE USER $user;
    GRANT SOURCES ON *.* TO $user;
    GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO $user;
    GRANT NAMED COLLECTION ON * TO $user;
    CREATE NAMED COLLECTION ${nc} AS
        kafka_broker_list = '127.0.0.1:2', kafka_topic_list = 'topic', kafka_group_name = 'group', kafka_format = 'AvroConfluent',
        format_avro_schema_registry_url = 'http://user:secret@registry:8081';
    CREATE NAMED COLLECTION ${nc_locked} AS
        kafka_broker_list = '127.0.0.1:2', kafka_topic_list = 'topic', kafka_group_name = 'group', kafka_format = 'AvroConfluent',
        format_avro_schema_registry_url = 'http://user:secret@registry:8081' NOT OVERRIDABLE;
"

function expect_error()
{
    local code="$1"
    local query="$2"
    if error=$(${CLICKHOUSE_CLIENT} --user "$user" --query "$query" 2>&1); then
        echo "Expected $code: $query"
        exit 1
    fi
    echo "$error" | { grep -o "$code" || true; } | head -1
}

create="CREATE TABLE ${table} (value String) ENGINE = Kafka"
expect_error ACCESS_DENIED "${create}(${nc}) SETTINGS kafka_num_consumers = 0, format_avro_schema_registry_url = 'http://attacker:8081'"
expect_error ACCESS_DENIED "${create}(${nc}) SETTINGS kafka_num_consumers = 0, kafka_format_avro_schema_registry_url = 'http://attacker:8081'"

${CLICKHOUSE_CLIENT} --query "GRANT SHOW NAMED COLLECTIONS SECRETS ON * TO $user"
${CLICKHOUSE_CLIENT} --user "$user" --query "${create}(${nc}) SETTINGS kafka_num_consumers = 0, kafka_format_avro_schema_registry_url = 'http://other:8081'"
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${table}"
echo 'override with privilege OK'
expect_error "Override not allowed for 'format_avro_schema_registry_url'" "${create}(${nc_locked}) SETTINGS kafka_num_consumers = 0, kafka_format_avro_schema_registry_url = 'http://attacker:8081'"
