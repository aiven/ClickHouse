#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: the MySQL and PostgreSQL engines are not built in fasttest.
# Tag no-replicated-database: creates users and named collections, which are server-wide.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Aiven patch 055: system.tables.named_collection shows the named collection a table was created
# from. Like engine_full (Aiven 011) it needs CREATE TABLE on the table.
# The tables have explicit columns and are never read, so nothing connects to MySQL, PostgreSQL or S3.

NC_MYSQL="nc_mysql_${CLICKHOUSE_DATABASE}"
NC_PG="nc_pg_${CLICKHOUSE_DATABASE}"
NC_S3="nc_s3_${CLICKHOUSE_DATABASE}"
USER_PRIV="u055_priv_${CLICKHOUSE_DATABASE}"
USER_NONPRIV="u055_nonpriv_${CLICKHOUSE_DATABASE}"
PASSWORD="pass_055"

cleanup()
{
    $CLICKHOUSE_CLIENT -m -q "
        DROP USER IF EXISTS ${USER_PRIV}, ${USER_NONPRIV};
        DROP TABLE IF EXISTS t_mysql; DROP TABLE IF EXISTS t_pg; DROP TABLE IF EXISTS t_s3; DROP TABLE IF EXISTS t_plain;
        SET check_named_collection_dependencies = false;
        DROP NAMED COLLECTION IF EXISTS ${NC_MYSQL}; DROP NAMED COLLECTION IF EXISTS ${NC_PG}; DROP NAMED COLLECTION IF EXISTS ${NC_S3};"
}
cleanup

$CLICKHOUSE_CLIENT -m -q "
    CREATE NAMED COLLECTION ${NC_MYSQL} AS host = 'localhost', port = 3306, user = 'u', password = 'p', database = 'd', table = 'tbl';
    CREATE NAMED COLLECTION ${NC_PG} AS host = 'localhost', port = 5432, user = 'u', password = 'p', database = 'd', table = 'tbl';
    CREATE NAMED COLLECTION ${NC_S3} AS url = 'http://localhost:11111/test/aiven_055.csv', format = 'CSV';
    CREATE TABLE t_mysql (a UInt64) ENGINE = MySQL(${NC_MYSQL});
    CREATE TABLE t_pg (a UInt64) ENGINE = PostgreSQL(${NC_PG});
    CREATE TABLE t_s3 (a UInt64) ENGINE = S3(${NC_S3});
    CREATE TABLE t_plain (a UInt64) ENGINE = MergeTree ORDER BY a;
    CREATE USER ${USER_PRIV} IDENTIFIED WITH plaintext_password BY '${PASSWORD}';
    CREATE USER ${USER_NONPRIV} IDENTIFIED WITH plaintext_password BY '${PASSWORD}';
    GRANT SHOW TABLES ON ${CLICKHOUSE_DATABASE}.* TO ${USER_PRIV}, ${USER_NONPRIV};
    GRANT CREATE TABLE ON ${CLICKHOUSE_DATABASE}.* TO ${USER_PRIV};"

query="SELECT name, named_collection != '' AND named_collection LIKE 'nc_%' FROM system.tables WHERE database = currentDatabase() ORDER BY name"

echo "-- default"
$CLICKHOUSE_CLIENT -q "$query"
echo "-- with CREATE TABLE"
$CLICKHOUSE_CLIENT --user "${USER_PRIV}" --password "${PASSWORD}" -q "$query"
echo "-- without CREATE TABLE"
$CLICKHOUSE_CLIENT --user "${USER_NONPRIV}" --password "${PASSWORD}" -q "$query"
echo "-- exact names"
$CLICKHOUSE_CLIENT -q "SELECT name, replaceOne(named_collection, '_${CLICKHOUSE_DATABASE}', '') FROM system.tables WHERE database = currentDatabase() ORDER BY name"

cleanup
