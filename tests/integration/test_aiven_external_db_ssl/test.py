"""TLS of the connections from ClickHouse to external PostgreSQL and MySQL servers.

Both servers are reconfigured at runtime to require TLS with a certificate signed by a test CA
(`certs/gen_certs.sh`), whose names are `postgres1` and `mysql80`. The cases cover the names and
values of the TLS keys and settings from the previous Aiven release, the locks of the keys under
both names, and that the requested verification is actually performed.
"""

import os
import ssl
import subprocess

import psycopg2
import pymysql
import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import mysql_pass, mysql_user, pg_db, pg_pass, pg_user

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
CERTS_DIR = os.path.join(SCRIPT_DIR, "certs")
CA_CRT = os.path.join(CERTS_DIR, "ca.crt")

# The path of the CA in the ClickHouse container, referenced by `configs/named_collections.xml`.
NODE_CA = "/etc/clickhouse-server/aiven_external_db_ca.crt"

PROBE_VALUE = 42

# PGDATA in the postgres1 container.
PG_DATA = "/postgres/data"

# A writable directory in the mysql80 container that is not bind-mounted from the repository.
MYSQL_CERT_DIR = "/var/log/mysql/aiven_certs"

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance(
    "node",
    with_postgres=True,
    with_mysql8=True,
    stay_alive=True,
    main_configs=["configs/named_collections.xml"],
    user_configs=["configs/users.xml"],
    dictionaries=["configs/dictionaries.xml"],
)


def _pg_exec_sql(sslmode, sql_list):
    conn = psycopg2.connect(
        host=cluster.postgres_ip,
        port=cluster.postgres_port,
        dbname=pg_db,
        user=pg_user,
        password=pg_pass,
        sslmode=sslmode,
        connect_timeout=10,
    )
    conn.autocommit = True
    try:
        cur = conn.cursor()
        for sql in sql_list:
            cur.execute(sql)
        cur.close()
    finally:
        conn.close()


def _configure_postgres_require_tls():
    pg_container = cluster.get_container_id("postgres1")
    for fname in ("ca.crt", "pg-server.crt", "pg-server.key"):
        cluster.copy_file_to_container(pg_container, os.path.join(CERTS_DIR, fname), f"{PG_DATA}/{fname}")
    cluster.exec_in_container(
        pg_container,
        [
            "bash",
            "-c",
            f"chown postgres:postgres {PG_DATA}/ca.crt {PG_DATA}/pg-server.crt {PG_DATA}/pg-server.key "
            f"&& chmod 600 {PG_DATA}/pg-server.key {PG_DATA}/ca.crt "
            f"&& chmod 644 {PG_DATA}/pg-server.crt",
        ],
        user="root",
    )

    # PGDATA can survive from an earlier run, with plain connections already refused.
    enable_ssl = [
        "ALTER SYSTEM SET ssl = 'on'",
        f"ALTER SYSTEM SET ssl_cert_file = '{PG_DATA}/pg-server.crt'",
        f"ALTER SYSTEM SET ssl_key_file = '{PG_DATA}/pg-server.key'",
        f"ALTER SYSTEM SET ssl_ca_file = '{PG_DATA}/ca.crt'",
        "SELECT pg_reload_conf()",
    ]
    try:
        _pg_exec_sql("disable", enable_ssl)
    except psycopg2.OperationalError:
        _pg_exec_sql("require", enable_ssl)

    _pg_exec_sql(
        "require",
        [
            "DROP TABLE IF EXISTS ssl_probe",
            "CREATE TABLE ssl_probe (id integer)",
            f"INSERT INTO ssl_probe VALUES ({PROBE_VALUE})",
        ],
    )

    hba = "local all all trust\nhostssl all all 0.0.0.0/0 trust\nhostssl all all ::/0 trust\n"
    cluster.exec_in_container(
        pg_container,
        ["bash", "-c", f"cat > {PG_DATA}/pg_hba.conf <<'EOF'\n{hba}EOF\nchown postgres:postgres {PG_DATA}/pg_hba.conf"],
        user="root",
    )
    _pg_exec_sql("require", ["SELECT pg_reload_conf()"])


def _mysql_connect(**kwargs):
    return pymysql.connect(
        host=cluster.mysql8_ip,
        port=cluster.mysql8_port,
        user=mysql_user,
        password=mysql_pass,
        connect_timeout=10,
        **kwargs,
    )


def _configure_mysql_require_tls():
    unverified = {"check_hostname": False, "verify_mode": ssl.CERT_NONE}
    try:
        conn = _mysql_connect(ssl_disabled=True)
    except pymysql.err.OperationalError:
        conn = _mysql_connect(ssl=unverified)
    try:
        cur = conn.cursor()
        cur.execute("SET PERSIST require_secure_transport = ON")
        cur.close()
    finally:
        conn.close()

    mysql_container = cluster.get_container_id("mysql80")
    for fname in ("ca.crt", "mysql-server.crt", "mysql-server.key"):
        cluster.copy_file_to_container(mysql_container, os.path.join(CERTS_DIR, fname), f"{MYSQL_CERT_DIR}/{fname}")
    # The entrypoint may drop `mysqld` (process 1) to another user than the one the files are copied as.
    mysqld_uid = cluster.exec_in_container(mysql_container, ["stat", "-c", "%u", "/proc/1"]).strip()
    cluster.exec_in_container(
        mysql_container,
        [
            "bash",
            "-c",
            f"chown -R {mysqld_uid} {MYSQL_CERT_DIR} "
            f"&& chmod 700 {MYSQL_CERT_DIR} "
            f"&& chmod 644 {MYSQL_CERT_DIR}/ca.crt {MYSQL_CERT_DIR}/mysql-server.crt "
            f"&& chmod 600 {MYSQL_CERT_DIR}/mysql-server.key",
        ],
        user="root",
    )

    conn = _mysql_connect(ssl=unverified)
    try:
        cur = conn.cursor()
        cur.execute("SET GLOBAL ssl_ca = %s", (f"{MYSQL_CERT_DIR}/ca.crt",))
        cur.execute("SET GLOBAL ssl_cert = %s", (f"{MYSQL_CERT_DIR}/mysql-server.crt",))
        cur.execute("SET GLOBAL ssl_key = %s", (f"{MYSQL_CERT_DIR}/mysql-server.key",))
        cur.execute("ALTER INSTANCE RELOAD TLS")
        cur.execute("CREATE DATABASE IF NOT EXISTS clickhouse")
        cur.execute("DROP TABLE IF EXISTS clickhouse.ssl_probe")
        cur.execute("CREATE TABLE clickhouse.ssl_probe (id INT, value INT)")
        cur.execute("INSERT INTO clickhouse.ssl_probe VALUES (%s, %s)", (PROBE_VALUE, PROBE_VALUE))
        conn.commit()
        cur.close()
    finally:
        conn.close()


@pytest.fixture(scope="module")
def started_cluster():
    subprocess.check_call(["bash", os.path.join(CERTS_DIR, "gen_certs.sh")])
    try:
        cluster.start()
        _configure_postgres_require_tls()
        _configure_mysql_require_tls()
        node.copy_file_to_container(CA_CRT, NODE_CA)
        node.exec_in_container(["chmod", "644", NODE_CA], user="root")
        yield cluster
    finally:
        cluster.shutdown()


def _ca_pem():
    with open(CA_CRT) as f:
        return f.read()


def _pg_args():
    return f"'postgres1:5432', 'postgres', 'ssl_probe', '{pg_user}', '{pg_pass}'"


def test_servers_require_tls(started_cluster):
    with pytest.raises(psycopg2.OperationalError):
        _pg_exec_sql("disable", ["SELECT 1"])
    with pytest.raises(pymysql.err.OperationalError):
        _mysql_connect(ssl_disabled=True).close()


# PostgreSQL


def test_postgres_settings(started_cluster):
    settings = {
        "postgresql_connection_pool_ssl_mode": "verify-full",
        "postgresql_connection_pool_ssl_root_cert": NODE_CA,
    }
    assert node.query(f"SELECT id FROM postgresql({_pg_args()})", settings=settings).strip() == str(PROBE_VALUE)

    err = node.query_and_get_error(
        f"SELECT id FROM postgresql({_pg_args()})", settings={"postgresql_connection_pool_ssl_mode": "disable"}
    )
    assert "no encryption" in err or "pg_hba" in err, err

    # The settings do not replace what the source sets itself.
    assert (
        node.query(
            f"SELECT id FROM postgresql({_pg_args()}, sslmode = 'require')",
            settings={"postgresql_connection_pool_ssl_mode": "disable"},
        ).strip()
        == str(PROBE_VALUE)
    )

    assert "Unexpected value of PostgreSQLSSLMode: 'verify_full'" in node.query_and_get_error(
        "SELECT 1", settings={"postgresql_connection_pool_ssl_mode": "verify_full"}
    )


def test_postgres_settings_from_profile(started_cluster):
    err = node.query_and_get_error(f"SELECT id FROM postgresql({_pg_args()})", user="pg_tls_disabled_user")
    assert "no encryption" in err or "pg_hba" in err, err


def test_postgres_managed_collection(started_cluster):
    assert node.query("SELECT id FROM postgresql(pg_managed)").strip() == str(PROBE_VALUE)
    assert node.query("SELECT id FROM postgresql(pg_managed, schema = 'public')").strip() == str(PROBE_VALUE)


@pytest.mark.parametrize(
    "override, locked_key",
    [
        ("ssl_mode = 'disable'", "ssl_mode"),
        ("sslmode = 'disable'", "ssl_mode"),
        ("sslrootcert_pem = 'x'", "ssl_root_cert"),
    ],
)
def test_postgres_managed_collection_locked(started_cluster, override, locked_key):
    err = node.query_and_get_error(f"SELECT id FROM postgresql(pg_managed, {override})")
    assert f"Override not allowed for '{locked_key}'" in err, err


def test_postgres_sql_collection(started_cluster):
    ca = _ca_pem()
    ip = started_cluster.postgres_ip
    common = f"port = 5432, user = '{pg_user}', password = '{pg_pass}', database = 'postgres', table = 'ssl_probe'"
    node.query("DROP NAMED COLLECTION IF EXISTS pg_sql")
    node.query("DROP NAMED COLLECTION IF EXISTS pg_sql_by_ip")
    node.query("DROP NAMED COLLECTION IF EXISTS pg_sql_both")
    node.query(f"CREATE NAMED COLLECTION pg_sql AS host = 'postgres1', {common}, ssl_mode = 'verify-full', sslrootcert_pem = '{ca}'")
    node.query(f"CREATE NAMED COLLECTION pg_sql_by_ip AS host = '{ip}', {common}, ssl_mode = 'verify-full', sslrootcert_pem = '{ca}'")
    node.query(f"CREATE NAMED COLLECTION pg_sql_both AS host = 'postgres1', {common}, ssl_mode = 'verify-full', sslmode = 'require'")
    try:
        assert node.query("SELECT id FROM postgresql(pg_sql)").strip() == str(PROBE_VALUE)

        # The certificate is issued for `postgres1`, not for the address.
        err = node.query_and_get_error("SELECT id FROM postgresql(pg_sql_by_ip)")
        assert "does not match host name" in err, err
        assert node.query("SELECT id FROM postgresql(pg_sql_by_ip, sslmode = 'require')").strip() == str(PROBE_VALUE)

        err = node.query_and_get_error("SELECT id FROM postgresql(pg_sql_both)")
        assert "`sslmode` and `ssl_mode` cannot be specified at the same time" in err, err

        # A path is accepted only from the server configuration file, under either name.
        node.query("ALTER NAMED COLLECTION pg_sql SET ssl_root_cert = '/etc/passwd' DELETE sslrootcert_pem")
        err = node.query_and_get_error("SELECT id FROM postgresql(pg_sql)")
        assert "`ssl_root_cert` can only be specified in a named collection defined in the server configuration file" in err, err
    finally:
        node.query("DROP NAMED COLLECTION pg_sql")
        node.query("DROP NAMED COLLECTION pg_sql_by_ip")
        node.query("DROP NAMED COLLECTION pg_sql_both")


def test_postgres_database_keeps_verification_after_restart(started_cluster):
    ca = _ca_pem()
    ip = started_cluster.postgres_ip
    node.query("DROP DATABASE IF EXISTS pg_by_ip")
    node.query("DROP NAMED COLLECTION IF EXISTS pg_db_by_ip")
    node.query(
        f"CREATE NAMED COLLECTION pg_db_by_ip AS host = '{ip}', port = 5432, user = '{pg_user}', password = '{pg_pass}', "
        f"database = 'postgres', ssl_mode = 'verify-full', sslrootcert_pem = '{ca}'"
    )
    node.query("CREATE DATABASE pg_by_ip ENGINE = PostgreSQL(pg_db_by_ip)")
    try:
        for _ in range(2):
            err = node.query_and_get_error("SELECT id FROM pg_by_ip.ssl_probe")
            assert "does not match host name" in err, err
            node.restart_clickhouse()
    finally:
        node.query("DROP DATABASE pg_by_ip")
        node.query("DROP NAMED COLLECTION pg_db_by_ip")


def _create_dictionary(name, source):
    node.query(f"DROP DICTIONARY IF EXISTS {name}")
    node.query(
        f"CREATE DICTIONARY {name} (id UInt64, value UInt64) PRIMARY KEY id "
        f"SOURCE({source}) LAYOUT(FLAT()) LIFETIME(0)"
    )


def _dict_get(name):
    return f"SELECT dictGet('{name}', 'value', toUInt64({PROBE_VALUE}))"


def test_postgres_dictionary(started_cluster):
    # Aiven `036`: a PostgreSQL dictionary source must name a named collection.
    ca = _ca_pem()
    ip = started_cluster.postgres_ip
    collections = {
        "pg_dict_nc": f"host = 'postgres1', ssl_mode = 'verify-full', sslrootcert_pem = '{ca}'",
        "pg_dict_by_ip_nc": f"host = '{ip}', ssl_mode = 'verify-full', sslrootcert_pem = '{ca}'",
        "pg_dict_both_nc": "host = 'postgres1', ssl_mode = 'verify-full', sslmode = 'require'",
    }
    for name, tls in collections.items():
        node.query(f"DROP NAMED COLLECTION IF EXISTS {name}")
        node.query(
            f"CREATE NAMED COLLECTION {name} AS port = 5432, user = '{pg_user}', password = '{pg_pass}', "
            f"database = 'postgres', {tls}"
        )

    def source(collection):
        return f"POSTGRESQL(NAME {collection} query 'SELECT id, id AS value FROM ssl_probe')"

    _create_dictionary("pg_dict", source("pg_dict_nc"))
    _create_dictionary("pg_dict_by_ip", source("pg_dict_by_ip_nc"))
    _create_dictionary("pg_dict_both", source("pg_dict_both_nc"))
    try:
        assert node.query(_dict_get("pg_dict")).strip() == str(PROBE_VALUE)

        err = node.query_and_get_error(_dict_get("pg_dict_by_ip"))
        assert "does not match host name" in err, err

        err = node.query_and_get_error(_dict_get("pg_dict_both"))
        assert "`sslmode` and `ssl_mode` cannot be specified at the same time" in err, err
    finally:
        for name in ("pg_dict", "pg_dict_by_ip", "pg_dict_both"):
            node.query(f"DROP DICTIONARY {name}")
        for name in collections:
            node.query(f"DROP NAMED COLLECTION {name}")


# MySQL


def test_mysql_managed_collection(started_cluster):
    assert node.query("SELECT id FROM mysql(mysql_managed)").strip() == str(PROBE_VALUE)


@pytest.mark.parametrize(
    "override, locked_key",
    [
        ("ssl_mode = 'disable'", "ssl_mode"),
        ("ssl_ca_pem = 'x'", "ssl_root_cert"),
    ],
)
def test_mysql_managed_collection_locked(started_cluster, override, locked_key):
    err = node.query_and_get_error(f"SELECT id FROM mysql(mysql_managed, {override})")
    assert f"Override not allowed for '{locked_key}'" in err, err


def test_mysql_verify_full(started_cluster):
    ca = _ca_pem()
    assert (
        node.query(f"SELECT id FROM mysql(mysql_ssl, ssl_mode = 'verify-full', ssl_ca_pem = '{ca}')").strip()
        == str(PROBE_VALUE)
    )

    # The certificate is issued for `mysql80`, not for the address.
    ip = started_cluster.mysql8_ip
    err = node.query_and_get_error(f"SELECT id FROM mysql(mysql_ssl, host = '{ip}', ssl_mode = 'verify-full', ssl_ca_pem = '{ca}')")
    assert "TLS/SSL error: Hostname verification failed" in err, err

    # Without a CA the server certificate is verified against the system CA store, which does not have the test CA.
    err = node.query_and_get_error("SELECT id FROM mysql(mysql_ssl, ssl_mode = 'verify-full')")
    assert "TLS/SSL error" in err and "Hostname verification failed" not in err, err


def test_mysql_disable(started_cluster):
    ca = _ca_pem()
    err = node.query_and_get_error(f"SELECT id FROM mysql(mysql_ssl, ssl_mode = 'disable', ssl_ca_pem = '{ca}')")
    assert "3159" in err or "secure transport" in err.lower(), err


def test_mysql_positional_arguments(started_cluster):
    ca = _ca_pem()
    args = f"'mysql80:3306', 'clickhouse', 'ssl_probe', '{mysql_user}', '{mysql_pass}'"
    assert (
        node.query(f"SELECT id FROM mysql({args}, ssl_mode = 'verify-full', ssl_ca_pem = '{ca}')").strip()
        == str(PROBE_VALUE)
    )
    err = node.query_and_get_error(f"SELECT id FROM mysql({args}, ssl_mode = 'verify_full')")
    assert "Possible values: 'disable', 'prefer', 'verify-full'" in err, err


def test_mysql_collection_with_both_ca_names(started_cluster):
    err = node.query_and_get_error("SELECT id FROM mysql(mysql_both_ca)")
    assert "`ssl_ca` and `ssl_root_cert` cannot be specified at the same time" in err, err


def test_mysql_dictionary(started_cluster):
    ca = _ca_pem()
    ip = started_cluster.mysql8_ip

    _create_dictionary("mysql_dict", "MYSQL(NAME mysql_managed)")
    _create_dictionary("mysql_dict_no_ca", "MYSQL(NAME mysql_ssl ssl_mode 'verify-full')")
    _create_dictionary("mysql_dict_by_ip", f"MYSQL(NAME mysql_ssl host '{ip}' ssl_mode 'verify-full' ssl_ca_pem '{ca}')")
    _create_dictionary("mysql_dict_disable", f"MYSQL(NAME mysql_ssl ssl_mode 'disable' ssl_ca_pem '{ca}')")
    _create_dictionary("mysql_dict_bad_mode", "MYSQL(NAME mysql_ssl ssl_mode 'verify_full')")
    try:
        assert node.query(_dict_get("mysql_dict")).strip() == str(PROBE_VALUE)

        err = node.query_and_get_error(_dict_get("mysql_dict_no_ca"))
        assert "TLS/SSL error" in err and "Hostname verification failed" not in err, err

        # The certificate is issued for `mysql80`, not for the address.
        err = node.query_and_get_error(_dict_get("mysql_dict_by_ip"))
        assert "TLS/SSL error: Hostname verification failed" in err, err

        err = node.query_and_get_error(_dict_get("mysql_dict_disable"))
        assert "3159" in err or "secure transport" in err.lower(), err

        err = node.query_and_get_error(_dict_get("mysql_dict_bad_mode"))
        assert "Possible values: 'disable', 'prefer', 'verify-full'" in err, err
    finally:
        for name in ("mysql_dict", "mysql_dict_no_ca", "mysql_dict_by_ip", "mysql_dict_disable", "mysql_dict_bad_mode"):
            node.query(f"DROP DICTIONARY {name}")


def test_mysql_dictionary_requires_named_collection(started_cluster):
    # Use the same working endpoint as `mysql_managed`. A connection error is not a policy rejection.
    _create_dictionary(
        "mysql_inline",
        f"MYSQL(host 'mysql80' port 3306 user '{mysql_user}' password '{mysql_pass}' db 'clickhouse' "
        f"table 'ssl_probe' ssl_mode 'verify-full' ssl_ca_pem '{_ca_pem()}')",
    )
    try:
        for name in ("mysql_inline", "mysql_config_verify_full"):
            err = node.query_and_get_error(f"SYSTEM RELOAD DICTIONARY {name}")
            assert "UNSUPPORTED_METHOD" in err, err
            assert "MySQL dictionary source configuration must use a named collection" in err, err
    finally:
        node.query("DROP DICTIONARY mysql_inline")


def test_mysql_database_engine(started_cluster):
    ca = _ca_pem()
    ip = started_cluster.mysql8_ip

    def create(name, host):
        return (
            f"CREATE DATABASE {name} ENGINE = MySQL('{host}:3306', 'clickhouse', '{mysql_user}', '{mysql_pass}', "
            f"ssl_mode = 'verify-full', ssl_ca_pem = '{ca}')"
        )

    node.query("DROP DATABASE IF EXISTS mysql_db")
    node.query(create("mysql_db", "mysql80"))
    try:
        assert node.query("SELECT id FROM mysql_db.ssl_probe").strip() == str(PROBE_VALUE)
    finally:
        node.query("DROP DATABASE mysql_db")

    # The engine connects when the database is created.
    err = node.query_and_get_error(create("mysql_db_by_ip", ip))
    assert "TLS/SSL error: Hostname verification failed" in err, err
