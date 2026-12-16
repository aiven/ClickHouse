import logging

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import pg_pass
from helpers.postgres_utility import get_postgres_conn

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance(
    "node1",
    dictionaries=[
        "configs/dictionaries/postgres_xml_dict.xml",
    ],
    with_postgres=True,
)


def get_conn(started_cluster):
    # Default ("postgres") maintenance database; no SSL.
    return get_postgres_conn(
        ip=started_cluster.postgres_ip,
        port=started_cluster.postgres_port,
    )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def test_xml_config_dictionary_is_rejected(started_cluster):
    """Enforcement leg.

    A PostgreSQL dictionary configured from a server config file (no named
    collection, ``created_from_ddl == false``) must be rejected by the Aiven
    patch with ``UNSUPPORTED_METHOD`` and the "must use a named collection"
    message. The backing PostgreSQL table is created and filled so that the
    PRE-patch binary would otherwise load it successfully against the real
    server — this is what makes the pre/post differential causal rather than
    an artifact of a missing table.
    """
    conn = get_conn(started_cluster)
    cursor = conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS xml_enforced_table")
    cursor.execute("CREATE TABLE xml_enforced_table (id integer, value integer)")
    cursor.execute(
        "INSERT INTO xml_enforced_table SELECT i, i FROM generate_series(0, 9) as t(i)"
    )

    err = node1.query_and_get_error("SYSTEM RELOAD DICTIONARY xml_pg_dict")
    logging.debug("enforcement-leg error: %s", err)

    # Assert BOTH the error code and the Aiven-specific message (AGENTS §7):
    # UNSUPPORTED_METHOD on its own is a generic upstream code, so the message
    # substring is what distinguishes the Aiven enforcement gate.
    assert "UNSUPPORTED_METHOD" in err
    assert "PostgreSQL dictionary source configuration must use a named collection" in err

    cursor.execute("DROP TABLE IF EXISTS xml_enforced_table")


def test_ddl_source_without_named_collection_is_rejected(started_cluster):
    """Inline connection details in CREATE DICTIONARY are refused as well."""
    node1.query("DROP DICTIONARY IF EXISTS pg_inline_dict")
    node1.query(
        f"""
        CREATE DICTIONARY pg_inline_dict (id UInt32, value UInt32)
        PRIMARY KEY id
        SOURCE(POSTGRESQL(host 'postgres1' port 5432 user 'postgres' password '{pg_pass}' db 'postgres' table 't'))
        LIFETIME(MIN 1 MAX 2)
        LAYOUT(HASHED())
        """
    )
    err = node1.query_and_get_error("SELECT dictGetUInt32('pg_inline_dict', 'value', toUInt64(1))")
    assert "UNSUPPORTED_METHOD" in err
    assert "PostgreSQL dictionary source configuration must use a named collection" in err
    node1.query("DROP DICTIONARY pg_inline_dict")


def test_collection_shared_with_table_engine(started_cluster):
    """A collection written for the PostgreSQL table engine also serves a dictionary.

    `addresses_expr` (failover hosts) and `on_conflict` are keys of the table engine. Without the
    patch the dictionary has its own key list and rejects them with BAD_ARGUMENTS.
    """
    conn = get_conn(started_cluster)
    cursor = conn.cursor()
    cursor.execute("DROP TABLE IF EXISTS shared_dict_table")
    cursor.execute("CREATE TABLE shared_dict_table (id integer, value integer)")
    cursor.execute(
        "INSERT INTO shared_dict_table SELECT i, i FROM generate_series(0, 9) as t(i)"
    )

    node1.query("DROP NAMED COLLECTION IF EXISTS pg_shared_coll")
    node1.query(
        f"""
        CREATE NAMED COLLECTION pg_shared_coll AS
            user = 'postgres',
            password = '{pg_pass}',
            addresses_expr = 'postgres1:5432',
            database = 'postgres',
            table = 'shared_dict_table',
            on_conflict = 'ON CONFLICT DO NOTHING'
        """
    )

    node1.query("DROP TABLE IF EXISTS pg_shared_table")
    node1.query(
        "CREATE TABLE pg_shared_table (id UInt32, value UInt32) ENGINE = PostgreSQL(pg_shared_coll)"
    )
    assert node1.query("SELECT count() FROM pg_shared_table") == "10\n"

    node1.query("DROP DICTIONARY IF EXISTS pg_shared_dict")
    node1.query(
        """
        CREATE DICTIONARY pg_shared_dict (id UInt32, value UInt32)
        PRIMARY KEY id
        SOURCE(POSTGRESQL(NAME pg_shared_coll))
        LIFETIME(MIN 1 MAX 2)
        LAYOUT(HASHED())
        """
    )
    assert node1.query("SELECT dictGetUInt32('pg_shared_dict', 'value', toUInt64(9))") == "9\n"

    node1.query("DROP DICTIONARY pg_shared_dict")
    node1.query("DROP TABLE pg_shared_table")
    node1.query("DROP NAMED COLLECTION pg_shared_coll")
    cursor.execute("DROP TABLE IF EXISTS shared_dict_table")
