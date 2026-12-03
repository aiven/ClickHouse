import json
import logging
import os

import pytest
from azure.storage.blob import BlobServiceClient

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

# Delegating the Azure Shared Key signature to a separate signing service (per-disk
# <signature_delegation_url>). A small signing proxy runs inside the instance container;
# AzureDelegatedKeyPolicy POSTs the string to sign to it and uses the returned signature. The same
# process forwards [::1]:10000 to Azurite, so the disks reach the storage over an IPv6 URL.
#
#   * positive -> a disk with no usable key goes through moves, merges, a mutation, block uploads,
#                 a configuration reload and DROP, and the proxy, which validates every string to
#                 sign, rejects none.
#   * negative -> a disk pointed at /sign_wrong, which returns a wrong signature, MUST fail with an
#                 authentication error from Azurite.
#   * closed   -> a disk whose signing service fails or answers with something that is not a
#                 signature MUST fail without sending the request.
#   * query    -> a disk defined in a query MUST NOT accept signature_delegation_url.

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
PROXY_PORT = 8080
ACCOUNT_NAME = "devstoreaccount1"
# Azurite well-known development account key (public constant, not a secret).
ACCOUNT_KEY = "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
CONTAINER = "delegated"

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    main_configs=["configs/config.d/storage_conf.xml"],
    with_azurite=True,
    with_remote_database_disk=False,
)


def _container_client():
    connection_string = (
        f"DefaultEndpointsProtocol=http;AccountName={ACCOUNT_NAME};AccountKey={ACCOUNT_KEY};"
        f"BlobEndpoint=http://127.0.0.1:{cluster.azurite_port}/{ACCOUNT_NAME};"
    )
    return BlobServiceClient.from_connection_string(connection_string).get_container_client(CONTAINER)


def _blobs(prefix):
    return [blob.name for blob in _container_client().list_blobs(name_starts_with=prefix)]


def _start_signing_proxy():
    # Copy to /tmp (world-writable): copy_file_to_container runs as the container's default
    # non-root user, which cannot write to the container root.
    instance.copy_file_to_container(
        os.path.join(SCRIPT_DIR, "signing_proxy.py"),
        "/tmp/signing_proxy.py",
    )
    instance.exec_in_container(
        [
            "bash",
            "-c",
            f"python3 /tmp/signing_proxy.py {cluster.azurite_host} {cluster.azurite_port} "
            "> /var/log/clickhouse-server/signing_proxy.log 2>&1",
        ],
        detach=True,
        user="root",
    )

    def check_server() -> str:
        return instance.exec_in_container(
            ["curl", "-s", f"http://127.0.0.1:{PROXY_PORT}/health"],
            nothrow=True,
        )

    wait_condition(
        check_server,
        lambda response: response == "OK",
        max_attempts=20,
        delay=0.5,
    )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        logging.info("Starting cluster...")
        cluster.start()
        _container_client().create_container()
        _start_signing_proxy()
        logging.info("Cluster started, signing proxy is up")
        yield cluster
    finally:
        cluster.shutdown()


def _proxy_stats() -> dict:
    return json.loads(
        instance.exec_in_container(
            ["curl", "-s", f"http://127.0.0.1:{PROXY_PORT}/stats"],
            nothrow=True,
        )
    )


def _create_and_insert_error(table, policy):
    instance.query(f"DROP TABLE IF EXISTS {table} SYNC")
    _stdout, error = instance.query_and_get_answer_with_error(
        f"CREATE TABLE {table} (id Int64, data String) ENGINE = MergeTree() ORDER BY id "
        f"SETTINGS storage_policy='{policy}'"
    )
    if not error:
        _stdout, error = instance.query_and_get_answer_with_error(f"INSERT INTO {table} VALUES (0, 'a'), (1, 'b')")
    return error


def test_signature_delegation_used_for_azure_disk(started_cluster):
    before = _proxy_stats()

    instance.query("DROP TABLE IF EXISTS az_sig_ok SYNC")
    instance.query(
        """
        CREATE TABLE az_sig_ok (id Int64, data String)
        ENGINE = MergeTree() ORDER BY id
        SETTINGS storage_policy='az_delegated_tiered', old_parts_lifetime=0
        """
    )
    instance.query("INSERT INTO az_sig_ok SELECT number, toString(number) FROM numbers(1000)")
    instance.query("INSERT INTO az_sig_ok SELECT number, toString(number) FROM numbers(1000, 1000)")

    # The lifecycle of a tiered-storage table: move to the delegating disk, merge and mutate there,
    # move back and forth, drop. The reload rebuilds the client of the disk.
    instance.query("ALTER TABLE az_sig_ok MOVE PARTITION ID 'all' TO DISK 'az_delegated'")
    instance.query("OPTIMIZE TABLE az_sig_ok FINAL")
    instance.query("SYSTEM RELOAD CONFIG")
    instance.query("ALTER TABLE az_sig_ok DELETE WHERE id % 2 = 0 SETTINGS mutations_sync = 1")
    assert (
        instance.query("SELECT DISTINCT disk_name FROM system.parts WHERE table = 'az_sig_ok' AND active").strip()
        == "az_delegated"
    )
    assert instance.query("SELECT count(), sum(id) FROM az_sig_ok").split() == ["1000", "1000000"]
    assert _blobs("tiered/"), "expected the table data under the storage prefix"

    instance.query("ALTER TABLE az_sig_ok MOVE PARTITION ID 'all' TO DISK 'default'")
    instance.query("ALTER TABLE az_sig_ok MOVE PARTITION ID 'all' TO DISK 'az_delegated'")
    assert instance.query("SELECT count(), sum(id) FROM az_sig_ok").split() == ["1000", "1000000"]

    instance.query("DROP TABLE az_sig_ok SYNC")
    assert not _blobs("tiered/"), "expected DROP to remove the blobs"

    after = _proxy_stats()
    assert after["rejected"] == before["rejected"], after["rejected"][len(before["rejected"]):]
    used = {op for op, n in after["operations"].items() if n > before["operations"].get(op, 0)}
    expected = {"put_blob", "put_block", "put_block_list", "get_blob", "delete_blob"}
    assert expected <= used, f"operations signed: {sorted(used)}"


def test_wrong_delegated_signature_fails(started_cluster):
    error = _create_and_insert_error("az_sig_bad", "az_delegated_wrong")

    assert error, "expected the wrong-signature disk to fail, but the writes succeeded"
    assert "AuthenticationFailed" in error or "403" in error, error


@pytest.mark.parametrize(
    "policy, prefix, message",
    [
        ("az_delegated_unavailable", "unavailable/", "8080/missing"),
        ("az_delegated_malformed", "malformed/", "is not a Shared Key signature"),
    ],
)
def test_signing_failure_fails_closed(started_cluster, policy, prefix, message):
    error = _create_and_insert_error("az_sig_closed", policy)

    assert message in error, error
    blobs = _blobs(prefix)
    assert not blobs, f"no request may reach the storage, found {blobs}"


def test_delegation_url_rejected_for_disk_from_query(started_cluster):
    before = _proxy_stats()["signed"]

    instance.query("DROP TABLE IF EXISTS az_sig_query SYNC")
    error = instance.query_and_get_error(
        f"""
        CREATE TABLE az_sig_query (id Int64)
        ENGINE = MergeTree() ORDER BY id
        SETTINGS disk = disk(
            type = azure_blob_storage,
            storage_account_url = 'http://{cluster.azurite_host}:{cluster.azurite_port}/{ACCOUNT_NAME}',
            container_name = '{CONTAINER}',
            storage_prefix = 'tiered/',
            container_already_exists = 1,
            account_name = '{ACCOUNT_NAME}',
            account_key = 'no-key',
            signature_delegation_url = 'http://127.0.0.1:{PROXY_PORT}/sign')
        """
    )

    assert "ACCESS_DENIED" in error, error
    assert "signature_delegation_url" in error, error
    assert _proxy_stats()["signed"] == before, "the signing proxy must not be called for a disk from a query"
