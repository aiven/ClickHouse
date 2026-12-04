"""`soft_delete` on S3 and Azure disks under the tiered stack (encrypted on top of a cache).

The blobs live in MinIO and Azurite, so survival is checked by listing the bucket and the
container; the soft-deleted keys are read from the marker store on the node.
"""

import base64
import os
import struct
import time

import pytest

from helpers.cluster import ClickHouseCluster

AZURE_ACCOUNT_KEY = (
    "Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq/K1SZFPTOtr/KBHBeksoGMGw=="
)
AZURE_CONTAINER = "softdelete"
S3_PREFIX = "data/soft_delete/"

PROMPT_CLEANUP = (
    "old_parts_lifetime = 1, cleanup_delay_period = 1, max_cleanup_delay_period = 1, "
    "cleanup_delay_period_random_add = 1"
)


def tiered_disks(prefix, storage):
    return f"""
            <{prefix}_storage>
{storage}
                <soft_delete>1</soft_delete>
            </{prefix}_storage>
            <{prefix}_cache>
                <type>cache</type>
                <disk>{prefix}_storage</disk>
                <path>/var/lib/clickhouse/{prefix}_cache/</path>
                <max_size>104857600</max_size>
            </{prefix}_cache>
            <{prefix}>
                <type>encrypted</type>
                <disk>{prefix}_cache</disk>
                <path>encrypted/</path>
                <key>1234567812345678</key>
            </{prefix}>"""


def generate_storage_config(azurite_port):
    s3 = """                <type>s3</type>
                <endpoint>http://minio1:9001/root/data/soft_delete/</endpoint>
                <access_key_id>minio</access_key_id>
                <secret_access_key>ClickHouse_Minio_P@ssw0rd</secret_access_key>"""
    azure = f"""                <type>azure_blob_storage</type>
                <storage_account_url>http://azurite1:{azurite_port}/devstoreaccount1</storage_account_url>
                <container_name>{AZURE_CONTAINER}</container_name>
                <account_name>devstoreaccount1</account_name>
                <account_key>{AZURE_ACCOUNT_KEY}</account_key>"""
    policies = "".join(
        f"<{p}><volumes><main><disk>{p}</disk></main></volumes></{p}>" for p in ("s3_tiered", "azure_tiered")
    )
    path = os.path.join(os.path.dirname(os.path.realpath(__file__)), "_gen/storage.xml")
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w") as f:
        f.write(
            f"""<clickhouse>
    <storage_configuration>
        <disks>{tiered_disks("s3_tiered", s3)}{tiered_disks("azure_tiered", azure)}
        </disks>
        <policies>{policies}</policies>
    </storage_configuration>
    <allowed_disks_for_table_engines>s3_tiered_storage,s3_tiered_cache,azure_tiered_storage,azure_tiered_cache</allowed_disks_for_table_engines>
</clickhouse>
"""
        )
    return path


cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node",
    main_configs=[generate_storage_config(cluster.azurite_port)],
    with_minio=True,
    with_azurite=True,
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def s3_blobs():
    return {
        obj.object_name
        for obj in cluster.minio_client.list_objects(cluster.minio_bucket, S3_PREFIX, recursive=True)
    }


def azure_blobs():
    container = cluster.blob_service_client.get_container_client(AZURE_CONTAINER)
    return {blob.name for blob in container.list_blobs()}


def referenced(policy):
    """Blobs referenced through any layer of the stack; the listing reports them under the top disk."""
    out = node.query(
        "SELECT DISTINCT remote_path FROM system.remote_data_paths "
        f"WHERE disk_name IN ('{policy}', '{policy}_cache', '{policy}_storage')"
    )
    return set(line for line in out.splitlines() if line)


def marked(disk):
    keys = set()
    for name in ("main.dat", "delta.merging", "delta.log"):
        data = base64.b64decode(
            node.exec_in_container(
                [
                    "bash",
                    "-c",
                    f"base64 -w0 /var/lib/clickhouse/disks/{disk}/soft_deleted/store/{name} 2>/dev/null || true",
                ]
            ).strip()
        )
        if len(data) < 16:
            continue
        key_width = struct.unpack_from("<I", data, 8)[0]
        for pos in range(16, len(data) - key_width - 3, key_width + 4):
            keys.add(data[pos : pos + key_width].decode())
    return keys


@pytest.mark.parametrize(
    "policy, list_blobs",
    [pytest.param("s3_tiered", s3_blobs, id="s3"), pytest.param("azure_tiered", azure_blobs, id="azure")],
)
def test_tiered_stack_soft_delete(start_cluster, policy, list_blobs):
    storage_disk = f"{policy}_storage"
    table = f"t_{policy}"
    node.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node.query(
        f"CREATE TABLE {table} (a UInt64, b String) ENGINE = MergeTree ORDER BY a "
        f"SETTINGS storage_policy = '{policy}', {PROMPT_CLEANUP}"
    )
    node.query(f"SYSTEM STOP MERGES {table}")
    node.query(f"INSERT INTO {table} SELECT number, toString(number) FROM numbers(1000)")
    node.query(f"INSERT INTO {table} SELECT number, toString(number) FROM numbers(1000, 1000)")

    def check(operation, label):
        blobs_before = list_blobs()
        referenced_before = referenced(policy)
        assert referenced_before, f"{label}: no blobs before the operation"
        operation()

        removed = set()
        recorded = set()
        for _ in range(120):
            removed = referenced_before - referenced(policy)
            recorded = marked(storage_disk)
            if removed and (removed <= recorded or not blobs_before <= list_blobs()):
                break
            time.sleep(1)

        time.sleep(3)
        missing = sorted(blobs_before - list_blobs())
        assert not missing, f"{label}: blobs were physically deleted: {missing}"
        assert removed, f"{label}: the operation orphaned no blobs"
        unrecorded = sorted(removed - recorded)
        assert not unrecorded, f"{label}: orphaned blobs without a soft-delete marker: {unrecorded}"

    def merge():
        node.query(f"SYSTEM START MERGES {table}")
        node.query(f"OPTIMIZE TABLE {table} FINAL", settings={"optimize_throw_if_noop": 1})

    check(merge, f"{policy} merge")
    assert node.query(f"SELECT count() FROM {table}").strip() == "2000"
    check(lambda: node.query(f"DROP TABLE {table} SYNC"), f"{policy} drop")


@pytest.mark.parametrize(
    "function, disk",
    [
        pytest.param("icebergS3", "s3_tiered_storage", id="s3"),
        pytest.param("icebergS3", "s3_tiered_cache", id="s3_cache"),
        pytest.param("icebergAzure", "azure_tiered_storage", id="azure"),
        pytest.param("icebergAzure", "azure_tiered_cache", id="azure_cache"),
    ],
)
def test_data_lake_refuses_soft_delete_disk(start_cluster, function, disk):
    """A data lake table built from the disk would get its own client, which deletes physically."""
    message = node.query_and_get_error(
        f"SELECT 1 FROM {function}('no_such_table', 'Parquet', 'a Int', SETTINGS disk = '{disk}')"
    )
    assert "BAD_ARGUMENTS" in message and "cannot be used as a table storage" in message, message
