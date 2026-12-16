"""`soft_delete` with zero-copy replication: replicas share the blobs of a part in one bucket.

A replica removes, and so marks, a shared blob only when it releases the last zero-copy lock
on it. Markers are local to each replica, so the checks use the markers of both replicas.
"""

import base64
import struct
import time

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)
node1 = cluster.add_instance("node1", main_configs=["configs/storage.xml"], with_minio=True, with_zookeeper=True)
node2 = cluster.add_instance("node2", main_configs=["configs/storage.xml"], with_zookeeper=True)
NODES = (node1, node2)

S3_PREFIX = "data/zero_copy/"
STORE_DIR = "/var/lib/clickhouse/disks/remote_storage/soft_deleted/store"
STORE_FILES = ("main.dat", "delta.merging", "delta.log")
STORE_MAGIC = b"CHSDMK01"

SETTINGS = (
    "storage_policy = 'tiered', old_parts_lifetime = 1, cleanup_delay_period = 1, "
    "max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 1"
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def bucket():
    return {
        obj.object_name for obj in cluster.minio_client.list_objects(cluster.minio_bucket, S3_PREFIX, recursive=True)
    }


def referenced(node):
    out = node.query(
        "SELECT DISTINCT remote_path FROM system.remote_data_paths "
        "WHERE disk_name IN ('remote', 'remote_cache', 'remote_storage')"
    )
    return set(line for line in out.splitlines() if line)


def marked(node):
    keys = set()
    for name in STORE_FILES:
        data = base64.b64decode(
            node.exec_in_container(["bash", "-c", f"base64 -w0 {STORE_DIR}/{name} 2>/dev/null || true"]).strip()
        )
        if len(data) < 16:
            continue
        assert data[:8] == STORE_MAGIC, f"{name} has an unexpected header {data[:8]!r}"
        key_width = struct.unpack_from("<I", data, 8)[0]
        for pos in range(16, len(data) - key_width - 3, key_width + 4):
            keys.add(data[pos : pos + key_width].decode())
    return keys


def all_marked():
    return marked(node1) | marked(node2)


def all_referenced():
    return referenced(node1) | referenced(node2)


def create_replicated(table):
    for i, node in enumerate(NODES, start=1):
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node.query(
            f"CREATE TABLE {table} (a UInt64, b String) "
            f"ENGINE = ReplicatedMergeTree('/clickhouse/tables/{table}', 'r{i}') ORDER BY a SETTINGS {SETTINGS}"
        )


def count(node, table):
    return int(node.query(f"SELECT count() FROM {table}").strip())


def wait_until(condition, message, timeout=60):
    for _ in range(timeout):
        if condition():
            return
        time.sleep(1)
    assert condition(), message


def test_shared_blobs_are_marked_by_the_last_replica(start_cluster):
    create_replicated("t_zc_drop")
    node1.query("INSERT INTO t_zc_drop SELECT number, toString(number) FROM numbers(1000)")
    node2.query("SYSTEM SYNC REPLICA t_zc_drop")
    shared = referenced(node1) & referenced(node2)
    assert shared, "the replicas share no blobs, zero-copy replication is not active"
    bucket_before = bucket()

    node1.query("DROP TABLE t_zc_drop SYNC")
    time.sleep(3)
    falsely_marked = sorted(shared & all_marked())
    assert not falsely_marked, f"blobs still used by the other replica carry a marker: {falsely_marked}"
    assert bucket_before <= bucket()
    assert count(node2, "t_zc_drop") == 1000

    node2.query("DROP TABLE t_zc_drop SYNC")
    wait_until(lambda: shared <= marked(node2), "the last replica did not mark the blobs it released")
    time.sleep(3)
    missing = sorted(bucket_before - bucket())
    assert not missing, f"blobs were physically deleted: {missing}"


def test_merge_with_zero_copy_marks_only_orphaned_blobs(start_cluster):
    create_replicated("t_zc_merge")
    for node in NODES:
        node.query("SYSTEM STOP MERGES t_zc_merge")
    node1.query("INSERT INTO t_zc_merge SELECT number, toString(number) FROM numbers(1000)")
    node1.query("INSERT INTO t_zc_merge SELECT number, toString(number) FROM numbers(1000, 1000)")
    node2.query("SYSTEM SYNC REPLICA t_zc_merge")
    referenced_before = all_referenced()
    bucket_before = bucket()

    for node in NODES:
        node.query("SYSTEM START MERGES t_zc_merge")
    node1.query("OPTIMIZE TABLE t_zc_merge FINAL", settings={"optimize_throw_if_noop": 1})
    node2.query("SYSTEM SYNC REPLICA t_zc_merge")

    def outdated_gone():
        return all(
            node.query("SELECT count() FROM system.parts WHERE table = 't_zc_merge' AND NOT active").strip() == "0"
            for node in NODES
        )

    wait_until(outdated_gone, "the merged-away parts were not cleaned up")
    orphaned = referenced_before - all_referenced()
    assert orphaned, "the merge orphaned no blobs"
    wait_until(lambda: orphaned <= all_marked(), "orphaned blobs were not marked on any replica")
    time.sleep(3)

    missing = sorted(bucket_before - bucket())
    assert not missing, f"blobs were physically deleted: {missing}"
    falsely_marked = sorted(all_referenced() & all_marked())
    assert not falsely_marked, f"blobs still referenced carry a marker: {falsely_marked}"
    for node in NODES:
        assert count(node, "t_zc_merge") == 2000
        node.query("DROP TABLE t_zc_merge SYNC")
