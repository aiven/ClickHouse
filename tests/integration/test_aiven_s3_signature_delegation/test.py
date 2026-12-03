import json
import logging
import os

import pytest

from helpers.cluster import ClickHouseCluster
from helpers.test_tools import wait_condition

# Delegating the S3 signature to a separate signing service (per-disk <signature_delegation_url>).
# A small SigV4 "signing proxy" runs inside the instance container; AWSAuthV4DelegatedSigner POSTs
# the canonical request to it and uses the returned signature. MinIO (plain HTTP) is the S3 backend.
#
#   * positive -> a disk with no usable secret, whose signature_delegation_url points at the proxy's
#                 /sign endpoint over IPv6, goes through moves, merges, a mutation, multipart uploads
#                 and DROP, and the proxy, which validates every canonical request, rejects none.
#   * negative -> a disk pointed at /sign_wrong, which returns a deliberately wrong signature,
#                 MUST fail with a signature/authorization error from MinIO.
#   * closed   -> a disk whose signing service answers with an error MUST fail without sending the request.
#   * query    -> a disk defined in a query MUST NOT accept signature_delegation_url.

SCRIPT_DIR = os.path.dirname(os.path.realpath(__file__))
PROXY_PORT = 8080

cluster = ClickHouseCluster(__file__)
instance = cluster.add_instance(
    "node",
    main_configs=[
        "configs/config.d/storage_conf.xml",
        "configs/config.d/fast_s3_retry.xml",
    ],
    with_minio=True,
    with_remote_database_disk=False,
)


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
            "python3 /tmp/signing_proxy.py > /var/log/clickhouse-server/signing_proxy.log 2>&1",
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


def _objects(started_cluster, prefix):
    return list(
        started_cluster.minio_client.list_objects(started_cluster.minio_bucket, prefix=prefix, recursive=True)
    )


def test_signature_delegation_used_for_s3_disk(started_cluster):
    before = _proxy_stats()

    instance.query("DROP TABLE IF EXISTS s3_sig_ok SYNC")
    instance.query(
        """
        CREATE TABLE s3_sig_ok (id Int64, data String)
        ENGINE = MergeTree() ORDER BY id
        SETTINGS storage_policy='s3_delegated_tiered', old_parts_lifetime=0
        """
    )
    instance.query("INSERT INTO s3_sig_ok SELECT number, toString(number) FROM numbers(1000)")
    instance.query("INSERT INTO s3_sig_ok SELECT number, toString(number) FROM numbers(1000, 1000)")

    # The lifecycle of a tiered-storage table: move to the delegating disk, merge and mutate there,
    # move back and forth, drop.
    instance.query("ALTER TABLE s3_sig_ok MOVE PARTITION ID 'all' TO DISK 's3_delegated'")
    instance.query("OPTIMIZE TABLE s3_sig_ok FINAL")
    instance.query("ALTER TABLE s3_sig_ok DELETE WHERE id % 2 = 0 SETTINGS mutations_sync = 1")
    assert (
        instance.query("SELECT DISTINCT disk_name FROM system.parts WHERE table = 's3_sig_ok' AND active").strip()
        == "s3_delegated"
    )
    assert instance.query("SELECT count(), sum(id) FROM s3_sig_ok").split() == ["1000", "1000000"]
    assert _objects(started_cluster, "data delegated/"), "expected the table data under the key prefix with a space"

    instance.query("ALTER TABLE s3_sig_ok MOVE PARTITION ID 'all' TO DISK 'default'")
    instance.query("ALTER TABLE s3_sig_ok MOVE PARTITION ID 'all' TO DISK 's3_delegated'")
    assert instance.query("SELECT count(), sum(id) FROM s3_sig_ok").split() == ["1000", "1000000"]

    instance.query("DROP TABLE s3_sig_ok SYNC")
    assert not _objects(started_cluster, "data delegated/"), "expected DROP to remove the objects"

    after = _proxy_stats()
    assert after["rejected"] == before["rejected"], after["rejected"][len(before["rejected"]):]
    used = {op for op, n in after["operations"].items() if n > before["operations"].get(op, 0)}
    expected = {"create_multipart_upload", "upload_part", "complete_multipart_upload", "get_object"}
    assert expected <= used, f"operations signed: {sorted(used)}"
    assert used & {"delete_objects", "delete_object"}, f"operations signed: {sorted(used)}"


def test_wrong_delegated_signature_fails(started_cluster):
    instance.query("DROP TABLE IF EXISTS s3_sig_bad SYNC")

    # CREATE on an s3 policy already writes table metadata into the bucket, so the bad signature
    # surfaces here (and at INSERT otherwise). The proxy returns a syntactically valid but wrong
    # signature, so MinIO rejects the request.
    create = (
        "CREATE TABLE s3_sig_bad (id Int64, data String) "
        "ENGINE = MergeTree() ORDER BY id SETTINGS storage_policy='s3_delegated_wrong'"
    )
    _stdout, error = instance.query_and_get_answer_with_error(create)
    if not error:
        _stdout, error = instance.query_and_get_answer_with_error(
            "INSERT INTO s3_sig_bad VALUES (0, 'a'), (1, 'b')"
        )

    assert error, "expected the wrong-signature disk to fail, but the writes succeeded"
    lowered = error.lower()
    assert any(
        kw in lowered
        for kw in ("signature", "signaturedoesnotmatch", "access denied", "forbidden", "authorization")
    ), f"expected a signature/authorization failure, got: {error}"


def test_signing_service_error_fails_closed(started_cluster):
    instance.query("DROP TABLE IF EXISTS s3_sig_unavailable SYNC")

    create = (
        "CREATE TABLE s3_sig_unavailable (id Int64, data String) "
        "ENGINE = MergeTree() ORDER BY id SETTINGS storage_policy='s3_delegated_unavailable'"
    )
    _stdout, error = instance.query_and_get_answer_with_error(create)
    if not error:
        _stdout, error = instance.query_and_get_answer_with_error(
            "INSERT INTO s3_sig_unavailable VALUES (0, 'a'), (1, 'b')"
        )

    assert "failed to sign the request" in error.lower(), error
    assert instance.contains_in_log("Signature delegation failed, the request is not sent")
    objects = list(
        started_cluster.minio_client.list_objects(
            started_cluster.minio_bucket, prefix="data_delegated_unavailable/", recursive=True
        )
    )
    assert not objects, f"no request may reach the object store, found {[o.object_name for o in objects]}"


def test_delegation_url_rejected_for_disk_from_query(started_cluster):
    before = _proxy_stats()["signed"]

    instance.query("DROP TABLE IF EXISTS s3_sig_query SYNC")
    error = instance.query_and_get_error(
        f"""
        CREATE TABLE s3_sig_query (id Int64)
        ENGINE = MergeTree() ORDER BY id
        SETTINGS disk = disk(
            type = s3,
            endpoint = 'http://minio1:9001/root/data_query/',
            access_key_id = 'minio',
            secret_access_key = 'no-key',
            signature_delegation_url = 'http://127.0.0.1:{PROXY_PORT}/sign')
        """
    )

    assert "ACCESS_DENIED" in error, error
    assert "signature_delegation_url" in error, error
    assert _proxy_stats()["signed"] == before, "the signing proxy must not be called for a disk from a query"
