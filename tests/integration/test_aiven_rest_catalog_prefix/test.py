import time
import uuid

import pytest
import requests
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.schema import Schema
from pyiceberg.types import DoubleType, NestedField, StringType

from helpers.cluster import ClickHouseCluster
from helpers.config_cluster import minio_access_key, minio_secret_key

BASE_URL = "http://lakekeeper:8181/catalog"
CATALOG_NAME = "demo"
WAREHOUSE_NAME = "demo"


def get_lakekeeper_local_url(cluster):
    return f"http://localhost:{cluster.iceberg_rest_catalog_port}"


def create_warehouse(cluster):
    response = requests.post(
        f"{get_lakekeeper_local_url(cluster)}/management/v1/warehouse",
        json={
            "warehouse-name": WAREHOUSE_NAME,
            "project-id": "00000000-0000-0000-0000-000000000000",
            "storage-profile": {
                "type": "s3",
                "bucket": "warehouse-rest",
                "key-prefix": "",
                "assume-role-arn": None,
                "endpoint": f"http://{cluster.minio_ip}:{cluster.minio_port}",
                "region": "local-01",
                "path-style-access": True,
                "flavor": "minio",
                "sts-enabled": True,
            },
            "storage-credential": {
                "type": "s3",
                "credential-type": "access-key",
                "aws-access-key-id": minio_access_key,
                "aws-secret-access-key": minio_secret_key,
            },
        },
        timeout=30,
    )
    if response.status_code != 409:
        response.raise_for_status()


def load_catalog_impl(cluster):
    return RestCatalog(
        name="my_catalog",
        warehouse=WAREHOUSE_NAME,
        uri=f"{get_lakekeeper_local_url(cluster)}/catalog",
        token="dummy",
        **{
            "s3.endpoint": f"http://{cluster.minio_ip}:{cluster.minio_port}",
            "s3.access-key-id": minio_access_key,
            "s3.secret-access-key": minio_secret_key,
        },
    )


@pytest.fixture(scope="module")
def started_cluster():
    try:
        cluster = ClickHouseCluster(__file__)
        cluster.add_instance(
            "node1",
            stay_alive=True,
            with_iceberg_catalog=True,
            extra_parameters={
                "docker_compose_file_name": "docker_compose_iceberg_lakekeeper_catalog.yml"
            },
        )
        cluster.start()

        # Same wait as test_database_iceberg_lakekeeper_catalog: the catalog has no readiness probe.
        time.sleep(15)
        create_warehouse(cluster)

        yield cluster
    finally:
        cluster.shutdown()


def test_drop_table_under_catalog_prefix(started_cluster):
    node = started_cluster.instances["node1"]

    config = requests.get(
        f"{get_lakekeeper_local_url(started_cluster)}/catalog/v1/config",
        params={"warehouse": WAREHOUSE_NAME},
        headers={"Authorization": "Bearer dummy"},
        timeout=30,
    ).json()
    assert {**config["defaults"], **config["overrides"]}.get("prefix"), config

    test_ref = f"test_drop_{uuid.uuid4().hex[:8]}"
    namespace = (f"{test_ref}_namespace",)
    table_name = f"{test_ref}_table"

    catalog = load_catalog_impl(started_cluster)
    catalog.create_namespace(namespace)
    catalog.create_table(
        namespace + (table_name,),
        schema=Schema(
            NestedField(field_id=1, name="id", field_type=DoubleType(), required=False),
            NestedField(field_id=2, name="data", field_type=StringType(), required=False),
        ),
        properties={"write.metadata.compression-codec": "none"},
    )
    assert catalog.table_exists(namespace + (table_name,))

    node.query(
        f"""
        DROP DATABASE IF EXISTS {CATALOG_NAME};
        CREATE DATABASE {CATALOG_NAME} ENGINE = DataLakeCatalog('{BASE_URL}', 'minio', '{minio_secret_key}')
        SETTINGS catalog_type = 'rest', warehouse = '{WAREHOUSE_NAME}', storage_endpoint = 'http://minio1:9001/warehouse-rest'
        """,
        settings={"allow_database_iceberg": 1},
    )
    node.query(
        f"DROP TABLE {CATALOG_NAME}.`{namespace[0]}.{table_name}`",
        settings={"allow_database_iceberg": 1},
    )

    assert not catalog.table_exists(namespace + (table_name,))
    assert catalog.list_tables(namespace) == []
