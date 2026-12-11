import pytest
import requests

from helpers.cluster import ClickHouseCluster

INTERSERVER_HTTP_PORT = 9009

cluster = ClickHouseCluster(__file__)
defaults = cluster.add_instance("defaults")
opt_in = cluster.add_instance(
    "opt_in",
    main_configs=["configs/opt_in.xml"],
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def interserver_get(path):
    return requests.get(f"http://{defaults.ip_address}:{INTERSERVER_HTTP_PORT}/{path}", timeout=30)


@pytest.mark.parametrize(
    "path",
    ["replicas_status", "binary", "merges", "jemalloc", "clickstack", "schema", "processors-profile"],
)
def test_interserver_port_hides_optional_endpoint(path):
    response = interserver_get(path)
    assert response.status_code == 404
    assert response.text.startswith(f"There is no handle /{path}")
    assert "replicas_status" not in response.text.split("\n", 1)[1]


def test_interserver_port_does_not_answer_verbose_replicas_status():
    # A GET with parameters on the interserver port goes to the interserver exchange handler, not to a 404.
    response = interserver_get("replicas_status?verbose=1")
    assert response.status_code != 200
    assert "delay" not in response.text


@pytest.mark.parametrize(
    ("path", "body"),
    [
        ("", "Ok.\n"),
        ("ping", "Ok.\n"),
        ("play", "<title>ClickHouse Query</title>"),
        ("dashboard", "<title>ClickHouse Dashboard</title>"),
    ],
)
def test_interserver_port_keeps_health_and_ui(path, body):
    response = interserver_get(path)
    assert response.status_code == 200
    assert body in response.text


@pytest.mark.parametrize(
    ("path", "marker"),
    [
        ("clickstack", "ClickStack"),
        ("processors-profile", "ClickHouse Processors Profile"),
    ],
)
def test_optional_ui_can_be_enabled_explicitly(path, marker):
    response = opt_in.http_request(path, method="GET")
    assert response.status_code == 200
    assert marker in response.text
