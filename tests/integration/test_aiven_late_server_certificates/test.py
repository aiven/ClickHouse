"""Patch 059: a server certificate written after startup is reloaded like any other.

The server starts with `openSSL.server` certificate paths whose files do not exist yet and without
secure ports. The certificate files and the secure port are added later through a config change,
without a restart, and then the certificate is rotated through another config change. The rotated
certificate must be served. The control test starts with the certificate in place and shows that
rotation itself works the same way.
"""

import os
import ssl
import subprocess
import tempfile
import time

import pytest

from helpers.cluster import ClickHouseCluster

HTTPS_PORT = 8443
CERTS_DIR = "/etc/clickhouse-server/late_certs"
TLS_CONFIG = "/etc/clickhouse-server/config.d/late_tls.xml"

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance(
    "node", main_configs=["configs/server_certificate_paths.xml"], stay_alive=True
)


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def generate_certificate(common_name):
    with tempfile.TemporaryDirectory() as directory:
        cert = os.path.join(directory, "server.crt")
        key = os.path.join(directory, "server.key")
        subprocess.check_call(
            [
                "openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
                "-subj", f"/CN={common_name}", "-keyout", key, "-out", cert,
            ],
            stderr=subprocess.DEVNULL,
        )
        with open(cert) as f:
            cert_pem = f.read()
        with open(key) as f:
            key_pem = f.read()
    return cert_pem, key_pem


def install_certificate(cert_pem, key_pem):
    node.exec_in_container(["mkdir", "-p", CERTS_DIR], user="root")
    for name, content in (("server.crt", cert_pem), ("server.key", key_pem)):
        path = f"{CERTS_DIR}/{name}"
        node.exec_in_container(
            ["bash", "-c", f"cat > {path} <<'EOF'\n{content}EOF\nchmod 644 {path}"],
            user="root",
        )


def write_tls_config(content_hash):
    # The hash stands in for the managed configuration's certificate hash: changing it is what makes
    # the server reload its configuration after the certificate files changed.
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"cat > {TLS_CONFIG} <<'EOF'\n"
            "<clickhouse>\n"
            f"    <https_port>{HTTPS_PORT}</https_port>\n"
            f"    <openSSL><server><tlsKeysContentHash>{content_hash}</tlsKeysContentHash></server></openSSL>\n"
            "</clickhouse>\n"
            "EOF",
        ],
        user="root",
    )


def reset():
    node.exec_in_container(["rm", "-rf", CERTS_DIR, TLS_CONFIG], user="root")
    node.restart_clickhouse()


def served_certificate():
    try:
        return ssl.get_server_certificate((node.ip_address, HTTPS_PORT), timeout=5)
    except OSError:
        return None


def wait_for_served_certificate(cert_pem, timeout=60):
    expected = ssl.PEM_cert_to_DER_cert(cert_pem)
    served = None
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        served = served_certificate()
        if served is not None and ssl.PEM_cert_to_DER_cert(served) == expected:
            return True
        time.sleep(1)
    return False


def check_enable_and_rotate():
    first = generate_certificate("first")
    install_certificate(*first)
    write_tls_config("first")
    assert wait_for_served_certificate(first[0]), "the first certificate is not served"

    second = generate_certificate("second")
    install_certificate(*second)
    write_tls_config("second")
    assert wait_for_served_certificate(second[0]), (
        "the rotated certificate is not served, the server still serves the previous one"
    )


def test_certificate_present_at_startup():
    reset()
    install_certificate(*generate_certificate("startup"))
    write_tls_config("startup")
    node.restart_clickhouse()
    check_enable_and_rotate()


def test_certificate_written_after_startup():
    reset()
    assert node.query("SELECT 1") == "1\n"
    assert served_certificate() is None
    check_enable_and_rotate()
