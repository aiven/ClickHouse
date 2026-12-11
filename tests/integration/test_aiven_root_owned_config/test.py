"""
Aiven patch N10: a server built with `ALLOW_NON_ROOT_WRITABLE_CONFIG=0` refuses to run as root and refuses
config files that anyone but root could have written. The harness's own server reads configs owned by the
host user, so it runs with the escape variable. Each test starts a second server inside the container from
a root-owned config tree, as a non-root user, and checks the build's behaviour: refusals when the gate is
compiled in, upstream behaviour otherwise.
"""

import time

import pytest

from helpers.cluster import ClickHouseCluster

ESCAPE = "CLICKHOUSE_ALLOW_NON_ROOT_WRITABLE_CONFIG"
RUN_AS = "4242:4242"
TCP_PORT = 19000
ROOT = "/aiven_n10"
CONFIG = f"{ROOT}/etc/config.xml"
REFUSED = "must be owned by root and not writable by group or others"

cluster = ClickHouseCluster(__file__)
node = cluster.add_instance("node", env_variables={ESCAPE: "1"})

CONFIG_XML = f"""<clickhouse>
    <logger>
        <level>information</level>
        <log>{ROOT}/data/log/server.log</log>
        <errorlog>{ROOT}/data/log/server.err.log</errorlog>
    </logger>
    <listen_host>127.0.0.1</listen_host>
    <tcp_port>{TCP_PORT}</tcp_port>
    <path>{ROOT}/data/</path>
    <tmp_path>{ROOT}/data/tmp/</tmp_path>
    <user_files_path>{ROOT}/data/user_files/</user_files_path>
    <max_concurrent_queries>100</max_concurrent_queries>
    <user_directories>
        <users_xml>
            <path>users.xml</path>
        </users_xml>
    </user_directories>
</clickhouse>
"""

USERS_XML = """<clickhouse>
    <profiles><default/></profiles>
    <quotas><default/></quotas>
    <users>
        <default>
            <no_password/>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </default>
    </users>
</clickhouse>
"""

PLANTED_SETTING_XML = "<clickhouse><max_concurrent_queries>{}</max_concurrent_queries></clickhouse>\n"

PLANTED_USER_XML = """<clickhouse>
    <users>
        <planted>
            <no_password/>
            <networks><ip>::/0</ip></networks>
            <profile>default</profile>
            <quota>default</quota>
        </planted>
    </users>
</clickhouse>
"""


@pytest.fixture(scope="module", autouse=True)
def started_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


@pytest.fixture(scope="module")
def gated(started_cluster):
    value = node.query("SELECT value FROM system.build_options WHERE name = 'ALLOW_NON_ROOT_WRITABLE_CONFIG'").strip()
    assert value in ("0", "1", "OFF", "ON"), f"unexpected build option value '{value}'"
    return value in ("0", "OFF")


def sh(command, user="root"):
    """Runs a shell command in the container and returns its stdout and stderr with the exit code on the last line."""
    return node.exec_in_container(["bash", "-c", f"{{ {command}; }} 2>&1; echo exit=$?"], user=user, nothrow=True)


def write_file(path, content, owner="root:root", mode="644"):
    escaped = content.replace("'", "'\\''")
    node.exec_in_container(
        ["bash", "-c", f"printf '%s' '{escaped}' > {path} && chown {owner} {path} && chmod {mode} {path}"],
        user="root",
    )


def server_pids():
    output = node.exec_in_container(["bash", "-c", f"pgrep -f '[c]onfig-file={CONFIG}' || true"], user="root")
    return [line for line in output.split() if line]


def query(sql, user="default"):
    return sh(f'clickhouse client --port {TCP_PORT} --user {user} -q "{sql}"', user="root")


def stop_server():
    node.exec_in_container(["bash", "-c", f"pkill -f '[c]onfig-file={CONFIG}' || true"], user="root")
    for _ in range(120):
        if not server_pids():
            return
        time.sleep(0.5)
    raise AssertionError("the second server did not stop")


def start_server():
    """Starts the second server; returns True once it answers, False if it exited."""
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"env -u {ESCAPE} CLICKHOUSE_WATCHDOG_ENABLE=0 clickhouse su {RUN_AS} clickhouse server --config-file={CONFIG} > {ROOT}/stderr.log 2>&1",
        ],
        user="root",
        detach=True,
    )
    for _ in range(240):
        if query("SELECT 1").startswith("1\n"):
            return True
        if not server_pids() and node.exec_in_container(["bash", "-c", f"test -s {ROOT}/stderr.log && echo yes || true"], user="root").strip() == "yes":
            return False
        time.sleep(0.5)
    raise AssertionError("the second server neither started nor exited: " + startup_output())


def startup_output():
    return node.exec_in_container(["bash", "-c", f"cat {ROOT}/stderr.log {ROOT}/data/log/server.err.log 2>/dev/null || true"], user="root")


@pytest.fixture()
def config_tree(started_cluster):
    """A fresh tree laid out like the managed one: config owned by root, data owned by the server's user."""
    stop_server()
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"rm -rf {ROOT} && mkdir -p {ROOT}/etc/config.d {ROOT}/etc/users.d {ROOT}/data/log {ROOT}/writable "
            f"&& chown -R root:root {ROOT} && chmod -R 755 {ROOT} "
            f"&& chown -R {RUN_AS} {ROOT}/data {ROOT}/writable",
        ],
        user="root",
    )
    write_file(CONFIG, CONFIG_XML)
    write_file(f"{ROOT}/etc/users.xml", USERS_XML)
    write_file(f"{ROOT}/etc/config.d/ok.xml", PLANTED_SETTING_XML.format(100))
    yield
    stop_server()


def max_concurrent_queries():
    return query("SELECT value FROM system.server_settings WHERE name = 'max_concurrent_queries'").split("\n")[0]


def test_server_refuses_root(gated):
    output = sh(f"env -u {ESCAPE} clickhouse server --version")
    if gated:
        assert "must not run as root" in output
        assert output.endswith("exit=1\n")
    else:
        assert "version" in output
        assert output.endswith("exit=0\n")


def test_escape_variable_disables_both_checks(gated):
    output = sh(f"{ESCAPE}=1 clickhouse server --version")
    assert output.endswith("exit=0\n")
    assert ("ownership checks are disabled" in output) == gated


def test_root_owned_config_starts(gated, config_tree):
    assert start_server(), startup_output()
    assert max_concurrent_queries() == "100"


@pytest.mark.parametrize(
    "change",
    [
        f"chmod 775 {ROOT}/etc/config.d",
        f"chown {RUN_AS} {ROOT}/etc/config.d/ok.xml",
        f"chown {RUN_AS} {CONFIG}",
        f"chmod 666 {ROOT}/etc/users.xml",
        f"chown {RUN_AS} {ROOT}/etc",
    ],
    ids=["group_writable_dir", "non_root_merged_file", "non_root_main_config", "world_writable_users_xml", "non_root_parent_dir"],
)
def test_writable_config_refused_at_startup(gated, config_tree, change):
    node.exec_in_container(["bash", "-c", change], user="root")
    started = start_server()
    if gated:
        assert not started
        assert REFUSED in startup_output()
    else:
        assert started, startup_output()


def test_planted_server_config_refused_on_reload(gated, config_tree):
    assert start_server(), startup_output()
    write_file(f"{ROOT}/etc/config.d/planted.xml", PLANTED_SETTING_XML.format(123), owner=RUN_AS)
    output = query("SYSTEM RELOAD CONFIG")
    if gated:
        assert REFUSED in output
        assert max_concurrent_queries() == "100"
    else:
        assert output == "exit=0\n"
        assert max_concurrent_queries() == "123"


def test_planted_user_refused_on_reload(gated, config_tree):
    assert start_server(), startup_output()
    write_file(f"{ROOT}/etc/users.d/planted.xml", PLANTED_USER_XML, owner=RUN_AS)
    output = query("SYSTEM RELOAD USERS")
    login = query("SELECT currentUser()", user="planted")
    if gated:
        assert REFUSED in output
        assert not login.startswith("planted\n")
    else:
        assert output == "exit=0\n"
        assert login.startswith("planted\n")


def test_symlink_into_writable_dir_refused_on_reload(gated, config_tree):
    """The target file is root-owned, but the server's user could replace it through its directory."""
    assert start_server(), startup_output()
    write_file(f"{ROOT}/writable/target.xml", PLANTED_SETTING_XML.format(77))
    node.exec_in_container(["bash", "-c", f"ln -s {ROOT}/writable/target.xml {ROOT}/etc/config.d/zz_link.xml"], user="root")
    output = query("SYSTEM RELOAD CONFIG")
    if gated:
        assert REFUSED in output
        assert max_concurrent_queries() == "100"
    else:
        assert output == "exit=0\n"
        assert max_concurrent_queries() == "77"


def test_unreachable_zookeeper_does_not_start_from_the_preprocessed_copy(gated, config_tree):
    """The preprocessed copy is written by the server's user, so it must never be loaded with the gate off.
    Upstream does not load it either: with a `from_zk` include and ZooKeeper unreachable, both builds fail to
    start. If upstream starts falling back to the copy, this test fails on the default build and N10 needs
    another look."""
    write_file(
        f"{ROOT}/etc/config.d/zookeeper.xml",
        "<clickhouse>"
        "<zookeeper><node><host>127.0.0.1</host><port>1</port></node>"
        "<session_timeout_ms>2000</session_timeout_ms><operation_timeout_ms>1000</operation_timeout_ms></zookeeper>"
        '<tcp_port_secure from_zk="/aiven_n10/tcp_port_secure" optional="optional"></tcp_port_secure>'
        "</clickhouse>\n",
    )
    node.exec_in_container(
        ["bash", "-c", f"mkdir -p {ROOT}/data/preprocessed_configs && cp {CONFIG} {ROOT}/data/preprocessed_configs/config.xml && chown -R {RUN_AS} {ROOT}/data"],
        user="root",
    )
    assert not start_server()
    assert "connecting to ZooKeeper" in startup_output()


def test_clickhouse_local_is_not_affected(config_tree):
    write_file(f"{ROOT}/writable/local.xml", "<clickhouse></clickhouse>\n", owner=RUN_AS)
    output = sh(f"env -u {ESCAPE} clickhouse su {RUN_AS} clickhouse local --config-file={ROOT}/writable/local.xml -q 'SELECT 42'")
    assert output == "42\nexit=0\n"
