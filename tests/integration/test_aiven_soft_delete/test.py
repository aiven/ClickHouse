"""`soft_delete` on object storage disks: no removal path physically deletes a blob.

With `soft_delete = 1` an object storage disk records removed blob keys in a local
marker store (`<soft_delete_markers_path>/store/`) instead of deleting the blob. An
external backup GC later decides what is safe to delete physically.

The disks use a local-filesystem object storage, so blobs and markers can be
inspected directly in the node container. Every scenario asserts:

  * the operation really orphaned blobs (they left `system.remote_data_paths`),
  * every orphaned key is recorded in the marker store,
  * no blob that is still referenced carries a marker,
  * no blob that existed before the operation is gone afterwards.
"""

import base64
import random
import string
import struct
import time

import pytest

from helpers.cluster import ClickHouseCluster

cluster = ClickHouseCluster(__file__)

node = cluster.add_instance("node", main_configs=["configs/storage.xml"], stay_alive=True)

BASE = "/var/lib/clickhouse/aiven_sd"
STACK_OBJ_DIR = f"{BASE}/stack_obj"
STACK_MARKER_DIR = "/var/lib/clickhouse/disks/remote_storage/soft_deleted"
MOVE_OBJ_DIR = f"{BASE}/move_obj"
MOVE_MARKER_DIR = f"{BASE}/move_markers"

STORE_FILES = ("main.dat", "delta.merging", "delta.log")
STORE_MAGIC = b"CHSDMK01"

PROMPT_CLEANUP = (
    "old_parts_lifetime = 1, cleanup_delay_period = 1, max_cleanup_delay_period = 1, "
    "cleanup_delay_period_random_add = 1"
)


@pytest.fixture(scope="module")
def start_cluster():
    try:
        cluster.start()
        yield cluster
    finally:
        cluster.shutdown()


def marker_dir(name):
    return f"/var/lib/clickhouse/disks/sd_{name}/soft_deleted"


def disk_clause(label, **extra):
    settings = {
        "name": f"'sd_{label}'",
        "type": "object_storage",
        "object_storage_type": "local",
        "path": f"'{BASE}/{label}_obj/'",
        "soft_delete": "1",
    }
    settings.update(extra)
    return "disk = disk(" + ", ".join(f"{k} = {v}" for k, v in settings.items()) + ")"


def blobs(obj_dir):
    out = node.exec_in_container(["bash", "-c", f"find {obj_dir} -type f 2>/dev/null | sort"])
    return set(line for line in out.splitlines() if line)


def referenced(obj_dir):
    out = node.query(
        f"SELECT DISTINCT remote_path FROM system.remote_data_paths WHERE remote_path LIKE '{obj_dir}/%'"
    )
    return set(line for line in out.splitlines() if line)


def referenced_by_table(table):
    uuid = node.query(f"SELECT uuid FROM system.tables WHERE database = currentDatabase() AND name = '{table}'").strip()
    out = node.query(f"SELECT DISTINCT remote_path FROM system.remote_data_paths WHERE local_path LIKE '%{uuid}%'")
    return set(line for line in out.splitlines() if line)


def unescape_for_file_name(name):
    res = []
    i = 0
    while i < len(name):
        if name[i] == "%" and i + 2 < len(name):
            res.append(chr(int(name[i + 1 : i + 3], 16)))
            i += 3
        else:
            res.append(name[i])
            i += 1
    return "".join(res)


def read_store_file(marker_dir, name):
    return base64.b64decode(
        node.exec_in_container(
            ["bash", "-c", f"base64 -w0 {marker_dir}/store/{name} 2>/dev/null || true"]
        ).strip()
    )


def marked(marker_dir):
    """Keys recorded as soft-deleted: the marker store records plus any per-key marker files."""
    out = node.exec_in_container(
        ["bash", "-c", f"find {marker_dir} -maxdepth 1 -type f 2>/dev/null || true"]
    )
    keys = {unescape_for_file_name(line.rsplit("/", 1)[-1]) for line in out.splitlines() if line}
    for name in STORE_FILES:
        data = read_store_file(marker_dir, name)
        if len(data) < 16:
            continue
        assert data[:8] == STORE_MAGIC, f"{name} has an unexpected header {data[:8]!r}"
        key_width = struct.unpack_from("<I", data, 8)[0]
        record_size = key_width + 4
        for pos in range(16, len(data) - record_size + 1, record_size):
            keys.add(data[pos : pos + key_width].decode())
    return keys


def assert_soft_deleted(obj_dir, marker_dir, operation, label):
    """Runs `operation` and checks that the blobs it orphaned are recorded, not deleted."""
    blobs_before = blobs(obj_dir)
    referenced_before = referenced(obj_dir)
    assert referenced_before, f"{label}: no blobs under {obj_dir} before the operation"

    operation()

    removed = set()
    recorded = set()
    for _ in range(120):
        removed = referenced_before - referenced(obj_dir)
        recorded = marked(marker_dir)
        if removed and (removed <= recorded or not blobs_before <= blobs(obj_dir)):
            break
        time.sleep(1)

    # A few more rounds of the background blob removal before checking physical survival.
    time.sleep(3)
    missing = sorted(blobs_before - blobs(obj_dir))
    assert not missing, f"{label}: blobs were physically deleted: {missing}"
    assert removed, f"{label}: the operation orphaned no blobs, the removal path was not exercised"
    unrecorded = sorted(removed - recorded)
    assert not unrecorded, f"{label}: orphaned blobs without a soft-delete marker: {unrecorded}"
    assert_no_live_blob_marked(obj_dir, marker_dir, label)


def assert_no_live_blob_marked(obj_dir, marker_dir, label):
    """A marker on a referenced blob would make the disk report live data as missing."""
    falsely_marked = sorted(referenced(obj_dir) & marked(marker_dir))
    assert not falsely_marked, f"{label}: blobs still referenced carry a soft-delete marker: {falsely_marked}"


def escape_for_file_name(name):
    return "".join(c if c.isascii() and (c.isalnum() or c == "_") else f"%{ord(c):02X}" for c in name)


def count(table):
    return int(node.query(f"SELECT count() FROM {table}").strip())


# Each scenario: (create statement suffix, setup statements, operation statements, rows left or None).
SCENARIOS = {
    "drop_table": (
        "",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        ["DROP TABLE {t} SYNC"],
        None,
    ),
    "truncate": (
        "",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        ["TRUNCATE TABLE {t} SYNC"],
        0,
    ),
    "drop_partition": (
        "PARTITION BY a % 2",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        ["ALTER TABLE {t} DROP PARTITION 0"],
        500,
    ),
    "drop_detached_partition": (
        "PARTITION BY a % 2",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)", "ALTER TABLE {t} DETACH PARTITION 0"],
        ["ALTER TABLE {t} DROP DETACHED PARTITION 0 SETTINGS allow_drop_detached = 1"],
        500,
    ),
    "merge": (
        "",
        [
            "SYSTEM STOP MERGES {t}",
            "INSERT INTO {t} SELECT number, number FROM numbers(1000)",
            "INSERT INTO {t} SELECT number, number FROM numbers(1000, 1000)",
        ],
        ["SYSTEM START MERGES {t}", "OPTIMIZE TABLE {t} FINAL SETTINGS optimize_throw_if_noop = 1"],
        2000,
    ),
    "mutation_delete": (
        "",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        ["ALTER TABLE {t} DELETE WHERE a < 500 SETTINGS mutations_sync = 2"],
        500,
    ),
    "mutation_update": (
        "",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        ["ALTER TABLE {t} UPDATE b = b + 1 WHERE 1 SETTINGS mutations_sync = 2"],
        1000,
    ),
    "drop_column": (
        "",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        ["ALTER TABLE {t} DROP COLUMN b SETTINGS mutations_sync = 2"],
        1000,
    ),
    "lightweight_delete": (
        "",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        ["DELETE FROM {t} WHERE a < 500", "OPTIMIZE TABLE {t} FINAL SETTINGS optimize_throw_if_noop = 1"],
        500,
    ),
    "ttl": (
        "TTL toDateTime(b) + INTERVAL 1 SECOND DELETE",
        [
            "SYSTEM STOP MERGES {t}",
            "INSERT INTO {t} SELECT number, if(number < 500, toUnixTimestamp(now() - INTERVAL 1 DAY), "
            "toUnixTimestamp(now() + INTERVAL 1 DAY)) FROM numbers(1000)",
        ],
        ["SYSTEM START MERGES {t}", "OPTIMIZE TABLE {t} FINAL SETTINGS optimize_throw_if_noop = 1"],
        500,
    ),
    "replace_partition": (
        "",
        [
            "INSERT INTO {t} SELECT number, number FROM numbers(1000)",
            "CREATE TABLE {t}_src AS {t}",
            "INSERT INTO {t}_src SELECT number, number FROM numbers(10)",
        ],
        ["ALTER TABLE {t} REPLACE PARTITION tuple() FROM {t}_src"],
        10,
    ),
    "unfreeze": (
        "",
        ["INSERT INTO {t} SELECT number, number FROM numbers(1000)"],
        [
            "ALTER TABLE {t} FREEZE WITH NAME '{t}_backup'",
            "ALTER TABLE {t} DROP PARTITION tuple()",
            "ALTER TABLE {t} UNFREEZE WITH NAME '{t}_backup'",
        ],
        0,
    ),
}


@pytest.mark.parametrize("scenario", list(SCENARIOS))
def test_removal_paths_soft_delete(start_cluster, scenario):
    suffix, setup, operation, rows_left = SCENARIOS[scenario]
    table = f"t_{scenario}"
    node.query(f"DROP TABLE IF EXISTS {table} SYNC")
    node.query(
        f"CREATE TABLE {table} (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a {suffix} "
        f"SETTINGS {disk_clause(scenario)}, {PROMPT_CLEANUP}"
    )
    for statement in setup:
        node.query(statement.format(t=table))

    def run():
        for statement in operation:
            node.query(statement.format(t=table))

    assert_soft_deleted(f"{BASE}/{scenario}_obj", marker_dir(scenario), run, scenario)
    if rows_left is not None:
        assert count(table) == rows_left


def test_drop_database_soft_delete(start_cluster):
    node.query("DROP DATABASE IF EXISTS db_soft_delete SYNC")
    node.query("CREATE DATABASE db_soft_delete ENGINE = Atomic")
    node.query(
        f"CREATE TABLE db_soft_delete.t (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS {disk_clause('drop_database')}"
    )
    node.query("INSERT INTO db_soft_delete.t SELECT number FROM numbers(1000)")
    assert_soft_deleted(
        f"{BASE}/drop_database_obj",
        marker_dir("drop_database"),
        lambda: node.query("DROP DATABASE db_soft_delete SYNC"),
        "drop_database",
    )


def test_move_partition_to_local_disk_soft_delete(start_cluster):
    node.query("DROP TABLE IF EXISTS t_move SYNC")
    node.query(
        "CREATE TABLE t_move (a UInt64) ENGINE = MergeTree ORDER BY a "
        f"SETTINGS storage_policy = 'local_and_soft_delete', {PROMPT_CLEANUP}"
    )
    node.query("INSERT INTO t_move SELECT number FROM numbers(1000)")
    node.query("ALTER TABLE t_move MOVE PARTITION tuple() TO DISK 'move_storage'")
    assert_soft_deleted(
        MOVE_OBJ_DIR,
        MOVE_MARKER_DIR,
        lambda: node.query("ALTER TABLE t_move MOVE PARTITION tuple() TO DISK 'default'"),
        "move_partition",
    )
    assert count("t_move") == 1000


def test_tiered_stack_soft_delete(start_cluster):
    """The managed stack: encrypted on top of a cache on top of the soft-delete disk."""
    node.query("DROP TABLE IF EXISTS t_tiered SYNC")
    node.query(
        "CREATE TABLE t_tiered (a UInt64, b String) ENGINE = MergeTree ORDER BY a "
        f"SETTINGS storage_policy = 'tiered', {PROMPT_CLEANUP}"
    )
    node.query("SYSTEM STOP MERGES t_tiered")
    node.query("INSERT INTO t_tiered SELECT number, toString(number) FROM numbers(1000)")
    node.query("INSERT INTO t_tiered SELECT number, toString(number) FROM numbers(1000, 1000)")

    def merge():
        node.query("SYSTEM START MERGES t_tiered")
        node.query("OPTIMIZE TABLE t_tiered FINAL", settings={"optimize_throw_if_noop": 1})

    assert_soft_deleted(STACK_OBJ_DIR, STACK_MARKER_DIR, merge, "tiered merge")
    assert count("t_tiered") == 2000
    assert_soft_deleted(
        STACK_OBJ_DIR, STACK_MARKER_DIR, lambda: node.query("DROP TABLE t_tiered SYNC"), "tiered drop"
    )


def test_markers_survive_restart(start_cluster):
    """The default markers path and the store format are what the backup tooling reads."""
    node.query("DROP TABLE IF EXISTS t_restart SYNC")
    node.query(
        "CREATE TABLE t_restart (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS storage_policy = 'tiered'"
    )
    node.query("INSERT INTO t_restart SELECT number FROM numbers(1000)")
    assert_soft_deleted(
        STACK_OBJ_DIR, STACK_MARKER_DIR, lambda: node.query("DROP TABLE t_restart SYNC"), "restart drop"
    )
    recorded_before = marked(STACK_MARKER_DIR)
    blobs_before = blobs(STACK_OBJ_DIR)

    node.restart_clickhouse()

    assert read_store_file(STACK_MARKER_DIR, "delta.log")[:8] == STORE_MAGIC
    assert recorded_before <= marked(STACK_MARKER_DIR)
    assert blobs_before <= blobs(STACK_OBJ_DIR)

    node.query(
        "CREATE TABLE t_restart (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS storage_policy = 'tiered'"
    )
    node.query("INSERT INTO t_restart SELECT number FROM numbers(100)")
    assert count("t_restart") == 100
    node.query("DROP TABLE t_restart SYNC")


@pytest.mark.parametrize(
    "definition, error",
    [
        pytest.param(
            "type = cache, disk = 'remote_storage', path = '/var/lib/clickhouse/aiven_sd/reject_cache/', "
            "max_size = '1Mi', soft_delete = 1",
            "does not support `soft_delete`",
            id="cache",
        ),
        pytest.param(
            "type = encrypted, disk = 'remote_storage', path = 'reject_encrypted/', "
            "key = '1234567812345678', soft_delete = 1",
            "does not support `soft_delete`",
            id="encrypted",
        ),
        pytest.param(
            "type = object_storage, object_storage_type = local, metadata_type = plain_rewritable, "
            "path = '/var/lib/clickhouse/aiven_sd/reject_plain_rewritable/', soft_delete = 1",
            "only supported with `metadata_type` `local`",
            id="plain_rewritable",
        ),
        pytest.param(
            "type = object_storage, object_storage_type = local, metadata_type = plain, "
            "path = '/var/lib/clickhouse/aiven_sd/reject_plain/', soft_delete = 1",
            "only supported with `metadata_type` `local`",
            id="plain",
        ),
    ],
)
def test_rejects_disks_that_cannot_soft_delete(start_cluster, definition, error):
    node.query("DROP TABLE IF EXISTS t_reject SYNC")
    message = node.query_and_get_error(
        f"CREATE TABLE t_reject (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS disk = disk({definition})"
    )
    assert "BAD_ARGUMENTS" in message and error in message, message


@pytest.mark.parametrize(
    "extra, error, forbidden_path",
    [
        pytest.param(
            {"soft_delete_markers_path": f"'{BASE}/query_markers/'"},
            "can only be set for disks defined in the server configuration",
            f"{BASE}/query_markers",
            id="markers_path",
        ),
        pytest.param(
            {"name": "'../sd_escape'"},
            "is outside of",
            "/var/lib/clickhouse/sd_escape",
            id="name_outside_disks",
        ),
    ],
)
def test_query_disk_cannot_choose_markers_path(start_cluster, extra, error, forbidden_path):
    """A disk defined in a query keeps its marker store under the disks directory of the server."""
    node.query("DROP TABLE IF EXISTS t_query_disk SYNC")
    message = node.query_and_get_error(
        f"CREATE TABLE t_query_disk (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS {disk_clause('query', **extra)}"
    )
    assert "BAD_ARGUMENTS" in message and error in message, message
    assert node.exec_in_container(["bash", "-c", f"test -e {forbidden_path} && echo exists || true"]).strip() == ""


def test_shared_blobs_are_not_marked(start_cluster):
    """Blobs shared by two tables are marked only once the last table releases them."""
    for table in ("t_shared_src", "t_shared_dst"):
        node.query(f"DROP TABLE IF EXISTS {table} SYNC")
        node.query(
            f"CREATE TABLE {table} (a UInt64) ENGINE = MergeTree ORDER BY a "
            f"SETTINGS {disk_clause('shared')}, {PROMPT_CLEANUP}"
        )
    obj_dir = f"{BASE}/shared_obj"
    node.query("INSERT INTO t_shared_src SELECT number FROM numbers(1000)")
    node.query("ALTER TABLE t_shared_dst ATTACH PARTITION tuple() FROM t_shared_src")
    shared = referenced_by_table("t_shared_src") & referenced_by_table("t_shared_dst")
    assert shared, "the attached part shares no blobs with its source"
    blobs_before = blobs(obj_dir)

    node.query("DROP TABLE t_shared_src SYNC")
    time.sleep(3)
    assert_no_live_blob_marked(obj_dir, marker_dir("shared"), "drop of the source")
    assert blobs_before <= blobs(obj_dir)
    assert count("t_shared_dst") == 1000

    assert_soft_deleted(obj_dir, marker_dir("shared"), lambda: node.query("DROP TABLE t_shared_dst SYNC"), "drop of the last table")


def test_legacy_marker_files_are_moved_into_store(start_cluster):
    """Per-key marker files of earlier versions are moved into the store on startup."""
    obj_dir = f"{BASE}/legacy_obj"
    markers = "/var/lib/clickhouse/disks/legacy_storage/soft_deleted"
    node.query("DROP TABLE IF EXISTS t_legacy SYNC")
    node.query("CREATE TABLE t_legacy (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS disk = 'legacy_storage'")
    node.query("INSERT INTO t_legacy SELECT number FROM numbers(1000)")
    live = referenced(obj_dir)
    sample = next(iter(live))
    suffix_len = len(sample.rsplit("/", 1)[-1])
    fitting = {
        sample[:-suffix_len] + "".join(random.choices(string.ascii_lowercase, k=suffix_len)) for _ in range(3)
    }
    odd = sample + "x"
    for key in fitting | {odd}:
        node.exec_in_container(["bash", "-c", f"touch {markers}/{escape_for_file_name(key)}"])

    node.restart_clickhouse()

    for _ in range(60):
        left = node.exec_in_container(["bash", "-c", f"find {markers} -maxdepth 1 -type f | wc -l"]).strip()
        if left == "1":
            break
        time.sleep(1)
    assert left == "1", f"expected only the marker file of the key of another width to stay, found {left} files"
    assert node.exec_in_container(
        ["bash", "-c", f"test -f {markers}/{escape_for_file_name(odd)} && echo kept"]
    ).strip() == "kept"
    recorded = marked(markers)
    assert fitting <= recorded and odd in recorded
    assert not live & recorded
    assert count("t_legacy") == 1000
    node.query("DROP TABLE t_legacy SYNC")


def restart_expecting_failure(error):
    node.start_clickhouse(start_wait_sec=30, expected_to_fail=True)
    assert node.contains_in_log(error), f"no `{error}` in the server log"


def test_corrupt_marker_store_stops_the_server(start_cluster):
    """A store that cannot be read must not let soft-deleted keys read as existing."""
    obj_dir = f"{BASE}/fragile_obj"
    delta = "/var/lib/clickhouse/disks/fragile_storage/soft_deleted/store/delta.log"
    node.query("DROP TABLE IF EXISTS t_fragile SYNC")
    node.query(
        f"CREATE TABLE t_fragile (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS disk = 'fragile_storage', {PROMPT_CLEANUP}"
    )
    node.query("INSERT INTO t_fragile SELECT number FROM numbers(1000)")
    blobs_before = blobs(obj_dir)

    node.stop_clickhouse()
    node.exec_in_container(["bash", "-c", f"printf XXXXXXXX | dd of={delta} bs=1 seek=0 conv=notrunc"])
    try:
        restart_expecting_failure("has a wrong header")
    finally:
        node.stop_clickhouse()
        node.exec_in_container(["bash", "-c", f"printf CHSDMK01 | dd of={delta} bs=1 seek=0 conv=notrunc"])
        node.start_clickhouse()
    assert blobs_before <= blobs(obj_dir)
    assert count("t_fragile") == 1000
    node.query("DROP TABLE t_fragile SYNC")


def test_two_disks_on_one_marker_store_stop_the_server(start_cluster):
    """Two disks must not share a store: each would hide and record keys of the other."""
    twin = "/etc/clickhouse-server/config.d/zz_twin_disk.xml"
    blobs_before = blobs(STACK_OBJ_DIR)
    node.stop_clickhouse()
    node.exec_in_container(
        [
            "bash",
            "-c",
            f"""cat > {twin} <<'EOF'
<clickhouse><storage_configuration><disks><twin_storage>
    <type>object_storage</type>
    <object_storage_type>local</object_storage_type>
    <path>{BASE}/twin_obj/</path>
    <soft_delete>1</soft_delete>
    <soft_delete_markers_path>{STACK_MARKER_DIR}/</soft_delete_markers_path>
</twin_storage></disks></storage_configuration></clickhouse>
EOF""",
        ]
    )
    try:
        restart_expecting_failure("is locked by another process")
    finally:
        node.stop_clickhouse()
        node.exec_in_container(["rm", "-f", twin])
        node.start_clickhouse()
    assert blobs_before <= blobs(STACK_OBJ_DIR)


def test_reload_config_keeps_soft_delete(start_cluster):
    node.query("DROP TABLE IF EXISTS t_reload SYNC")
    node.query(
        f"CREATE TABLE t_reload (a UInt64) ENGINE = MergeTree ORDER BY a SETTINGS storage_policy = 'tiered', {PROMPT_CLEANUP}"
    )
    node.query("INSERT INTO t_reload SELECT number FROM numbers(1000)")
    node.query("SYSTEM RELOAD CONFIG")
    assert_soft_deleted(
        STACK_OBJ_DIR, STACK_MARKER_DIR, lambda: node.query("DROP TABLE t_reload SYNC"), "drop after reload"
    )
