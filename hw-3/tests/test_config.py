"""Конфиги стенда без запуска сервисов: параметры задания и ловушки, на которые уже наступали."""

import ast
import hashlib
import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
MB = 1024 * 1024


def read_env(path) -> dict:
    res = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#"):
            key, _, value = line.partition("=")
            res[key] = value
    return res


def size(value: str) -> int:
    m = re.fullmatch(r"(\d+)([kmg]?)b?", value.lower())
    assert m, value
    return int(m.group(1)) * {"": 1, "k": 1024, "m": MB, "g": 1024 * MB}[m.group(2)]


ENV = read_env(ROOT / ".env.example")
HADOOP = read_env(ROOT / "hadoop/hadoop.env")


def hconf(key: str) -> str:
    for prefix in ("CORE-SITE", "HDFS-SITE", "MAPRED-SITE", "YARN-SITE", "LOG4J"):
        for name, value in HADOOP.items():
            if name.startswith(prefix) and name.split("_", 1)[1] == key:
                return value
    raise KeyError(key)


# ---------- Hadoop ----------


def test_hdfs_block_and_replication():
    assert size(hconf("dfs.blocksize")) == 32 * MB
    assert hconf("dfs.replication") == "3"
    # служебные файлы задачи не должны висеть в fsck как under-replicated
    assert int(hconf("mapreduce.client.submit.file.replication")) <= 3


def test_events_file_size():
    mb = int(ENV["EVENTS_SIZE_MB"])
    assert mb >= 200
    blocks = -(-mb * MB // size(hconf("dfs.blocksize")))
    assert blocks >= 3, "файл должен лечь на несколько блоков"


def test_dead_datanode_timeout_90s():
    # README и part1-datanode.sh рассчитывают на 2 * recheck + 10 * heartbeat = 90 с
    recheck_s = int(hconf("dfs.namenode.heartbeat.recheck-interval")) / 1000
    heartbeat_s = int(hconf("dfs.heartbeat.interval"))
    assert 2 * recheck_s + 10 * heartbeat_s == 90


def test_log4j_console_to_stderr():
    # иначе WARN клиента попадает в данные hdfs dfs -cat (лишние байты, другой md5)
    assert hconf("log4j.appender.console.Target") == "System.err"
    assert hconf("log4j.rootLogger").endswith("console")


def test_yarn_bind_hosts():
    # без bind-host RM слушает только IP hostname, healthcheck на localhost не проходит
    assert hconf("yarn.resourcemanager.bind-host") == "0.0.0.0"
    assert hconf("yarn.nodemanager.bind-host") == "0.0.0.0"


def test_yarn_memory_fits():
    nm = int(hconf("yarn.nodemanager.resource.memory-mb"))
    max_alloc = int(hconf("yarn.scheduler.maximum-allocation-mb"))
    min_alloc = int(hconf("yarn.scheduler.minimum-allocation-mb"))
    keys = ("yarn.app.mapreduce.am.resource.mb", "mapreduce.map.memory.mb", "mapreduce.reduce.memory.mb")
    containers = [int(hconf(k)) for k in keys]
    assert all(min_alloc <= c <= max_alloc <= nm for c in containers)
    # AM, reduce и хотя бы два map одновременно
    assert sum(containers) + containers[1] <= nm


def test_mapred_home_for_containers():
    for key in ("yarn.app.mapreduce.am.env", "mapreduce.map.env", "mapreduce.reduce.env"):
        assert hconf(key) == "HADOOP_MAPRED_HOME=/opt/hadoop"


@pytest.mark.parametrize(
    "script",
    [
        "hadoop/gen_events.py",
        "hadoop/mapreduce/mapper.py",
        "hadoop/mapreduce/reducer.py",
        "hadoop/scripts/report.py",
    ],
)
def test_hadoop_scripts_stdlib_only(script):
    # в образе apache/hadoop только системный Python 3.10 без пакетов
    tree = ast.parse((ROOT / script).read_text(encoding="utf-8"))
    mods = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            mods |= {a.name.split(".")[0] for a in node.names}
        elif isinstance(node, ast.ImportFrom) and node.module:
            mods.add(node.module.split(".")[0])
    assert mods <= set(sys.stdlib_module_names), mods - set(sys.stdlib_module_names)


# ---------- ClickHouse ----------

USERS_SQL = (ROOT / "clickhouse/initdb/02_users.sql").read_text(encoding="utf-8")


def test_analyst_password_hash_matches_env():
    m = re.search(r"sha256_hash BY '([0-9a-f]{64})'\s+SALT '([0-9a-f]+)'", USERS_SQL)
    assert m, "analyst_ro должен задаваться через sha256_hash с солью"
    digest, salt = m.groups()
    assert hashlib.sha256((ENV["ANALYST_PASSWORD"] + salt).encode()).hexdigest() == digest
    assert ENV["ANALYST_PASSWORD"] not in USERS_SQL


def test_analyst_profile_and_quota():
    assert re.search(r"\breadonly = 1\b", USERS_SQL)
    assert re.search(r"\bmax_memory_usage = \d+", USERS_SQL)
    assert re.search(r"\bmax_execution_time = \d+", USERS_SQL)
    assert re.search(r"MAX queries = 100\b", USERS_SQL)
    grants = re.findall(r"^GRANT (.+?) ON (\S+) TO analyst_ro;", USERS_SQL, re.M)
    assert grants == [("SELECT", "default.events")]


@pytest.mark.parametrize("path", sorted((ROOT / "clickhouse/queries").glob("q*.sql")), ids=lambda p: p.name)
def test_queries_embeddable(path):
    # part2.sh подставляет запрос в SELECT ... FROM (<запрос>): без «;» и ровно один SELECT
    body = "\n".join(ln for ln in path.read_text(encoding="utf-8").splitlines() if not ln.startswith("--"))
    assert ";" not in body
    assert body.lstrip().upper().startswith("SELECT")
    assert "FROM events" in body


def test_schema_sorting_key_starts_with_event_type():
    schema = (ROOT / "clickhouse/initdb/01_schema.sql").read_text(encoding="utf-8")
    assert re.search(r"ENGINE = MergeTree", schema)
    assert re.search(r"ORDER BY \(event_type,", schema)
    assert re.search(r"PARTITION BY toYYYYMM\(event_time\)", schema)


# ---------- Redis ----------

REDIS = dict(
    line.split(None, 1)
    for line in (ROOT / "redis/redis.conf").read_text(encoding="utf-8").splitlines()
    if line.strip() and not line.startswith("#")
)


def test_redis_persistence_and_memory():
    assert REDIS["appendonly"] == "yes"
    assert REDIS["appendfsync"] == "everysec"
    assert REDIS["maxmemory-policy"] == "noeviction"
    assert size(REDIS["maxmemory"]) == 256 * MB
    assert "requirepass" not in REDIS, "пароль только из .env"


def test_redis_password_url_safe():
    # пароль подставляется в REDIS_URL без экранирования
    assert re.fullmatch(r"[A-Za-z0-9._~-]+", ENV["REDIS_PASSWORD"])


# ---------- compose ----------


def test_compose_vars_in_env_example():
    used = set()
    for f in ROOT.glob("**/compose.yaml"):
        for name, default in re.findall(r"\$\{(\w+)(:?[-?][^}]*)?\}", f.read_text(encoding="utf-8")):
            if not default.startswith((":-", "-")):
                used.add(name)
    assert used <= set(ENV), used - set(ENV)


@pytest.fixture(scope="module")
def compose():
    if not shutil.which("docker") or not (ROOT / ".env").exists():
        pytest.skip("нужны docker и hw-3/.env (cp .env.example .env)")
    out = subprocess.run(
        ["docker", "compose", "--profile", "tools", "config", "--format", "json"],
        cwd=ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    assert "not set" not in out.stderr, out.stderr
    return json.loads(out.stdout)["services"]


def test_compose_images_pinned(compose):
    for name, svc in compose.items():
        image = svc["image"]
        if "build" in svc:
            assert image.startswith("hw3/"), name
        else:
            assert re.search(r":\d[\w.-]*$", image), f"{name}: {image} без версии"


def test_compose_ports_local_by_default(compose):
    for name, svc in compose.items():
        for port in svc.get("ports", []):
            assert port.get("host_ip") == "127.0.0.1", f"{name}: {port}"


def test_compose_limits_and_healthchecks(compose):
    one_shot = {"hdfs-init", "client", "redis-load"}
    for name, svc in compose.items():
        assert svc.get("mem_limit"), f"{name} без mem_limit"
        if name not in one_shot:
            assert svc.get("healthcheck"), f"{name} без healthcheck"


def test_compose_memory_budget(compose):
    nm = int(hconf("yarn.nodemanager.resource.memory-mb")) * MB
    assert int(compose["nodemanager"]["mem_limit"]) > nm
    assert int(compose["redis"]["mem_limit"]) > size(REDIS["maxmemory"])
    for name, svc in compose.items():
        heap = svc.get("environment", {}).get("HADOOP_HEAPSIZE_MAX")
        if heap:
            assert size(heap) < int(svc["mem_limit"]), name
