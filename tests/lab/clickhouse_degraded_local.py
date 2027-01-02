#!/usr/bin/env python3
"""#233. Run only isolated loopback ClickHouse servers and real DeepSync tests."""

import argparse
import os
import re
import socket
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from rust_cases import binary_case

LOCAL = urllib.request.build_opener(urllib.request.ProxyHandler({}))
FULL = (1, 2, 3, 4, 5, 6)


def config(i, d):
    shards = "".join(
        "<shard><internal_replication>true</internal_replication>"
        + "".join(
            f"<replica><host>127.0.0.1</host><port>{29000 + 3 * s + r}</port></replica>"
            for r in range(3)
        )
        + "</shard>"
        for s in range(2)
    )
    zk = "".join(
        f"<node><host>127.0.0.1</host><port>{29180 + n}</port></node>"
        for n in range(1, 4)
    )
    peers = "".join(
        f"<server><id>{n}</id><hostname>127.0.0.1</hostname><port>{29233 + n}</port></server>"
        for n in range(1, 4)
    )
    keeper = (
        f"""<keeper_server><tcp_port>{29180 + i}</tcp_port><server_id>{i}</server_id>
        <log_storage_path>{d}/coordination/log</log_storage_path>
        <snapshot_storage_path>{d}/coordination/snapshots</snapshot_storage_path>
        <raft_configuration>{peers}</raft_configuration></keeper_server>"""
        if i <= 3
        else ""
    )
    return f"""<clickhouse><logger><level>warning</level><console>true</console></logger>
 <listen_host>127.0.0.1</listen_host><http_port>{28122 + i}</http_port><tcp_port>{28999 + i}</tcp_port>
 <interserver_http_host>127.0.0.1</interserver_http_host><interserver_http_port>{29008 + i}</interserver_http_port>
 <max_server_memory_usage>12884901888</max_server_memory_usage><max_thread_pool_size>512</max_thread_pool_size>
 <background_schedule_pool_size>4</background_schedule_pool_size><background_message_broker_schedule_pool_size>2</background_message_broker_schedule_pool_size><background_distributed_schedule_pool_size>2</background_distributed_schedule_pool_size>
 <mark_cache_size>33554432</mark_cache_size><uncompressed_cache_size>16777216</uncompressed_cache_size>
 <macros><shard>{(i + 2) // 3:02d}</shard><replica>r{i}</replica></macros>
 <zookeeper>{zk}</zookeeper><remote_servers><notification_cluster>{shards}</notification_cluster></remote_servers>{keeper}
 <path>{d}/</path><tmp_path>{d}/tmp/</tmp_path>
 <profiles><default><max_threads>2</max_threads><log_queries>1</log_queries></default></profiles>
 <users><default><password></password><networks><ip>127.0.0.1</ip></networks><profile>default</profile><quota>default</quota></default></users><quotas><default/></quotas>
 <query_log><database>system</database><table>query_log</table><flush_interval_milliseconds>500</flush_interval_milliseconds></query_log>
 <distributed_ddl><path>/clickhouse/task_queue/ddl</path></distributed_ddl>

 </clickhouse>"""


def sql(q, n=1, timeout=12):
    try:
        return (
            LOCAL.open(f"http://127.0.0.1:{28122 + n}/", q.encode(), timeout=timeout)
            .read()
            .decode()
            .strip()
        )
    except urllib.error.HTTPError as e:
        raise ValueError(e.read()[:500])


def wait(f, t=45):
    start = time.monotonic()
    while True:
        try:
            if f():
                return
        except (OSError, ValueError):
            if time.monotonic() - start > t:
                raise
        if time.monotonic() - start > t:
            raise TimeoutError
        time.sleep(0.4)


def exercise(base, args, scenario):
    processes = {}

    def start(i):
        d = base / f"ch{i}"
        d.mkdir(exist_ok=True)
        (d / "config.xml").write_text(config(i, d))
        with (d / "run.log").open("ab") as f:
            processes[i] = subprocess.Popen(
                [args.clickhouse, "server", "--config-file=config.xml"],
                cwd=d,
                env=dict(os.environ, CLICKHOUSE_WATCHDOG_ENABLE="0"),
                stdout=f,
                stderr=subprocess.STDOUT,
            )

    def stop(nodes, crash=False):
        for i in nodes:
            if crash:
                processes[i].kill()
            else:
                processes[i].terminate()
        for i in nodes:
            p = processes[i]
            try:
                p.wait(timeout=25)
            except subprocess.TimeoutExpired:
                p.kill()
                p.wait()
            del processes[i]

    def ready(nodes):
        wait(
            lambda: all(
                p.poll() is None and sql("SELECT 1", i) == "1"
                for i, p in processes.items()
            )
        )
        assert set(processes) == set(nodes)

    # 占用中的实验端口不可复用。所有写入只经本轮进程的回环地址发出。
    for port in (
        *range(28123, 28129),
        *range(29000, 29006),
        *range(29009, 29015),
        *range(29181, 29184),
        *range(29234, 29237),
    ):
        with socket.socket() as probe:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            probe.bind(("127.0.0.1", port))
    try:
        for i in FULL:
            start(i)
        ready(FULL)
        assert (
            sql(
                "SELECT count() FROM clusterAllReplicas('notification_cluster',system.one)"
            )
            == "6"
        )
        print("ClickHouse", sql("SELECT version()"))
        scenario(base, args, start, stop, ready)
    finally:
        stop(list(processes))


def membership(base, args, start, stop, ready):
    db = "isolated_" + uuid.uuid4().hex
    cluster = "notification_cluster"
    sql(f"CREATE DATABASE {db} ON CLUSTER {cluster}", timeout=40)
    case = binary_case(args.driver, "isolated_membership_and_catalogue_drop")

    command = [args.driver, "--ignored", "--exact", case, "--nocapture"]

    def environment(stage):
        return dict(os.environ, LAB_CH_DATABASE=db, LAB_CH_STAGE=stage)

    def run(stage):
        subprocess.run(
            command, check=True, timeout=90, cwd=base, env=environment(stage)
        )

    def tables(i):
        return set(
            sql(f"SELECT name FROM system.tables WHERE database='{db}'", i).splitlines()
        )

    def drops():
        return set(
            sql(
                f"SELECT DISTINCT entry FROM system.distributed_ddl_queue WHERE position(query,'{db}')>0 AND startsWith(query,'DROP')"
            ).splitlines()
        )

    run("ownership")
    run("job_literals")
    run("healthy")
    permanent = tables(1)
    assert len(permanent) == 4
    archive = f"{db}.notifications_probe"
    physical = f"{db}.__catalogue_notifications_probe"
    create = sql(f"SHOW CREATE TABLE {physical} FORMAT TSVRaw")
    # 先验证物理表缺失时能否安全续建。只改 Keeper 身份，列、引擎和空表状态保持不变。
    sql(f"DROP TABLE {archive} ON CLUSTER {cluster} SYNC", timeout=60)
    sql(f"DROP TABLE {physical} ON CLUSTER {cluster} SYNC", timeout=60)
    foreign, changes = re.subn("/[0-9a-f]{64}/", "/" + "e" * 64 + "/", create)
    assert changes == 1 and create != foreign
    sql(foreign, 6)
    run("foreign")
    assert sum(len(tables(i)) for i in FULL) == 13
    sql(f"DROP TABLE {physical} SYNC", 6)
    sql(create, 6)
    run("archive")
    assert all(tables(i) == permanent for i in FULL)

    # 把已入队的删除留在旧 DDL 后面，核实检查命中过渡状态，不能只看删除后的结果。
    barrier = f"{db}.barrier"
    sql(f"CREATE TABLE {barrier} ON CLUSTER {cluster} (id UInt8) ENGINE=MergeTree ORDER BY tuple()", timeout=40)

    def hold_ddl():
        for i in FULL:
            sql(f"INSERT INTO {barrier} VALUES (1)", i)
        sql(
            f"ALTER TABLE {barrier} ON CLUSTER {cluster} DELETE WHERE id=1 AND sleep(2.8)=0 "
            "SETTINGS distributed_ddl_task_timeout=0, mutations_sync=2, allow_nondeterministic_mutations=1"
        )

    # 另一作业的分片键含有目标表名。它同时出现在提交者和 DDL 队列中，不能阻塞复用。
    hold_ddl()
    unrelated = (
        f"CREATE TABLE IF NOT EXISTS `other_route` ON CLUSTER `{cluster}` AS `__catalogue_notifications_probe` "
        f"ENGINE = Distributed('{cluster}', '{db}', '__catalogue_notifications_probe', "
        f"cityHash64('A notifications_probe {archive} B'))"
    )
    queued = (
        "SELECT count() FROM system.distributed_ddl_queue WHERE startsWith(query,'CREATE TABLE') "
        f"AND position(query,'{db}.other_route') AND (status IS NULL OR status!='Finished')"
    )

    def create_other_route():
        with LOCAL.open(f"http://127.0.0.1:28123/?database={db}", unrelated.encode(), 40) as response:
            response.read()

    with ThreadPoolExecutor(max_workers=1) as pool:
        create_route = pool.submit(create_other_route)
        wait(lambda: sql(queued) == "6")
        run("archive")
        assert sql(queued) == "6"
        create_route.result()
    sql(f"DROP TABLE {db}.other_route ON CLUSTER {cluster} SYNC", timeout=40)

    hold_ddl()
    sql(f"DROP TABLE IF EXISTS {archive} ON CLUSTER {cluster} SYNC SETTINGS distributed_ddl_task_timeout=0")
    pending = (
        "SELECT count() FROM system.distributed_ddl_queue WHERE startsWith(query,'DROP') "
        f"AND position(query,'{archive}') AND (status IS NULL OR status!='Finished')"
    )
    assert sql(pending) == "6"
    run("pending")
    assert sql(pending) == "6"
    wait(lambda: sql(pending) == "0")
    sql(f"DROP TABLE {barrier} ON CLUSTER {cluster} SYNC", timeout=40)
    run("archive")
    assert all(tables(i) == permanent for i in FULL)

    # 精确复现删除路由成功但物理表尚未删除的中断点。
    sql(
        f"INSERT INTO {db}.base_probe (relative_path) SETTINGS insert_distributed_sync=1 VALUES ('previous')"
    )
    sql(f"DROP TABLE {db}.base_probe ON CLUSTER {cluster} SYNC", timeout=60)
    with subprocess.Popen(
        command, cwd=base, env=environment("interrupted"), stdin=subprocess.PIPE
    ) as driver:
        try:
            wait(
                lambda: (
                    driver.poll() is not None or (base / "temporary-ready").exists()
                ),
                90,
            )
            assert driver.poll() is None
            assert sql(f"SELECT count() FROM {db}.base_probe") == "0"
            assert all(len(tables(i) - permanent) == 4 for i in FULL)
            stop([3, 6], crash=True)
            wait(
                lambda: (
                    sql(
                        f"SELECT max(active_replicas) FROM system.replicas WHERE database='{db}'"
                    )
                    == "2"
                ),
                75,
            )
            prior = drops()
            run("offline")
            assert drops() == prior
            driver.communicate(b"offline\n", timeout=90)
            assert driver.returncode == 0
        finally:
            if driver.poll() is None:
                driver.kill()
    assert all(tables(i) == permanent for i in (1, 2, 4, 5))
    assert len(drops() - prior) == 4
    for i in (3, 6):
        start(i)
    ready(FULL)
    wait(lambda: all(tables(i) == permanent for i in FULL), 75)
    # 独立验收所有节点和两个分片，入口上的 active_replicas 不能代表其他分片。
    def recovered():
        if sql(
            "SELECT count() FROM system.distributed_ddl_queue "
            f"WHERE position(query,'{db}.') AND (status IS NULL OR status!='Finished' OR exception_code!=0)"
        ) != "0":
            return False
        for i in FULL:
            if sql(
                f"SELECT count() FROM system.replicas WHERE database='{db}' "
                "AND active_replicas=3 AND total_replicas=3 AND NOT is_readonly "
                "AND NOT is_session_expired AND queue_size=0 AND (log_pointer>log_max_index OR log_max_index=0)",
                i,
            ) != "2":
                return False
        return True

    wait(recovered, 75)
    for name in sorted(t for t in permanent if t.startswith("__catalogue_")):
        paths = []
        for shard in (FULL[:3], FULL[3:]):
            copies = {
                (sql(f"SELECT zookeeper_path FROM system.replicas WHERE database='{db}' AND table='{name}'", i),
                 sql(f"SELECT * FROM {db}.{name} FINAL ORDER BY tuple(*)", i))
                for i in shard
            }
            assert len(copies) == 1
            paths.append(copies.pop()[0])
        assert paths[0] != paths[1]
    assert sql(f"SELECT count() FROM {archive} FINAL WHERE round_id='round' AND sequence=1") == "1"
    run("restored")
    assert all(
        sql(f"SELECT count() FROM system.tables WHERE database='{db}'", i) == "0"
        for i in FULL
    )
    # 在非入口副本冻结复制。其他作业的队列不能阻塞当前分区，当前分区积压则必须阻止发布。
    run("initialize_scan")
    base_table = f"{db}.base_local"
    queue = f"SELECT inserts_in_queue FROM system.replicas WHERE database='{db}' AND table='base_local'"
    sql(f"SYSTEM STOP REPLICATION QUEUES {base_table}", 6)
    try:
        for index, job in enumerate(("other", "probe"), 1):
            sql(f"INSERT INTO {base_table} (job_id,epoch,relative_path) VALUES ('{job}',1,'{job}-path')", 5)
            wait(lambda: int(sql(queue, 6)) >= index)
            run("capture" if job == "other" else "own_queue")
            assert int(sql(queue, 6)) >= index
    finally:
        sql(f"SYSTEM START REPLICATION QUEUES {base_table}", 6)
    wait(lambda: sql(queue, 6) == "0")
    run("capture")
    cuts = [name for name in tables(6) if name.startswith("scan_cut_") and name.endswith("_base_local")]
    assert len(cuts) == 2
    for i in (4, 5, 6):
        rows = sorted(sql(f"SELECT job_id, relative_path FROM {db}.{name} FINAL", i) for name in cuts)
        assert rows == ["", "probe\tprobe-path"], rows
    sql(f"DROP TABLE {base_table} SYNC", 6)
    run("missing")
    sql(f"DROP DATABASE {db} ON CLUSTER {cluster} SYNC", timeout=75)
    assert all(sql(f"SELECT count() FROM system.databases WHERE name='{db}'", i) == "0" for i in FULL)
    sql(f"CREATE DATABASE {db} ON CLUSTER {cluster}", timeout=40)
    stop([4, 5], crash=True)
    run("minority")
    print(
        "interrupted drop, 2+2 protected cleanup, temporary replay, rejoin and 3+1 verified"
    )


def main(scenario, names):
    parser = argparse.ArgumentParser()
    for name in names:
        parser.add_argument(
            "--" + name, required=True, type=lambda x: Path(x).resolve(strict=True)
        )
    with tempfile.TemporaryDirectory(prefix="clickhouse-isolated-") as work:
        exercise(Path(work), parser.parse_args(), scenario)


if __name__ == "__main__":
    main(membership, ("clickhouse", "driver"))
